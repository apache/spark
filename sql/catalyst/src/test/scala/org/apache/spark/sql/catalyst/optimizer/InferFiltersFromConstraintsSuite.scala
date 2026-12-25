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

import org.apache.spark.{SparkException, SparkRuntimeException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.InferredFilter
import org.apache.spark.sql.types._

class InferFiltersFromConstraintsSuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("InferAndPushDownFilters", FixedPoint(100),
        PushPredicateThroughJoin,
        PushPredicateThroughNonJoin,
        InferFiltersFromConstraints,
        CombineFilters,
        SimplifyBinaryComparison,
        BooleanSimplification,
        PruneFilters) :: Nil
  }

  val testRelation = LocalRelation($"a".int, $"b".int, $"c".int)

  private def testConstraintsAfterJoin(
      x: LogicalPlan,
      y: LogicalPlan,
      expectedLeft: LogicalPlan,
      expectedRight: LogicalPlan,
      joinType: JoinType,
      condition: Option[Expression] = Some("x.a".attr === "y.a".attr)) = {
    val originalQuery = x.join(y, joinType, condition).analyze
    val correctAnswer = expectedLeft.join(expectedRight, joinType, condition).analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  /** The conjuncts of the condition of `query` optimized with or without the config. */
  private def optimizedConjuncts(query: LogicalPlan, inOrder: Boolean): Seq[Expression] = {
    withSQLConf(SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder.toString) {
      val Filter(condition, _) = Optimize.execute(query.analyze)
      splitConjunctivePredicates(condition)
    }
  }

  /** The positions of `exprs` in the optimized condition of `query` with the config. */
  private def inOrderPositions(query: LogicalPlan, exprs: Expression*): Seq[Int] = {
    val conjuncts = optimizedConjuncts(query, inOrder = true).map(_.canonicalized)
    exprs.map(e => conjuncts.indexOf(e.canonicalized))
  }

  test("filter: filter out constraints in condition") {
    val originalQuery = testRelation.where($"a" === 1 && $"a" === $"b").analyze
    val correctAnswer = testRelation.where(IsNotNull($"a") && IsNotNull($"b") &&
      $"a" === $"b" && $"a" === 1 && $"b" === 1).analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  gridTest("inferred filter constraints copied to other inputs lose their marker")(
      Seq(IntegerType -> Literal(5),
        StringType("UTF8_LCASE") -> Literal.create("m", StringType("UTF8_LCASE")))) {
    case (dataType, bound) =>
      withSQLConf(SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true") {
        val a = AttributeReference("a", dataType)()
        val b = AttributeReference("b", dataType)()
        val predicate = GreaterThan(a, bound)
        val marker = InferredFilter(predicate, Seq(predicate))
        val join = Join(Filter(marker, LocalRelation(a)), LocalRelation(b), Inner,
          Some(EqualTo(a, b)), JoinHint.NONE)
        val Join(left, right, _, _, _) = InferFiltersFromConstraints(join): @unchecked
        assert(left.exists(_.expressions.exists(_.exists(_.isInstanceOf[InferredFilter]))))
        assert(right.expressions.flatMap(splitConjunctivePredicates)
          .exists(_.semanticEquals(GreaterThan(b, bound))))
        assert(!right.expressions.exists(_.exists(_.isInstanceOf[InferredFilter])))
      }
  }

  test("inferred filter constraints rewritten with literal bindings lose their marker") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val predicate = GreaterThan(a, b)
    val marker = InferredFilter(predicate, Seq(predicate))
    val inferred = new ConstraintHelper {}.inferConstraintsFromLiteralBindings(
      ExpressionSet(Seq(marker, EqualTo(a, Literal(7)))))
    assert(inferred.contains(GreaterThan(Literal(7), b)))
    assert(!inferred.exists(_.exists(_.isInstanceOf[InferredFilter])))
  }

  test("inferred filter constraints do not add a duplicate back to their source") {
    withSQLConf(SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true") {
      val a = AttributeReference("a", IntegerType)()
      val b = AttributeReference("b", IntegerType)()
      val predicate = Or(GreaterThan(a, Literal(7)), LessThan(a, Literal(2)))
      val marker = InferredFilter(predicate, Seq(predicate))
      val join = Join(Filter(marker, LocalRelation(a)), LocalRelation(b), Inner,
        Some(EqualTo(a, b)), JoinHint.NONE)
      val Join(left, _, _, _, _) = Optimize.execute(join): @unchecked
      val sourcePredicates = left.collect { case Filter(condition, _) =>
        splitConjunctivePredicates(condition).map(_.transform {
          case InferredFilter(child, _) => child
        })
      }.flatten
      assert(sourcePredicates.count(_.semanticEquals(predicate)) == 1, left)
    }
  }

  test("SPARK-60329: evaluateNotNullChecksInOrder places inferred IsNotNull checks in the " +
      "order of the condition") {
    val originalQuery = testRelation.where($"b" + 1 > 0 && $"a" > 0 && $"c" === $"a")
    val Seq(a, b, c) = testRelation.output
    // Each inferred check is just before the first conjunct at which the conjuncts so far imply
    // it, here the first conjunct on its column, after the conjuncts before that one:
    // `isnotnull(c)` before `c = a`, after `a > 0`.
    val Seq(notNullB, written1, notNullA, written2, notNullC, written3) =
      inOrderPositions(originalQuery,
        IsNotNull(b), b + 1 > 0, IsNotNull(a), a > 0, IsNotNull(c), c === a)
    assert(notNullB == 0 && written1 == 1 && written1 < notNullA && notNullA < written2 &&
      written2 < notNullC && notNullC < written3,
      optimizedConjuncts(originalQuery, inOrder = true))
    // Otherwise the inferred predicates are at the front of the condition.
    assert(optimizedConjuncts(originalQuery, inOrder = false).takeRight(3).map(_.canonicalized)
      === Seq(b + 1 > 0, a > 0, c === a).map(_.canonicalized))
  }

  test("SPARK-60329: evaluateNotNullChecksInOrder places an inferred predicate just before the " +
      "first conjunct at which the conjuncts so far imply it") {
    // `coalesce(a, 1) + b > 0` references `a`, but only `a > 0` implies `isnotnull(a)`.
    val Seq(a, b, c) = testRelation.output
    val Seq(written1, notNullA, written2) = inOrderPositions(
      testRelation.where(Coalesce(Seq($"a", 1)) + $"b" > 0 && $"a" > 0),
      Coalesce(Seq(a, 1)) + b > 0, IsNotNull(a), a > 0)
    assert(written1 >= 0 && written1 < notNullA && notNullA < written2)
    // `c > 0` shares no column with the conjuncts. It is inferred from `a > 0` through the
    // `a = c` of the nondeterministic child filter, which is not combined, so it goes just
    // before `a > 0`, after `b + 1 > 0`.
    val Seq(written3, inferredC, written4) = inOrderPositions(
      testRelation.where($"a" === $"c" && Rand(0) < 2).where($"b" + 1 > 0 && $"a" > 0),
      b + 1 > 0, c > 0, a > 0)
    assert(written3 >= 0 && written3 < inferredC && inferredC < written4)
    // A transitive one: `a = c` goes just before `b = c`, after `b + 1 > 0`.
    val Seq(written5, written6, inferredAC, written7) = inOrderPositions(
      testRelation.where($"a" === $"b" && $"b" + 1 > 0 && $"b" === $"c"),
      a === b, b + 1 > 0, a === c, b === c)
    assert(written5 >= 0 && written5 < written6 && written6 < inferredAC &&
      inferredAC < written7)
  }

  test("SPARK-60329: evaluateNotNullChecksInOrder places the inferred predicates of a long " +
      "condition exactly and keeps the condition balanced") {
    val relation = LocalRelation((1 to 16).map(i => AttributeReference(s"c$i", IntegerType)()))
    val columns = relation.output
    // Each conjunct implies the check on its own column, and only that one, so each inferred
    // check goes right before its conjunct, also at depths that a short condition never reaches.
    val conjuncts = columns.map(c => c > 0)
    val optimized = optimizedConjuncts(relation.where(conjuncts.reduce(And)), inOrder = true)
    assert(optimized.map(_.canonicalized) ===
      columns.flatMap(c => Seq(IsNotNull(c), c > 0)).map(_.canonicalized))
    withSQLConf(SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> "true") {
      val Filter(condition, _) = Optimize.execute(relation.where(conjuncts.reduce(And)).analyze)
      def depth(e: Expression): Int = e match {
        case And(l, r) => 1 + math.max(depth(l), depth(r))
        case _ => 0
      }
      // 32 conjuncts in a balanced tree, where a left-deep chain would be 31 levels deep.
      assert(depth(condition) == 5, condition)
    }
  }

  test("SPARK-63058: intersect IsNotNull constraints from balanced OR branches") {
    val condition = ($"a" > 0 || $"a" < $"b") ||
      ($"a" === $"b" || $"a" > $"b")
    val query = testRelation.where(condition).analyze
    val expected = testRelation.where(IsNotNull($"a") && condition).analyze
    comparePlans(InferFiltersFromConstraints(query), expected)
  }

  test("SPARK-63058: intersect IsNotNull constraints from OR branches that are conjunctions") {
    // The commonest disjunction shape in SQL: a column compared by a conjunction on both sides
    // is non-null whichever branch is true.
    val condition = ($"a" > 0 && $"b" > 0) || ($"a" < 5 && $"b" < 5)
    val query = testRelation.where(condition).analyze
    val expected = testRelation.where(IsNotNull($"a") && IsNotNull($"b") && condition).analyze
    comparePlans(InferFiltersFromConstraints(query), expected)
  }

  test("SPARK-63058: infer IsNotNull constraints through an IsNotNull OR") {
    val disjunction = ($"a" > 0 || $"a" < $"b") ||
      ($"a" === $"b" || $"a" > $"b")
    val condition = IsNotNull(disjunction)
    val query = testRelation.where(condition).analyze
    val expected = testRelation.where(IsNotNull($"a") && condition).analyze
    comparePlans(InferFiltersFromConstraints(query), expected)
  }

  test("SPARK-63058: intersect IsNotNull constraints from non-null AND branches") {
    // IS NOT NULL over two comparisons of the same column: a null column makes the whole
    // conjunction null.
    val condition = IsNotNull($"a" > 0 && $"a" < 5)
    val query = testRelation.where(condition).analyze
    val expected = testRelation.where(IsNotNull($"a") && condition).analyze
    comparePlans(InferFiltersFromConstraints(query), expected)
  }

  test("SPARK-63058: do not infer IsNotNull from different OR inputs") {
    val disjunction = $"a" > 0 || $"b" > 0
    Seq(disjunction, IsNotNull(disjunction)).foreach { condition =>
      val query = testRelation.where(condition).analyze
      comparePlans(InferFiltersFromConstraints(query), query)
    }
  }

  test("SPARK-63058: do not infer IsNotNull through an OR TRUE branch") {
    val disjunction = $"a" > 0 || Literal(true)
    Seq(disjunction, IsNotNull(disjunction)).foreach { condition =>
      val query = testRelation.where(condition).analyze
      comparePlans(InferFiltersFromConstraints(query), query)
    }
  }

  test("SPARK-63058: do not treat non-null OR branches as true") {
    val condition = IsNotNull(IsNotNull($"a") || IsNotNull($"a"))
    val query = testRelation.where(condition).analyze
    comparePlans(InferFiltersFromConstraints(query), query)
  }

  test("SPARK-63058: do not infer IsNotNull from a non-null OR of conjunctions") {
    // The implementation intersects the branches' attributes conservatively, so it does not
    // infer IsNotNull here. For these integer columns the condition already implies both
    // columns are non-null; inferring that needs a finer rule.
    val condition = IsNotNull(($"a" > 0 && $"b" > 0) || ($"a" < 5 && $"b" < 5))
    val query = testRelation.where(condition).analyze
    comparePlans(InferFiltersFromConstraints(query), query)
  }

  test("SPARK-63058: do not infer IsNotNull from a non-null AND of different inputs") {
    // A false comparison keeps the conjunction non-null, so either column alone can be null.
    val condition = IsNotNull($"a" > 0 && $"b" > 0)
    val query = testRelation.where(condition).analyze
    comparePlans(InferFiltersFromConstraints(query), query)
  }

  test("single inner join: filter out values on either side on equi-join keys") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")
    val originalQuery = x.join(y,
      condition = Some(("x.a".attr === "y.a".attr) && ("x.a".attr === 1) && ("y.c".attr > 5)))
      .analyze
    val left = x.where(IsNotNull($"a") && "x.a".attr === 1)
    val right = y.where(IsNotNull($"a") && IsNotNull($"c") && "y.c".attr > 5 && "y.a".attr === 1)
    val correctAnswer = left.join(right, condition = Some("x.a".attr === "y.a".attr)).analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("single inner join: filter out nulls on either side on non equal keys") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")
    val originalQuery = x.join(y,
      condition = Some(("x.a".attr =!= "y.a".attr) && ("x.b".attr === 1) && ("y.c".attr > 5)))
      .analyze
    val left = x.where(IsNotNull($"a") && IsNotNull($"b") && "x.b".attr === 1)
    val right = y.where(IsNotNull($"a") && IsNotNull($"c") && "y.c".attr > 5)
    val correctAnswer = left.join(right, condition = Some("x.a".attr =!= "y.a".attr)).analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("single inner join with pre-existing filters: filter out values on either side") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")
    val originalQuery = x.where($"b" > 5).join(y.where($"a" === 10),
      condition = Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr)).analyze
    val left = x.where(IsNotNull($"a") && $"a" === 10 && IsNotNull($"b") && $"b" > 5)
    val right = y.where(IsNotNull($"a") && IsNotNull($"b") && $"a" === 10 && $"b" > 5)
    val correctAnswer = left.join(right,
      condition = Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr)).analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("single outer join: no null filters are generated") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")
    val originalQuery = x.join(y, FullOuter,
      condition = Some("x.a".attr === "y.a".attr)).analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, originalQuery)
  }

  test("multiple inner joins: filter out values on all sides on equi-join keys") {
    val t1 = testRelation.subquery("t1")
    val t2 = testRelation.subquery("t2")
    val t3 = testRelation.subquery("t3")
    val t4 = testRelation.subquery("t4")

    val originalQuery = t1.where($"b" > 5)
      .join(t2, condition = Some("t1.b".attr === "t2.b".attr))
      .join(t3, condition = Some("t2.b".attr === "t3.b".attr))
      .join(t4, condition = Some("t3.b".attr === "t4.b".attr)).analyze
    val correctAnswer = t1.where(IsNotNull($"b") && $"b" > 5)
      .join(t2.where(IsNotNull($"b") && $"b" > 5), condition = Some("t1.b".attr === "t2.b".attr))
      .join(t3.where(IsNotNull($"b") && $"b" > 5), condition = Some("t2.b".attr === "t3.b".attr))
      .join(t4.where(IsNotNull($"b") && $"b" > 5), condition = Some("t3.b".attr === "t4.b".attr))
      .analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("inner join with filter: filter out values on all sides on equi-join keys") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")

    val originalQuery =
      x.join(y, Inner, Some("x.a".attr === "y.a".attr)).where("x.a".attr > 5).analyze
    val correctAnswer = x.where(IsNotNull($"a") && $"a".attr > 5)
      .join(y.where(IsNotNull($"a") && $"a".attr > 5), Inner, Some("x.a".attr === "y.a".attr))
      .analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("inner join with alias: alias contains multiple attributes") {
    val t1 = testRelation.subquery("t1")
    val t2 = testRelation.subquery("t2")

    val originalQuery = t1.select($"a", Coalesce(Seq($"a", $"b")).as("int_col")).as("t")
      .join(t2, Inner, Some("t.a".attr === "t2.a".attr && "t.int_col".attr === "t2.a".attr))
      .analyze
    val correctAnswer = t1
      .where(IsNotNull($"a") && IsNotNull(Coalesce(Seq($"a", $"b"))) &&
        $"a" === Coalesce(Seq($"a", $"b")))
      .select($"a", Coalesce(Seq($"a", $"b")).as("int_col")).as("t")
      .join(t2.where(IsNotNull($"a")), Inner,
        Some("t.a".attr === "t2.a".attr && "t.int_col".attr === "t2.a".attr))
      .analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("inner join with alias: alias contains single attributes") {
    val t1 = testRelation.subquery("t1")
    val t2 = testRelation.subquery("t2")

    val originalQuery = t1.select($"a", $"b".as("d")).as("t")
      .join(t2, Inner, Some("t.a".attr === "t2.a".attr && "t.d".attr === "t2.a".attr))
      .analyze
    val correctAnswer = t1
      .where(IsNotNull($"a") && IsNotNull($"b") &&$"a" === $"b")
      .select($"a", $"b".as("d")).as("t")
      .join(t2.where(IsNotNull($"a")), Inner,
        Some("t.a".attr === "t2.a".attr && "t.d".attr === "t2.a".attr))
      .analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("generate correct filters for alias that don't produce recursive constraints") {
    val t1 = testRelation.subquery("t1")

    val originalQuery = t1.select($"a".as("x"), $"b".as("y"))
      .where($"x" === 1 && $"x" === $"y").analyze
    val correctAnswer =
      t1.where($"a" === 1 && $"b" === 1 && $"a" === $"b" && IsNotNull($"a") && IsNotNull($"b"))
        .select($"a".as("x"), $"b".as("y")).analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("No inferred filter when constraint propagation is disabled") {
    withSQLConf(SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
      val originalQuery = testRelation.where($"a" === 1 && $"a" === $"b").analyze
      val optimized = Optimize.execute(originalQuery)
      comparePlans(optimized, originalQuery)
    }
  }

  test("constraints should be inferred from aliased literals") {
    val originalLeft = testRelation.subquery("left").as("left")
    val optimizedLeft = testRelation.subquery("left")
      .where(IsNotNull($"a") && $"a" <=> 2).as("left")

    val right = Project(Seq(Literal(2).as("two")),
      testRelation.subquery("right")).as("right")
    val condition = Some("left.a".attr === "right.two".attr)

    val original = originalLeft.join(right, Inner, condition)
    val correct = optimizedLeft.join(right, Inner, condition)

    comparePlans(Optimize.execute(original.analyze), correct.analyze)
  }

  test("SPARK-23405: left-semi equal-join should filter out null join keys on both sides") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")
    testConstraintsAfterJoin(x, y, x.where(IsNotNull($"a")), y.where(IsNotNull($"a")), LeftSemi)
  }

  test("SPARK-21479: Outer join after-join filters push down to null-supplying side") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")
    val condition = Some("x.a".attr === "y.a".attr)
    val originalQuery = x.join(y, LeftOuter, condition).where("x.a".attr === 2).analyze
    val left = x.where(IsNotNull($"a") && $"a" === 2)
    val right = y.where(IsNotNull($"a") && $"a" === 2)
    val correctAnswer = left.join(right, LeftOuter, condition).analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-21479: Outer join pre-existing filters push down to null-supplying side") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")
    val condition = Some("x.a".attr === "y.a".attr)
    val originalQuery = x.join(y.where("y.a".attr > 5), RightOuter, condition).analyze
    val left = x.where(IsNotNull($"a") && $"a" > 5)
    val right = y.where(IsNotNull($"a") && $"a" > 5)
    val correctAnswer = left.join(right, RightOuter, condition).analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-21479: Outer join no filter push down to preserved side") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")
    testConstraintsAfterJoin(
      x, y.where("a".attr === 1),
      x, y.where(IsNotNull($"a") && $"a" === 1),
      LeftOuter)
  }

  test("SPARK-23564: left anti join should filter out null join keys on right side") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")
    testConstraintsAfterJoin(x, y, x, y.where(IsNotNull($"a")), LeftAnti)
  }

  test("SPARK-23564: left outer join should filter out null join keys on right side") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")
    testConstraintsAfterJoin(x, y, x, y.where(IsNotNull($"a")), LeftOuter)
  }

  test("SPARK-23564: right outer join should filter out null join keys on left side") {
    val x = testRelation.subquery("x")
    val y = testRelation.subquery("y")
    testConstraintsAfterJoin(x, y, x.where(IsNotNull($"a")), y, RightOuter)
  }

  test("Constraints should be inferred from cast equality constraint(filter higher data type)") {
    val testRelation1 = LocalRelation($"a".int)
    val testRelation2 = LocalRelation($"b".long)
    val originalLeft = testRelation1.subquery("left")
    val originalRight = testRelation2.where($"b" === 1L).subquery("right")

    val left = testRelation1.where(IsNotNull($"a") && $"a".cast(LongType) === 1L)
      .subquery("left")
    val right = testRelation2.where(IsNotNull($"b") && $"b" === 1L).subquery("right")

    Seq(Some("left.a".attr.cast(LongType) === "right.b".attr),
      Some("right.b".attr === "left.a".attr.cast(LongType))).foreach { condition =>
      testConstraintsAfterJoin(originalLeft, originalRight, left, right, Inner, condition)
    }

    Seq(Some("left.a".attr === "right.b".attr.cast(IntegerType)),
      Some("right.b".attr.cast(IntegerType) === "left.a".attr)).foreach { condition =>
      testConstraintsAfterJoin(
        originalLeft,
        originalRight,
        testRelation1.where(IsNotNull($"a")).subquery("left"),
        right,
        Inner,
        condition)
    }
  }

  test("Constraints shouldn't be inferred from cast equality constraint(filter lower data type)") {
    val testRelation1 = LocalRelation($"a".int)
    val testRelation2 = LocalRelation($"b".long)
    val originalLeft = testRelation1.where($"a" === 1).subquery("left")
    val originalRight = testRelation2.subquery("right")

    val left = testRelation1.where(IsNotNull($"a") && $"a" === 1).subquery("left")
    val right = testRelation2.where(IsNotNull($"b")).subquery("right")

    Seq(Some("left.a".attr.cast(LongType) === "right.b".attr),
      Some("right.b".attr === "left.a".attr.cast(LongType))).foreach { condition =>
      testConstraintsAfterJoin(originalLeft, originalRight, left, right, Inner, condition)
    }

    // A narrowing cast can fail in ANSI mode, so it is not inferred.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      Seq(Some("left.a".attr === "right.b".attr.cast(IntegerType)),
        Some("right.b".attr.cast(IntegerType) === "left.a".attr)).foreach { condition =>
        testConstraintsAfterJoin(originalLeft, originalRight, left, right, Inner, condition)
      }
    }
  }

  private def failable(e: Expression): Expression =
    Divide(Literal(10.0), e, EvalMode.ANSI) > 0.0

  test("SPARK-60985: a constraint that can fail is not inferred as a filter") {
    val relation = LocalRelation($"x".double, $"y".double)
    val query = relation.where($"x" === $"y" && failable($"y")).analyze
    val notNullAndQuery = IsNotNull($"x") && IsNotNull($"y") && $"x" === $"y" && failable($"y")

    comparePlans(InferFiltersFromConstraints(query), relation.where(notNullAndQuery).analyze)
    withSQLConf(SQLConf.LEGACY_INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      comparePlans(
        InferFiltersFromConstraints(query),
        relation.where(failable($"x") && notNullAndQuery).analyze)
    }
  }

  // The rule alone, as the batch `Infer Filters` runs it, once: RuleExecutor checks in tests that
  // a second run of a `Once` batch changes nothing, which the optimizer does not (it excludes
  // that batch from the check).
  object InferOnce extends RuleExecutor[LogicalPlan] {
    val batches = Batch("Infer Filters", Once, InferFiltersFromConstraints) :: Nil
  }

  // The same without the check, for a plan that the rule is not a fixed point for: a second run
  // adds a filter that it did not add in the first. That is so before this change as well, e.g.
  // `id > x AND x = 0 AND id = z` needs a second run for `z > 0`, and a rescued filter below a
  // join is not a constraint of that Filter in the run that adds it, which visits the Join first.
  object InferOnceUnchecked extends RuleExecutor[LogicalPlan] {
    override protected val excludedOnceBatches: Set[String] = Set("Infer Filters")
    val batches = Batch("Infer Filters", Once, InferFiltersFromConstraints) :: Nil
  }

  private def conjunctsOfFilters(plan: LogicalPlan): Seq[Expression] =
    plan.collect { case Filter(c, _) => splitConjunctivePredicates(c) }.flatten

  /** The conjuncts that `after` has in its filters and `before` has not. */
  private def addedConjuncts(before: LogicalPlan, after: LogicalPlan): Seq[Expression] = {
    val old = conjunctsOfFilters(before).map(_.canonicalized)
    conjunctsOfFilters(after).filterNot(c => old.contains(c.canonicalized))
  }

  test("SPARK-62902: a constraint that simplifies to one that cannot fail is inferred") {
    val relation = LocalRelation($"x".int, $"y".double, $"id".long)
    val Seq(x, y, id) = relation.output
    val query = relation.where(((failable(y) && x > 5) || id >= 3L) && x === 0).analyze
    // The filter and its IS NOT NULL are added by one run.
    val added = addedConjuncts(query, InferOnce.execute(query))
    assert(added.exists(_.semanticEquals(id >= 3L)), added)
    assert(added.exists(_.semanticEquals(IsNotNull(id))), added)
    assert(!added.exists(_.exists(_.semanticEquals(failable(y)))), added)
    // The IS NOT NULL follows the condition, as no prefix of it implies the IS NOT NULL.
    assert(conjunctsOfFilters(InferOnce.execute(query)).last.semanticEquals(IsNotNull(id)))
    // With the legacy flag, the constraints are added as they are, without simplifying them.
    withSQLConf(SQLConf.LEGACY_INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      val legacy = addedConjuncts(query, InferFiltersFromConstraints(query))
      assert(legacy.exists(_.exists(_.semanticEquals(failable(y)))), legacy)
    }
  }

  test("SPARK-62902: a constraint that simplifies to a constant is not inferred") {
    // With x = 0, `(failable(y) AND x > 5) OR x > 7` is FALSE, which the filter would be, but
    // a constant is left to the rules that fold the condition.
    val relation = LocalRelation($"x".int, $"y".double)
    val Seq(x, y) = relation.output
    val query = relation.where(((failable(y) && x > 5) || x > 7) && x === 0).analyze
    val added = addedConjuncts(query, InferOnce.execute(query))
    assert(!added.exists(_.isInstanceOf[Literal]), added)
    assert(!added.exists(_.exists(_.semanticEquals(failable(y)))), added)
  }

  test("SPARK-62902: a constraint with a part that can fail and is not folded is not inferred") {
    // With x = 0, `10.0 / CAST(x AS DOUBLE)` is 10.0 / 0.0, which fails when it is folded, so
    // it stays. `failable(y) AND x > 5` is dropped, so the constraint is simplified, but
    // `(10.0 / 0.0 > 1.0 AND id > 5) OR id >= 3` can still fail, and is not inferred.
    val relation = LocalRelation($"x".int, $"y".double, $"id".long)
    val Seq(x, y, id) = relation.output
    val zeroDivision = Divide(Literal(10.0), Cast(x, DoubleType), EvalMode.ANSI) > 1.0
    val query = relation.where(
      (((failable(y) && x > 5) || (zeroDivision && id > 5L)) || id >= 3L) && x === 0).analyze
    val added = addedConjuncts(query, InferOnce.execute(query))
    assert(!added.exists(_.semanticEquals(id >= 3L)), added)
    assert(!added.exists(_.exists(_.isInstanceOf[Divide])), added)
    // The same without the part that fails to fold is inferred.
    val dropped = relation.where(((failable(y) && x > 5) || id >= 3L) && x === 0).analyze
    assert(isRescued(dropped, id >= 3L))
  }

  test("SPARK-62902: a part that fails to fold outside of a conditional branch is kept") {
    val relation = LocalRelation($"x".int, $"y".double, $"id".long)
    val Seq(x, y, id) = relation.output
    def zeroDivision(i: Expression): Expression =
      Divide(Literal(10.0), Cast(i, DoubleType), EvalMode.ANSI) > 1.0
    // With x = 0, `10.0 / 0.0 > 1.0 AND 0 > 5` fails to fold as a whole. `cannotFail` tags it
    // as failed to fold, so it is kept, and the constraint is not inferred.
    val whole = relation.where(((zeroDivision(x) && x > 5) || id >= 3L) && x === 0).analyze
    val added = addedConjuncts(whole, InferOnce.execute(whole))
    assert(!added.exists(_.semanticEquals(id >= 3L)), added)
    assert(!added.exists(_.exists(_.isInstanceOf[Divide])), added)
    // Here only `10.0 / 0.0 > 1.0` fails to fold, which `cannotFail` tags, and the AND that
    // holds it is dropped as an operand of `... AND false`, so the constraint is inferred. So
    // it is with the part in a branch of a CASE WHEN.
    Seq(
      (zeroDivision(x) && y > 0.0) && x > 5,
      CaseWhen(Seq((y > 0.0, zeroDivision(x))), Literal(false)) && x > 5).foreach { part =>
      val query = relation.where((part || id >= 3L) && x === 0).analyze
      val added = addedConjuncts(query, InferOnce.execute(query))
      assert(added.exists(_.semanticEquals(id >= 3L)), added)
      assert(!added.exists(_.exists(_.isInstanceOf[Divide])), added)
    }
    // Simplified alone, an untagged part that fails to fold outside of a conditional branch
    // makes the simplification fail, and one that is tagged is kept.
    val constraint = (zeroDivision(Literal(0)) && Literal(0) > 5) || id >= 3L
    assert(InferFiltersFromConstraints.simplifyConstraint(constraint).isEmpty)
    constraint.children.head.setTagValue(ConstantFolding.FAILED_TO_EVALUATE, ())
    assert(InferFiltersFromConstraints.simplifyConstraint(constraint)
      .exists(_.semanticEquals(constraint)))
  }

  /**
   * Checks that none of the conjuncts the rule adds to `query` is false or NULL for `row`, a row
   * of its relation that the written conditions of `query` keep. A Project that renames is
   * inlined, as the conjuncts are evaluated over the relation.
   */
  private def assertAddedKeepRow(query: LogicalPlan, row: Seq[Any]): Unit = {
    val relation = query.collectFirst { case l: LocalRelation => l }.get
    val aliases = query.collect { case p: Project => p.projectList.collect {
      case a: Alias => a.exprId -> a.child
    } }.flatten.toMap
    def eval(e: Expression): Any = {
      val inlined = e.transformUp {
        case a: AttributeReference if aliases.contains(a.exprId) => aliases(a.exprId)
      }
      if (inlined.fastEquals(e)) {
        BindReferences.bindReference(e, relation.output).eval(InternalRow.fromSeq(row))
      } else {
        eval(inlined)
      }
    }
    // The row passes the written conditions.
    query.collect { case Filter(c, _) => c }.foreach(c => assert(eval(c) == true, c))
    val added = addedConjuncts(query, InferOnce.execute(query))
    added.foreach(c => assert(eval(c) == true, s"$c is not true for $row, added: $added"))
  }

  private def isRescued(query: LogicalPlan, rescued: Expression): Boolean =
    addedConjuncts(query, InferOnce.execute(query)).exists(_.semanticEquals(rescued))

  test("SPARK-62902: a constraint inferred with a signed zero is inferred if both signs agree") {
    // d = -0.0 also holds for 0.0. `CAST(-0.0 AS STRING) = '0.0'` is false, but true for 0.0, so
    // the constraint it is in is not simplified. Where both signs simplify to the same
    // expression, that holds for either.
    val relation = LocalRelation($"d".double, $"e".double, $"y".double, $"id".long)
    val Seq(d, e, y, id) = relation.output
    def where(condition: Expression): LogicalPlan = relation.where(condition).analyze
    // The signs differ.
    for ((binding, text) <- Seq((d === -0.0, "0.0"), (d === 0.0, "-0.0"), (d === 0.0, "0.0"))) {
      val differ = where(((failable(y) && Cast(d, StringType) === text) || id >= 3L) && binding)
      assert(!isRescued(differ, id >= 3L), s"$binding, $text")
    }
    // Both signs give `id >= 3`, which holds for a row with either.
    for (binding <- Seq(d === -0.0, d === 0.0, Literal(0.0) === d)) {
      val agree = where(((failable(y) && d > 5.0) || id >= 3L) && binding)
      assert(isRescued(agree, id >= 3L), binding)
      // It holds no substituted zero, so it carries no zero bindings, which a rewrite of its
      // root could have copied from the constraint.
      val added = addedConjuncts(agree, InferOnce.execute(agree)).filter(_.semanticEquals(id >= 3L))
      assert(added.nonEmpty &&
        added.forall(!_.containsTag(ConstraintHelper.SIGNED_ZERO_BINDINGS)), added)
    }
    // Two zeros: the signs of one decide.
    val both = where(((failable(y) && Cast(d, StringType) === "0.0" &&
      Cast(e, StringType) === "0.0") || id >= 3L) && d === -0.0 && e === 0.0)
    assert(!isRescued(both, id >= 3L))
    // ... and where those of none do.
    val none = where(((failable(y) && d > 5.0 && e > 5.0) || id >= 3L) && d === -0.0 && e === 0.0)
    assert(isRescued(none, id >= 3L))
    // Both signs give `coalesce(e, -0.0) > 1.0`, but with d = -0.0 the zero is the one that
    // replaced `d`, so it is not added.
    val keeps = where(((failable(y) && Cast(d, StringType) === "x") ||
      If(Cast(d, StringType) === "0.0", Coalesce(Seq(e, Literal(-0.0))) > 1.0,
        Coalesce(Seq(e, d)) > 1.0)) && d === 0.0)
    assert(!isRescued(keeps, Coalesce(Seq(e, Literal(-0.0))) > 1.0))
    // A constraint that a condition gives with the bindings below it holds the zero of one
    // binding, so only those of one are tried; one with more is built here with its marks.
    val relation4 = LocalRelation($"y".double, $"id".long)
    val Seq(y4, id4) = relation4.output
    def withZeros(n: Int): Expression = {
      val zeros = (1 to n).map { i =>
        val zero = Literal(0.0)
        zero.setTagValue(ConstraintHelper.SIGNED_ZERO_LITERAL, i.toLong)
        zero
      }
      // A failable part with no zero of its own, so that the zeros are the substituted ones.
      val failing = Divide(Literal(10.0), y4, EvalMode.ANSI) > 1.0
      val constraint = (failing && zeros.map(_ > 5.0).reduce(_ || _)) || id4 >= 3L
      constraint.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, (1L to n.toLong).toSet)
      constraint
    }
    assert(ConstraintHelper.zeroSignVariants(withZeros(1)).map(_.length) === Some(2))
    assert(ConstraintHelper.zeroSignVariants(withZeros(2)).isEmpty)
    // A FLOAT too.
    val floats = LocalRelation($"f".float, $"y".double, $"id".long)
    val Seq(f, yf, idf) = floats.output
    val agreeF = floats.where(((failable(yf) && f > 5.0f) || idf >= 3L) &&
      f === Literal(-0.0f)).analyze
    assert(isRescued(agreeF, idf >= 3L))
    val differF = floats.where(((failable(yf) && Cast(f, StringType) === "0.0") || idf >= 3L) &&
      f === Literal(-0.0f)).analyze
    assert(!isRescued(differF, idf >= 3L))
    // A non-zero value is the same for equal values.
    val exact = where(((failable(y) && d > 5.0) || id >= 3L) && d === 1.0)
    assert(isRescued(exact, id >= 3L))
    // A value of a type that holds a DOUBLE is not looked into.
    val arr = LocalRelation($"a".array(DoubleType), $"y".double, $"id".long)
    val Seq(ar, y2, id2) = arr.output
    val onArray = arr.where(((failable(y2) && Cast(ar, StringType) === "[0.0]") || id2 >= 3L) &&
      ar === Literal.create(Seq(-0.0), ArrayType(DoubleType))).analyze
    assert(!isRescued(onArray, id2 >= 3L))
    // ... also where a Project drops the array: the constraint is one of the Filter below,
    // which only a rule that builds constraints from others brings up.
    val arr3 = LocalRelation($"a".array(DoubleType), $"y".double, $"id".long, $"z".double)
    val Seq(ar3, y3, id3, z3) = arr3.output
    val droppedArray = arr3.where(ar3 === Literal.create(Seq(-0.0), ArrayType(DoubleType)))
      .where((failable(y3) && Cast(ar3, StringType) === "[0.0]" && z3 > 0.5) || id3 >= 3L)
      .select(y3, id3, z3)
      .where(z3 === 1.0).analyze
    assert(!isRescued(droppedArray, id3 >= 3L))
  }

  test("SPARK-62902: the signs of the zeros of a constraint are tried only if its marks agree") {
    val d = $"d".double
    def zero(id: Long): Literal = {
      val l = Literal(-0.0)
      l.setTagValue(ConstraintHelper.SIGNED_ZERO_LITERAL, id)
      l
    }
    def marked(e: Expression, ids: Set[Long]): Expression = {
      e.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, ids)
      e
    }
    def variants(e: Expression): Option[Seq[Expression]] = ConstraintHelper.zeroSignVariants(e)
    // The marks on the root agree with the zeros in it: both signs.
    val ok = marked(Cast(zero(1), StringType) === "0.0" && d > 1.0, Set(1L))
    val signs = variants(ok).get
    assert(signs.length == 2)
    assert(signs.map(_.collect { case l: Literal if l.dataType == DoubleType => l.value }.head)
      .map(v => java.lang.Double.doubleToRawLongBits(v.asInstanceOf[Double])).toSet.size == 2)
    // No zero.
    assert(variants(d > 1.0).get == Seq(d > 1.0))
    // A mark of a zero that is not there, or a zero without a mark, or another one.
    assert(variants(marked(Cast(zero(1), StringType) === "0.0", Set(1L, 2L))).isEmpty)
    assert(variants(marked(Cast(zero(2), StringType) === "0.0", Set(1L))).isEmpty)
    assert(variants(Cast(zero(1), StringType) === "0.0").isEmpty)
    // A mark on a part below the root, as a rule that combines constraints leaves it.
    val inner = marked(d > 1.0, Set(1L))
    assert(variants(inner && d < 5.0).isEmpty)
    // The zeros of more than one binding.
    val two = (1L to 2L).map(id => zero(id) > 1.0).reduce(_ && _)
    assert(variants(marked(two, Set(1L, 2L))).isEmpty)
    // The first is the constraint itself.
    assert(signs.head eq ok)
  }

  test("SPARK-62902: a constraint that keeps a zero of the substitution is not inferred") {
    // With d = -0.0, `(failable(y) AND d > 5.0) OR isnan(coalesce(e, d))` simplifies to
    // `isnan(coalesce(e, -0.0))`, and with the other sign to `isnan(coalesce(e, 0.0))`. They hold
    // the substituted zero, so neither is inferred (their zeros also differ in their bits).
    // `d * d` folds to 0.0 for either sign, so the two results are the same, but that zero comes
    // from the substitution, so it is not inferred either. Both filters would be correct: the
    // check is a second barrier behind `canAdd`, which accepts only operators that give equal
    // results for -0.0 and 0.0. The same with no zero left is inferred. A zero that a rule folds
    // out of the substituted one is told from those the condition has by its bits, so the
    // condition here has none: `failable` holds a 0.0.
    val relation = LocalRelation($"d".double, $"e".double, $"y".double)
    val Seq(d, e, y) = relation.output
    def failable(e: Expression): Expression = Divide(Literal(10.0), e, EvalMode.ANSI) > 1.0
    def zeros(plan: LogicalPlan): Seq[Expression] = addedConjuncts(plan, InferOnce.execute(plan))
      .flatMap(_.collect { case l: Literal if ExprUtils.isFloatingZero(l) => l })
    for (binding <- Seq(d === -0.0, d === 0.0)) {
      val kept = relation.where(
        ((failable(y) && d > 5.0) || IsNaN(Coalesce(Seq(e, d)))) && binding).analyze
      assert(zeros(kept).isEmpty, binding)
      assert(!isRescued(kept, IsNaN(Coalesce(Seq(e, Literal(0.0))))), binding)
      val folded = relation.where(
        ((failable(y) && d > 5.0) || IsNaN(Coalesce(Seq(e, d * d)))) && binding).analyze
      assert(zeros(folded).isEmpty, binding)
      assert(!isRescued(folded, IsNaN(Coalesce(Seq(e, Literal(0.0))))), binding)
      val dropped = relation.where(((failable(y) && d > 5.0) || IsNaN(e)) && binding).analyze
      assert(isRescued(dropped, IsNaN(e)), binding)
    }
    // A zero that a rule folds out of the substituted one, e.g. `CAST(-0.0f AS DOUBLE)`, has no
    // tag. Where the constraint has zeros of both signs written, it is not told from them, and
    // only the comparison of the two results by the bits of their zeros keeps it out.
    val floats = LocalRelation($"f".float, $"e".double, $"y".double)
    val Seq(f, ef, yf) = floats.output
    val fromCast = floats.where(((failable(yf) && f > 5.0f && ef > 0.0 && ef > -0.0) ||
      IsNaN(Coalesce(Seq(ef, Cast(f, DoubleType))))) && f === Literal(-0.0f)).analyze
    assert(zeros(fromCast).isEmpty)
    // The checks that it is made of.
    def tagged(l: Literal, id: Long): Literal = {
      l.setTagValue(ConstraintHelper.SIGNED_ZERO_LITERAL, id)
      l
    }
    val constraint = (e + tagged(Literal(-0.0), 1L) > 5.0) && d > Literal(0.0)
    constraint.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, Set(1L))
    // A tagged zero, or one that the constraint did not have written (it has 0.0 but not -0.0).
    assert(ConstraintHelper.holdsSubstitutedZero(constraint)(e + tagged(Literal(0.0), 1L) > 5.0))
    assert(ConstraintHelper.holdsSubstitutedZero(constraint)(e + Literal(-0.0) > 5.0))
    assert(ConstraintHelper.holdsSubstitutedZero(constraint)(e + Literal(0.0f) > 5.0f))
    // The written zero, and no zero.
    assert(!ConstraintHelper.holdsSubstitutedZero(constraint)(d > Literal(0.0)))
    assert(!ConstraintHelper.holdsSubstitutedZero(constraint)(e > 5.0))
    // Without a binding, the zeros are the plan's.
    val written = e + Literal(-0.0) > 5.0
    assert(!ConstraintHelper.holdsSubstitutedZero(written)(written))
    // Zeros of the two signs are equal as literals, so `semanticEquals` takes expressions that
    // differ in them as equal, unless it orders their operands by their hash, which differs.
    def orZero(z: Double): Expression = Coalesce(Seq(e, Literal(z)))
    assert(orZero(-0.0).semanticEquals(orZero(0.0)))
    assert(!ConstraintHelper.sameWithSigns(orZero(-0.0), orZero(0.0)))
    assert(ConstraintHelper.sameWithSigns(orZero(0.0), orZero(0.0)))
    assert(!ConstraintHelper.sameWithSigns(orZero(0.0), orZero(1.0)))
  }

  test("SPARK-62902: the signs of a zero are compared by rewrites that a literal decides") {
    // With d = 0.0 (or -0.0), `startswith(CAST(coalesce(y, 1.0) - d AS STRING), '0') AND NOT
    // startswith(CAST(coalesce(y, 1.0) - (-d) AS STRING), '0')` is true on a row with y = -0.0
    // and d = -0.0, which the binding keeps. Its two sides differ only in the sign of the zero
    // that replaced `d`, and a Literal takes -0.0 and 0.0 as equal, so BooleanSimplification
    // takes `a AND NOT a` for both variants, which would leave `x > 5` and drop that row.
    val relation = LocalRelation($"d".double, $"x".int, $"y".double)
    val Seq(d, x, y) = relation.output
    def startsWithZero(e: Expression): Expression =
      StartsWith(Cast(e, StringType), Literal("0"))
    val signTelling = startsWithZero(Coalesce(Seq(y, Literal(1.0))) - d) &&
      !startsWithZero(Coalesce(Seq(y, Literal(1.0))) - UnaryMinus(d))
    for (binding <- Seq(d === 0.0, d === -0.0)) {
      val query = relation.where(
        (signTelling || x > 5 || (d > 1.0 && failable(y))) && binding).analyze
      assert(!isRescued(query, x > 5), binding)
      // The same with a part that both signs fold to the same is rescued.
      val agree = relation.where(
        ((d > 5.0 && x > 100) || x > 5 || (d > 1.0 && failable(y))) && binding).analyze
      assert(isRescued(agree, x > 5), binding)
    }
    // Also without a zero binding: with `i = 7`, the two sides below differ only in the sign of
    // a zero once folded, while the condition keeps them apart. The row with y = -0.0 passes.
    val ints = LocalRelation($"i".int, $"x".int, $"y".double)
    val Seq(i, ix, iy) = ints.output
    def minus(z: Double, other: Double): Expression =
      startsWithZero(Coalesce(Seq(iy, Literal(1.0))) - If(i === 7, Literal(z), Literal(other)))
    val folded = ints.where(((minus(-0.0, 1.0) && !minus(0.0, 2.0)) || ix > 5 ||
      (i < 0 && failable(iy))) && i === 7).analyze
    assert(!isRescued(folded, ix > 5))
    val notFolded = ints.where(((minus(-0.0, 1.0) && i > 100) || ix > 5 ||
      (i < 0 && failable(iy))) && i === 7).analyze
    assert(isRescued(notFolded, ix > 5))
    // The zeros are compared by their positions too: these two have the same zeros, but in other
    // places. `semanticEquals` takes them as equal.
    val one = Coalesce(Seq(y, Literal(-0.0))) === Coalesce(Seq(y, Literal(0.0)))
    val other = Coalesce(Seq(y, Literal(0.0))) === Coalesce(Seq(y, Literal(-0.0)))
    assert(one.semanticEquals(other))
    assert(!ConstraintHelper.sameWithSigns(one, other))
    assert(ConstraintHelper.sameWithSigns(one, one.clone()))
    // Nor after reordering the operands of a commutative operator by their hash, as
    // `semanticEquals` does: then `a(-0.0) + b(0.0)` and `b(-0.0) + a(0.0)` can be equal and have
    // their zeros in the same order. The hash depends on the ids of the attributes.
    def orZero(a: Attribute, z: Double): Expression = Coalesce(Seq(a, Literal(z)))
    val reordered = Iterator.continually {
      val p = AttributeReference("p", DoubleType)()
      val q = AttributeReference("q", DoubleType)()
      (orZero(p, -0.0) + orZero(q, 0.0), orZero(q, -0.0) + orZero(p, 0.0))
    }.take(100).find { case (l, r) => l.semanticEquals(r) }
    assert(reordered.isDefined)
    reordered.foreach { case (l, r) => assert(!ConstraintHelper.sameWithSigns(l, r)) }
    // A literal that is not a scalar can hold a zero that the substitution left in it, e.g.
    // `array(-0.0)` from `array(d)`, which equals `array(0.0)`.
    val arrays = LocalRelation($"d".double, $"a".array(DoubleType), $"y".double, $"x".int)
    val Seq(ad, aa, ay, ax) = arrays.output
    val inArray = arrays.where(((failable(ay) && ad > 5.0) || CreateArray(Seq(ad)) === aa) &&
      ad === -0.0).analyze
    assert(!addedConjuncts(inArray, InferOnce.execute(inArray)).exists(_.references.contains(aa)))
    val withoutArray = arrays.where(((failable(ay) && ad > 5.0) || ax > 1) && ad === -0.0).analyze
    assert(isRescued(withoutArray, ax > 1))
    val zeroBound = (aa === Literal.create(Seq(-0.0), ArrayType(DoubleType))) && ax > 1
    zeroBound.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, Set(1L))
    assert(ConstraintHelper.holdsSubstitutedZero(zeroBound)(
      aa === Literal.create(Seq(1.0), ArrayType(DoubleType))))
    assert(!ConstraintHelper.holdsSubstitutedZero(zeroBound)(
      aa === Literal.create(null, ArrayType(DoubleType))))
    // A user-defined type stored as an array of DOUBLE holds a DOUBLE, so with an equality of two
    // such values nothing is rescued.
    val udt = new TestUDT.MyDenseVectorUDT()
    assert(ExprUtils.holdsFloating(udt))
    val u = AttributeReference("u", udt)()
    val v = AttributeReference("v", udt)()
    assert(!InferFiltersFromConstraints.rescuable(ExpressionSet(Seq(u === v)))(x > 5))
  }

  test("SPARK-62902: a mark on a shared literal is ignored, and none is put there") {
    val shared = Seq(Literal.TrueLiteral, Literal.FalseLiteral)
    val tags = Seq(ConstraintHelper.SIGNED_ZERO_BINDINGS, ConstraintHelper.SIGNED_ZERO_LITERAL)
    def clear(): Unit = shared.foreach(l => tags.foreach(l.unsetTagValue(_)))
    clear()
    val relation = LocalRelation($"d".double, $"y".double, $"j".int, $"x".int)
    val Seq(d, y, j, x) = relation.output
    def toStr(e: Expression): Expression = Cast(e, StringType)
    // `transformUp` copies the tags of the node it replaces onto a result that has none. The
    // variants of these simplify to TRUE and to FALSE, which the rescue does not take from the
    // shared literals, as it would copy the marks of the constraint onto them.
    Seq(
      (toStr(d) === "0.0" || toStr(d) === "-0.0") || failable(y),
      (toStr(d) === "0.0" && toStr(d) === "-0.0") || (toStr(d) === "7" && failable(y))
    ).foreach { condition =>
      InferOnce.execute(relation.where(condition && d === -0.0).analyze)
      assert(shared.forall(_.isTagsEmpty), condition)
    }
    // A constraint that holds a shared literal is rescued as if the literal had no mark, which
    // a rule other than this one can put there, e.g. BooleanSimplification over a marked filter.
    val holdsTrue = EqualTo(j > 1, Literal.TrueLiteral)
    try {
      Literal.TrueLiteral.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, Set(1L))
      Literal.TrueLiteral.setTagValue(ConstraintHelper.SIGNED_ZERO_LITERAL, 1L)
      val unmarked = relation.where(((failable(y) && x > 5) || holdsTrue) && x === 0).analyze
      assert(isRescued(unmarked, holdsTrue))
      val zeroBinding = relation.where(((failable(y) && d > 5.0) || holdsTrue) &&
        d === -0.0).analyze
      assert(isRescued(zeroBinding, holdsTrue))
    } finally {
      clear()
    }
  }

  test("SPARK-62902: an error in the rescue only stops it") {
    // As `cannotFail`, which folds every part as one in a conditional branch, does not fail the
    // query, neither does the rescue, also for an internal error: the pre-check, which goes on
    // past an operand that fails, the simplification, the rescue through the simplification, with
    // a constraint whose pre-check finds `FALSE AND x > 7` before it gets to the error, and the
    // rescue's own handling, with an error from `canAdd`.
    val x = $"x".int
    val errors: Seq[() => Throwable] = Seq(
      () => SparkException.internalError("evaluated"),
      () => new SparkException("legacy"),
      () => QueryExecutionErrors.divideByZeroError(null),
      () => new IllegalStateException("plain"))
    errors.foreach { error =>
      def throwing(): Expression = ThrowsOnEval(error)
      withClue(error().getClass.getName) {
        assert(!InferFiltersFromConstraints.hasFoldableBranchPart(Or(throwing(), x > 5)))
        assert(InferFiltersFromConstraints.hasFoldableBranchPart(
          Or(And(x > 5, throwing()), And(Literal(false), x > 7))))
        assert(InferFiltersFromConstraints.simplifyConstraint(Or(throwing(), x > 5)).isEmpty)
        assert(InferFiltersFromConstraints.simplifiedForBothSigns(
          Or(And(Literal(false), x > 7), And(throwing(), x > 5)), _ => true).isEmpty)
        assert(InferFiltersFromConstraints.simplifiedForBothSigns(
          Or(And(Literal(false), x > 7), x > 5), _ => throw error()).isEmpty)
      }
    }
    // In a plan, with an internal error in a branch, which `canAdd` evaluates and constant
    // folding defers: nothing fails, and only IS NOT NULL is added.
    val relation = LocalRelation($"x".int, $"y".double, $"id".long, $"w".int)
    val Seq(rx, ry, _, rw) = relation.output
    def internal(): Expression = ThrowsOnEval(() => SparkException.internalError("evaluated"))
    val inBranch = relation.where((If(rw > 0, internal() || rx > 5, Literal(false)) ||
      (failable(ry) && rx > 5)) && rx === 0).analyze
    val added = addedConjuncts(inBranch, InferOnce.execute(inBranch))
    assert(added.nonEmpty && added.forall(_.isInstanceOf[IsNotNull]), added)
  }

  test("SPARK-62902: the pre-check does not evaluate what constant folding does not") {
    // `1 IN (1, IF(counted, 1, 2))` folds to TRUE without evaluating `counted`, so the pre-check
    // does not evaluate it either, as the condition of the IF. A foldable part is evaluated once.
    val x = $"x".int
    val count = new java.util.concurrent.atomic.AtomicInteger()
    def counted(result: Boolean): Expression = CountsEval(count, result)
    def in(c: Expression): Expression =
      In(Literal(1), Seq(Literal(1), If(c, Literal(1), Literal(2))))
    assert(!InferFiltersFromConstraints.hasFoldableBranchPart(Or(x > 5, And(x > 3, in(
      counted(true))))))
    assert(count.get == 0)
    assert(!InferFiltersFromConstraints.hasFoldableBranchPart(Or(x > 5, And(x > 3, counted(true)))))
    assert(count.get == 1)
    // In a part that fails to fold, which constant folding keeps as it is in a conditional branch,
    // only a literal operand counts, e.g. FALSE in `failing AND FALSE`, which the simplification
    // drops the other operand for; the others are not evaluated, e.g. `counted` in
    // `failing AND counted`, which the AND does not evaluate once `failing` throws.
    count.set(0)
    def failing(): Expression = ThrowsOnEval(() => new IllegalStateException("plain"))
    assert(!InferFiltersFromConstraints.hasFoldableBranchPart(Or(x > 5, And(x > 3,
      And(failing(), counted(false))))))
    assert(!InferFiltersFromConstraints.hasFoldableBranchPart(Or(x > 5, And(x > 3, And(failing(),
      If(counted(true), Coalesce(Seq(counted(true), Literal(true))), Literal(false)))))))
    assert(count.get == 0)
    // Nor is a part that `canAdd` has tagged as failing to evaluate, which constant folding keeps.
    val tagged = counted(false)
    tagged.setTagValue(ConstantFolding.FAILED_TO_EVALUATE, ())
    assert(!InferFiltersFromConstraints.hasFoldableBranchPart(Or(x > 5, And(x > 3, tagged))))
    assert(count.get == 0)
    val id = $"id".long
    val inBranch = Or(id >= 3L, If(x > 0, And(failing(), Literal(false)), Literal(false)))
    assert(InferFiltersFromConstraints.hasFoldableBranchPart(inBranch))
    val rescued = InferFiltersFromConstraints.simplifiedForBothSigns(
      inBranch, s => !s.exists(_.isInstanceOf[ThrowsOnEval]))
    assert(rescued.exists(_.semanticEquals(Or(id >= 3L, If(x > 0, Literal(false),
      Literal(false))))), rescued)
    // ... also below the root of the part that fails.
    val nested = Or(id >= 3L, If(x > 0, Or(And(failing(), Literal(false)), Literal(false)),
      Literal(false)))
    assert(InferFiltersFromConstraints.hasFoldableBranchPart(nested))
  }

  test("SPARK-62902: the rescue simplifies a copy until it no longer changes, with the rules " +
    "that it stands for") {
    val relation = LocalRelation($"x".int, $"y".double, $"id".long, $"w".int)
    val Seq(x, y, id, w) = relation.output
    // Three rounds of folding and of the rewrites that a literal decides: `failable AND 0 > 5`
    // becomes FALSE, then `NOT FALSE OR w > 0` TRUE, and `NOT TRUE OR id >= 3` `id >= 3`.
    val deep = relation.where(
      (!(!(failable(y) && x > 5) || w > 0) || id >= 3L) && x === 0).analyze
    assert(isRescued(deep, id >= 3L))
    // Nothing is rescued while a rule that the simplification stands for is excluded.
    val plain = relation.where(((failable(y) && x > 5) || id >= 3L) && x === 0).analyze
    assert(isRescued(plain, id >= 3L))
    Seq(ConstantFolding, BooleanSimplification, SimplifyConditionals, NullPropagation).foreach {
      rule =>
        withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> rule.ruleName) {
          assert(!isRescued(plain, id >= 3L), rule.ruleName)
        }
    }
    // A copy that shares a node with the constraint is not simplified, as the folding can tag
    // the nodes it works on, which would then be the plan's.
    assert(InferFiltersFromConstraints.simplifyConstraint(SelfClone(x > 5) || false).isEmpty)
    assert(InferFiltersFromConstraints.simplifyConstraint((x > 5) || false)
      .exists(_.semanticEquals(x > 5)))
  }

  test("SPARK-62902: no rescued filter, nor the IS NOT NULL of one, is over a column that can " +
    "fail") {
    // `i` can fail as the cast does, so `i > 3`, which `x = 0` rescues, is not inferred, nor is
    // `i IS NOT NULL`, while `id >= 3` and its IS NOT NULL are.
    val projected = LocalRelation($"s".string, $"x".int, $"y".double, $"id".long)
      .select($"x", $"y", $"id", Cast($"s", IntegerType, evalMode = EvalMode.ANSI).as("i"))
      .analyze
    val Seq(x, y, id, i) = projected.output
    val overI = projected.where(((failable(y) && x > 5) || i > 3) && x === 0).analyze
    val added = addedConjuncts(overI, InferOnce.execute(overI))
    assert(!added.exists(_.references.contains(i)), added)
    val overId = projected.where(((failable(y) && x > 5) || id >= 3L) && x === 0).analyze
    assert(isRescued(overId, id >= 3L))
    assert(isRescued(overId, IsNotNull(id)))
  }

  test("SPARK-62902: a constraint is rescued only where no equality can change a value") {
    val relation = LocalRelation($"d".double, $"e".double, $"i".int, $"j".int,
      $"a".array(DoubleType))
    val Seq(d, e, i, j, a) = relation.output
    val unmarked = i > 5
    val marked = i > 6
    marked.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, Set(1L))
    def rescuable(sources: Expression*): (Boolean, Boolean) = {
      val f = InferFiltersFromConstraints.rescuable(ExpressionSet(sources))
      (f(unmarked), f(marked))
    }
    // Exact equalities.
    assert(rescuable(i === 0) == ((true, true)))
    assert(rescuable(i === j, d === 1.0, i === Cast(d, IntegerType)) == ((true, true)))
    // Equalities that can carry a value into a column that is only equal to it: nothing is
    // rescued.
    assert(rescuable(d === e) == ((false, false)))
    assert(rescuable(Cast(i, DoubleType) === d) == ((false, false)))
    assert(rescuable(d === Cast(i, DoubleType)) == ((false, false)))
    assert(rescuable(a === Literal.create(Seq(1.0), ArrayType(DoubleType))) == ((false, false)))
    // A binding of a zero: only constraints marked with zero bindings.
    assert(rescuable(d === 0.0) == ((false, true)))
    assert(rescuable(Literal(-0.0) === d, i === 0) == ((false, true)))
    // In a plan: `id >= 3` from `x = 0` is not rescued next to `d = 0.0`, as the gate
    // conservatively leaves out the constraints that are not inferred through a zero binding.
    val plan = LocalRelation($"d".double, $"x".int, $"y".double, $"id".long)
    val Seq(pd, px, py, pid) = plan.output
    val alone = plan.where(((failable(py) && px > 5) || pid >= 3L) && px === 0).analyze
    assert(isRescued(alone, pid >= 3L))
    val withZero = plan.where(((failable(py) && px > 5) || pid >= 3L) && px === 0 &&
      pd === 0.0).analyze
    assert(!isRescued(withZero, pid >= 3L))
  }

  test("SPARK-62902: a constraint with no part that folds into a branch is not simplified") {
    // `10 / y + NULL > 1.0 OR id >= x` with x = 0 has no operand that folds to a constant that
    // decides a branch. Its NULL would make `10 / y + NULL > 1.0` NULL and leave
    // `NULL OR id >= 0`, which cannot fail, but the simplification is not run, as it costs a
    // clone and a few rewrites for each constraint that `canAdd` rejects.
    val relation = LocalRelation($"x".int, $"y".double, $"id".long)
    val Seq(x, y, id) = relation.output
    val atX = id >= Cast(x, LongType)
    val withNull = relation.where(
      ((Divide(Literal(10.0), y, EvalMode.ANSI) + Literal(null, DoubleType) > 1.0) || atX) &&
        x === 0).analyze
    assert(!addedConjuncts(withNull, InferOnce.execute(withNull)).exists(_.references.contains(id)))
    // Nor would it drop the part that can fail of `id >= x OR (id >= x AND failable(y))`, which
    // only absorption removes, a rule that compares parts.
    val query = relation.where((atX || (atX && failable(y))) && x === 0).analyze
    assert(!isRescued(query, id >= 0L))
  }

  test("SPARK-62902: a constraint inferred through an equality that can change the sign of a " +
    "zero drops no row") {
    // The constraint inferred through `CAST(i AS DOUBLE) = y` is a constraint of the filter
    // below the one with the binding `i = 0`, which would fold it to FALSE. `y = -0.0` equals
    // `CAST(0 AS DOUBLE)`, but `CAST(-0.0 AS STRING) = '-0.0'` does not hold for the folded
    // 0.0. Such a constraint is not one that the condition gives as written, so it is not
    // simplified, and no added filter drops the row that the written conditions keep.
    val rel2 = LocalRelation($"i".int, $"y".double, $"z".double, $"w".int)
    val Seq(i, y, z2, w2) = rel2.output
    val stacked = rel2
      .where(Cast(i, DoubleType) === y && i === 0)
      .where((failable(z2) && Cast(y, StringType) === "-0.0") || w2 > 0)
      .where(z2 > 0.0).analyze
    assertAddedKeepRow(stacked, Seq[Any](0, -0.0, 1.0, 0))
    assert(!isRescued(stacked, w2 > 0))
    // ... and with the attribute on the left of the cast.
    val reversed = rel2
      .where(y === Cast(i, DoubleType) && i === 0)
      .where((failable(z2) && Cast(y, StringType) === "-0.0") || w2 > 0)
      .where(z2 > 0.0).analyze
    assertAddedKeepRow(reversed, Seq[Any](0, -0.0, 1.0, 0))
    // ... through Projects that rename the columns.
    val renamed = rel2
      .where(Cast(i, DoubleType) === y && i === 0)
      .select(i.as("i1"), y.as("y1"), z2.as("z1"), w2.as("w1")).analyze
    val Seq(i1, y1, z1, w1) = renamed.output
    val stackedRenamed = renamed
      .where((failable(z1) && Cast(y1, StringType) === "-0.0") || w1 > 0)
      .select(i1, y1.as("y3"), z1, w1)
      .where($"z1" > 0.0).analyze
    assertAddedKeepRow(stackedRenamed, Seq[Any](0, -0.0, 1.0, 0))
    // ... where a Project drops `y`, so that the equality is gone from the constraints of the
    // Filter that binds `i`.
    Seq(Cast(i, DoubleType) === y, y === Cast(i, DoubleType)).foreach { eq =>
      val dropped = rel2
        .where(eq)
        .where((failable(z2) && Cast(y, StringType) === "-0.0") || w2 > 0)
        .select(i, z2, w2)
        .where(i === 0 && z2 > 0.0).analyze
      assertAddedKeepRow(dropped, Seq[Any](0, -0.0, 1.0, 0))
    }
    // ... and through an equality of two DOUBLE columns, which a Project drops too. `d = e`
    // holds for d = 0.0 and e = -0.0, and with `d = 0.0` either sign would simplify the
    // constraint with `e` replaced by `d` to `w > 0`, which drops that row.
    val rel3 = LocalRelation($"d".double, $"e".double, $"z".double, $"w".int)
    val Seq(d, e, z3, w3) = rel3.output
    val floatEq = rel3
      .where(d === e)
      .where((failable(z3) && Cast(e, StringType) === "-0.0" && Cast(d, StringType) === "0.0") ||
        w3 > 0)
      .select(d, z3, w3)
      .where(d === 0.0 && z3 > 0.0).analyze
    assertAddedKeepRow(floatEq, Seq[Any](0.0, -0.0, 1.0, 0))
  }

  test("SPARK-62902: only a constraint that a condition gives as written is simplified") {
    // A constraint that a union keeps from its first child, which the second child infers
    // through `d = e`, holds for the rows of the second child only up to the sign of a zero.
    // With `d = 0.0` above the union, both signs would simplify it to `w > 0`, which drops the
    // row (0.0, -0.0, 1.0, 0) of the second child.
    val rel = LocalRelation($"d".double, $"e".double, $"y".double, $"w".int)
    val Seq(d, e, y, w) = rel.output
    def signs(a: Expression, b: Expression): Expression =
      (failable(y) && Cast(a, StringType) === "-0.0" && Cast(b, StringType) === "0.0") || w > 0
    val first = rel.where(signs(d, d)).select(d, y, w)
    val second = rel.where(d === e && signs(e, d)).select(d, y, w)
    val union = Union(first, second).analyze
    val Seq(ud, _, uw) = union.output
    val aboveUnion = union.where(ud === 0.0).analyze
    assert(!isRescued(aboveUnion, uw > 0))
    // Bindings that rules build from other constraints are not used, as they may not hold
    // exactly for the rows. A projection rewrites `CAST(d - -0.0 AS STRING) = '0.0'` through the
    // alias `CAST(d - 0.0 AS STRING) AS s` into `s = '0.0'`, which does not hold for a row with
    // d = -0.0, where `s` is '-0.0', so `(failable AND s = '-0.0') OR w > 0` is not simplified
    // to `w > 0`, which drops that row.
    val aliased = rel.where(Cast(Subtract(d, Literal(-0.0)), StringType) === "0.0")
      .select(Cast(Subtract(d, Literal(0.0)), StringType).as("s"), y, w).analyze
    val Seq(s1, y1, w1) = aliased.output
    val aboveAlias = aliased.where((failable(y1) && s1 === "-0.0") || w1 > 0).analyze
    assert(!isRescued(aboveAlias, w1 > 0))
    // ... also where a union keeps the binding from a child that writes it.
    val written = rel.select(Cast(d, StringType).as("s"), y, w).where($"s" === "0.0")
    val unionOfBindings = Union(written, aliased).analyze
    val Seq(s2, y2, w2) = unionOfBindings.output
    val aboveBindings = unionOfBindings.where((failable(y2) && s2 === "-0.0") || w2 > 0).analyze
    assert(!isRescued(aboveBindings, w2 > 0))
    // ... an alias `x + y + z` that a part only `semanticEquals` to: DOUBLE addition is not
    // associative, so `s` is 0.6000000000000001 where `x + (y + z) = 0.6` holds for
    // (0.1, 0.2, 0.3), and `s > 0.6` holds.
    val sums = LocalRelation($"x".double, $"y".double, $"z".double, $"w".double, $"id".long)
    val Seq(sx, sy, sz, sw, sid) = sums.output
    val summed = sums.where(sx + (sy + sz) === 0.6)
      .select((sx + sy + sz).as("s"), sw, sid, Rand(1).as("r")).analyze
    val Seq(s3, w3, id3, _) = summed.output
    val aboveSum = summed.where((failable(w3) && s3 > 0.6) || id3 >= 3L).analyze
    assert(!isRescued(aboveSum, id3 >= 3L))
    // ... and an alias over a grouping key, which the aggregate gives as 0.0 for a group of
    // -0.0: `CAST(d AS STRING) = '-0.0'` holds below it, but `s` is '0.0' above it.
    val keys = LocalRelation($"d".double, $"y".double, $"id".long)
    val Seq(kd, ky, kid) = keys.output
    val grouped = keys.where(Cast(kd, StringType) === "-0.0")
      .groupBy(kd)(Cast(kd, StringType).as("s"), max(ky).as("y"), max(kid).as("id")).analyze
    val Seq(s4, y4, id4) = grouped.output
    val aboveKey = grouped.where((failable(y4) && s4 === "0.0") || id4 >= 3L).analyze
    assert(!isRescued(aboveKey, id4 >= 3L))
    // A binding written below is used, also through a projection and an aggregate that keep
    // its column.
    val bound = rel.where(d === 1.0).select(d, y, w, Rand(1).as("r")).analyze
    val Seq(d5, y5, w5, _) = bound.output
    assert(isRescued(bound.where((failable(y5) && d5 > 5.0) || w5 > 0).analyze, w5 > 0))
    val boundKey = rel.where(d === 1.0).groupBy(d)(d, max(y).as("y"), max(w).as("w")).analyze
    val Seq(d6, y6, w6) = boundKey.output
    assert(isRescued(boundKey.where((failable(y6) && d6 > 5.0) || w6 > 0).analyze, w6 > 0))
    // ... and through the other operators that pass a column through with its values.
    val passThrough: Seq[LogicalPlan => LogicalPlan] = Seq(
      _.orderBy(d.asc), _.limit(10), _.sample(0.0, 0.5, withReplacement = true, seed = 1),
      _.repartition(2), _.distribute(d)(2), _.as("sub"),
      _.generate(Explode(CreateArray(Seq(Literal(1), Literal(2)))), outputNames = Seq("g")),
      p => Deduplicate(Seq(d), p),
      _.window(Seq(windowExpr(RowNumber(), windowSpec(Nil, Seq(d.asc), UnspecifiedFrame))
        .as("rn")), Nil, Seq(d.asc)))
    passThrough.foreach { wrap =>
      val wrapped = wrap(rel.where(d === 1.0)).analyze
      val Seq(d8, y8, w8) = Seq("d", "y", "w").map(n => wrapped.output.find(_.name == n).get)
      assert(isRescued(wrapped.where((failable(y8) && d8 > 5.0) || w8 > 0).analyze, w8 > 0),
        wrapped)
    }
    // A binding of a column that a projection drops is not used: it cannot be in the condition,
    // and a zero one, `d = 0.0` here, or one of an array of DOUBLE would stop the rescue of the
    // others.
    val pruned = rel.where(d === 0.0 && w === 0).select(y, w).analyze
    val Seq(y9, w9) = pruned.output
    assert(isRescued(pruned.where((failable(y9) && w9 > 5) || y9 > 1.0).analyze, y9 > 1.0))
    val withArray = LocalRelation($"ar".array(DoubleType), $"y".double, $"w".int)
    val Seq(ar10, y10, w10) = withArray.output
    val prunedArray = withArray.where(ar10 === Literal.create(Seq(-0.0), ArrayType(DoubleType)) &&
      w10 === 0).select(y10, w10).analyze
    val Seq(y11, w11) = prunedArray.output
    assert(isRescued(prunedArray.where((failable(y11) && w11 > 5) || y11 > 1.0).analyze,
      y11 > 1.0))
    // A binding of the null-extended side of an outer join does not hold for its rows: with
    // `k = 5` on the right of a left outer join, `(failable AND coalesce(k, 0) < 3) OR id >= 3`
    // holds for a left row without a match and with id < 3 where `failable` does, while `id >= 3`
    // would drop it. The constraints of the join leave that side out already, so the candidate
    // is not there to be simplified. With an inner join, it is used.
    val lj = LocalRelation($"y".double, $"id".long, $"lk".long)
    val rj = LocalRelation($"rk".long, $"k".long)
    val Seq(ly, lid, lk) = lj.output
    val Seq(rk, k) = rj.output
    def overJoin(joinType: JoinType): LogicalPlan = lj.join(rj.where(k === 5L), joinType,
      Some(lk === rk)).where((failable(ly) && Coalesce(Seq(k, Literal(0L))) < 3L) || lid >= 3L)
      .analyze
    assert(!isRescued(overJoin(LeftOuter), lid >= 3L))
    assert(isRescued(overJoin(Inner), lid >= 3L))
    // A constraint of the child that is not a binding is not simplified, while the same one
    // written in the condition is.
    val below = rel.where((failable(y) && d > 5.0) || w > 0).select(d, y, w, Rand(1).as("r"))
      .where($"r" >= 0.0).analyze
    assert(!isRescued(below.where(d === 1.0).analyze, w > 0))
    val Seq(d7, y7, w7, _) = below.output
    assert(isRescued(below.where(((failable(y7) && d7 > 5.0) || w7 > 0) && d7 === 1.0).analyze,
      w7 > 0))
  }

  test("SPARK-62902: a rescued filter is placed where the constraint it comes from is implied") {
    // With `evaluateNotNullChecksInOrder`, an inferred predicate goes just before the first
    // conjunct at which the conjuncts so far imply it. The simplified constraint is implied by
    // no prefix, so it goes where the constraint it comes from is (before `x = 0` here), not at
    // the end, after the conjuncts that can fail.
    val relation = LocalRelation($"x".int, $"y".double, $"id".long)
    val Seq(x, y, id) = relation.output
    val query = relation.where(
      ((failable(y) && x > 5) || id >= 3L) && x === 0 && failable(Cast(id, DoubleType))).analyze
    // The positions of the rescued filter, of the condition that it comes from, and of `x = 0`.
    def positions(conf: Boolean): (Int, Int, Int) = {
      withSQLConf(SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> conf.toString) {
        val conjuncts = conjunctsOfFilters(InferOnce.execute(query))
        (conjuncts.indexWhere(_.semanticEquals(id >= 3L)), conjuncts.indexWhere(_.isInstanceOf[Or]),
          conjuncts.indexWhere(_.semanticEquals(x === 0)))
      }
    }
    val (inOrder, inOrderCondition, inOrderZero) = positions(conf = true)
    assert(inOrderCondition >= 0 && inOrderCondition < inOrder && inOrder == inOrderZero - 1,
      (inOrder, inOrderCondition, inOrderZero))
    // Otherwise, it goes in front, as every inferred predicate does.
    val (front, frontCondition, _) = positions(conf = false)
    assert(front >= 0 && front < frontCondition, (front, frontCondition))
  }

  test("SPARK-62902: a rescued filter is next to the condition, so the part that it implies is " +
    "dropped") {
    // `x = 1` is written below the aggregate, so constant propagation does not put it into the
    // condition above, and the failing part stays there unless the rescued `id <> 1` absorbs it.
    // Both branches of the OR need `id`, so `isnotnull(id)` is inferred without a rescue; it must
    // not come between the rescued filter and the OR.
    val relation = LocalRelation($"x".int, $"y".double, $"id".long)
    val Seq(x, y, id) = relation.output
    val grouped = relation.where(x === 1).groupBy(x)(x, max(y).as("y"), max(id).as("id")).analyze
    val Seq(gx, gy, gid) = grouped.output
    val query = grouped.where((failable(gy) && gid > 0L && gx === 0) || gid =!= 1L).analyze
    Seq(true, false).foreach { inOrder =>
      withSQLConf(SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder.toString) {
        val inferred = InferOnce.execute(query)
        val added = addedConjuncts(query, inferred)
        assert(added.exists(_.semanticEquals(IsNotNull(gid))), (inOrder, added))
        assert(added.exists(_.semanticEquals(gid =!= 1L)), (inOrder, added))
        // The other inferred predicates still go before the rescued one and the condition.
        val conjuncts = conjunctsOfFilters(inferred)
        assert(conjuncts.indexWhere(_.semanticEquals(IsNotNull(gid))) <
          conjuncts.indexWhere(_.semanticEquals(gid =!= 1L)), (inOrder, conjuncts))
        val simplified = BooleanSimplification(inferred)
        assert(!conjunctsOfFilters(simplified).exists(_.exists(_.semanticEquals(failable(gy)))),
          (inOrder, simplified))
      }
    }
    // The predicates that are not rescued are placed as a balanced tree as before: here the
    // eight checks that the one conjunct implies, which a chain would put eight levels deep.
    val wide = LocalRelation((1 to 8).map(i => AttributeReference(s"c$i", IntegerType)()))
    val sum = wide.output.map(c => c: Expression).reduce(Add(_, _))
    withSQLConf(SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> "true") {
      val Filter(condition, _) = InferOnce.execute(wide.where(sum > 0).analyze)
      def depth(e: Expression): Int = e match {
        case And(l, r) => 1 + math.max(depth(l), depth(r))
        case _ => 0
      }
      assert(depth(condition) == 4, condition)
    }
  }

  test("SPARK-62902: a rescued filter of a join condition is inferred across an inner join") {
    val left = LocalRelation($"x".int, $"y".double, $"id".long)
    val Seq(x, y, id) = left.output
    // The join condition is a constraint of the join: the right side gets the simplified one,
    // with its IS NOT NULL in the same Filter, as `rid` has no other.
    val right3 = LocalRelation($"rid".long, $"k".long, $"v".int)
    val Seq(rid3, k3, v3) = right3.output
    val inCondition = left.where(x === 0).join(right3, Inner, Some(id === k3 &&
      ((failable(Cast(v3, DoubleType)) && x > 5) || rid3 >= 3L))).analyze
    val fromCondition = InferOnce.execute(inCondition)
    val right2 = fromCondition.collectFirst { case j: Join => j.right }.get
    assert(conjunctsOfFilters(right2).exists(_.semanticEquals(rid3 >= 3L)), fromCondition)
    assert(conjunctsOfFilters(right2).exists(_.semanticEquals(IsNotNull(rid3))), fromCondition)
    assert(!conjunctsOfFilters(right2).exists(_.exists(_.isInstanceOf[Divide])), fromCondition)
    assert(right2.collect { case f: Filter => f }.size == 1, right2)
    // A binding of a side that a projection builds through an alias, `x2 = 0` from `x + 1 = 1`
    // and `x + 1 AS x2`, is not used, as only one written below is.
    val aliasedX = left.where(x + 1 === 1).select((x + 1).as("x2"), y, id).analyze
    val Seq(x2, _, id2) = aliasedX.output
    val viaAlias = aliasedX.join(right3, Inner, Some(id2 === k3 &&
      ((failable(Cast(v3, DoubleType)) && x2 > 5) || rid3 >= 3L))).analyze
    assert(aliasedX.constraints.exists(_.semanticEquals(x2 === 1)), aliasedX.constraints)
    val rightViaAlias = InferOnce.execute(viaAlias).collectFirst { case j: Join => j.right }.get
    assert(!conjunctsOfFilters(rightViaAlias).exists(_.semanticEquals(rid3 >= 3L)), rightViaAlias)
    val writtenX = left.select((x + 1).as("x2"), y, id).where($"x2" === 1).analyze
    val Seq(x3, _, id3) = writtenX.output
    val viaWritten = writtenX.join(right3, Inner, Some(id3 === k3 &&
      ((failable(Cast(v3, DoubleType)) && x3 > 5) || rid3 >= 3L))).analyze
    val rightViaWritten = InferOnce.execute(viaWritten).collectFirst { case j: Join => j.right }.get
    assert(conjunctsOfFilters(rightViaWritten).exists(_.semanticEquals(rid3 >= 3L)),
      rightViaWritten)
    // With the legacy flag, the constraint is inferred as it is, and not simplified.
    withSQLConf(SQLConf.LEGACY_INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      val legacy = InferFiltersFromConstraints(inCondition)
      val legacyRight = legacy.collectFirst { case j: Join => j.right }.get
      assert(!conjunctsOfFilters(legacyRight).exists(_.semanticEquals(rid3 >= 3L)), legacy)
      assert(conjunctsOfFilters(legacyRight).exists(_.exists(_.isInstanceOf[Divide])), legacy)
    }
  }

  test("SPARK-62902: a rescued filter below a join is not inferred on the other side in one run") {
    val left = LocalRelation($"x".int, $"y".double, $"id".long)
    val right = LocalRelation($"rid".long, $"v".int)
    val Seq(x, y, id) = left.output
    val Seq(rid, v) = right.output
    // The Filter below the join gets `id >= 3` in the run, and the Join, which the run visits
    // first, does not see it as a constraint of that Filter yet, so the right side gets only its
    // IS NOT NULL. This is the plan of 4.3.0. The rule is not a fixed point here, see
    // `InferOnceUnchecked`.
    val belowJoin = left.where(((failable(y) && x > 5) || id >= 3L) && x === 0)
      .join(right, Inner, Some(id === rid)).analyze
    // The checking harness rejects this plan, which is why the unchecked one is used.
    val broken = intercept[SparkRuntimeException](InferOnce.execute(belowJoin))
    checkErrorMatchPVals(broken, "_LEGACY_ERROR_TEMP_2172",
      Map("batchName" -> "Infer Filters", "plan" -> "(?s).*"))
    val once = InferOnceUnchecked.execute(belowJoin)
    val leftSide = once.collectFirst { case j: Join => j.left }.get
    val rightSide = once.collectFirst { case j: Join => j.right }.get
    assert(conjunctsOfFilters(leftSide).exists(_.semanticEquals(id >= 3L)), once)
    assert(conjunctsOfFilters(rightSide).exists(_.semanticEquals(IsNotNull(rid))), once)
    assert(!conjunctsOfFilters(rightSide).exists(_.semanticEquals(rid >= 3L)), once)
  }

  test("SPARK-62902: filters inferred for the inputs of an as-of join can not fail") {
    // The right input is filtered by the constraints of the left one on the ON key. Filters
    // inferred for the inputs of an as-of join did not exist before, so they get only what cannot
    // fail, as with the legacy flag. A Filter that the user wrote on an input is rescued as any
    // other.
    val query = asOfJoin(
      asOfLeft.where(((failable(Cast(leftKey, DoubleType)) && leftOther > 5) || leftKey >= 3) &&
        leftOther === 0), asOfRight, Inner).analyze
    val inferred = InferOnceUnchecked.execute(query)
    val rightInput = inferred.collectFirst { case j: AsOfJoin => j.right }.get
    assert(conjunctsOfFilters(rightInput).forall(!_.exists(_.isInstanceOf[Divide])), rightInput)
    // `leftKey >= 3` is a constraint of the left Filter only after this run, which visits the
    // AsOfJoin first, so `rightKey >= 3` could only come from a second run.
    assert(!conjunctsOfFilters(rightInput).exists(_.semanticEquals(rightKey >= 3)), rightInput)
    assert(conjunctsOfFilters(rightInput).forall(_.semanticEquals(IsNotNull(rightKey))), rightInput)
    // The checking harness rejects this plan, which is why the unchecked one is used.
    val broken = intercept[SparkRuntimeException](InferOnce.execute(query))
    checkErrorMatchPVals(broken, "_LEGACY_ERROR_TEMP_2172",
      Map("batchName" -> "Infer Filters", "plan" -> "(?s).*"))
    // The Filter that the user wrote is simplified as any other.
    val leftFilter = inferred.collectFirst { case j: AsOfJoin => j.left }.get
    assert(conjunctsOfFilters(leftFilter).exists(_.semanticEquals(leftKey >= 3)), leftFilter)
  }

  test("SPARK-62902: a Filter inferred for an as-of join input is not rescued") {
    // `rightKey = 5` gives the left input the filter `leftKey = 5`, a constraint of the Filter that
    // holds it, and with it the condition of the user's Filter below, which it makes
    // `(failable AND 5 > 7) OR leftOther >= 3`, so `leftOther >= 3` once it is simplified. A Filter
    // that is inferred for an input does not get that, a Filter that the user wrote does. (The
    // right input is not filtered if an expression in it can fail, so the failable part is on the
    // left.)
    def leftFilter: LogicalPlan = asOfLeft.where(
      (failable(Cast(leftOther, DoubleType)) && leftKey > 7) || leftOther >= 3)
    val query = asOfJoin(leftFilter, asOfRight.where(rightKey === 5), Inner).analyze
    val leftInput = InferOnceUnchecked.execute(query).collectFirst { case j: AsOfJoin => j.left }
      .get
    // The filter for the input is there, and the rescued one is not.
    assert(conjunctsOfFilters(leftInput).exists(_.semanticEquals(leftKey === 5)), leftInput)
    assert(!conjunctsOfFilters(leftInput).exists(_.semanticEquals(leftOther >= 3)), leftInput)
    // The same constraint in a Filter that the user wrote is rescued.
    val written = asOfLeft.where(leftKey === 5).where(
      (failable(Cast(leftOther, DoubleType)) && leftKey > 7) || leftOther >= 3).analyze
    assert(isRescued(written, leftOther >= 3))
  }

  test("SPARK-62902: a constraint under an InferredFilter keeps its marks once unwrapped") {
    val relation = LocalRelation($"d".double, $"k".int, $"y".double, $"a".boolean, $"b".boolean)
    val Seq(d, k, y, a, b) = relation.output
    val bindings = ConstraintHelper.SIGNED_ZERO_BINDINGS
    // A marker at the root with zero bindings, over a child with zero bindings of its own:
    // substituting `k = 5` keeps the marks of both, and substituting `y = 0.0D` adds the binding
    // of `y`.
    def marked(): Expression = {
      val child = Cast(d, StringType) === "-0.0" || k + 1 > 3 || y > 1.0
      child.setTagValue(bindings, Set(99L))
      val marker = InferredFilter(child, Nil)
      marker.setTagValue(bindings, Set(98L))
      marker
    }
    val fromK = InferFiltersFromConstraints.inferConstraintsFromLiteralBindings(
      ExpressionSet(Seq(marked(), k === 5))).toSeq.filter(_.references.nonEmpty)
    assert(fromK.length === 1 && !fromK.head.exists(_.isInstanceOf[InferredFilter]), fromK)
    assert(fromK.head.getTagValue(bindings) === Some(Set(98L, 99L)))
    val fromY = InferFiltersFromConstraints.inferConstraintsFromLiteralBindings(
      ExpressionSet(Seq(marked(), y === 0.0))).toSeq.filter(_.references.nonEmpty)
    assert(fromY.length === 1 &&
      fromY.head.getTagValue(bindings) === Some(Set(98L, 99L, y.exprId.id)), fromY)
    // A marker in another one keeps the inner one, as before this change.
    val nested = InferredFilter(InferredFilter(k + 1 > 3, Nil), Nil)
    val fromNested = InferFiltersFromConstraints.inferConstraintsFromLiteralBindings(
      ExpressionSet(Seq(nested, k === 5))).toSeq.filterNot(_.semanticEquals(Literal(5) === 5))
    assert(fromNested.length === 1 && fromNested.head.isInstanceOf[InferredFilter] &&
      !fromNested.head.children.exists(_.isInstanceOf[InferredFilter]), fromNested)
    // Also a marker below the root, whose marks go to the root.
    Seq[Expression => Expression](e => Or(e, y > 1.0)).foreach { wrap =>
      val inner = InferredFilter(k + 1 > 3, Nil)
      inner.setTagValue(bindings, Set(97L))
      val fromInner = InferFiltersFromConstraints.inferConstraintsFromLiteralBindings(
        ExpressionSet(Seq(wrap(inner), k === 5))).toSeq
        .filterNot(_.semanticEquals(Literal(5) === 5))
      assert(fromInner.length === 1 && !fromInner.head.exists(_.isInstanceOf[InferredFilter]) &&
        fromInner.head.getTagValue(bindings) === Some(Set(97L)), fromInner)
    }
    // A marker over `a` that `a = b` turns into `b`, the attribute of the equality, which other
    // constraints share, puts no mark on it, nor on `a` when the inferred constraints are
    // compared with the unwrapped ones.
    val marker = InferredFilter(a, Nil)
    marker.setTagValue(bindings, Set(96L))
    val inferred = InferFiltersFromConstraints.inferAdditionalConstraints(
      ExpressionSet(Seq(marker, a === b)))
    assert(inferred.exists(_.semanticEquals(b)), inferred)
    assert(a.isTagsEmpty && b.isTagsEmpty)
  }

  test("SPARK-60985: a constraint that can fail is not inferred on the other side of a join") {
    val left = LocalRelation($"x".double)
    val right = LocalRelation($"y".double)
    testConstraintsAfterJoin(
      left.subquery("l"),
      right.where(failable($"y")).subquery("r"),
      left.where(IsNotNull($"x")).subquery("l"),
      right.where(IsNotNull($"y") && failable($"y")).subquery("r"),
      Inner,
      Some("l.x".attr === "r.y".attr))
  }

  test("SPARK-60985: a constraint on an uncorrelated subquery is inferred as a filter") {
    val relation = LocalRelation($"x".int, $"y".int)
    val values = LocalRelation($"a".int).select($"a")
    val scalar = ScalarSubquery(LocalRelation($"a".int).select(max($"a")))
    def in(e: Expression): Expression = InSubquery(Seq(e), ListQuery(values))
    val query = relation.where($"x" === $"y" && in($"y") && $"y" > scalar).analyze
    val inferred = InferFiltersFromConstraints(query).collectFirst {
      case Filter(condition, _) => splitConjunctivePredicates(condition)
    }.get
    assert(inferred.count(_.isInstanceOf[InSubquery]) === 2, inferred)
    assert(inferred.count(_.isInstanceOf[GreaterThan]) === 2, inferred)
  }

  test("SPARK-60985: an integral remainder by a non-zero constant is inferred") {
    val relation = LocalRelation($"x".int, $"y".int)
    def even(e: Expression): Expression = Remainder(e, Literal(2), EvalMode.ANSI) === 0
    val query = relation.where($"x" === $"y" && even($"y")).analyze
    comparePlans(
      InferFiltersFromConstraints(query),
      relation.where(IsNotNull($"x") && IsNotNull($"y") && $"x" === $"y" &&
        even($"y") && even($"x")).analyze)
  }

  test("SPARK-60985: a constraint whose canonical form is MultiCommutativeOp is inferred") {
    val relation = LocalRelation($"x".int, $"y".int)
    def anyOf(e: Expression): Expression = e === 1 || e === 2 || e === 3
    val query = relation.where($"x" === $"y" && anyOf($"y")).analyze
    comparePlans(
      InferFiltersFromConstraints(query),
      relation.where(IsNotNull($"x") && IsNotNull($"y") && $"x" === $"y" &&
        anyOf($"y") && anyOf($"x")).analyze)
  }

  test("SPARK-60882: a constraint that can not fail is inferred as a filter") {
    val legacy = NumericEvalContext(EvalMode.LEGACY)
    val ansi = NumericEvalContext(EvalMode.ANSI)
    val dates = LocalRelation($"x".date, $"y".date)
    val strings = LocalRelation($"x".string, $"y".string)
    val ints = LocalRelation($"x".int, $"y".int)
    val doubles = LocalRelation($"x".double, $"y".double)
    def infer(relation: LocalRelation, condition: Expression => Expression): LogicalPlan =
      InferFiltersFromConstraints(
        LikeSimplification(relation.where($"x" === $"y" && condition($"y")).analyze))
    def notNullAnd(relation: LocalRelation, condition: Expression => Expression): LogicalPlan =
      relation.where(IsNotNull($"x") && IsNotNull($"y") && $"x" === $"y" && condition($"y"))
    // `LIKE 'a%'` is simplified to a `StartsWith` before this rule runs.
    Seq[(LocalRelation, Expression => Expression, Expression => Expression)](
        (dates, Year(_) === 2024, Year(_) === 2024),
        (strings, Like(_, Literal("a%"), '\\'), StartsWith(_, Literal("a"))),
        (ints, Add(_, Literal(1), legacy) > 5, Add(_, Literal(1), legacy) > 5),
        (doubles, Multiply(_, Literal(1.1), ansi) > 100.0, Multiply(_, Literal(1.1), ansi) > 100.0)
    ).foreach { case (relation, condition, simplified) =>
      comparePlans(infer(relation, condition), relation.where(simplified($"x") && IsNotNull($"x") &&
        IsNotNull($"y") && $"x" === $"y" && simplified($"y")).analyze)
    }
    // Not `upper`, which can not fail but is not accepted, nor an addition in ANSI mode, which can.
    // Nor a cast of a DOUBLE to a string: on a row with `x` = 0.0 and `y` = -0.0, `x = y` holds,
    // but `CAST(x AS STRING)` is '0.0'. Nor `length` of a string of a trim collation: on a row
    // with `x` = 'a' and `y` = 'a ', `x = y` holds, but their lengths differ.
    val trimmed = LocalRelation(AttributeReference("x", StringType("UTF8_BINARY_RTRIM"))(),
      AttributeReference("y", StringType("UTF8_BINARY_RTRIM"))())
    // Nor a `try_cast` of a UDT to a string: on a row with vectors (0.0) and (-0.0), `x = y`
    // holds, but their strings differ.
    val udt = new TestUDT.MyDenseVectorUDT()
    val vectors = LocalRelation(AttributeReference("x", udt)(), AttributeReference("y", udt)())
    Seq[(LocalRelation, Expression => Expression)](
        (strings, Upper(_) === "A"), (ints, Add(_, Literal(1), ansi) > 5),
        (doubles, Cast(_, StringType) === "-0.0"), (trimmed, Length(_) === 2),
        (vectors, Cast(_, StringType, evalMode = EvalMode.TRY) === "(-0.0)")).foreach {
      case (relation, condition) =>
        comparePlans(infer(relation, condition), notNullAnd(relation, condition).analyze)
    }
  }

  test("SPARK-60882: a constraint through a widening of a decimal of a negative scale is " +
    "inferred") {
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      val relation = LocalRelation(AttributeReference("x", DecimalType(3, -2))(),
        AttributeReference("y", DecimalType(10, 0))())
      val query = relation.where($"x" === $"y" && $"y" > 5).analyze
      val Filter(condition, _) = InferFiltersFromConstraints(query)
      // Type coercion widens `x` to DECIMAL(10, 0), and `CAST(x AS DECIMAL(10, 0)) > 5` follows.
      assert(splitConjunctivePredicates(condition).exists {
        case GreaterThan(Cast(a: AttributeReference, _: DecimalType, _, _), _) => a.name == "x"
        case _ => false
      }, condition)
    }
  }

  test("SPARK-60882: a constraint that can not fail is inferred on the other side of a join") {
    val left = LocalRelation($"x".date)
    val right = LocalRelation($"y".date)
    testConstraintsAfterJoin(
      left.subquery("l"),
      right.where(Year($"y") === 2024).subquery("r"),
      left.where(IsNotNull($"x") && Year($"x") === 2024).subquery("l"),
      right.where(IsNotNull($"y") && Year($"y") === 2024).subquery("r"),
      Inner,
      Some("l.x".attr === "r.y".attr))
  }

  test("SPARK-61823: a constraint over a column that can fail is not inferred as a filter") {
    // `i` can fail as the cast does, and `j` as it reads `i`, also through the sample, the
    // projection and the filter above them. So no constraint over either, e.g. `i > 0` from
    // `i = k AND k > 0`, goes ahead of the condition, while one over the non-deterministic `r`,
    // which is computed on every row, does.
    val projected = LocalRelation($"s".string, $"k".int)
      .select($"k", Cast($"s", IntegerType, evalMode = EvalMode.ANSI).as("i"),
        (Rand(1) * $"k").as("r"))
      .sample(0.0, 0.5, withReplacement = false, 1L)
      .select($"k", $"i", IsNull($"i").as("j"), $"r")
    val condition = $"i" === $"k" && $"k" > 0 && $"j" && $"r" > 0.5
    comparePlans(
      InferFiltersFromConstraints(projected.where($"k" > 1).where(condition).analyze),
      projected.where(IsNotNull($"k") && $"k" > 1).where(IsNotNull($"r") && condition).analyze)
  }

  test("SPARK-61921: a constraint over a column that can fail through a sort, a limit, an " +
    "offset, a join or an aggregate is not inferred as a filter") {
    // `i` can fail as the cast does, also through the sort, the limits, the offset and the join,
    // and so can the aggregate result `c`. So no constraint over either, e.g. `i > 0` from
    // `i = k AND k > 0`, goes ahead of the condition, while one over `g`, a grouping key, `m`, an
    // aggregate function, or `f`, a non-deterministic result computed for every group, does.
    val left = LocalRelation($"s".string, $"k".int)
      .select($"k", Cast($"s", IntegerType, evalMode = EvalMode.ANSI).as("i"))
      .orderBy($"k".asc)
      .limit(5)
      .offset(1)
    val right = LocalRelation($"g".int, $"t".string)
      .groupBy($"g")($"g", max($"g").as("m"),
        Cast(max($"t"), IntegerType, evalMode = EvalMode.ANSI).as("c"),
        Cast(Rand(1) * max($"g"), IntegerType, evalMode = EvalMode.ANSI).as("f"))
    val joined = left.join(right)
    val condition =
      $"i" === $"k" && $"k" > 0 && $"c" === $"m" && $"m" > 0 && $"f" > 0 && $"g" > 0
    comparePlans(
      InferFiltersFromConstraints(joined.where(condition).analyze),
      joined.where(IsNotNull($"k") && IsNotNull($"m") && IsNotNull($"f") && IsNotNull($"g") &&
        condition).analyze)
  }

  test("SPARK-36978: IsNotNull constraints on structs should apply at the member field " +
    "instead of the root level nested type") {
    val structTestRelation = LocalRelation($"a".struct(StructType(
      StructField("cstruct", StructType(StructField("cstr", StringType) :: Nil))
        :: StructField("cint", IntegerType) :: Nil)))
    val originalQuery = structTestRelation
      .where($"a".getField("cint") === 1 && $"a".getField("cstruct")
        .getField("cstr") === "abc").analyze

    val correctAnswer = structTestRelation
      .where(IsNotNull($"a".getField("cint"))
        && IsNotNull($"a".getField("cstruct").getField("cstr"))
        && $"a".getField("cint") === 1 && $"a".getField("cstruct").getField("cstr") === "abc")
      .analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-36978: IsNotNull constraints on array of structs should apply at the member field " +
    "instead of the root level nested type") {
    val intStructField = StructField("cint", IntegerType)
    val arrayOfStructsTestRelation = LocalRelation($"a".array(StructType(intStructField :: Nil)))
    val getArrayStructField = GetArrayStructFields($"a", intStructField, 0, 1, containsNull = true)
    val originalQuery = arrayOfStructsTestRelation
      .where(GetArrayItem(getArrayStructField, 0) === 1).analyze

    val correctAnswer = arrayOfStructsTestRelation
      .where(IsNotNull(getArrayStructField) && GetArrayItem(getArrayStructField, 0) === 1)
      .analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-36978: IsNotNull constraints for nested types apply to the ExtractValue which " +
    "only has ExtractValue/Attribute children") {
    val arrayTestRelation = LocalRelation($"a".array(IntegerType))
    val originalQuery = arrayTestRelation
      .where(GetArrayItem(ArrayDistinct($"a"), 0) === 1 && GetArrayItem($"a", 1) === 1)
      .analyze

    val correctAnswer = arrayTestRelation
      .where(IsNotNull($"a") && GetArrayItem(ArrayDistinct($"a"), 0) === 1
        && GetArrayItem($"a", 1) === 1)
      .analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-43095: Avoid Once strategy's idempotence is broken for batch: Infer Filters") {
    val x = testRelation.as("x")
    val y = testRelation.as("y")
    val z = testRelation.as("z")

    // Removes EqualNullSafe when constructing candidate constraints
    comparePlans(
      InferFiltersFromConstraints(x.select($"x.a", $"x.a".as("xa"))
        .where($"xa" <=> $"x.a" && $"xa" === $"x.a").analyze),
      x.select($"x.a", $"x.a".as("xa"))
        .where($"xa".isNotNull && $"x.a".isNotNull && $"xa" <=> $"x.a" && $"xa" === $"x.a").analyze)

    // Once strategy's idempotence is not broken
    val originalQuery =
      x.join(y, condition = Some($"x.a" === $"y.a"))
        .select($"x.a", $"x.a".as("xa")).as("xy")
        .join(z, condition = Some($"xy.a" === $"z.a")).analyze

    val correctAnswer =
      x.where($"a".isNotNull).join(y.where($"a".isNotNull), condition = Some($"x.a" === $"y.a"))
        .select($"x.a", $"x.a".as("xa")).as("xy")
        .join(z.where($"a".isNotNull), condition = Some($"xy.a" === $"z.a")).analyze

    val optimizedQuery = InferFiltersFromConstraints(originalQuery)
    comparePlans(optimizedQuery, correctAnswer)
    comparePlans(InferFiltersFromConstraints(optimizedQuery), correctAnswer)
  }

  test("correlated range predicate in left-outer join ON clause is pushed to right side " +
    "when left attr is bound to a literal") {
    testRangePredicatePushDown(LeftOuter)
  }

  test("correlated range predicate in inner join ON clause is pushed to right side " +
    "when left attr is bound to a literal") {
    testRangePredicatePushDown(Inner)
  }

  private def testRangePredicatePushDown(joinType: JoinType): Unit = {
    // Simulates: SELECT * FROM a JOIN b ON a.key = b.key AND b.v >= a.k AND b.v <= a.k + 10
    // WHERE a.k = 5
    // The constant binding a.k = 5 should be substituted into the range predicates, producing
    // b.v >= 5 and b.v <= (5 + 10) that get pushed into the right scan.
    val left = LocalRelation($"k".int, $"key".int).subquery("a")
    val right = LocalRelation($"v".int, $"key".int).subquery("b")

    val joinCond = ("a.key".attr === "b.key".attr) &&
      ("b.v".attr >= "a.k".attr) &&
      ("b.v".attr <= ("a.k".attr + 10))

    val originalQuery = left
      .where("a.k".attr === 5)
      .join(right, joinType, Some(joinCond))
      .analyze

    val optimized = Optimize.execute(originalQuery)

    // The optimized right side must carry the inferred range filters.
    var joinFound = false
    optimized.foreach {
      case Join(_, rightChild, `joinType`, _, _) =>
        joinFound = true
        val rightFilters = rightChild.collect { case Filter(cond, _) => cond }
        val allConds = rightFilters.flatMap(splitConjunctivePredicates)
        // b.v >= 5 and b.v <= (5 + 10) must appear (arithmetic not folded without ConstantFolding)
        assert(allConds.exists {
          case GreaterThanOrEqual(_: Attribute, Literal(v, IntegerType)) => v == 5
          case _ => false
        }, s"Expected b.v >= 5 in right filter; found: $allConds")
        assert(allConds.exists {
          case LessThanOrEqual(_: Attribute, add: Add)
            if add.left == Literal(5, IntegerType) && add.right == Literal(10, IntegerType) => true
          case _ => false
        }, s"Expected b.v <= (5 + 10) in right filter; found: $allConds")
      case _ =>
    }
    assert(joinFound, "Expected a Join node in the optimized plan")
  }

  test("SPARK-59719: infer IsNotNull through null-intolerant CheckOverflow") {
    val dt = DecimalType(18, 0)
    val decimalRelation = LocalRelation($"d".decimal(18, 0))
    val query = decimalRelation
      .where(CheckOverflow($"d", dt, nullOnOverflow = true) > Literal.create(Decimal(0), dt))
      .analyze
    val optimized = Optimize.execute(query)
    val correctAnswer = decimalRelation
      .where(IsNotNull($"d") &&
        (CheckOverflow($"d", dt, nullOnOverflow = true) > Literal.create(Decimal(0), dt)))
      .analyze
    comparePlans(optimized, correctAnswer)
  }

  private val asOfLeft = LocalRelation($"lt".int, $"lk".int, $"la".int)
  private val asOfRight = LocalRelation($"rt".int, $"rk".int, $"ra".int)
  private val leftKey = asOfLeft.output(1)
  private val rightKey = asOfRight.output(1)
  private val leftOther = asOfLeft.output(2)
  private val rightOther = asOfRight.output(2)

  // A backward as-of join on lt >= rt, by default ON lk = rk.
  private def asOfJoin(
      left: LogicalPlan,
      right: LogicalPlan,
      joinType: JoinType,
      condition: Expression = leftKey === rightKey): LogicalPlan = {
    AsOfJoin(left, right, asOfLeft.output(0), asOfRight.output(0), Some(condition), joinType,
      tolerance = None, allowExactMatches = true, direction = AsOfJoinDirection("backward"))
  }

  // `e IN (SELECT a FROM ...)`, which the subquery rewrite turns into a semi join.
  private def inSubquery(e: Expression): Expression =
    InSubquery(Seq(e), ListQuery(LocalRelation($"a".int).select($"a")))

  test("as-of joins: a left filter on the ON key also filters the right side") {
    Seq(Inner, LeftOuter).foreach { joinType =>
      val originalQuery = asOfJoin(asOfLeft.where(leftKey % 100 === 7), asOfRight, joinType)
        .analyze
      val correctAnswer = asOfJoin(
        asOfLeft.where(IsNotNull(leftKey) && leftKey % 100 === 7),
        asOfRight.where(IsNotNull(rightKey) && rightKey % 100 === 7),
        joinType).analyze
      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }
  }

  test("as-of joins: a right filter on the ON key filters the left side only for an inner join") {
    val right = asOfRight.where(rightKey === 5)
    val expectedRight = asOfRight.where(IsNotNull(rightKey) && rightKey === 5)
    val innerQuery = asOfJoin(asOfLeft, right, Inner).analyze
    val innerAnswer = asOfJoin(
      asOfLeft.where(IsNotNull(leftKey) && leftKey === 5), expectedRight, Inner).analyze
    comparePlans(Optimize.execute(innerQuery), innerAnswer)

    // A left outer join keeps every left row, so its left side gets no filter.
    val leftOuterQuery = asOfJoin(asOfLeft, right, LeftOuter).analyze
    val leftOuterAnswer = asOfJoin(asOfLeft, expectedRight, LeftOuter).analyze
    comparePlans(Optimize.execute(leftOuterQuery), leftOuterAnswer)
  }

  test("as-of joins: drop the rows with a null ON key") {
    val innerQuery = asOfJoin(asOfLeft, asOfRight, Inner).analyze
    val innerAnswer = asOfJoin(
      asOfLeft.where(IsNotNull(leftKey)), asOfRight.where(IsNotNull(rightKey)), Inner).analyze
    comparePlans(Optimize.execute(innerQuery), innerAnswer)

    val leftOuterQuery = asOfJoin(asOfLeft, asOfRight, LeftOuter).analyze
    val leftOuterAnswer = asOfJoin(asOfLeft, asOfRight.where(IsNotNull(rightKey)), LeftOuter)
      .analyze
    comparePlans(Optimize.execute(leftOuterQuery), leftOuterAnswer)
  }

  test("as-of joins: a null-safe ON key keeps the rows with a NULL key") {
    // NULL <=> NULL is true, so a NULL key can match and must not be filtered out.
    Seq(Inner, LeftOuter).foreach { joinType =>
      val originalQuery = asOfJoin(asOfLeft, asOfRight, joinType, leftKey <=> rightKey).analyze
      comparePlans(Optimize.execute(originalQuery), originalQuery)
    }
  }

  test("as-of joins: an IN or NOT IN subquery on a left ON key does not filter the right side") {
    val in = inSubquery(leftKey)
    // An IN inside an OR becomes an existence join, so it is left out too.
    for (joinType <- Seq(Inner, LeftOuter); predicate <- Seq(in, Not(in), leftKey === 1 || in)) {
      withClue(s"$joinType, $predicate: ") {
        val originalQuery = asOfJoin(asOfLeft.where(predicate), asOfRight, joinType).analyze
        val expectedLeft = joinType match {
          case Inner => asOfLeft.where(IsNotNull(leftKey) && predicate)
          case _ => asOfLeft.where(predicate)
        }
        val correctAnswer =
          asOfJoin(expectedLeft, asOfRight.where(IsNotNull(rightKey)), joinType).analyze
        comparePlans(Optimize.execute(originalQuery), correctAnswer)
      }
    }
  }

  test("as-of joins: an IN or NOT IN subquery on a right ON key does not filter the left side") {
    val in = inSubquery(rightKey)
    Seq(in, Not(in)).foreach { predicate =>
      withClue(s"$predicate: ") {
        val originalQuery = asOfJoin(asOfLeft, asOfRight.where(predicate), Inner).analyze
        val correctAnswer = asOfJoin(
          asOfLeft.where(IsNotNull(leftKey)),
          asOfRight.where(IsNotNull(rightKey) && predicate),
          Inner).analyze
        comparePlans(Optimize.execute(originalQuery), correctAnswer)
      }
    }
  }

  test("as-of joins: a left-only IN in a left outer ON condition does not filter the right side") {
    // A left outer join keeps this condition in the join, and the ON key carries it to the right.
    val condition = leftKey === rightKey && inSubquery(leftKey)
    val originalQuery = asOfJoin(asOfLeft, asOfRight, LeftOuter, condition).analyze
    val correctAnswer =
      asOfJoin(asOfLeft, asOfRight.where(IsNotNull(rightKey)), LeftOuter, condition).analyze
    comparePlans(Optimize.execute(originalQuery), correctAnswer)
  }

  test("as-of joins: a scalar subquery compared with the ON key still filters the other side") {
    // A scalar subquery runs once and stays a plain filter, so no input has to be sorted again.
    val scalar = ScalarSubquery(LocalRelation($"a".int).select(max($"a")))
    Seq(Inner, LeftOuter).foreach { joinType =>
      val originalQuery = asOfJoin(asOfLeft.where(leftKey > scalar), asOfRight, joinType).analyze
      val correctAnswer = asOfJoin(
        asOfLeft.where(IsNotNull(leftKey) && leftKey > scalar),
        asOfRight.where(IsNotNull(rightKey) && rightKey > scalar),
        joinType).analyze
      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }
  }

  test("as-of joins: a filter that can fail is not inferred, even with the legacy flag on") {
    def fails(e: Expression): Expression = failable(Cast(e, DoubleType))
    withSQLConf(SQLConf.LEGACY_INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      // The as-of case would infer fails(rk) from the left filter.
      Seq(Inner, LeftOuter).foreach { joinType =>
        val originalQuery = asOfJoin(asOfLeft.where(fails(leftKey)), asOfRight, joinType).analyze
        val correctAnswer = asOfJoin(
          asOfLeft.where(IsNotNull(leftKey) && fails(leftKey)),
          asOfRight.where(IsNotNull(rightKey)),
          joinType).analyze
        comparePlans(Optimize.execute(originalQuery), correctAnswer)
      }
      // The as-of case would infer fails(lk) from the right filter.
      comparePlans(
        Optimize.execute(asOfJoin(asOfLeft, asOfRight.where(fails(rightKey)), Inner).analyze),
        asOfJoin(
          asOfLeft.where(IsNotNull(leftKey)),
          asOfRight.where(IsNotNull(rightKey) && fails(rightKey)),
          Inner).analyze)
      // The as-of case adds only IS NOT NULL, not lk = la, from which a later run of the rule
      // would infer fails(lk) from the left filter.
      val condition = leftKey === rightKey && rightKey === leftOther
      val originalQuery =
        asOfJoin(asOfLeft.where(fails(leftOther)), asOfRight, Inner, condition).analyze
      val correctAnswer = asOfJoin(
        asOfLeft.where(IsNotNull(leftOther) && fails(leftOther) && IsNotNull(leftKey)),
        asOfRight.where(IsNotNull(rightKey)),
        Inner,
        condition).analyze
      comparePlans(Optimize.execute(originalQuery), correctAnswer)
      // Nor a literal, such as rk = 1.
      comparePlans(
        Optimize.execute(asOfJoin(asOfLeft.where(leftKey === 1), asOfRight, LeftOuter).analyze),
        asOfJoin(
          asOfLeft.where(IsNotNull(leftKey) && leftKey === 1),
          asOfRight.where(IsNotNull(rightKey)),
          LeftOuter).analyze)
    }
  }

  test("as-of joins: no filter is inferred across them in the body of a correlated subquery") {
    // The main plan inlines a correlated scalar or lateral body and runs this rule on it there,
    // once. A correlated EXISTS or IN body is inlined after that batch, so it gets none.
    val join = asOfJoin(asOfLeft.where(leftKey === 1), asOfRight, LeftOuter).analyze
    val leftFiltered = asOfLeft.where(IsNotNull(leftKey) && leftKey === 1)
    comparePlans(
      Optimize.execute(Subquery(join, correlated = true)),
      Subquery(asOfJoin(leftFiltered, asOfRight, LeftOuter).analyze, correlated = true))
    // The body of an uncorrelated subquery runs on its own, so it gets its filters here.
    comparePlans(
      Optimize.execute(Subquery(join, correlated = false)),
      Subquery(
        asOfJoin(leftFiltered, asOfRight.where(IsNotNull(rightKey) && rightKey === 1), LeftOuter)
          .analyze,
        correlated = false))
  }

  test("as-of joins: an input subquery filter is not inferred again from an added key filter") {
    // The Filter case would rewrite the subquery filter of the input with the added equality or
    // literal, so the input would run its subquery join twice.
    val notIn = Not(inSubquery(rightOther))
    // ON lk = rk AND lk = ra adds rk = ra to the right side.
    val condition = leftKey === rightKey && leftKey === rightOther
    comparePlans(
      Optimize.execute(asOfJoin(asOfLeft, asOfRight.where(notIn), LeftOuter, condition).analyze),
      asOfJoin(
        asOfLeft,
        asOfRight.where(notIn && rightKey === rightOther && IsNotNull(rightKey) &&
          IsNotNull(rightOther)),
        LeftOuter,
        condition).analyze)

    // A left literal adds rk = 1 to the right side.
    val pairIn = InSubquery(
      Seq(rightKey, rightOther), ListQuery(LocalRelation($"x".int, $"y".int).select($"x", $"y")))
    comparePlans(
      Optimize.execute(
        asOfJoin(asOfLeft.where(leftKey === 1), asOfRight.where(pairIn), LeftOuter).analyze),
      asOfJoin(
        asOfLeft.where(IsNotNull(leftKey) && leftKey === 1),
        asOfRight.where(pairIn && rightKey === 1 && IsNotNull(rightKey)),
        LeftOuter).analyze)

    // For an inner join, ON lk = rk AND rk = la adds lk = la to the left side.
    val leftNotIn = Not(inSubquery(leftOther))
    val innerCondition = leftKey === rightKey && rightKey === leftOther
    comparePlans(
      Optimize.execute(
        asOfJoin(asOfLeft.where(leftNotIn), asOfRight, Inner, innerCondition).analyze),
      asOfJoin(
        asOfLeft.where(leftNotIn && leftKey === leftOther && IsNotNull(leftKey) &&
          IsNotNull(leftOther)),
        asOfRight.where(IsNotNull(rightKey)),
        Inner,
        innerCondition).analyze)
  }

  test("as-of joins: the right side gets no filter when a right ON key can fail") {
    // The scan reads the right row after each key group and computes its ON keys there. A right
    // filter would change that row, so 10.0 / ra could fail on a row the scan did not read.
    val fails = Divide(Literal(10.0), Cast(rightOther, DoubleType), EvalMode.ANSI)
    val leftValue = Cast(leftOther, DoubleType)
    // Both orders of a key equality.
    Seq(leftValue === fails, fails === leftValue).foreach { keyEquality =>
      withClue(s"$keyEquality: ") {
        val condition = leftKey === rightKey && keyEquality
        comparePlans(
          Optimize.execute(
            asOfJoin(asOfLeft.where(leftKey === 1), asOfRight, LeftOuter, condition).analyze),
          asOfJoin(asOfLeft.where(IsNotNull(leftKey) && leftKey === 1), asOfRight, LeftOuter,
            condition).analyze)
        // An inner join still filters its left side.
        comparePlans(
          Optimize.execute(
            asOfJoin(asOfLeft, asOfRight.where(rightKey === 1), Inner, condition).analyze),
          asOfJoin(
            asOfLeft.where(leftKey === 1 && IsNotNull(leftKey) && IsNotNull(leftOther)),
            asOfRight.where(IsNotNull(rightKey) && rightKey === 1),
            Inner,
            condition).analyze)
      }
    }
    // A widening cast cannot fail, so the right side keeps its filter.
    val castCondition =
      leftKey === rightKey && Cast(leftOther, LongType) === Cast(rightOther, LongType)
    comparePlans(
      Optimize.execute(
        asOfJoin(asOfLeft.where(leftKey === 1), asOfRight, LeftOuter, castCondition).analyze),
      asOfJoin(
        asOfLeft.where(IsNotNull(leftKey) && leftKey === 1),
        asOfRight.where(rightKey === 1 && IsNotNull(rightKey) && IsNotNull(rightOther)),
        LeftOuter,
        castCondition).analyze)
  }

  test("as-of joins: no filter is inferred across them with the flag off") {
    val other = LocalRelation($"ok".int)
    val otherKey = other.output(0)
    withSQLConf(SQLConf.INFER_FILTERS_ACROSS_AS_OF_JOIN_ENABLED.key -> "false") {
      Seq(Inner, LeftOuter).foreach { joinType =>
        // The regular join in the right side still gets its filters.
        val right = asOfRight.join(other, Inner, Some(rightKey === otherKey))
        val originalQuery = asOfJoin(asOfLeft.where(leftKey === 1), right, joinType).analyze
        val correctAnswer = asOfJoin(
          asOfLeft.where(IsNotNull(leftKey) && leftKey === 1),
          asOfRight.where(IsNotNull(rightKey))
            .join(other.where(IsNotNull(otherKey)), Inner, Some(rightKey === otherKey)),
          joinType).analyze
        comparePlans(Optimize.execute(originalQuery), correctAnswer)
      }
    }
  }

  test("as-of joins: the right side gets no filter when it computes an expression that can fail") {
    // The join reads the right input lazily, so a right filter changes which rows reach the
    // expression, and it could fail on a row the join did not read before.
    def right(input: LogicalPlan): LogicalPlan =
      input.select(input.output :+
        (Divide(Literal(10.0), Cast(rightOther, DoubleType), EvalMode.ANSI) as "q"): _*)
    comparePlans(
      Optimize.execute(
        asOfJoin(asOfLeft.where(leftKey === 1), right(asOfRight), LeftOuter).analyze),
      asOfJoin(asOfLeft.where(IsNotNull(leftKey) && leftKey === 1), right(asOfRight), LeftOuter)
        .analyze)
    // An inner join still filters its left side.
    comparePlans(
      Optimize.execute(
        asOfJoin(asOfLeft, right(asOfRight.where(rightKey === 1)), Inner).analyze),
      asOfJoin(
        asOfLeft.where(IsNotNull(leftKey) && leftKey === 1),
        right(asOfRight.where(IsNotNull(rightKey) && rightKey === 1)),
        Inner).analyze)
  }

  test("as-of joins: a correlated EXISTS in a left outer ON condition does not filter the right") {
    // A left outer join keeps this condition in the join, and the ON key carries it to the right.
    val sub = LocalRelation($"z".int)
    val exists = Exists(sub, outerAttrs = Seq(leftKey), joinCond = Seq(sub.output.head === leftKey))
    val condition = leftKey === rightKey && exists
    comparePlans(
      Optimize.execute(asOfJoin(asOfLeft, asOfRight, LeftOuter, condition)),
      asOfJoin(asOfLeft, asOfRight.where(IsNotNull(rightKey)), LeftOuter, condition),
      checkAnalysis = false)
  }

  test("as-of joins: a renamed or sorted right side still gets its filter") {
    // An alias or a sort order cannot fail by itself, so the check looks at its child.
    val renamedKey = Alias(rightKey, "rk2")()
    def renamed(input: LogicalPlan): LogicalPlan =
      input.select(asOfRight.output(0), renamedKey, rightOther)
    val condition = leftKey === renamedKey.toAttribute
    comparePlans(
      Optimize.execute(
        asOfJoin(asOfLeft.where(leftKey === 1), renamed(asOfRight), LeftOuter, condition).analyze),
      asOfJoin(
        asOfLeft.where(IsNotNull(leftKey) && leftKey === 1),
        renamed(asOfRight.where(IsNotNull(rightKey) && rightKey === 1)),
        LeftOuter,
        condition).analyze)

    comparePlans(
      Optimize.execute(
        asOfJoin(asOfLeft.where(leftKey === 1), asOfRight.orderBy(rightKey.asc), LeftOuter)
          .analyze),
      asOfJoin(
        asOfLeft.where(IsNotNull(leftKey) && leftKey === 1),
        asOfRight.where(IsNotNull(rightKey) && rightKey === 1).orderBy(rightKey.asc),
        LeftOuter).analyze)
  }
}

/** An expression whose copy is itself, which `clone` of a parent then shares. */
private case class SelfClone(child: Expression) extends UnaryExpression with Predicate {
  override def clone(): Expression = this
  override def eval(input: InternalRow): Any = child.eval(input)
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    child.genCode(ctx)
  override protected def withNewChildInternal(newChild: Expression): SelfClone =
    copy(child = newChild)
}

/** A constant that counts its evaluations in `count`. */
private case class CountsEval(count: java.util.concurrent.atomic.AtomicInteger, result: Boolean)
  extends LeafExpression with Predicate {
  override def foldable: Boolean = true
  override def nullable: Boolean = false
  override def eval(input: InternalRow): Any = { count.incrementAndGet(); result }
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    throw new UnsupportedOperationException
}

/** A constant whose evaluation throws `error()`. */
private case class ThrowsOnEval(error: () => Throwable) extends LeafExpression with Predicate {
  override def foldable: Boolean = true
  override def nullable: Boolean = false
  override def eval(input: InternalRow): Any = throw error()
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = throw error()
}
