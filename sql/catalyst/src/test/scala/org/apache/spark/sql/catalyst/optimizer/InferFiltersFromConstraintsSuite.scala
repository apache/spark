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

import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType, HiveTableRelation}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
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

  test("SPARK-63112: a cast between a boolean and a number is inferred in ANSI mode") {
    val ints = LocalRelation($"x".int, $"y".int)
    val booleans = LocalRelation($"x".boolean, $"y".boolean)
    Seq[(LocalRelation, Expression => Expression)](
        (ints, Cast(_, BooleanType, evalMode = EvalMode.ANSI)),
        (booleans, Cast(_, IntegerType, evalMode = EvalMode.ANSI) > 0),
        (booleans, Cast(_, DecimalType(3, 2), evalMode = EvalMode.ANSI) > 0.5)).foreach {
      case (relation, condition) =>
        val query = relation.where($"x" === $"y" && condition($"y")).analyze
        comparePlans(InferFiltersFromConstraints(query), relation.where(condition($"x") &&
          IsNotNull($"x") && IsNotNull($"y") && $"x" === $"y" && condition($"y")).analyze)
    }
    // But not to a decimal without an integral digit, to which TRUE overflows.
    val condition = (e: Expression) => Cast(e, DecimalType(2, 2), evalMode = EvalMode.ANSI) > 0.5
    val query = booleans.where($"x" === $"y" && condition($"y")).analyze
    comparePlans(InferFiltersFromConstraints(query), booleans.where(
      IsNotNull($"x") && IsNotNull($"y") && $"x" === $"y" && condition($"y")).analyze)
  }

  test("SPARK-63112: a cast between a boolean and a number is inferred on the other side of a " +
    "join in ANSI mode") {
    val left = LocalRelation($"x".int)
    val right = LocalRelation($"y".int)
    val condition = (e: Expression) => Cast(e, BooleanType, evalMode = EvalMode.ANSI)
    testConstraintsAfterJoin(
      left.subquery("l"),
      right.where(condition($"y")).subquery("r"),
      left.where(IsNotNull($"x") && condition($"x")).subquery("l"),
      right.where(IsNotNull($"y") && condition($"y")).subquery("r"),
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

  test("SPARK-62394: an inferred IsNotNull check over a column that can fail goes just before " +
    "the first conjunct at which the conjuncts so far imply it, if the first conjunct on the " +
    "column evaluates it on every row") {
    // `i` can fail as the UDF does, and is expensive. The projection computes nothing else.
    def udf(e: Expression): Expression =
      ScalaUDF((s: String) => s.length, IntegerType, e :: Nil, Nil)
    val projected = LocalRelation($"s".string, $"k".int, $"m".int)
      .select($"k", $"m", udf($"s").as("i"))
    val Seq(k, m, i) = projected.analyze.output
    def conjunctsOver(
        plan: LogicalPlan, condition: Expression, inOrder: Boolean): Seq[Expression] = {
      withSQLConf(SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder.toString) {
        val Filter(optimized, _) = InferFiltersFromConstraints(plan.where(condition).analyze)
        splitConjunctivePredicates(optimized).map(_.canonicalized)
      }
    }
    def conjuncts(condition: Expression, inOrder: Boolean): Seq[Expression] =
      conjunctsOver(projected, condition, inOrder)
    // For either value of `evaluateNotNullChecksInOrder`. `isnotnull(k)` goes before the first
    // conjunct, or with the config, just before the first conjunct that implies it.
    for (inOrder <- Seq(false, true)) {
      withClue(s"inOrder=$inOrder: ") {
        // After the conjuncts before the first one on `i`, which drop rows first.
        assert(conjuncts(k > 0 && m > 0 && i === k, inOrder) === (if (inOrder) {
          Seq(IsNotNull(k), k > 0, IsNotNull(m), m > 0, IsNotNull(i), i === k)
        } else {
          Seq(IsNotNull(k), IsNotNull(m), k > 0, m > 0, IsNotNull(i), i === k)
        }).map(_.canonicalized))
        // None if the filter reads `i` more than once, which keeps it above the projection
        // anyway, e.g. `i = i`, which a later rule would fold to `true` with the check, so that
        // the filter would read `i` once and be in-lined.
        Seq(EqualNullSafe(i, k) && k > 0 && i > 1, i === i, i >= i, Not(i > i),
            i > 0 && i < 10, Abs(i) === Abs(i), i + i > 0).foreach { c =>
          assert(!conjuncts(c, inOrder).contains(IsNotNull(i).canonicalized), c)
        }
        // Nor if the conjunct on `i` may not evaluate it (see `evaluatesOnEveryRow` below): the
        // addition skips `i` when `when(k > 5, k)` is NULL.
        val nullableLeft = CaseWhen(Seq((k > 5, k))) + i > 0
        assert(conjuncts(nullableLeft, inOrder) === Seq(nullableLeft).map(_.canonicalized))
        // A unary expression evaluates its child.
        assert(conjuncts(Abs(i) > 1, inOrder) ===
          Seq(IsNotNull(i), Abs(i) > 1).map(_.canonicalized))
        // A comparison evaluates its right side if the left one is never NULL.
        assert(conjuncts(Literal(1) < i && k > 0, inOrder) === (if (inOrder) {
          Seq(IsNotNull(i), Literal(1) < i, IsNotNull(k), k > 0)
        } else {
          Seq(IsNotNull(k), IsNotNull(i), Literal(1) < i, k > 0)
        }).map(_.canonicalized))
        // None over a struct or an OBJECT that the projection builds over the UDF, also by updating
        // a field, which `CollapseProject` in-lines into a filter on a cheap field of it with the
        // check too, whichever field the filter reads.
        val updated = LocalRelation($"s".string, $"t".struct($"x".int, $"y".int))
          .select(UpdateFields($"t", "x", udf($"s")).as("st"))
        val ut = updated.analyze.output.head
        assert(!conjunctsOver(updated, GetStructField(ut, 0) > 1, inOrder)
          .exists(_.isInstanceOf[IsNotNull]))
        val attributes = Seq(Literal("x"), udf($"s"), Literal("y"), $"k")
        for {
          struct <- Seq(CreateNamedStruct(attributes), CreateSqlObject(attributes))
          structs = LocalRelation($"s".string, $"k".int).select(struct.as("st"))
          st = structs.analyze.output.head
          field <- Seq(0, 1)
        } {
          withSQLConf(SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder.toString) {
            val Filter(optimized, _) =
              InferFiltersFromConstraints(structs.where(GetStructField(st, field) > 1).analyze)
            assert(!splitConjunctivePredicates(optimized).exists {
              case IsNotNull(GetStructField(_: Attribute, _, _)) => true
              case _ => false
            }, optimized)
          }
        }
        // No other constraint over `i`, e.g. `i > 0` from `i = k AND k > 0`. Before the same
        // conjunct, the checks over columns that cannot fail come first.
        assert(conjuncts(i === k && k > 0, inOrder) ===
          Seq(IsNotNull(k), IsNotNull(i), i === k, k > 0).map(_.canonicalized))
        // Nor one over `i` and a column that cannot fail, e.g. `i = m` from `i = k AND k = m`.
        val transitive = conjuncts(k > 0 && i === k && k === m, inOrder)
        assert(transitive.contains(IsNotNull(i).canonicalized))
        assert(!transitive.contains((i === m).canonicalized), transitive)
        // `isnotnull(i)` is the only predicate to infer.
        assert(conjuncts(i > 1, inOrder) === Seq(IsNotNull(i), i > 1).map(_.canonicalized))
        // None over `c`, which is cheap, so a later rule could push the check below the
        // projection without the conjunct that reads `c`.
        val cheap = LocalRelation($"s".string)
          .select(Cast($"s", IntegerType, evalMode = EvalMode.ANSI).as("c"))
        val c = cheap.analyze.output.head
        assert(conjunctsOver(cheap, c > 1, inOrder) === Seq(c > 1).map(_.canonicalized))
        // Nor over `i` if the projection computes another column that can fail or is
        // expensive, which it would compute for the rows that the filter removes without
        // whole-stage codegen, or a nested column, which nested schema pruning could not prune
        // above the filter. A cheap column that cannot fail, or one passed through, is fine.
        def withOther(other: NamedExpression): (LogicalPlan, Attribute) = {
          val plan = LocalRelation($"s".string, $"k".int, $"st".struct($"x".int))
            .select($"k", udf($"s").as("i"), other)
          (plan, plan.analyze.output(1))
        }
        Seq(Cast($"s", IntegerType, evalMode = EvalMode.ANSI).as("o"), udf($"s").as("o"),
            Add($"k", Literal(1), EvalMode.ANSI).as("o"), $"st", $"st".as("o"),
            CreateArray(Seq($"st")).as("o")).foreach {
          other =>
            val (plan, j) = withOther(other)
            assert(!conjunctsOver(plan, j > 1, inOrder).contains(IsNotNull(j).canonicalized),
              other)
        }
        Seq(IsNull($"k").as("o"), $"k".as("o"), Cast($"k", LongType).as("o")).foreach { other =>
          val (plan, j) = withOther(other)
          assert(conjunctsOver(plan, j > 1, inOrder).contains(IsNotNull(j).canonicalized), other)
        }
        // Nor if another projection is below, with only filters between them, which the planner
        // collapses with this one, so that it computes the columns passed through from it, e.g.
        // one that can fail.
        Seq(LocalRelation($"s".string)
            .select(Cast($"s", IntegerType, evalMode = EvalMode.ANSI).as("c"), $"s"),
          LocalRelation($"s".string).select($"s").where($"s" =!= "a")).foreach { below =>
          val plan = below.select(udf($"s").as("i"))
          val j = plan.analyze.output.head
          assert(!conjunctsOver(plan, j > 1, inOrder).contains(IsNotNull(j).canonicalized), below)
        }
        val hinted = ResolvedHint(LocalRelation($"s".string).select($"s"), HintInfo())
          .select(udf($"s").as("i"))
        val hi = hinted.analyze.output.head
        assert(!conjunctsOver(hinted, hi > 1, inOrder).contains(IsNotNull(hi).canonicalized))
        // A column that can fail passed through from below another plan, e.g. a sort, is not one
        // the projection computes, so it does not stop the check over `i`, and gets none itself.
        val passed = LocalRelation($"s".string)
          .select(Cast($"s", IntegerType, evalMode = EvalMode.ANSI).as("c"), $"s")
          .orderBy($"s".asc).select($"c", udf($"s").as("i"))
        val Seq(pc, pi) = passed.analyze.output
        val passedConjuncts = conjunctsOver(passed, pi > 1 && pc > 0, inOrder)
        assert(passedConjuncts.contains(IsNotNull(pi).canonicalized), passedConjuncts)
        assert(!passedConjuncts.contains(IsNotNull(pc).canonicalized), passedConjuncts)
        // `PushPredicateThroughNonJoin` pushes the conjuncts before the first one on `i` below the
        // projection, even expensive ones or ones that can throw, and the ones after it that
        // cannot throw.
        Seq(udf($"k".cast(StringType)) > 0, Divide(Literal(10), k) > 0).foreach { c =>
          assert(conjuncts(c && i > 1, inOrder).contains(IsNotNull(i).canonicalized), c)
        }
        val throws = If(k > 0, Literal(true), Cast(RaiseError(Literal("x")), BooleanType))
        assert(conjuncts(i > 1 && k > 0, inOrder).contains(IsNotNull(i).canonicalized))
        // The conjunct on `i` itself may throw: it stays above the projection either way.
        val throwingReader =
          i + If(k > 0, Literal(1), Cast(RaiseError(Literal("x")), IntegerType)) > 0
        assert(conjuncts(throwingReader, inOrder).contains(IsNotNull(i).canonicalized))
        // ANSI arithmetic errors are not `throwable` either, and a `throwable` conjunct before the
        // one on `i` is pushed anyway.
        Seq(i > 1 && Divide(Literal(10), k) > 0, throws && i > 1).foreach { c =>
          assert(conjuncts(c, inOrder).contains(IsNotNull(i).canonicalized), c)
        }
        // But not if one after it can throw: it stays above the projection, while the in-lined
        // filter would take it into a scan below, which can hand it to the source. Nor with a
        // subquery, with which that rule may push none of them.
        assert(!conjuncts(i > 1 && throws, inOrder).contains(IsNotNull(i).canonicalized))
        // Nor with the legacy flag, with which a filter inferred above, e.g. from a join, may
        // throw and be combined with this one.
        withSQLConf(SQLConf.LEGACY_INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
          assert(!conjuncts(i > 1, inOrder).contains(IsNotNull(i).canonicalized))
        }
        val subquery = Exists(LocalRelation($"z".int).where($"z" > 0))
        assert(!conjuncts(subquery && i > 1, inOrder).contains(IsNotNull(i).canonicalized))
        // Nor over a relation with partition columns, whatever the column reads: in-lined into the
        // scan, the filter, or another one collected with it, e.g. one above it on a UDF of a
        // partition column, can prune partitions, which the check would stop.
        def partitioned(parts: Seq[AttributeReference]): HiveTableRelation = HiveTableRelation(
          CatalogTable(
            identifier = TableIdentifier("t", Some("db")),
            tableType = CatalogTableType.MANAGED,
            storage = CatalogStorageFormat.empty,
            schema = StructType(Seq(StructField("d", StringType)) ++
              parts.map(a => StructField(a.name, a.dataType))),
            partitionColumnNames = parts.map(_.name)),
          Seq(AttributeReference("d", StringType)()), parts)
        val hive = partitioned(Seq(AttributeReference("p", StringType)()))
        val Seq(d, p) = Seq(hive.dataCols.head, hive.partitionCols.head)
        def noArgs: Expression = ScalaUDF(() => 1, IntegerType, Nil, Nil)
        Seq(udf(p), noArgs, udf(d), udf(Concat(Seq(p, d)))).foreach { col =>
          val plan = hive.select(col.as("i"))
          val j = plan.analyze.output.head
          assert(!conjunctsOver(plan, j > 1, inOrder).contains(IsNotNull(j).canonicalized), col)
        }
        val stacked = hive.select(p.as("c2"), udf(d).as("v")).where($"v" > 1)
          .select(udf($"c2").as("u")).where($"u" > 1)
        withSQLConf(SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder.toString) {
          val optimized = InferFiltersFromConstraints(stacked.analyze)
          assert(!optimized.exists {
            case Filter(c, _) => c.exists(_.isInstanceOf[IsNotNull])
            case _ => false
          }, optimized)
        }
        // But over one without such columns it is, also over no column.
        val unpartitioned = partitioned(Nil)
        Seq(udf(unpartitioned.dataCols.head), noArgs).foreach { col =>
          val plan = unpartitioned.select(col.as("i"))
          val j = plan.analyze.output.head
          assert(conjunctsOver(plan, j > 1, inOrder).contains(IsNotNull(j).canonicalized), col)
        }
        // Nor with `collapseProjectAlwaysInline`, with which the filter is in-lined anyway.
        withSQLConf(SQLConf.COLLAPSE_PROJECT_ALWAYS_INLINE.key -> "true") {
          assert(!conjuncts(i > 1, inOrder).contains(IsNotNull(i).canonicalized))
        }
        // An alias is expensive by the test of `PushPredicateThroughNonJoin`: a Python UDF over a
        // cheap argument only with `avoidDoubleFilterEvalForPythonUDF` on, and every `RLIKE` with
        // version 0 of the regex pattern cost estimate, also where `expensive` is false.
        val python = LocalRelation($"n".long).select(PythonUDF("udf", null, LongType, Seq($"n"),
          PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = true).as("pu"))
        val pu = python.analyze.output.head
        Seq("true" -> true, "false" -> false).foreach { case (v, inferred) =>
          withSQLConf(SQLConf.AVOID_DOUBLE_FILTER_EVAL_FOR_PYTHON_UDF.key -> v) {
            assert(conjunctsOver(python, pu > 1L, inOrder).contains(IsNotNull(pu).canonicalized)
              === inferred, v)
          }
        }
        val regex = LocalRelation($"s".string).select(
          RLike(Cast(Cast($"s", IntegerType, evalMode = EvalMode.ANSI), StringType), "a").as("r"))
        val r = regex.analyze.output.head
        Seq("0" -> true, "1" -> false).foreach { case (version, inferred) =>
          withSQLConf(SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> version) {
            assert(conjunctsOver(regex, r === true, inOrder).contains(IsNotNull(r).canonicalized)
              === inferred, version)
          }
        }
        // Nor over `i` if the filter is not right above the projection that computes it, or with
        // `avoidDoubleFilterEval` off, which in-lines the filter anyway.
        Seq(projected.sample(0.0, 0.5, withReplacement = false, 1L), projected.orderBy(k.asc),
            projected.limit(5), projected.where(k > 0)).foreach { plan =>
          assert(!conjunctsOver(plan, i > 1, inOrder).contains(IsNotNull(i).canonicalized), plan)
        }
        withSQLConf(SQLConf.AVOID_DOUBLE_FILTER_EVAL.key -> "false") {
          assert(conjuncts(i > 1, inOrder) === Seq(i > 1).map(_.canonicalized))
        }
      }
    }
    // Which expressions evaluate a column on every row they are evaluated on.
    val strings = LocalRelation($"s".string)
      .select(ScalaUDF((s: String) => s, StringType, $"s" :: Nil, Nil).as("t"))
    val t = strings.analyze.output.head
    def evaluates(e: Expression, a: Attribute): Boolean =
      InferFiltersFromConstraints.evaluatesOnEveryRow(e, a)
    // A unary expression, the left side of a comparison or of arithmetic, the right one if the
    // left one is never NULL, the null checks, and the right side of division and modulo.
    Seq(Abs(i) > 1, Literal(1) < i, Cast(i, LongType) > 1L, UnaryMinus(i) > 1, Not(i > 1),
        i - k > 1, i * k > 1, BitwiseAnd(i, k) > 1, BitwiseOr(i, k) > 1, BitwiseXor(i, k) > 1,
        i + CaseWhen(Seq((k > 5, k))) > 0, EqualNullSafe(i, k), IsNull(i) === (k > 0),
        IsNotNull(i) === (k > 0), IntegralDivide(Cast(k, LongType), Cast(i, LongType)) > 1L,
        Remainder(k, i) > 0, Pmod(k, i) > 0).foreach(c => assert(evaluates(c, i), c))
    // And the listed string functions, and the string of `substring`.
    Seq(Upper(t) === "A", Lower(t) === "a", Length(t) > 1, StartsWith(t, "a"),
        EndsWith(t, "a"), Contains(t, "a"), Like(t, "a%", '\\'), RLike(t, "^a"),
        Substring(t, 1, 1) === "a").foreach(c => assert(evaluates(c, t), c))
    // A filter on a string function of a string UDF column gets the check too.
    assert(splitConjunctivePredicates(InferFiltersFromConstraints(strings.where(Upper(t) === "A")
      .analyze).asInstanceOf[Filter].condition).contains(IsNotNull(t)))
    // Not the right side after a nullable left one, `coalesce`, `OR`, the left side of modulo,
    // which skips it when the right one is NULL, any other expression, e.g. `array_repeat`, the
    // position of `substring`, nor a pattern that is a NULL constant, which the generated code
    // of `Like` and `RLike` does not evaluate the string for.
    val nullPattern = Literal.create(null, StringType)
    Seq(CaseWhen(Seq((k > 5, k))) + i > 0, k < i, Coalesce(Seq(i, 0)) > k, IsNotNull(k) || i > 0,
        Remainder(i, k) > 0, ArrayRepeat(i, k) === ArrayRepeat(m, k),
        Substring(Cast(k, StringType), i, 1) === "1").foreach(c => assert(!evaluates(c, i), c))
    Seq(Like(t, nullPattern, '\\'), RLike(t, nullPattern),
        Like(t, Cast(Literal(null), StringType), '\\')).foreach(c => assert(!evaluates(c, t), c))
    // The first conjunct that reads `i` implies `isnotnull(i)` alone, so the check goes just
    // before it without the constraints of a prefix.
    val analyzedProject = projected.analyze
    assert(InferFiltersFromConstraints.placedAtReaders(
      Seq(IsNotNull(i)), Seq(k > 0, i > 1), analyzedProject) === Seq((IsNotNull(i), 1)))
    assert(InferFiltersFromConstraints.placedAtReaders(
      Seq(IsNotNull(i)), Seq(EqualNullSafe(i, k), k > 0, i > 1), analyzedProject).isEmpty)
    // That does not hold for every inferred predicate: `b > 5` follows from `b = e` below and
    // `e > 5`, before `b = d`, which implies it alone with `d > 5` below.
    val Seq(b, d, e) = Seq("b", "d", "e").map(n => AttributeReference(n, IntegerType)())
    val below = LocalRelation(b, d, e).where(b === e && d > 5)
    withSQLConf(SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> "true") {
      val Filter(optimized, _) = InferFiltersFromConstraints(below.where(e > 5 && b === d).analyze)
      val placed = splitConjunctivePredicates(optimized).map(_.canonicalized)
      assert(placed.indexOf((b > 5).canonicalized) < placed.indexOf((e > 5).canonicalized), placed)
    }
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
