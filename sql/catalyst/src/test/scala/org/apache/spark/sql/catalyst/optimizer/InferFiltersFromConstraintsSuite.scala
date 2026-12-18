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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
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

    Seq("true", "false").foreach { flag =>
      withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> flag) {
        Seq(Some("left.a".attr.cast(LongType) === "right.b".attr),
          Some("right.b".attr === "left.a".attr.cast(LongType))).foreach { condition =>
          testConstraintsAfterJoin(originalLeft, originalRight, left, right, Inner, condition)
        }
      }
    }

    // A narrowing cast can fail in ANSI mode, so it is not inferred without
    // inferFailableFiltersFromConstraints.
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      Seq(Some("left.a".attr === "right.b".attr.cast(IntegerType)),
        Some("right.b".attr.cast(IntegerType) === "left.a".attr)).foreach { condition =>
        testConstraintsAfterJoin(originalLeft, originalRight, left, right, Inner, condition)
      }
    }
  }

  private def failable(e: Expression): Expression =
    Divide(Literal(10.0), e, EvalMode.ANSI) > 0.0

  test("SPARK-60985: a constraint that can fail is not inferred as a filter") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
      val relation = LocalRelation($"x".double, $"y".double)
      val query = relation.where($"x" === $"y" && failable($"y")).analyze
      val notNullAndQuery = IsNotNull($"x") && IsNotNull($"y") && $"x" === $"y" && failable($"y")

      comparePlans(InferFiltersFromConstraints(query), relation.where(notNullAndQuery).analyze)
      withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
        // `failable(x)` is inferred through the DOUBLE `x = y`, which holds for 0.0 and -0.0, and
        // it is not total, so it is not added. Through an INT equality it is added.
        comparePlans(InferFiltersFromConstraints(query), relation.where(notNullAndQuery).analyze)
        val intRelation = LocalRelation($"i".int, $"j".int)
        val intFailable = Divide(Literal(10), $"j", EvalMode.ANSI) > 0.0
        comparePlans(
          InferFiltersFromConstraints(intRelation.where($"i" === $"j" && intFailable).analyze),
          intRelation.where(Divide(Literal(10), $"i", EvalMode.ANSI) > 0.0 && IsNotNull($"i") &&
            IsNotNull($"j") && $"i" === $"j" && intFailable).analyze)
      }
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
    // Nor a cast of a DOUBLE to a string: on a row with `x` = 0.0 and `y` = -0.0, `x = y` holds,
    // but `CAST(x AS STRING)` is '0.0'. Nor `length` of a string of a trim collation: on a row
    // with `x` = 'a' and `y` = 'a ', `x = y` holds, but their lengths differ.
    val trimmed = LocalRelation(AttributeReference("x", StringType("UTF8_BINARY_RTRIM"))(),
      AttributeReference("y", StringType("UTF8_BINARY_RTRIM"))())
    // Nor a `try_cast` of a UDT to a string: on a row with vectors (0.0) and (-0.0), `x = y`
    // holds, but their strings differ.
    val udt = new TestUDT.MyDenseVectorUDT()
    val vectors = LocalRelation(AttributeReference("x", udt)(), AttributeReference("y", udt)())
    Seq("true", "false").foreach { flag =>
      withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> flag) {
        // `LIKE 'a%'` is simplified to a `StartsWith` before this rule runs.
        Seq[(LocalRelation, Expression => Expression, Expression => Expression)](
            (dates, Year(_) === 2024, Year(_) === 2024),
            (strings, Like(_, Literal("a%"), '\\'), StartsWith(_, Literal("a"))),
            (ints, Add(_, Literal(1), legacy) > 5, Add(_, Literal(1), legacy) > 5),
            (doubles, Multiply(_, Literal(1.1), ansi) > 100.0,
              Multiply(_, Literal(1.1), ansi) > 100.0)
        ).foreach { case (relation, condition, simplified) =>
          comparePlans(infer(relation, condition), relation.where(simplified($"x") &&
            IsNotNull($"x") && IsNotNull($"y") && $"x" === $"y" && simplified($"y")).analyze)
        }
        Seq[(LocalRelation, Expression => Expression)](
            (doubles, Cast(_, StringType) === "-0.0"), (trimmed, Length(_) === 2),
            (vectors, Cast(_, StringType, evalMode = EvalMode.TRY) === "(-0.0)")).foreach {
          case (relation, condition) =>
            comparePlans(infer(relation, condition), notNullAnd(relation, condition).analyze)
        }
      }
    }
    // Nor `upper`, which can not fail but is not accepted, nor an ANSI mode addition, which can.
    // inferFailableFiltersFromConstraints infers both.
    Seq[(LocalRelation, Expression => Expression)](
        (strings, Upper(_) === "A"), (ints, Add(_, Literal(1), ansi) > 5)).foreach {
      case (relation, condition) =>
        withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
          comparePlans(infer(relation, condition), notNullAnd(relation, condition).analyze)
        }
        withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
          comparePlans(infer(relation, condition), relation.where(condition($"x") &&
            IsNotNull($"x") && IsNotNull($"y") && $"x" === $"y" && condition($"y")).analyze)
        }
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

  // The conjuncts other than IS NOT NULL that the rule adds to the condition of `query`. When it
  // adds none, it checks that `query` has a constraint other than IS NOT NULL that the rule could
  // have added, so that a test that nothing is added does not pass only because nothing is
  // inferred.
  private def inferredConjuncts(query: LogicalPlan): Seq[Expression] = {
    val filter = query.asInstanceOf[Filter]
    val written = splitConjunctivePredicates(filter.condition)
    val optimized = InferFiltersFromConstraints(query).asInstanceOf[Filter]
    val added = splitConjunctivePredicates(optimized.condition).filterNot { c =>
      c.isInstanceOf[IsNotNull] || written.exists(_ eq c)
    }
    if (added.isEmpty) {
      val candidates = (filter.constraints -- (filter.child.constraints ++ written))
        .filterNot(_.isInstanceOf[IsNotNull])
      assert(candidates.nonEmpty, s"no constraint to add: ${filter.constraints}")
    }
    added
  }

  private def assertSame(actual: Seq[Expression], expected: Expression*): Unit =
    assert(actual.map(_.canonicalized) === expected.map(_.canonicalized), actual)

  // The raw bits of the FLOAT and DOUBLE zeros in `e`, which tell -0.0 from 0.0.
  private def zeroBits(e: Expression): Seq[Long] = e.collect {
    case l: Literal if ExprUtils.isFloatingZero(l) => ExprUtils.zeroBits(l)
  }

  private def toStr(e: Expression): Expression = Cast(e, StringType)

  // Whether `expected` is among the constraints of `query`, with zeros of the same signs, so
  // that a test that it is not added as a filter does not pass only because it is not inferred.
  private def isConstraint(query: LogicalPlan, expected: Expression): Boolean =
    query.analyze.constraints.exists { c =>
      c.semanticEquals(expected) && zeroBits(c.canonicalized) == zeroBits(expected.canonicalized)
    }

  // Asserts that `expected` is a constraint of `query` and that the rule adds no filter for it.
  private def assertNotAdded(query: LogicalPlan, expected: Expression): Unit = {
    assert(isConstraint(query, expected), query.analyze.constraints)
    assert(inferredConjuncts(query.analyze).isEmpty)
  }

  // `relation.where(condition)` with the literal bindings of `condition` in a Filter of their
  // own below the rest, so that the constraints are inferred from bindings of the child, as
  // across an aggregate, and not from bindings of the condition itself, which give only the
  // constraints that cannot fail once folded.
  private def bindingsBelow(relation: LogicalPlan, condition: Expression): LogicalPlan = {
    val (bindings, rest) = splitConjunctivePredicates(condition).partition {
      case EqualTo(_: Attribute, _: Literal) | EqualTo(_: Literal, _: Attribute) => true
      case _ => false
    }
    if (bindings.isEmpty) relation.where(condition)
    else relation.where(bindings.reduce(And)).where(rest.reduce(And))
  }

  test("SPARK-62969: a constraint that substitutes a DOUBLE zero is added if it holds for " +
    "either sign") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      val relation = LocalRelation($"d".double, $"y".double)
      val Seq(d, y) = relation.output
      def infer(condition: Expression): Seq[Expression] =
        inferredConjuncts(bindingsBelow(relation, condition).analyze)

      // A DOUBLE equal to a non-zero one is the same value, so this is not checked.
      assertSame(infer(d === 1.5 && toStr(d * y) === "x"), toStr(Literal(1.5) * y) === "x")
      // Total operators give equal results for 0.0 and -0.0.
      assertSame(infer(d === 0.0 && d * y > 1.0), Literal(0.0) * y > 1.0)

      // `CAST(-0.0 AS STRING) = '7'` and `CAST(0.0 AS STRING) = '7'` are both false, so the
      // constraint is added as it is, with the zero of the binding.
      val agreeing = infer(d === -0.0 && (toStr(d) === "7" || y > 1.0))
      assertSame(agreeing, toStr(Literal(-0.0)) === "7" || y > 1.0)
      assert(agreeing.flatMap(zeroBits) === Seq(java.lang.Double.doubleToRawLongBits(-0.0)))

      // On a row where `d` is 0.0, `d = -0.0` holds, but `CAST(-0.0 AS STRING) = '0.0' OR
      // y > 1.0` does not if `y` is not above 1.0, so it is not added, nor is the one for the
      // zero of the other sign.
      Seq(-0.0, 0.0).foreach { zero =>
        Seq("0.0", "-0.0").foreach { text =>
          assert(isConstraint(bindingsBelow(relation, d === zero && (toStr(d) === text || y > 1.0)),
            toStr(Literal(zero)) === text || y > 1.0))
          assert(infer(d === zero && (toStr(d) === text || y > 1.0)).isEmpty)
          // Also with the binding in the same Filter.
          assert(inferredConjuncts(
            relation.where(d === zero && (toStr(d) === text || y > 1.0)).analyze).isEmpty)
        }
      }
      // The simplification works on a copy: ConstantFolding tags a constant part in a
      // conditional branch that fails to fold, here `10.0 / 0.0`, which the condition below
      // shares with the constraint, rejected as its variants differ.
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val failing = Divide(Literal(10.0), Literal(0.0), EvalMode.ANSI)
        val query = bindingsBelow(relation,
          d === -0.0 && (toStr(d) === "0.0" || Coalesce(Seq(y, failing)) > 1.0)).analyze
        assert(InferFiltersFromConstraints(query).collect { case Filter(c, _) => c }
          .flatMap(_.collect { case e if e eq failing => e.isTagsEmpty }) === Seq(true))
      }
      // Nor one whose simplified form still holds the zero, or a zero that a rule folded out of
      // it, although `abs(-0.0)` and `abs(0.0)` are both 0.0.
      assertNotAdded(bindingsBelow(relation, d === 0.0 && toStr(d * y) === "0.0"),
        toStr(Literal(0.0) * y) === "0.0")
      assertNotAdded(bindingsBelow(relation, d === -0.0 && toStr(Abs(d) * y) === "0.0"),
        toStr(Abs(Literal(-0.0)) * y) === "0.0")
      // Nor one whose variants differ only in the sign of a zero written in the condition:
      // `startswith(CAST(y - 0.0 AS STRING), '0')` and `startswith(CAST(y - -0.0 AS STRING),
      // '0')`, which differ where `y` is -0.0. A predicate that is not commutative keeps the
      // operands in place.
      assertNotAdded(bindingsBelow(relation, d === -0.0 && StartsWith(
        toStr(y - If(toStr(d) === "0.0", Literal(0.0), Literal(-0.0))), "0")),
        StartsWith(toStr(y - If(toStr(Literal(-0.0)) === "0.0", Literal(0.0), Literal(-0.0))), "0"))
      // Nor one whose variants differ only in where the zeros are: `(y - -0.0) - (y - 0.0)` and
      // `(y - 0.0) - (y - -0.0)`, which differ where `y` is -0.0, with zeros of both signs
      // written in the condition.
      Seq(-0.0, 0.0).foreach { zero =>
        val condition = d === zero && (toStr((y - d) - (y - UnaryMinus(d))) === "0.0" ||
          y === 0.0 || y === -0.0)
        assert(infer(condition).isEmpty)
        assert(inferredConjuncts(relation.where(condition).analyze).isEmpty)
      }
      // Nor one that is always true.
      assertNotAdded(bindingsBelow(relation,
        d === -0.0 && (toStr(d) === "0.0" || toStr(d) === "-0.0" || y > 1.0)),
        toStr(Literal(-0.0)) === "0.0" || toStr(Literal(-0.0)) === "-0.0" || y > 1.0)
      // Nor one whose variants become the same only by a rewrite that merges parts that are
      // equal but for the sign of a zero, as `semanticEquals` takes -0.0 and 0.0 as equal:
      // `a AND NOT b` is FALSE when `a` and `b` are the same, but here they differ where `y`
      // is -0.0.
      def startsWithZero(e: Expression): Expression = StartsWith(toStr(e), "0")
      Seq(0.0, -0.0).foreach { zero =>
        assert(infer(d === zero && ((startsWithZero(Coalesce(Seq(y, Literal(1.0))) - d) &&
          !startsWithZero(Coalesce(Seq(y, Literal(1.0))) - UnaryMinus(d))) || y > 1.0)).isEmpty)
      }
      // Nor one whose variants become the same only by keeping one of two parts that are equal
      // but for the sign of a zero, written as 0.0 in one and folded out of the substituted zero
      // in the other: `y - IF(y > 1.0, 0.0, -0.0)` and `startswith(CAST(y - 0.0 AS STRING), '0')
      // OR startswith(CAST(y - -0.0 AS STRING), '0')` differ from the variants with 0.0 where `y`
      // is -0.0.
      assert(infer(d === -0.0 &&
        startsWithZero(y - If(y > 1.0, Literal(0.0), d * 1.0))).isEmpty)
      assert(infer(d === -0.0 && (startsWithZero(y - 0.0) || startsWithZero(y - d * 1.0))).isEmpty)
      // Nor one whose variants differ only in which of two places a -0.0 is in, with zeros of
      // both signs folded out of the substituted one and written in the condition:
      // `(y - 0.0) - (y - -0.0)` and `(y - -0.0) - (y - 0.0)`, which differ where `y` is -0.0.
      // Only operators that are not commutative, so that no operand order hides the places.
      Seq(0.0, -0.0).foreach { zero =>
        val text = Concat(Seq(toStr((y - d * 1.0) - (y - UnaryMinus(d) * 1.0)),
          toStr(Coalesce(Seq(y, Literal(-0.0)))), toStr(Coalesce(Seq(y, Literal(0.0))))))
        assert(infer(d === zero && StartsWith(text, "0")).isEmpty)
      }
      // Nor one that holds a non-scalar literal folded from the substituted zero, e.g.
      // `array(-0.0)`, which equals `array(0.0)`.
      Seq(0.0, -0.0).foreach { zero =>
        assert(infer(d === zero && (StartsWith(toStr(Concat(Seq(CreateArray(Seq(d)),
          CreateArray(Seq(y))))), "[0.0") || y > 1.0)).isEmpty)
      }

      // A rewrite that a literal decides can drop the substituted zero: e.g.
      // `(CAST(-0.0 AS STRING) = '7' AND -0.0 * y > 1.0) OR y > 2.0` is `y > 2.0` for either
      // sign, so it is added.
      val seven = toStr(d) === "7"
      Seq(
        (seven && d * y > 1.0) || y > 2.0,
        ((!seven || d * y > 1.0) && y > 2.0) || y < -2.0,
        If(seven, d * y, y) > 0.5,
        If(!seven, y, d * y) > 0.5,
        CaseWhen(Seq(seven -> d * y), y) > 0.5,
        CaseWhen(Seq(!seven -> y), d * y) > 0.5,
        CaseWhen(Seq((y > 3.0) -> y, !seven -> y * 2.0), d * y) > 0.5,
        Coalesce(Seq(If(seven, y, Literal(1.0)), d * y)) + y > 1.0,
        (If(seven, y, Literal.create(null, DoubleType)) + d * y > 1.0) || y > 2.0,
        // `y > 1.0` for 0.0 by the IF, and for -0.0 by `TRUE AND x` or `FALSE OR x`.
        If(toStr(d) === "0.0", y > 1.0, toStr(d) === "-0.0" && y > 1.0),
        If(toStr(d) === "0.0", y > 1.0, y > 1.0 && toStr(d) === "-0.0"),
        If(toStr(d) === "0.0", y > 1.0, toStr(d) === "0.0" || y > 1.0),
        If(toStr(d) === "0.0", y > 1.0, y > 1.0 || toStr(d) === "0.0")
      ).foreach { condition =>
        // The constraint is added as it is, with the -0.0 of the binding in place of `d`.
        val added = infer(d === -0.0 && condition)
        assertSame(added, condition.transform { case `d` => Literal(-0.0) })
        assert(added.flatMap(zeroBits) ===
          condition.collect { case `d` => java.lang.Double.doubleToRawLongBits(-0.0) }, condition)
      }

      // A constraint inferred again from an inferred one through another binding has both.
      val twoZeros = LocalRelation($"d1".double, $"d2".double, $"z".double)
      val Seq(d1, d2, z) = twoZeros.output
      val both = InferFiltersFromConstraints(twoZeros
        .where(toStr(d1) === "7" || toStr(d2) === "7" || z > 1.0)
        .where(d1 === -0.0).where(d2 === 0.0).analyze).asInstanceOf[Filter]
      val bothInferred =
        splitConjunctivePredicates(both.condition).filter(_.references == z.references)
      assertSame(bothInferred,
        toStr(Literal(-0.0)) === "7" || toStr(Literal(0.0)) === "7" || z > 1.0)
      assert(bothInferred.flatMap(zeroBits).sorted ===
        Seq(-0.0, 0.0).map(java.lang.Double.doubleToRawLongBits).sorted)

      // The same for a FLOAT zero.
      val floats = LocalRelation($"f".float, $"w".double)
      val Seq(f, w) = floats.output
      def inferFloat(condition: Expression): Seq[Expression] =
        inferredConjuncts(floats.where(condition).analyze)
      val agreeingFloat = inferFloat(f === -0.0f && (toStr(f) === "7" || w > 1.0))
      assertSame(agreeingFloat, toStr(Literal(-0.0f)) === "7" || w > 1.0)
      assert(agreeingFloat.flatMap(zeroBits) ===
        Seq(java.lang.Float.floatToRawIntBits(-0.0f).toLong))
      Seq(-0.0f, 0.0f).foreach { zero =>
        Seq("0.0", "-0.0").foreach { text =>
          assertNotAdded(floats.where(f === zero && (toStr(f) === text || w > 1.0)),
            toStr(Literal(zero)) === text || w > 1.0)
        }
      }

      // Without inferFailableFiltersFromConstraints, a constraint that `cannotFail` accepts once
      // its constant parts are folded is added as before, also one that depends on the sign of the
      // zero: `CAST(-0.0 AS STRING) = '0.0' OR y > 1.0` is folded to `false OR y > 1.0`. One that
      // still casts a DOUBLE to a string is not.
      withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
        assertSame(infer(d === 0.0 && d * y > 1.0), Literal(0.0) * y > 1.0)
        assertSame(infer(d === -0.0 && (toStr(d) === "0.0" || y > 1.0)),
          toStr(Literal(-0.0)) === "0.0" || y > 1.0)
        assert(infer(d === 0.0 && toStr(d * y) === "0.0").isEmpty)
      }
    }
  }

  test("SPARK-62969: a constraint that can fail is added if its substituted zeros are operands " +
    "only of total operators") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      val relation = LocalRelation($"d".double, $"y".double)
      val Seq(d, y) = relation.output
      def infer(condition: Expression): Seq[Expression] =
        inferredConjuncts(bindingsBelow(relation, condition).analyze)

      // `-0.0 * y > 1.0` has the value of `d * y > 1.0` on every row where `d = -0.0` holds, so
      // the constraint is added as it is, although `10.0 / y` can fail and the variants with
      // 0.0 and -0.0 differ in the sign of the zero.
      val added = infer(d === -0.0 && ((failable(y) && d * y > 1.0) || y < -1.0))
      assertSame(added, (failable(y) && Literal(-0.0) * y > 1.0) || y < -1.0)
      // The 0.0 of `10.0 / y > 0.0`, then the -0.0 of the binding.
      assert(added.flatMap(zeroBits) ===
        Seq(0.0, -0.0).map(java.lang.Double.doubleToRawLongBits))
      // Also with several zero bindings, each substituted on its own.
      val wide = LocalRelation($"d1".double, $"d2".double, $"d3".double, $"d4".double, $"z".double)
      val Seq(d1, d2, d3, d4, z) = wide.output
      val sum = inferredConjuncts(bindingsBelow(wide, d1 === 0.0 && d2 === -0.0 && d3 === 0.0 &&
        d4 === -0.0 && (failable(z) || (d1 + d2 + d3 + d4) * z > 1.0)).analyze)
      assert(sum.length === 4, sum)
      // Each substitutes the zero of its own binding.
      assert(sum.map(c => (c.references, c.flatMap(zeroBits).toSet)).toSet === Seq(
        d1 -> 0.0, d2 -> -0.0, d3 -> 0.0, d4 -> -0.0).map { case (b, zero) =>
          val bits = java.lang.Double.doubleToRawLongBits(zero)
          (AttributeSet(z +: Seq(d1, d2, d3, d4).filterNot(_ == b)),
            Set(java.lang.Double.doubleToRawLongBits(0.0), bits))
        }.toSet, sum)

      // Not if an operator above a zero tells -0.0 from 0.0, or can fail, although
      // `10.0 / (-0.0 * y)` and `10.0 / (0.0 * y)` fail on the same rows.
      assert(isConstraint(bindingsBelow(relation, d === -0.0 && (failable(y) ||
        toStr(d * y) === "0.0")), failable(y) || toStr(Literal(-0.0) * y) === "0.0"))
      assert(infer(d === -0.0 && (failable(y) || toStr(d * y) === "0.0")).isEmpty)
      assert(inferredConjuncts(
        relation.where(d === -0.0 && (failable(y) || toStr(d * y) === "0.0")).analyze).isEmpty)
      assertNotAdded(bindingsBelow(relation, d === -0.0 && (failable(d * y) || y < -1.0)),
        failable(Literal(-0.0) * y) || y < -1.0)
      // Nor if a zero written in the condition is under such an operator, as a substituted zero
      // that lost its mark would look like it.
      assertNotAdded(bindingsBelow(relation, d === -0.0 &&
        ((failable(y) && d * y > 1.0) || toStr(y + 0.0) === "x")),
        (failable(y) && Literal(-0.0) * y > 1.0) || toStr(y + 0.0) === "x")
    }
  }

  test("SPARK-62969: a constraint that can fail and that the condition gives from its own " +
    "bindings is added only if it cannot fail once folded") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      val relation = LocalRelation($"s".string, $"x".double, $"y".double)
      val Seq(s, x, y) = relation.output
      def inferred(query: LogicalPlan): Seq[Expression] = inferredConjuncts(query.analyze)
      // `(10.0 / x > 0.0 AND 'a' <> 'a') OR y > 1.0` folds to `y > 1.0`, so it is added.
      assertSame(inferred(relation.where(s === "a" && ((failable(x) && s =!= "a") || y > 1.0))),
        (failable(x) && Literal("a") =!= "a") || y > 1.0)
      // `(10.0 / x > 0.0 AND 'a' <> 'b') OR y > 1.0` folds to `10.0 / x > 0.0 OR y > 1.0`, which
      // can fail, so it is not added: ahead of the condition, it would divide on rows where `s`
      // is not 'a'.
      assertNotAdded(relation.where(s === "a" && ((failable(x) && s =!= "b") || y > 1.0)),
        (failable(x) && Literal("a") =!= "b") || y > 1.0)
      // With the binding from the child, it is added.
      assertSame(inferred(relation.where(s === "a").where((failable(x) && s =!= "b") || y > 1.0)),
        (failable(x) && Literal("a") =!= "b") || y > 1.0)
      // One with the binding from the child that reads a column the condition binds is judged
      // as ConstantPropagation rewrites it next to that binding, as ConstantPropagation can
      // substitute it and a later rule push the result below an operator where it does not hold:
      // `(10.0 / x > 0.0 AND 'a' <> 'b') OR y > n` with `n = 0` can fail, whichever side of the
      // binding the literal is on.
      val withN = LocalRelation($"s".string, $"n".int, $"x".double, $"y".double)
      val Seq(s2, n, x2, y2) = withN.output
      val fromS = (failable(x2) && Literal("a") =!= "b") || y2 > Cast(n, DoubleType)
      Seq(n === 0, Literal(0) === n, n <=> 0, Literal(0) <=> n).foreach { binding =>
        assertNotAdded(withN.where(s2 === "a")
          .where(binding && ((failable(x2) && s2 =!= "b") || y2 > Cast(n, DoubleType))), fromS)
      }
      // `... AND n + 1 <> 1) OR y > 1.0` folds to `y > 1.0`, from the child and from the
      // condition with `n = 0` alike.
      // Also with the literal first, and with `<=>`, which ConstantPropagation takes as well.
      // (The condition gives no copy of its own with `<=>`.)
      val sCopy = (failable(x2) && Literal("a") =!= "b" && n + 1 =!= 1) || y2 > 1.0
      val nCopy = (failable(x2) && s2 =!= "b" && Literal(0) + 1 =!= 1) || y2 > 1.0
      Seq((n === 0) -> Seq(sCopy, nCopy), (Literal(0) === n) -> Seq(sCopy, nCopy),
          (n <=> 0) -> Seq(sCopy)).foreach { case (binding, expected) =>
        val both = inferred(withN.where(s2 === "a")
          .where(binding && ((failable(x2) && s2 =!= "b" && n + 1 =!= 1) || y2 > 1.0)))
        assert(both.map(_.canonicalized).toSet === expected.map(_.canonicalized).toSet,
          s"$binding: $both")
      }
      // ConstantPropagation does not substitute `n = 0` into `n > 0` ahead of `10.0 / x > 0.0`,
      // which can fail (SPARK-61033), so the copy from the child is not added. The copy that the
      // condition gives with `n = 0` holds the literal itself, so it folds to `y > 1.0`.
      val aheadOfFailable = withN.where(s2 === "a")
        .where(n === 0 && ((n > 0 && failable(x2) && s2 =!= "b") || y2 > 1.0))
      assert(isConstraint(aheadOfFailable, (n > 0 && failable(x2) && Literal("a") =!= "b") ||
        y2 > 1.0), aheadOfFailable.analyze.constraints)
      assertSame(inferred(aheadOfFailable),
        (Literal(0) > 0 && failable(x2) && s2 =!= "b") || y2 > 1.0)
      // Likewise with `i = 0` over `i`, a cast that can fail, also with `i` from a CTE that is
      // not inlined, whose definition is above the Filter: ConstantPropagation keeps `id > 10`
      // ahead of `10.0 / x > 0.0`, so only the copy that the condition gives with `id = 7` is
      // added.
      val withT = LocalRelation($"s".string, $"t".string, $"id".int, $"x".double, $"y".double)
      val Seq(s5, t5, id5, x5, y5) = withT.output
      val cast = Cast(t5, IntegerType, evalMode = EvalMode.ANSI).as("i")
      val projected = withT.select(s5, id5, x5, y5, cast)
      val cteDef = CTERelationDef(projected)
      val cteRef = CTERelationRef(cteDef.id, _resolved = true, cteDef.output, isStreaming = false)
      Seq[LogicalPlan => LogicalPlan](identity, plan => WithCTE(plan, Seq(cteDef))).zip(
          Seq(projected, cteRef)).foreach { case (wrap, input) =>
        val Seq(s6, id6, x6, y6, i6) = input.output
        val condition = i6 === 0 && id6 === 7 &&
          ((id6 > 10 && failable(x6) && s6 =!= "b") || y6 > 1.0)
        val query = wrap(Filter(condition, input.where(s6 === "a")))
        val inferred = InferFiltersFromConstraints(query).collectFirst {
          case Filter(c, _) => splitConjunctivePredicates(c)
        }.get.filterNot(c => c.isInstanceOf[IsNotNull] ||
          splitConjunctivePredicates(condition).exists(_.semanticEquals(c)))
        assertSame(inferred, (Literal(7) > 10 && failable(x6) && s6 =!= "b") || y6 > 1.0)
        // Both copies, from the child's `s = 'a'` and from the condition's own `id = 7`, are
        // added: with `i` a column that can fail, ConstantPropagation puts every constant in
        // place, so the OR becomes FALSE, and so does the whole condition, as the last assertion
        // checks.
        val falseCondition = i6 === 0 && id6 === 7 &&
          ((id6 > 10 && failable(x6) && s6 =!= "b") || (id6 > 20 && failable(y6) && s6 =!= "b"))
        val falseQuery = wrap(Filter(falseCondition, input.where(s6 === "a")))
        val inferredFalse = InferFiltersFromConstraints(falseQuery).collectFirst {
          case Filter(c, _) => splitConjunctivePredicates(c)
        }.get.filterNot(c => c.isInstanceOf[IsNotNull] ||
          splitConjunctivePredicates(falseCondition).exists(_.semanticEquals(c)))
        assert(inferredFalse.map(_.canonicalized).toSet === Set(
          (id6 > 10 && failable(x6) && Literal("a") =!= "b") ||
            (id6 > 20 && failable(y6) && Literal("a") =!= "b"),
          (Literal(7) > 10 && failable(x6) && s6 =!= "b") ||
            (Literal(7) > 20 && failable(y6) && s6 =!= "b")).map(_.canonicalized), inferredFalse)
        assert(ConstantPropagation(InferFiltersFromConstraints(falseQuery)).collectFirst {
          case Filter(c, _) => c
        } === Some(Literal.FalseLiteral))
      }
      // An equality that is not a conjunct of the condition binds nothing.
      assertSame(inferred(withN.where(s2 === "a").where(
        (failable(x2) && s2 =!= "b" && n =!= 3) || y2 > Cast(n, DoubleType))),
        (failable(x2) && Literal("a") =!= "b" && n =!= 3) || y2 > Cast(n, DoubleType))
      // So is a copy that the condition gives with one of its bindings, here `s = 'a'`, with the
      // others substituted, as with both bindings in the same Filter.
      val same = inferred(withN.where(s2 === "a" && n === 0 &&
        ((failable(x2) && s2 =!= "b" && n + 1 =!= 1) || y2 > 1.0)))
      assert(same.map(_.canonicalized).toSet === Set(
        (failable(x2) && Literal("a") =!= "b" && n + 1 =!= 1) || y2 > 1.0,
        (failable(x2) && s2 =!= "b" && Literal(0) + 1 =!= 1) || y2 > 1.0).map(_.canonicalized),
        same)
      // Without ConstantPropagation, nothing substitutes the bindings in the plan, so only the
      // copy that holds the literal itself is added.
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConstantPropagation.ruleName) {
        assertSame(inferred(withN.where(s2 === "a" && n === 0 &&
          ((failable(x2) && s2 =!= "b" && n + 1 =!= 1) || y2 > 1.0))),
          (failable(x2) && s2 =!= "b" && Literal(0) + 1 =!= 1) || y2 > 1.0)
        val fromChild = withN.where(s2 === "a")
          .where(n === 0 && ((failable(x2) && s2 =!= "b" && n + 1 =!= 1) || y2 > 1.0))
        assert(isConstraint(fromChild, sCopy), fromChild.analyze.constraints)
        assertSame(inferred(fromChild), nCopy)
      }
      // ConstantPropagation does not substitute it outside a comparison, e.g. in `startswith`,
      // nor into the binding itself, e.g. `NOT (n = 0)`, so the one from the child does not
      // fold there and is not added. The copy that the condition gives with `n = 0` holds the
      // literal itself, so it folds to `y > 1.0` and is added.
      Seq(Not(StartsWith(Cast(n, StringType), "0")), Not(n === 0)).foreach { part =>
        val query = withN.where(s2 === "a")
          .where(n === 0 && ((failable(x2) && s2 =!= "b" && part) || y2 > 1.0))
        val fromChild = (failable(x2) && Literal("a") =!= "b" && part) || y2 > 1.0
        val fromN = (failable(x2) && s2 =!= "b" &&
          part.transform { case a: Attribute if a == n => Literal(0) }) || y2 > 1.0
        assert(isConstraint(query, fromChild), query.analyze.constraints)
        assertSame(inferred(query), fromN)
      }
      // A FLOAT or DOUBLE binding is substituted under a comparison: `-0.0 > 1.0` is false, so
      // the copy can still fail, and `-0.0 < 1.0` and `2.0 > 1.0` are true, so it folds to TRUE.
      // So does the copy that the condition gives with `y = -0.0`.
      val fromY = (failable(x2) && Literal("a") =!= "b") || y2 > 1.0
      assertNotAdded(withN.where(s2 === "a").where(y2 === -0.0 &&
        ((failable(x2) && s2 =!= "b") || y2 > 1.0)), fromY)
      val below = inferred(withN.where(s2 === "a").where(y2 === -0.0 &&
        ((failable(x2) && s2 =!= "b") || y2 < 1.0)))
      assert(below.map(_.canonicalized).toSet === Set(
        (failable(x2) && Literal("a") =!= "b") || y2 < 1.0,
        (failable(x2) && s2 =!= "b") || Literal(-0.0) < 1.0).map(_.canonicalized), below)
      assert(inferred(withN.where(s2 === "a").where(y2 === 2.0 &&
        ((failable(x2) && s2 =!= "b") || y2 > 1.0))).exists(_.semanticEquals(fromY)))
      // ConstantPropagation substitutes `array(0.0D)` under `size`, which gives equal results for
      // equal operands, so the one that folds to TRUE there is added.
      val withA = LocalRelation($"s".string, $"a".array(DoubleType), $"x".double)
      val Seq(s3, a3, x3) = withA.output
      val zeros = Literal.create(Seq(0.0), ArrayType(DoubleType))
      assertSame(inferred(withA.where(s3 === "a").where(a3 === zeros &&
        ((failable(x3) && s3 =!= "b") || Size(a3) > 0))),
        (failable(x3) && Literal("a") =!= "b") || Size(a3) > 0)
      // A column of a type that is not binary stable is not substituted, as ConstantPropagation
      // substitutes it only in a comparison with a column of the same type.
      val lcase = StringType("UTF8_LCASE")
      val withC = LocalRelation($"s".string, AttributeReference("c", lcase)(), $"x".double)
      val Seq(s4, c4, x4) = withC.output
      val lcaseA = Literal.create("a", lcase)
      assertNotAdded(withC.where(s4 === "a").where(c4 === lcaseA &&
        ((failable(x4) && s4 =!= "b") || c4 >= lcaseA)),
        (failable(x4) && Literal("a") =!= "b") || c4 >= lcaseA)
      // A substituted zero only under total operators does not make it addable: the part that
      // can fail still runs ahead of the condition.
      assertNotAdded(relation.where(x === -0.0 && ((failable(y) && x * y > 1.0) || y < -1.0)),
        (failable(y) && Literal(-0.0) * y > 1.0) || y < -1.0)
      // One that cannot fail is still checked for the sign of the zero.
      Seq("0.0", "-0.0").foreach { text =>
        assertNotAdded(relation.where(x === -0.0 && (toStr(x) === text || y > 1.0)),
          toStr(Literal(-0.0)) === text || y > 1.0)
      }
      // With a rule that the folding stands for excluded, the folded copy is not checked, so the
      // one that folds to `y > 1.0` is not added either.
      Seq(BooleanSimplification, SimplifyConditionals, NullPropagation, ConstantFolding)
        .foreach { rule =>
          withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> rule.ruleName) {
            withClue(rule.ruleName) {
              assertNotAdded(relation.where(s === "a" && ((failable(x) && s =!= "a") || y > 1.0)),
                (failable(x) && Literal("a") =!= "a") || y > 1.0)
              // One that cannot fail is added as it is.
              assertSame(inferred(relation.where(s === "a" && (s =!= "b" || y > 1.0))),
                Literal("a") =!= "b" || y > 1.0)
            }
          }
        }
    }
  }

  test("SPARK-62969: inferFailableFiltersFromConstraints is on by default") {
    // `10.0 / (5.0 - y) > 0.0` can fail, so only the flag adds it.
    val relation = LocalRelation($"x".double, $"y".double)
    val Seq(x, y) = relation.output
    val inferred = inferredConjuncts(bindingsBelow(relation, x === 5.0 && failable(x - y)).analyze)
    assert(inferred.exists(_.canonicalized == failable(Literal(5.0) - y).canonicalized), inferred)
  }

  test("SPARK-62969: a constraint inferred through a FLOAT or DOUBLE equality or an array " +
    "of DOUBLE is added only if it is total") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      // `x = y` holds on a row where `x` is 0.0 and `y` is -0.0.
      val doubles = LocalRelation($"x".double, $"y".double)
      val Seq(x, y) = doubles.output
      def infer(condition: Expression): Seq[Expression] =
        inferredConjuncts(doubles.where(condition).analyze)
      assertSame(infer(x === y && y * 2.0 > 1.0), x * 2.0 > 1.0)
      assert(infer(x === y && toStr(y) === "7").isEmpty)
      // An INT equality is exact.
      val ints = LocalRelation($"i".int, $"j".int)
      val Seq(i, j) = ints.output
      assertSame(inferredConjuncts(ints.where(i === j && toStr(j) === "7").analyze),
        toStr(i) === "7")
      // So is one through a widening cast of an INT, but not of a FLOAT, in either order.
      val longs = LocalRelation($"i".int, $"l".long)
      val Seq(i2, l) = longs.output
      assertSame(
        inferredConjuncts(longs.where(Cast(i2, LongType) === l && toStr(l) === "7").analyze),
        toStr(Cast(i2, LongType)) === "7")
      assertSame(
        inferredConjuncts(longs.where(l === Cast(i2, LongType) && toStr(l) === "7").analyze),
        toStr(Cast(i2, LongType)) === "7")
      val floats = LocalRelation($"f".float, $"e".double)
      val Seq(f, e) = floats.output
      Seq(Cast(f, DoubleType) === e, e === Cast(f, DoubleType)).foreach { eq =>
        assert(inferredConjuncts(floats.where(eq && toStr(e) === "7").analyze).isEmpty)
      }
      // Nor through a join condition.
      val left = LocalRelation($"l".double)
      val right = LocalRelation($"r".double)
      val Seq(lk) = left.output
      val Seq(rk) = right.output
      comparePlans(
        InferFiltersFromConstraints(
          left.join(right.where(toStr(rk) === "7"), Inner, Some(lk === rk)).analyze),
        left.where(IsNotNull(lk))
          .join(right.where(IsNotNull(rk) && toStr(rk) === "7"), Inner, Some(lk === rk))
          .analyze)

      // `array(0.0)` equals `array(-0.0)`, so this is not added, although neither is '7' as a
      // string.
      val arrays = LocalRelation($"a".array(DoubleType), $"z".double)
      val Seq(a, z) = arrays.output
      val zeros = Literal.create(Seq(0.0), ArrayType(DoubleType))
      assert(
        inferredConjuncts(arrays.where(a === zeros && (toStr(a) === "7" || z > 1.0)).analyze)
          .isEmpty)
      val intArrays = LocalRelation($"b".array(IntegerType), $"z".double)
      val Seq(b, z2) = intArrays.output
      val ones = Literal.create(Seq(1), ArrayType(IntegerType))
      assertSame(
        inferredConjuncts(intArrays.where(b === ones && (toStr(b) === "7" || z2 > 1.0)).analyze),
        toStr(ones) === "7" || z2 > 1.0)

      // Without inferFailableFiltersFromConstraints, a constraint that cannot fail once its
      // constant parts are folded is added as before.
      withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
        assertSame(
          inferredConjuncts(arrays.where(a === zeros && (toStr(a) === "7" || z > 1.0)).analyze),
          toStr(zeros) === "7" || z > 1.0)
        assert(infer(x === y && toStr(y) === "7").isEmpty)
      }
    }
  }

  test("SPARK-62969: a constraint with zero bindings is added only if its marks are " +
    "consistent, and it has at most three bindings or its zeros are under total operators") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      // Marks set by hand on a constraint over `j`, which `i = j` carries over to one over `i`:
      // a zero for each id in `literalIds`, and `rootIds` on the root.
      val relation = LocalRelation($"i".int, $"j".int)
      val Seq(i, j) = relation.output
      def zero(id: Long): Literal = {
        val l = Literal(-0.0)
        l.setTagValue(ConstraintHelper.SIGNED_ZERO_LITERAL, id)
        l
      }
      def added(literalIds: Seq[Long], rootIds: Set[Long], nested: Boolean = false): Boolean = {
        val parts = literalIds.map(id => toStr(zero(id)) === "7")
        if (nested) {
          parts.head.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, Set(literalIds.head))
        }
        // Not total, so that the marks decide.
        val c = (parts :+ (toStr(Cast(j, DoubleType)) === "7")).reduce(Or)
        c.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, rootIds)
        val inferred = inferredConjuncts(relation.where(i === j && c).analyze)
        assert(inferred.forall(_.semanticEquals(c.transform { case `j` => i })), inferred)
        inferred.nonEmpty
      }

      assert(added(Seq(1L), Set(1L)))
      assert(added(Seq(1L, 2L, 3L), Set(1L, 2L, 3L)))
      assert(!added(Seq(1L, 2L, 3L, 4L), Set(1L, 2L, 3L, 4L)))
      assert(!added(Seq(1L, 2L), Set(1L)))
      assert(!added(Seq(1L), Set(1L, 2L)))
      assert(!added(Nil, Set(1L)))
      assert(!added(Seq(1L), Set.empty))
      assert(!added(Seq(1L, 2L), Set(1L, 2L), nested = true))

      // With every zero only under total operators, also with four bindings, although the
      // constraint can fail; not with inconsistent marks.
      def addedTotal(literalIds: Seq[Long], rootIds: Set[Long]): Boolean = {
        val c = (literalIds.map(id => zero(id) * 1.0 > 7.0) :+ failable(Cast(j, DoubleType)))
          .reduce(Or)
        c.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, rootIds)
        val inferred = inferredConjuncts(relation.where(i === j && c).analyze)
        assert(inferred.forall(_.semanticEquals(c.transform { case `j` => i })), inferred)
        inferred.nonEmpty
      }
      assert(addedTotal(Seq(1L, 2L, 3L, 4L), Set(1L, 2L, 3L, 4L)))
      assert(!addedTotal(Seq(1L, 2L), Set(1L)))
      // A literal that is not a scalar can hold a zero too, e.g. one folded from `array(d)` with
      // the substituted zero, which then has no mark; here under a cast to STRING.
      val zeroArray = Literal.create(Seq(-0.0), ArrayType(DoubleType))
      val withArray = (zero(1L) * Cast(j, DoubleType) > 7.0) || toStr(zeroArray) === "[0.0]"
      withArray.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, Set(1L))
      assert(inferredConjuncts(relation.where(i === j && withArray).analyze).isEmpty)

      // Zero bindings only below the root, as when a rule builds a constraint around a marked
      // one (see the Union test below), also when the zero they substituted is gone.
      def addedNestedOnly(literalIds: Seq[Long]): Boolean = {
        val inner = (literalIds.map(id => toStr(zero(id)) === "7") :+
          (toStr(Cast(j, DoubleType)) === "7")).reduce(Or)
        inner.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, Set(1L))
        val c = Or(inner, toStr(Cast(j, DoubleType)) === "8")
        assert(isConstraint(relation.where(i === j && c), c.transform { case `j` => i }))
        val inferred = inferredConjuncts(relation.where(i === j && c).analyze)
        assert(inferred.forall(_.semanticEquals(c.transform { case `j` => i })), inferred)
        inferred.nonEmpty
      }
      assert(!addedNestedOnly(Seq(1L)))
      assert(!addedNestedOnly(Nil))
    }
  }

  test("SPARK-62969: a constraint that a Union builds around a marked one is added only if it " +
    "holds for either sign") {
    // The Union has `CAST(-0.0D * CAST(k AS DOUBLE) AS STRING) = '-0.0' OR k > 5`, built around
    // the marked constraint of its first child, which `k = z` carries over to `z`, an INT, so
    // that only the parts below the root are marked. That filter would drop z = -1, although
    // the first child keeps (d, k) = (0.0, -1), where d * CAST(k AS DOUBLE) is -0.0.
    val left = LocalRelation($"d".double, $"k".int)
    val right = LocalRelation($"z".int)
    val Seq(d, k) = left.output
    val z = right.output.head
    val query = Union(
      left.where(d === -0.0 && toStr(d * Cast(k, DoubleType)) === "-0.0").select(k),
      left.where(k > 5).select(k)).join(right, condition = Some(k === z)).analyze
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      val overZ = toStr(Literal(-0.0) * Cast(z, DoubleType)) === "-0.0" || z > 5
      assert(query.constraints.exists(_.semanticEquals(overZ)))
      val inferred = InferFiltersFromConstraints(query).collect {
        case Filter(condition, `right`) => splitConjunctivePredicates(condition)
      }.flatten.filterNot(_.isInstanceOf[IsNotNull])
      assert(inferred.isEmpty, inferred)
    }
  }


  test("SPARK-62969: a constraint over a FLOAT or DOUBLE grouping key of an aggregate is " +
    "added only if it is total") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      // The aggregate outputs 0.0 for the group of -0.0, so `CAST(d AS STRING) = '-0.0' OR
      // x > 100`, which holds on the rows of its child, does not hold on its output, and the
      // binding `x = 5` above it gives `CAST(d AS STRING) = '-0.0' OR 5 > 100`, which would drop
      // the group of -0.0.
      val relation = LocalRelation($"d".double, $"x".int, $"f".float, $"y".int)
      val Seq(d, x, f, y) = relation.output
      def infer(below: Expression, keys: Seq[Expression], out: Seq[NamedExpression])
          : Seq[Expression] = {
        val query = relation.where(below).groupBy(keys: _*)(out: _*).where(x === 5).analyze
        // The constraint over the key with the binding `x = 5` substituted is there.
        val key = query.output.head
        assert(query.constraints.exists(c => c.references == AttributeSet(key) &&
          c.exists(_.semanticEquals(Literal(5)))), query.constraints)
        inferredConjuncts(query)
      }
      assert(infer(toStr(d) === "-0.0" || x > 100, Seq(d, x), Seq(d, x)).isEmpty)
      assert(infer(toStr(f) === "-0.0" || x > 100, Seq(f, x), Seq(f, x)).isEmpty)
      // Also through the alias of a key that is not a column, also of a struct that holds one.
      assert(infer(toStr(d * 1.0) === "-0.0" || x > 100, Seq(d * 1.0, x),
        Seq((d * 1.0).as("k"), x)).isEmpty)
      val struct = CreateNamedStruct(Seq(Literal("a"), d))
      assert(infer(toStr(struct) === "{-0.0}" || x > 100, Seq(struct, x),
        Seq(struct.as("k"), x)).isEmpty)
      // A total one is added, and so is one over a key of another type.
      assertSame(infer(d * 2.0 > 1.0 || x > 100, Seq(d, x), Seq(d, x)),
        d * 2.0 > 1.0 || Literal(5) > 100)
      assertSame(infer(toStr(Cast(y, DoubleType)) === "7" || x > 100, Seq(y, x), Seq(y, x)),
        toStr(Cast(y, DoubleType)) === "7" || Literal(5) > 100)
      // A constraint over such a key that cannot be copied is left out, without failing.
      val noClone = NoClone(toStr(d) === "-0.0")
      val belowNoClone = relation.where(noClone || x > 100).analyze
      assert(belowNoClone.constraints.exists(_.exists(_.isInstanceOf[NoClone])))
      val aboveNoClone = Aggregate(Seq(d, x), Seq(d, x), belowNoClone.where(d > 1.0)).constraints
      assert(!aboveNoClone.exists(_.exists(_.isInstanceOf[NoClone])))
      // The other constraints over the key stay.
      assert(aboveNoClone.exists(_.semanticEquals(d > 1.0)), aboveNoClone)
      // The marks go on copies: the filter below the aggregate holds the same instances, and the
      // binding `x = 5` there substitutes exactly.
      val below = bindingsBelow(relation, x === 5 && (toStr(d) === "-0.0" || x > 100)).analyze
      Aggregate(Seq(d, x), Seq(d, x), below).constraints
      assertSame(inferredConjuncts(below), toStr(d) === "-0.0" || Literal(5) > 100)
    }
  }

  test("SPARK-62969: a constraint under an InferredFilter keeps its marks once unwrapped") {
    val relation = LocalRelation($"d".double, $"k".int, $"y".double, $"a".boolean, $"b".boolean)
    val Seq(d, k, y, a, b) = relation.output
    val bindings = ConstraintHelper.SIGNED_ZERO_BINDINGS
    // A marker at the root marked INEXACT_SUBSTITUTION, as `markNormalizedKeys` marks a copy,
    // and with zero bindings, over a child with zero bindings of its own: substituting `k = 5`,
    // which is exact, keeps the marks of both, and substituting `y = 0.0D` adds the binding of
    // `y`.
    def marked(): Expression = {
      val child = toStr(d) === "-0.0" || k + 1 > 3 || y > 1.0
      child.setTagValue(bindings, Set(99L))
      val marker = InferredFilter(child, Nil)
      marker.setTagValue(ConstraintHelper.INEXACT_SUBSTITUTION, ())
      marker.setTagValue(bindings, Set(98L))
      marker
    }
    val fromK = InferFiltersFromConstraints.inferConstraintsFromLiteralBindings(
      ExpressionSet(Seq(marked(), k === 5))).toSeq.filter(_.references.nonEmpty)
    assert(fromK.length === 1 && !fromK.head.exists(_.isInstanceOf[InferredFilter]), fromK)
    assert(fromK.head.containsTag(ConstraintHelper.INEXACT_SUBSTITUTION))
    assert(fromK.head.getTagValue(bindings) === Some(Set(98L, 99L)))
    val fromY = InferFiltersFromConstraints.inferConstraintsFromLiteralBindings(
      ExpressionSet(Seq(marked(), y === 0.0))).toSeq.filter(_.references.nonEmpty)
    assert(fromY.length === 1 &&
      fromY.head.getTagValue(bindings) === Some(Set(98L, 99L, y.exprId.id)), fromY)
    // Also a marker below the root, or in another one, whose marks go to the root.
    Seq[Expression => Expression](
      e => Or(e, y > 1.0),
      e => InferredFilter(e, Nil)).foreach { wrap =>
      val inner = InferredFilter(k + 1 > 3, Nil)
      inner.setTagValue(ConstraintHelper.INEXACT_SUBSTITUTION, ())
      val fromInner = InferFiltersFromConstraints.inferConstraintsFromLiteralBindings(
        ExpressionSet(Seq(wrap(inner), k === 5))).toSeq
        .filterNot(_.semanticEquals(Literal(5) === 5))
      assert(fromInner.length === 1 && !fromInner.head.exists(_.isInstanceOf[InferredFilter]) &&
        fromInner.head.containsTag(ConstraintHelper.INEXACT_SUBSTITUTION), fromInner)
    }
    // A marker over `a` that `a = b` turns into `b`, the attribute of the equality, which other
    // constraints share, puts no mark on it, nor on `a` when the inferred constraints are
    // compared with the unwrapped ones.
    val marker = InferredFilter(a, Nil)
    marker.setTagValue(ConstraintHelper.INEXACT_SUBSTITUTION, ())
    val inferred = InferFiltersFromConstraints.inferAdditionalConstraints(
      ExpressionSet(Seq(marker, a === b)))
    assert(inferred.exists(_.semanticEquals(b)), inferred)
    assert(a.isTagsEmpty && b.isTagsEmpty)
  }

  test("SPARK-62969: a mark on a shared literal is ignored, and none is put there") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      val shared = Seq(Literal.TrueLiteral, Literal.FalseLiteral)
      val tags = Seq(ConstraintHelper.INEXACT_SUBSTITUTION, ConstraintHelper.SIGNED_ZERO_BINDINGS,
        ConstraintHelper.SIGNED_ZERO_LITERAL)
      def clear(): Unit = shared.foreach(l => tags.foreach(l.unsetTagValue(_)))
      // `transformUp` copies the tags of the node it replaces onto a result that has none, so a
      // rule that returns one of these, e.g. BooleanSimplification over a marked filter, can put
      // marks on them.
      clear()
      val relation = LocalRelation($"d".double, $"y".double, $"i".int, $"j".int)
      val Seq(d, y, i, j) = relation.output
      def infer(condition: Expression): Seq[Expression] =
        inferredConjuncts(bindingsBelow(relation, condition).analyze)
      // The variants of these simplify to TRUE and to FALSE, which this rule does not take from
      // the shared literals, as it copies the marks of the constraint onto them.
      assertNotAdded(bindingsBelow(relation,
        d === -0.0 && (toStr(d) === "0.0" || toStr(d) === "-0.0" || y > 1.0)),
        toStr(Literal(-0.0)) === "0.0" || toStr(Literal(-0.0)) === "-0.0" || y > 1.0)
      infer(d === -0.0 &&
        ((toStr(d) === "0.0" && toStr(d) === "-0.0") || (toStr(d) === "7" && y > 1.0)))
      assert(shared.forall(_.isTagsEmpty))
      // Also with the binding in the same Filter, whose copies are judged as ConstantPropagation
      // rewrites them.
      inferredConjuncts(relation.where(d === -0.0 &&
        ((toStr(d) === "0.0" && toStr(d) === "-0.0") || (toStr(d) === "7" && y > 1.0))).analyze)
      assert(shared.forall(_.isTagsEmpty))

      // A constraint that holds a shared literal is added as if the literal had no mark.
      val unmarked = If(toStr(Cast(j, DoubleType)) === "7", Literal.TrueLiteral, j > 1)
      val zeroBinding = toStr(d) === "7" || If(y > 1.0, Literal.TrueLiteral, y < 0.0)
      try {
        Literal.TrueLiteral.setTagValue(ConstraintHelper.INEXACT_SUBSTITUTION, ())
        Literal.TrueLiteral.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, Set(1L))
        Literal.TrueLiteral.setTagValue(ConstraintHelper.SIGNED_ZERO_LITERAL, 1L)
        assertSame(infer(i === j && unmarked), unmarked.transform { case `j` => i })
        assertSame(infer(d === -0.0 && zeroBinding),
          zeroBinding.transform { case `d` => Literal(-0.0) })
      } finally {
        clear()
      }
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
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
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
  }

  test("SPARK-62969: as-of joins: with inferFailableFiltersFromConstraints on, the inputs get " +
    "only IS NOT NULL") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      Seq(Inner, LeftOuter).foreach { joinType =>
        val originalQuery = asOfJoin(asOfLeft.where(leftKey % 100 === 7), asOfRight, joinType)
          .analyze
        val correctAnswer = asOfJoin(
          asOfLeft.where(IsNotNull(leftKey) && leftKey % 100 === 7),
          asOfRight.where(IsNotNull(rightKey)),
          joinType).analyze
        comparePlans(Optimize.execute(originalQuery), correctAnswer)
      }
    }
  }

  test("as-of joins: a right filter on the ON key filters the left side only for an inner join") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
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
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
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
  }

  test("SPARK-62969: as-of joins: a filter that can fail is not inferred, even with " +
    "inferFailableFiltersFromConstraints on") {
    def fails(e: Expression): Expression = failable(Cast(e, DoubleType))
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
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
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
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
  }

  test("as-of joins: an input subquery filter is not inferred again from an added key filter") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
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
  }

  test("as-of joins: the right side gets no filter when a right ON key can fail") {
    // The scan reads the right row after each key group and computes its ON keys there. A right
    // filter would change that row, so 10.0 / ra could fail on a row the scan did not read.
    val fails = Divide(Literal(10.0), Cast(rightOther, DoubleType), EvalMode.ANSI)
    val leftValue = Cast(leftOther, DoubleType)
    // Both orders of a key equality.
    val keyEqualities = Seq(leftValue === fails, fails === leftValue)
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
      keyEqualities.foreach { keyEquality =>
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
    // With inferFailableFiltersFromConstraints on (the default), the right side of a left outer
    // join gets no filter either, and the left side of an inner join only IS NOT NULL ones.
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      keyEqualities.foreach { keyEquality =>
        withClue(s"$keyEquality: ") {
          val condition = leftKey === rightKey && keyEquality
          comparePlans(
            Optimize.execute(
              asOfJoin(asOfLeft.where(leftKey === 1), asOfRight, LeftOuter, condition).analyze),
            asOfJoin(asOfLeft.where(IsNotNull(leftKey) && leftKey === 1), asOfRight, LeftOuter,
              condition).analyze)
          comparePlans(
            Optimize.execute(
              asOfJoin(asOfLeft, asOfRight.where(rightKey === 1), Inner, condition).analyze),
            asOfJoin(
              asOfLeft.where(IsNotNull(leftKey) && IsNotNull(leftOther)),
              asOfRight.where(IsNotNull(rightKey) && rightKey === 1),
              Inner,
              condition).analyze)
        }
      }
    }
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
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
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
    // With inferFailableFiltersFromConstraints on (the default), the right side of a left outer
    // join gets no filter either, and the left side of an inner join only IS NOT NULL ones.
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      comparePlans(
        Optimize.execute(
          asOfJoin(asOfLeft.where(leftKey === 1), right(asOfRight), LeftOuter).analyze),
        asOfJoin(asOfLeft.where(IsNotNull(leftKey) && leftKey === 1), right(asOfRight), LeftOuter)
          .analyze)
      comparePlans(
        Optimize.execute(
          asOfJoin(asOfLeft, right(asOfRight.where(rightKey === 1)), Inner).analyze),
        asOfJoin(
          asOfLeft.where(IsNotNull(leftKey)),
          right(asOfRight.where(IsNotNull(rightKey) && rightKey === 1)),
          Inner).analyze)
    }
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
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
      // An alias or a sort order cannot fail by itself, so the check looks at its child.
      val renamedKey = Alias(rightKey, "rk2")()
      def renamed(input: LogicalPlan): LogicalPlan =
        input.select(asOfRight.output(0), renamedKey, rightOther)
      val condition = leftKey === renamedKey.toAttribute
      comparePlans(
        Optimize.execute(
          asOfJoin(asOfLeft.where(leftKey === 1), renamed(asOfRight), LeftOuter, condition)
            .analyze),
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
}

// A predicate that cannot be copied, as `clone` throws.
private case class NoClone(child: Expression) extends UnaryExpression with Predicate {
  override def clone(): Expression = throw new IllegalStateException("not copied")
  override def eval(input: InternalRow): Any = child.eval(input)
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    child.genCode(ctx)
  override protected def withNewChildInternal(newChild: Expression): NoClone =
    copy(child = newChild)
}
