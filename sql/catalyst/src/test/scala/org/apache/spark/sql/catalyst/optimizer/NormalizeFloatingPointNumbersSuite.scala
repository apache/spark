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

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{ArrayDistinct, ArrayExcept, ArrayIntersect, ArraysOverlap, ArrayUnion, AttributeReference, CaseWhen, Cast, CreateNamedStruct, CreateObjectValue, CreateSqlObject, EvalMode, GetStructField, If, IsNull, KnownFloatingPointNormalized, Literal, RaiseError}
import org.apache.spark.sql.catalyst.plans.{LeftAnti, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.types.{DoubleType, IntegerType, SqlObjectType, StructField, StructType}

class NormalizeFloatingPointNumbersSuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches = Batch("NormalizeFloatingPointNumbers", Once, NormalizeFloatingNumbers) :: Nil
  }

  val testRelation1 = LocalRelation($"a".double)
  val a = testRelation1.output(0)
  val testRelation2 = LocalRelation($"a".double)
  val b = testRelation2.output(0)

  test("normalize floating points in window function expressions") {
    val query = testRelation1.window(Seq(sum(a).as("sum")), Seq(a), Seq(a.asc))

    val optimized = Optimize.execute(query)
    val correctAnswer = testRelation1.window(Seq(sum(a).as("sum")),
      Seq(KnownFloatingPointNormalized(NormalizeNaNAndZero(a))), Seq(a.asc))

    comparePlans(optimized, correctAnswer)
  }

  test("normalize floating points in window function expressions - idempotence") {
    val query = testRelation1.window(Seq(sum(a).as("sum")), Seq(a), Seq(a.asc))

    val optimized = Optimize.execute(query)
    val doubleOptimized = Optimize.execute(optimized)
    val correctAnswer = testRelation1.window(Seq(sum(a).as("sum")),
      Seq(KnownFloatingPointNormalized(NormalizeNaNAndZero(a))), Seq(a.asc))

    comparePlans(doubleOptimized, correctAnswer)
  }

  test("normalize floating points in join keys") {
    val query = testRelation1.join(testRelation2, condition = Some(a === b))

    val optimized = Optimize.execute(query)
    val joinCond = Some(KnownFloatingPointNormalized(NormalizeNaNAndZero(a))
        === KnownFloatingPointNormalized(NormalizeNaNAndZero(b)))
    val correctAnswer = testRelation1.join(testRelation2, condition = joinCond)

    comparePlans(optimized, correctAnswer)
  }

  test("normalize floating points in join keys - idempotence") {
    val query = testRelation1.join(testRelation2, condition = Some(a === b))

    val optimized = Optimize.execute(query)
    val doubleOptimized = Optimize.execute(optimized)
    val joinCond = Some(KnownFloatingPointNormalized(NormalizeNaNAndZero(a))
      === KnownFloatingPointNormalized(NormalizeNaNAndZero(b)))
    val correctAnswer = testRelation1.join(testRelation2, condition = joinCond)

    comparePlans(doubleOptimized, correctAnswer)
  }

  test("normalize floating points in null-aware anti join keys") {
    val equality = a === b
    val query = testRelation1.join(
      testRelation2, joinType = LeftAnti, condition = Some(equality || IsNull(equality)))

    val optimized = Optimize.execute(query)
    val doubleOptimized = Optimize.execute(optimized)
    val normalizedEquality = KnownFloatingPointNormalized(NormalizeNaNAndZero(a)) ===
      KnownFloatingPointNormalized(NormalizeNaNAndZero(b))
    val correctAnswer = testRelation1.join(
      testRelation2,
      joinType = LeftAnti,
      condition = Some(normalizedEquality || IsNull(normalizedEquality)))

    comparePlans(doubleOptimized, correctAnswer)
  }

  test("SPARK-60150: normalize join keys when only one side is already normalized") {
    val normA = KnownFloatingPointNormalized(NormalizeNaNAndZero(a))
    val normB = KnownFloatingPointNormalized(NormalizeNaNAndZero(b))

    // A key normalized on one side (e.g. by a filter pushed below an Aggregate that a subquery
    // rewrite turned into a join) must not stop the other side from being normalized.
    comparePlans(
      Optimize.execute(testRelation1.join(testRelation2, condition = Some(normA === b))),
      testRelation1.join(testRelation2, condition = Some(normA === normB)))
    comparePlans(
      Optimize.execute(testRelation1.join(testRelation2, condition = Some(a === normB))),
      testRelation1.join(testRelation2, condition = Some(normA === normB)))

    val equality = normA === b
    val normalizedEquality = normA === normB
    comparePlans(
      Optimize.execute(testRelation1.join(
        testRelation2, joinType = LeftAnti, condition = Some(equality || IsNull(equality)))),
      testRelation1.join(
        testRelation2,
        joinType = LeftAnti,
        condition = Some(normalizedEquality || IsNull(normalizedEquality))))
  }

  test("normalize floating points in join keys (equal null safe) - idempotence") {
    val query = testRelation1.join(testRelation2, condition = Some(a <=> b))

    val optimized = Optimize.execute(query)
    val doubleOptimized = Optimize.execute(optimized)
    val joinCond = IsNull(a) === IsNull(b) &&
      KnownFloatingPointNormalized(NormalizeNaNAndZero(coalesce(a, 0.0))) ===
        KnownFloatingPointNormalized(NormalizeNaNAndZero(coalesce(b, 0.0)))
    val correctAnswer = testRelation1.join(testRelation2, condition = Some(joinCond))

    comparePlans(doubleOptimized, correctAnswer)
  }

  test("SPARK-32258: normalize the children of If") {
    val cond = If(a > 0.1D, namedStruct("a", a), namedStruct("a", a + 0.2D)) === namedStruct("a", b)
    val query = testRelation1.join(testRelation2, condition = Some(cond))
    val optimized = Optimize.execute(query)
    val doubleOptimized = Optimize.execute(optimized)

    val joinCond = If(a > 0.1D,
      namedStruct("a", KnownFloatingPointNormalized(NormalizeNaNAndZero(a))),
        namedStruct("a", KnownFloatingPointNormalized(NormalizeNaNAndZero(a + 0.2D)))) ===
          namedStruct("a", KnownFloatingPointNormalized(NormalizeNaNAndZero(b)))
    val correctAnswer = testRelation1.join(testRelation2, condition = Some(joinCond))

    comparePlans(doubleOptimized, correctAnswer)
  }

  test("SPARK-32258: normalize the children of CaseWhen") {
    val cond = CaseWhen(
      Seq((a > 0.1D, namedStruct("a", a)), (a > 0.2D, namedStruct("a", a + 0.2D))),
      Some(namedStruct("a", a + 0.3D))) === namedStruct("a", b)
    val query = testRelation1.join(testRelation2, condition = Some(cond))
    val optimized = Optimize.execute(query)
    val doubleOptimized = Optimize.execute(optimized)

    val joinCond = CaseWhen(
      Seq((a > 0.1D, namedStruct("a", KnownFloatingPointNormalized(NormalizeNaNAndZero(a)))),
        (a > 0.2D, namedStruct("a", KnownFloatingPointNormalized(NormalizeNaNAndZero(a + 0.2D))))),
      Some(namedStruct("a", KnownFloatingPointNormalized(NormalizeNaNAndZero(a + 0.3D))))) ===
      namedStruct("a", KnownFloatingPointNormalized(NormalizeNaNAndZero(b)))
    val correctAnswer = testRelation1.join(testRelation2, condition = Some(joinCond))

    comparePlans(doubleOptimized, correctAnswer)
  }

  test("SPARK-49863: NormalizeFloatingNumbers preserves nullability for nested struct") {
    val relation = LocalRelation($"a".double, $"b".string)
    val nestedExpr = namedStruct("struct", namedStruct("double", relation.output.head))
      .as("nestedExpr").toAttribute
    val normalizedExpr = NormalizeFloatingNumbers.normalize(nestedExpr)
    assert(nestedExpr.dataType == normalizedExpr.dataType)
  }

  test("SPARK-62162: normalize the attributes of an OBJECT") {
    val d = AttributeReference("d", DoubleType)()
    val objectType = SqlObjectType(Array(
      StructField("d", DoubleType, nullable = false), StructField("i", IntegerType)))
    Seq(true, false).foreach { nullable =>
      val o = AttributeReference("o", objectType, nullable)()
      val normalized = NormalizeFloatingNumbers.normalize(o)
      assert(normalized.dataType == objectType)
      assert(normalized.nullable == nullable)
      assert(normalized.collect { case n: NormalizeNaNAndZero => n.child } ==
        Seq(GetStructField(o, 0)))
      assert(NormalizeFloatingNumbers.normalize(normalized) eq normalized)
    }
    // The attributes of a constructor are normalized in place, and its type stays the same, also
    // when normalizing a nullable struct makes the fields of that struct nullable.
    val s = AttributeReference("s", new StructType().add("d", DoubleType, nullable = false))()
    val constructor = CreateSqlObject(Seq(Literal("d"), d, Literal("s"), s))
    val normalized = NormalizeFloatingNumbers.normalize(constructor)
    assert(normalized == KnownFloatingPointNormalized(CreateObjectValue(
      CreateNamedStruct(constructor.children.map(NormalizeFloatingNumbers.normalize)),
      constructor.dataType)))
    assert(normalized.dataType == constructor.dataType)
    assert(NormalizeFloatingNumbers.normalize(s).dataType != s.dataType)
    assert(NormalizeFloatingNumbers.normalize(normalized) eq normalized)
    assert(NormalizeFloatingNumbers.normalize(CreateObjectValue(
      CreateNamedStruct(constructor.children), constructor.dataType)) == normalized)
  }

  test("SPARK-59602: array set operations are not normalized by a plan rewrite") {
    val relation = LocalRelation($"a".array(DoubleType), $"b".array(DoubleType))
    val Seq(array1, array2) = relation.output
    val query = relation.select(
      ArrayDistinct(array1).as("distinct"),
      ArrayUnion(array1, array2).as("union"),
      ArrayIntersect(array1, array2).as("intersect"),
      ArrayExcept(array1, array2).as("except"),
      ArraysOverlap(array1, array2).as("overlap"))

    comparePlans(SimpleTestOptimizer.FinishAnalysis(query), query)
    comparePlans(Optimize.execute(query), query)
  }

  test("SPARK-62241: normalize floating points in a join condition equality that is not a key") {
    // The cast is built in ANSI mode, where it can fail, so after the throwable conjunct the
    // equality on it is not a key (see `ExtractEquiJoinKeys`). A later rule can make it one, so it
    // is normalized where it is written.
    val left = LocalRelation($"s".string)
    val throwing = IsNull(RaiseError(Literal("boom")))
    val cast = Cast(left.output.head, DoubleType, evalMode = EvalMode.ANSI)
    val query = left.join(testRelation2, condition = Some(throwing && cast === b))

    val optimized = Optimize.execute(query)
    val joinCond = throwing && KnownFloatingPointNormalized(NormalizeNaNAndZero(cast)) ===
      KnownFloatingPointNormalized(NormalizeNaNAndZero(b))
    assert(optimized.asInstanceOf[Join].condition === Some(joinCond))
  }
}
