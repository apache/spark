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
import org.apache.spark.sql.catalyst.analysis.{CleanupAliases, UnresolvedTableValuedFunction, UnresolvedTVFAliases}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, Coalesce, Explode, Expression, GeneratedRowMarker, Generator, GetStructField, If, Inline, IsNotNull, JsonTuple, Literal, PosExplode, ScalarSubquery, Stack, UnaryExpression, Unnest}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.variant.VariantExplode
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical.{DomainJoin, Generate, LocalRelation, LogicalPlan, OneRowRelation, Project, SubqueryAlias}
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, IntegerType, MapType, StringType, StructType, VariantType}

class OptimizeOneRowRelationSubquerySuite extends PlanTest {

  private var optimizeOneRowRelationSubqueryEnabled: Boolean = _

  protected override def beforeAll(): Unit = {
    super.beforeAll()
    optimizeOneRowRelationSubqueryEnabled =
      SQLConf.get.getConf(SQLConf.OPTIMIZE_ONE_ROW_RELATION_SUBQUERY)
    SQLConf.get.setConf(SQLConf.OPTIMIZE_ONE_ROW_RELATION_SUBQUERY, true)
  }

  protected override def afterAll(): Unit = {
    SQLConf.get.setConf(SQLConf.OPTIMIZE_ONE_ROW_RELATION_SUBQUERY,
      optimizeOneRowRelationSubqueryEnabled)
    super.afterAll()
  }

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Subquery", Once,
        OptimizeOneRowRelationSubquery,
        PullupCorrelatedPredicates) ::
      Batch("Cleanup", FixedPoint(10),
        CleanupAliases) :: Nil
  }

  private def assertHasDomainJoin(plan: LogicalPlan): Unit = {
    assert(plan.collectWithSubqueries { case d: DomainJoin => d }.nonEmpty,
      s"Plan does not contain DomainJoin:\n$plan")
  }

  val t0 = OneRowRelation()
  val a = $"a".int
  val b = $"b".int
  val t1 = LocalRelation(a, b)
  val t2 = LocalRelation($"c".int, $"d".int)
  val t3 = LocalRelation(a, b, $"arr".array(IntegerType))

  test("Optimize scalar subquery with a single project") {
    // SELECT (SELECT a) FROM t1
    val query = t1.select(ScalarSubquery(t0.select($"a")).as("sub"))
    val optimized = Optimize.execute(query.analyze)
    val correctAnswer = t1.select($"a".as("sub"))
    comparePlans(optimized, correctAnswer.analyze)
  }

  test("Optimize lateral subquery with a single project") {
    Seq(Inner, LeftOuter, Cross).foreach { joinType =>
      // SELECT * FROM t1 JOIN LATERAL (SELECT a, b)
      val query = t1.lateralJoin(t0.select($"a", $"b"), joinType, None)
      val optimized = Optimize.execute(query.analyze)
      val correctAnswer = t1.select($"a", $"b", $"a".as("a"), $"b".as("b"))
      comparePlans(optimized, correctAnswer.analyze)
    }
  }

  test("Optimize subquery with subquery alias") {
    val inner = t0.select($"a").as("t2")
    val query = t1.select(ScalarSubquery(inner).as("sub"))
    val optimized = Optimize.execute(query.analyze)
    val correctAnswer = t1.select($"a".as("sub"))
    comparePlans(optimized, correctAnswer.analyze)
  }

  test("Optimize scalar subquery with multiple projects") {
    // SELECT (SELECT a1 + b1 FROM (SELECT a AS a1, b AS b1)) FROM t1
    val inner = t0.select($"a".as("a1"), $"b".as("b1")).select(($"a1" + $"b1").as("c"))
    val query = t1.select(ScalarSubquery(inner).as("sub"))
    val optimized = Optimize.execute(query.analyze)
    val correctAnswer = t1.select(($"a" + $"b").as("c").as("sub"))
    comparePlans(optimized, correctAnswer.analyze)
  }

  test("Optimize lateral subquery with multiple projects") {
    Seq(Inner, LeftOuter, Cross).foreach { joinType =>
      val inner = t0.select($"a".as("a1"), $"b".as("b1"))
        .select(($"a1" + $"b1").as("c1"), ($"a1" - $"b1").as("c2"))
      val query = t1.lateralJoin(inner, joinType, None)
      val optimized = Optimize.execute(query.analyze)
      val correctAnswer = t1.select($"a", $"b", ($"a" + $"b").as("c1"), ($"a" - $"b").as("c2"))
      comparePlans(optimized, correctAnswer.analyze)
    }
  }

  test("Optimize subquery with nested correlated subqueries") {
    // SELECT (SELECT (SELECT b) FROM (SELECT a AS b)) FROM t1
    val inner = t0.select($"a".as("b")).select(ScalarSubquery(t0.select($"b")).as("s"))
    val query = t1.select(ScalarSubquery(inner).as("sub"))
    val optimized = Optimize.execute(query.analyze)
    val correctAnswer = t1.select($"a".as("s").as("sub"))
    comparePlans(optimized, correctAnswer.analyze)
  }

  test("Batch should be idempotent") {
    // SELECT (SELECT 1 WHERE a = a + 1) FROM t1
    val inner = t0.select(1).where($"a" === $"a" + 1)
    val query = t1.select(ScalarSubquery(inner).as("sub"))
    val optimized = Optimize.execute(query.analyze)
    val doubleOptimized = Optimize.execute(optimized)
    comparePlans(optimized, doubleOptimized, checkAnalysis = false)
  }

  test("Should not optimize scalar subquery with operators other than project") {
    // SELECT (SELECT a AS a1 WHERE a = 1) FROM t1
    val inner = t0.where($"a" === 1).select($"a".as("a1"))
    val query = t1.select(ScalarSubquery(inner).as("sub"))
    val optimized = Optimize.execute(query.analyze)
    assertHasDomainJoin(optimized)
  }

  test("Should not optimize subquery with non-deterministic expressions") {
    // SELECT (SELECT r FROM (SELECT a + rand() AS r)) FROM t1
    val inner = t0.select(($"a" + rand(0)).as("r")).select($"r")
    val query = t1.select(ScalarSubquery(inner).as("sub"))
    val optimized = Optimize.execute(query.analyze)
    assertHasDomainJoin(optimized)
  }

  test("Should not optimize lateral join with non-empty join conditions") {
    Seq(Inner, LeftOuter).foreach { joinType =>
      // SELECT * FROM t1 JOIN LATERAL (SELECT a AS a1, b AS b1) ON a = b1
      val query = t1.lateralJoin(t0.select($"a".as("a1"), $"b".as("b1")),
        joinType, Some($"a" === $"b1"))
      val optimized = Optimize.execute(query.analyze)
      assertHasDomainJoin(optimized)
    }
  }

  test("Should not optimize subquery with nested subqueries that can't be optimized") {
    // SELECT (SELECT (SELECT a WHERE a = 1) FROM (SELECT a AS a)) FROM t1
    // Filter (a = 1) cannot be optimized.
    val inner = t0.select($"a").where($"a" === 1)
    val subquery = t0.select($"a".as("a"))
      .select(ScalarSubquery(inner).as("s")).select($"s" + 1)
    val query = t1.select(ScalarSubquery(subquery).as("sub"))
    val optimized = Optimize.execute(query.analyze)
    assertHasDomainJoin(optimized)
  }

  test("SPARK-41441: optimize lateral subquery with Generate") {
    val query1 = t3.lateralJoin(t0.generate(Explode($"arr")))
    comparePlans(
      Optimize.execute(query1.analyze),
      t3.generate(Explode($"arr")).analyze)

    // Should not optimize when the lateral subquery plan is more complex.
    val query2 = t3.lateralJoin(t0.generate(Explode($"arr")).where($"col" > 0))
    val optimized = Optimize.execute(query2.analyze)
    assertHasDomainJoin(optimized)
  }

  test("SPARK-41961: optimize lateral subquery with table-valued functions") {
    // SELECT * FROM t3 JOIN LATERAL EXPLODE(arr)
    val query1 = t3.lateralJoin(UnresolvedTableValuedFunction("explode", $"arr" :: Nil))
    comparePlans(
      Optimize.execute(query1.analyze),
      t3.generate(Explode($"arr")).analyze)

    // SELECT * FROM t3 JOIN LATERAL EXPLODE(arr) t(v)
    val query2 = t3.lateralJoin(
      SubqueryAlias("t",
        UnresolvedTVFAliases("explode" :: Nil,
          UnresolvedTableValuedFunction("explode", $"arr" :: Nil), "v" :: Nil)))
    comparePlans(
      Optimize.execute(query2.analyze),
      t3.generate(Explode($"arr")).select($"a", $"b", $"arr", $"col".as("v")).analyze)

    // SELECT col FROM t3 JOIN LATERAL (SELECT * FROM EXPLODE(arr) WHERE col > 0)
    val query3 = t3.lateralJoin(
      UnresolvedTableValuedFunction("explode", $"arr" :: Nil).where($"col" > 0))
    val optimized = Optimize.execute(query3.analyze)
    optimized.exists(_.isInstanceOf[Generate])
    assertHasDomainJoin(optimized)
  }

  test("SPARK-60564: optimize left outer lateral subquery with Generate into an outer Generate") {
    // SELECT * FROM t3 LEFT JOIN LATERAL EXPLODE(arr)
    val query1 = t3.lateralJoin(t0.generate(Explode($"arr")), LeftOuter, None)
    comparePlans(
      Optimize.execute(query1.analyze),
      t3.generate(Explode($"arr"), outer = true).analyze)

    // SELECT * FROM t3 LEFT JOIN LATERAL (SELECT col AS v FROM EXPLODE(arr))
    val query2 = t3.lateralJoin(
      t0.generate(Explode($"arr")).select($"col".as("v")), LeftOuter, None)
    comparePlans(
      Optimize.execute(query2.analyze),
      t3.generate(Explode($"arr"), outer = true)
        .select($"a", $"b", $"arr", $"col".as("v")).analyze)

    // SELECT * FROM t3 LEFT JOIN LATERAL (SELECT col + 1 AS v FROM EXPLODE_OUTER(arr)): the row
    // that an outer generator adds is a row of the subquery, so its values are computed.
    val query3 = t3.lateralJoin(
      t0.generate(Explode($"arr"), outer = true).select(($"col" + 1).as("v")), LeftOuter, None)
    comparePlans(
      Optimize.execute(query3.analyze),
      t3.generate(Explode($"arr"), outer = true)
        .select($"a", $"b", $"arr", ($"col" + 1).as("v")).analyze)
  }

  test("SPARK-60564: a computed projection over Generate in a left outer lateral subquery") {
    // SELECT * FROM t3 LEFT JOIN LATERAL (SELECT coalesce(col, 0) AS v, a AS w FROM EXPLODE(arr))
    val query = t3.lateralJoin(
      t0.generate(Explode($"arr")).select(Coalesce(Seq($"col", 0)).as("v"), $"a".as("w")),
      LeftOuter, None)
    val optimized = Optimize.execute(query.analyze)
    assert(optimized.collectWithSubqueries { case d: DomainJoin => d }.isEmpty)
    val generate = optimized.collectFirst { case g: Generate => g }.get
    assert(generate.outer)
    // The explode becomes a posexplode, whose position marks the rows the generator returns
    assert(generate.generator.isInstanceOf[PosExplode])
    val marker = generate.generatorOutput.head
    assert(marker.dataType == IntegerType)
    val project = optimized.asInstanceOf[Project]
    assert(project.output.map(_.name) == Seq("a", "b", "arr", "v", "w"))
    // Both computed values are NULL on the row that the outer Generate adds.
    project.projectList.takeRight(2).foreach {
      case Alias(If(IsNotNull(m: Attribute), _, Literal(null, _)), _) =>
        assert(m.exprId == marker.exprId)
      case o => fail(s"Unexpected expression: $o")
    }
    assert(!project.output.exists(_.exprId == marker.exprId))
  }

  test("SPARK-60564: the position of posexplode marks its rows") {
    // SELECT * FROM t3 LEFT JOIN LATERAL (SELECT coalesce(col, 0) AS v FROM POSEXPLODE(arr))
    val query = t3.lateralJoin(
      t0.generate(PosExplode($"arr")).select(Coalesce(Seq($"col", 0)).as("v")), LeftOuter, None)
    val optimized = Optimize.execute(query.analyze)
    val generate = optimized.collectFirst { case g: Generate => g }.get
    assert(generate.outer)
    assert(generate.generator.isInstanceOf[PosExplode])
    assert(generate.generatorOutput.map(_.name) == Seq("pos", "col"))
    optimized.asInstanceOf[Project].projectList.last match {
      case Alias(If(IsNotNull(m: Attribute), _, Literal(null, _)), "v") =>
        assert(m.exprId == generate.generatorOutput.head.exprId)
        assert(m.nullable)
      case o => fail(s"Unexpected expression: $o")
    }
  }

  test("SPARK-60564: the ordinality of unnest marks its rows") {
    // SELECT * FROM t3 LEFT JOIN LATERAL (SELECT coalesce(col, 0) AS v FROM UNNEST(arr)), whose
    // elements can be NULL, so the unnest gets an ordinality to mark its rows
    Seq(false, true).foreach { withOrdinality =>
      val query = t3.lateralJoin(
        t0.generate(Unnest(Seq($"arr"), withOrdinality)).select(Coalesce(Seq($"col", 0)).as("v")),
        LeftOuter, None)
      val optimized = Optimize.execute(query.analyze)
      val generate = optimized.collectFirst { case g: Generate => g }.get
      assert(generate.outer)
      assert(generate.generator.asInstanceOf[Unnest].withOrdinality)
      assert(generate.generatorOutput.map(_.name) == Seq("col", "ordinality"))
      optimized.asInstanceOf[Project].projectList.last match {
        case Alias(If(IsNotNull(m: Attribute), _, Literal(null, _)), "v") =>
          assert(m.exprId == generate.generatorOutput.last.exprId)
          assert(m.nullable)
        case o => fail(s"Unexpected expression: $o")
      }
    }
  }

  test("SPARK-60564: stack and json_tuple return a row for every input row") {
    // A left outer lateral join over them is an inner one, so the Generate stays inner and
    // unmarked, as before.
    val t5 = LocalRelation($"a".int, $"b".int, $"js".string)
    Seq(
      t0.generate(Stack(Seq(2, $"a", $"b"))),
      t0.generate(Stack(Seq(2, $"a", $"b"))).select(Coalesce(Seq($"col0", 0)).as("v")),
      t0.generate(JsonTuple(Seq($"js", Literal("x")))),
      t0.generate(JsonTuple(Seq($"js", Literal("x")))).select(Coalesce(Seq($"c0", "")).as("v"))
    ).foreach { subquery =>
      val optimized = Optimize.execute(t5.lateralJoin(subquery, LeftOuter, None).analyze)
      val generate = optimized.collectFirst { case g: Generate => g }.get
      assert(!generate.outer)
      assert(!generate.generator.isInstanceOf[GeneratedRowMarker])
    }
  }

  test("SPARK-60564: a column the generator declares not nullable marks its rows") {
    // SELECT * FROM t5 LEFT JOIN LATERAL (SELECT coalesce(value, 0) AS v FROM EXPLODE(m)): the key
    // of a map can not be NULL
    val t5 = LocalRelation($"a".int, AttributeReference("m", MapType(StringType, IntegerType))())
    val query = t5.lateralJoin(
      t0.generate(Explode($"m")).select(Coalesce(Seq($"value", 0)).as("v")), LeftOuter, None)
    val optimized = Optimize.execute(query.analyze)
    val generate = optimized.collectFirst { case g: Generate => g }.get
    assert(generate.outer)
    assert(generate.generator.isInstanceOf[Explode])
    optimized.asInstanceOf[Project].projectList.last match {
      case Alias(If(IsNotNull(m: Attribute), _, Literal(null, _)), "v") =>
        assert(m.exprId == generate.generatorOutput.head.exprId)
        assert(m.nullable)
      case o => fail(s"Unexpected expression: $o")
    }
  }

  test("SPARK-60564: an inline becomes a posexplode whose struct fields a Project extracts") {
    // SELECT * FROM t5 LEFT JOIN LATERAL (SELECT coalesce(x, 0) AS v FROM INLINE(s))
    val t5 = LocalRelation($"a".int, $"s".array(new StructType().add("x", IntegerType)))
    val query = t5.lateralJoin(
      t0.generate(Inline($"s")).select(Coalesce(Seq($"x", 0)).as("v")), LeftOuter, None)
    val optimized = Optimize.execute(query.analyze)
    val project = optimized.asInstanceOf[Project]
    val generate = optimized.collectFirst { case g: Generate => g }.get
    assert(generate.outer)
    assert(generate.generator.isInstanceOf[PosExplode])
    val Seq(pos, struct) = generate.generatorOutput
    val fields = project.child.asInstanceOf[Project]
    // The outer Generate outputs pos as nullable, and so does the Project over it
    assert(fields.output.find(_.exprId == pos.exprId).get.nullable)
    fields.projectList.last match {
      case Alias(GetStructField(s: Attribute, 0, _), "x") => assert(s.exprId == struct.exprId)
      case o => fail(s"Unexpected expression: $o")
    }
    project.projectList.last match {
      case Alias(If(IsNotNull(m: Attribute), _, Literal(null, _)), "v") =>
        assert(m.exprId == pos.exprId)
      case o => fail(s"Unexpected expression: $o")
    }
  }

  test("SPARK-60564: the struct fields an inline's posexplode extracts are nullable") {
    // SELECT * FROM t5 LEFT JOIN LATERAL (SELECT 'k' AS k, n FROM INLINE(s)), where the elements
    // and the field n can't be NULL and n has a struct in its type, so n can't mark the rows.
    val element = new StructType()
      .add("n", new StructType().add("a", IntegerType, nullable = false), nullable = false)
      .add("c", IntegerType)
    val t5 = LocalRelation($"a".int, $"s".array(ArrayType(element, containsNull = false)))
    val query = t5.lateralJoin(
      t0.generate(Inline($"s")).select(Literal("k").as("k"), $"n"), LeftOuter, None)
    val optimized = Optimize.execute(query.analyze)
    val generate = optimized.collectFirst { case g: Generate => g }.get
    assert(generate.generator.isInstanceOf[PosExplode])
    val fields = optimized.asInstanceOf[Project].child.asInstanceOf[Project]
    // n is NULL on the row the outer Generate adds, so the Project outputs it as nullable
    assert(fields.output.find(_.name == "n").get.nullable)
  }

  test("SPARK-60564: the position of variant_explode marks its rows") {
    // SELECT * FROM t5 LEFT JOIN LATERAL (SELECT 'k' AS k FROM VARIANT_EXPLODE(v))
    val t5 = LocalRelation($"a".int, AttributeReference("v", VariantType)())
    val query = t5.lateralJoin(
      t0.generate(VariantExplode($"v", Literal(false))).select(Literal("k").as("k")),
      LeftOuter, None)
    val optimized = Optimize.execute(query.analyze)
    val generate = optimized.collectFirst { case g: Generate => g }.get
    assert(generate.outer)
    assert(generate.generator.isInstanceOf[VariantExplode])
    optimized.asInstanceOf[Project].projectList.last match {
      case Alias(If(IsNotNull(m: Attribute), _, Literal(null, _)), "k") =>
        assert(m.exprId == generate.generatorOutput.head.exprId)
      case o => fail(s"Unexpected expression: $o")
    }
  }

  test("SPARK-60564: an inline marks its rows by a field it declares not nullable") {
    // SELECT * FROM t5 LEFT JOIN LATERAL (SELECT coalesce(y, '') AS v FROM INLINE(s)), where the
    // elements of s and their field x can not be NULL
    val struct = new StructType().add("x", IntegerType, nullable = false).add("y", StringType)
    val t5 = LocalRelation($"a".int,
      AttributeReference("s", ArrayType(struct, containsNull = false))())
    val query = t5.lateralJoin(
      t0.generate(Inline($"s")).select(Coalesce(Seq($"y", "")).as("v")), LeftOuter, None)
    val optimized = Optimize.execute(query.analyze)
    val generate = optimized.collectFirst { case g: Generate => g }.get
    assert(generate.outer)
    assert(generate.generator.isInstanceOf[Inline])
    optimized.asInstanceOf[Project].projectList.last match {
      case Alias(If(IsNotNull(m: Attribute), _, Literal(null, _)), "v") =>
        assert(m.exprId == generate.generatorOutput.head.exprId)
      case o => fail(s"Unexpected expression: $o")
    }
  }

  test("SPARK-60564: a struct column the generator declares not nullable does not mark its rows") {
    // SELECT * FROM t5 LEFT JOIN LATERAL (SELECT 'k' AS k, col.x AS x FROM EXPLODE(s)), where the
    // elements of s can not be NULL. A marker over the whole struct would keep nested column
    // pruning from extracting col.x below the Generate, so the position of a posexplode marks the
    // rows instead.
    val t5 = LocalRelation($"a".int,
      AttributeReference("s", ArrayType(new StructType().add("x", IntegerType), false))())
    val query = t5.lateralJoin(
      t0.generate(Explode($"s")).select(Literal("k").as("k"), $"col".getField("x").as("x")),
      LeftOuter, None)
    val optimized = Optimize.execute(query.analyze)
    val generate = optimized.collectFirst { case g: Generate => g }.get
    assert(generate.outer)
    assert(generate.generator.isInstanceOf[PosExplode])
    val pos = generate.generatorOutput.head
    assert(pos.dataType == IntegerType)
    optimized.asInstanceOf[Project].projectList.find(_.name == "k").get match {
      case Alias(If(IsNotNull(m: Attribute), _, Literal(null, _)), "k") =>
        assert(m.exprId == pos.exprId)
      case o => fail(s"Unexpected expression: $o")
    }
  }

  test("SPARK-60564: other generators are wrapped in GeneratedRowMarker") {
    // Also one that declares its column not nullable, as the code of a UDTF may not keep that
    Seq(true, false).foreach { nullable =>
      val query = t3.lateralJoin(
        t0.generate(TestGenerator($"a", nullable)).select(Coalesce(Seq($"v", 0)).as("w")),
        LeftOuter, None)
      val optimized = Optimize.execute(query.analyze)
      val generate = optimized.collectFirst { case g: Generate => g }.get
      assert(generate.outer)
      assert(generate.generator.isInstanceOf[GeneratedRowMarker])
      val marker = generate.generatorOutput.last
      assert(marker.name == GeneratedRowMarker.columnName)
      optimized.asInstanceOf[Project].projectList.last match {
        case Alias(If(IsNotNull(m: Attribute), _, Literal(null, _)), "w") =>
          assert(m.exprId == marker.exprId)
        case o => fail(s"Unexpected expression: $o")
      }
    }
  }

  test("SPARK-60564: a null-intolerant projection over Generate needs no marker") {
    // SELECT * FROM t3 LEFT JOIN LATERAL (SELECT col + 1 AS v, col + a AS w FROM EXPLODE(arr)):
    // both are NULL on the row that the outer Generate adds, so the Generate is not wrapped and
    // rules that match the generator, such as nested column pruning, still apply.
    val query = t3.lateralJoin(
      t0.generate(Explode($"arr")).select(($"col" + 1).as("v"), ($"col" + $"a").as("w")),
      LeftOuter, None)
    val optimized = Optimize.execute(query.analyze)
    val generate = optimized.collectFirst { case g: Generate => g }.get
    assert(generate.outer)
    assert(generate.generator.isInstanceOf[Explode])
  }

  test("SPARK-60564: generator columns are nullable over a left outer lateral Generate") {
    // The elements can not be NULL, so the analyzed generator column is not nullable, but the
    // row that the outer Generate adds has NULL there.
    val t4 = LocalRelation($"a".int,
      AttributeReference("arr", ArrayType(IntegerType, containsNull = false))())
    val query = t4.lateralJoin(
      t0.generate(Explode($"arr")).select($"col".as("v")), LeftOuter, None)
    val optimized = Optimize.execute(query.analyze)
    val project = optimized.asInstanceOf[Project]
    assert(project.child.asInstanceOf[Generate].outer)
    project.projectList.last match {
      case Alias(col: Attribute, "v") => assert(col.nullable)
      case o => fail(s"Unexpected expression: $o")
    }
    assert(project.output.last.nullable)
  }

  test("SPARK-60564: the legacy flag keeps the Generate of a left outer lateral join inner") {
    withSQLConf(SQLConf.LEFT_LATERAL_JOIN_GENERATOR_LEGACY_DROP_ROWS_ENABLED.key -> "true") {
      val query = t3.lateralJoin(
        t0.generate(Explode($"arr")).select(($"col" + 1).as("v")), LeftOuter, None)
      comparePlans(
        Optimize.execute(query.analyze),
        t3.generate(Explode($"arr")).select($"a", $"b", $"arr", ($"col" + 1).as("v")).analyze)
    }
  }
}

/** A generator that is not built in, returning its input once. */
private case class TestGenerator(child: Expression, columnNullable: Boolean)
  extends UnaryExpression with Generator with CodegenFallback {
  override def elementSchema: StructType = new StructType().add("v", child.dataType, columnNullable)
  override def eval(input: InternalRow): IterableOnce[InternalRow] =
    Seq(InternalRow(child.eval(input)))
  override protected def withNewChildInternal(newChild: Expression): TestGenerator =
    copy(child = newChild)
}
