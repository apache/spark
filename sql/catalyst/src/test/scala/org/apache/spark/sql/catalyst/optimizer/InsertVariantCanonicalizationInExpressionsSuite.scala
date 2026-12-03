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
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, CollectList, CollectSet, CollectUnion, Count, HyperLogLogPlusPlus, Mode, PandasMode, Sum}
import org.apache.spark.sql.catalyst.expressions.variant.CanonicalizeVariant
import org.apache.spark.sql.catalyst.plans.{LeftAnti, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class InsertVariantCanonicalizationInExpressionsSuite extends VariantCanonicalizationTestBase {
  import InsertVariantCanonicalization.isCanonicalized

  private val nestedType = StructType(Seq(
    StructField("array", ArrayType(VariantType, containsNull = false), nullable = false),
    StructField("map", MapType(StringType, VariantType), nullable = true)))
  private val input = LocalRelation(
    AttributeReference("v", VariantType)(),
    AttributeReference("w", VariantType)(),
    AttributeReference("a", ArrayType(VariantType))(),
    AttributeReference("b", ArrayType(VariantType))(),
    AttributeReference("s", nestedType)(),
    AttributeReference("t", nestedType)(),
    AttributeReference("i", IntegerType)())
  private val Seq(v, w, a, b, s, t, i) = input.output

  private def project(expression: Expression, child: LogicalPlan = input): Project = {
    Project(Seq(Alias(expression, "result")()), child)
  }

  /** The expression of a plan built with `project`. */
  private def projected(plan: LogicalPlan): Expression = {
    plan.asInstanceOf[Project].projectList.head.asInstanceOf[Alias].child
  }

  private def rewrite(expression: Expression): Expression = {
    val result = InsertVariantCanonicalizationInExpressions(project(expression))
    assert(result.children == Seq(input))
    projected(result)
  }

  private def assertCanonicalEquality(expression: Expression): Unit = {
    val equalities = expression.collect { case equality @ Equality(_, _) => equality }
    assert(equalities.nonEmpty)
    equalities.foreach { equality =>
      assert(equality.children.forall(isCanonicalized(_)), equality.toString)
    }
  }

  test("canonicalize both equality operands and keep null-safe and negated forms") {
    val expressions = Seq(EqualTo(v, w), EqualNullSafe(v, w), Not(EqualTo(v, w)))
    expressions.foreach { expression =>
      val rewritten = rewrite(expression)
      assert(rewritten.getClass == expression.getClass)
      assert(rewritten.nullable == expression.nullable)
      assert(canonicalizations(rewritten) == Seq(CanonicalizeVariant(v), CanonicalizeVariant(w)))
    }
  }

  test("canonicalize the equality behind NULLIF, EQUAL_NULL, simple CASE and DECODE") {
    val expressions = Seq(
      new NullIf(v, w),
      new EqualNull(v, w),
      CaseKeyWhen(v, Seq(w, Literal(1), Literal(0))),
      Decode.createExpr(Seq(v, w, Literal(1), Literal(0))))
    expressions.foreach { expression =>
      val replaced = ReplaceExpressions(project(expression))
      assertCanonicalEquality(projected(InsertVariantCanonicalizationInExpressions(replaced)))
    }
  }

  test("keep a comparison inside its conditional branch") {
    val expression = If(Literal(false), EqualNullSafe(v, w), Literal(false))
    rewrite(expression) match {
      case If(Literal(false, BooleanType), equality: EqualNullSafe,
          Literal(false, BooleanType)) =>
        assertCanonicalEquality(equality)
      case other => fail(s"Unexpected expression: $other")
    }
  }

  test("canonicalize nested operands without changing their type or nullability") {
    val rewritten = rewrite(EqualTo(s, t)).asInstanceOf[EqualTo]
    assert(rewritten.left.dataType == nestedType)
    assert(rewritten.right.dataType == nestedType)
    assert(rewritten.left.nullable == s.nullable)
    assert(rewritten.right.nullable == t.nullable)
    assertCanonicalEquality(rewritten)
  }

  test("canonicalize the probe and every element of an IN list") {
    val expression = In(v, Seq(w, Literal.create(null, VariantType)))
    val rewritten = rewrite(expression).asInstanceOf[In]
    assert(rewritten.value == CanonicalizeVariant(v))
    assert(rewritten.list == Seq(CanonicalizeVariant(w), Literal.create(null, VariantType)))
    assert(rewritten.nullable == expression.nullable)
  }

  test("rebuild an INSET as an IN list without evaluating canonicalization") {
    // The malformed value would fail if the rule evaluated canonicalization itself.
    Seq(v, CanonicalizeVariant(v)).foreach { probe =>
      val rewritten = rewrite(InSet(probe, Set[Any](malformedVariant, null))).asInstanceOf[In]
      assert(rewritten.value == CanonicalizeVariant(v))
      assert(rewritten.list.length == 2)
      assert(rewritten.list.forall(isCanonicalized(_)))
      assert(rewritten.list.flatMap(_.collect {
        case Literal(value, VariantType) => value
      }).toSet == Set(malformedVariant, null))
    }
  }

  test("keep the hashed INSET lookup after constant folding and OptimizeIn") {
    val rawValues = Seq("1.0", "1.00", "2.0").map(json => Literal(variant(json), VariantType))
    withSQLConf(SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "1") {
      val inserted = InsertVariantCanonicalizationInExpressions(project(In(v, rawValues)))
      val optimized = OptimizeIn(ConstantFolding(inserted))
      val inset = projected(optimized).asInstanceOf[InSet]
      assert(inset.child == CanonicalizeVariant(v))
      assert(inset.hset == Set(variant("1"), variant("2")))

      // The values of the set are canonical already, so the set is kept when the rule runs
      // again. A raw probe, as a rule that replaces the probe would leave, is canonicalized.
      assert(InsertVariantCanonicalizationInExpressions(optimized) eq optimized)
      val rawProbe = project(inset.withNewChildren(Seq(w)))
      val rewritten = projected(InsertVariantCanonicalizationInExpressions(rawProbe))
        .asInstanceOf[InSet]
      assert(rewritten.child == CanonicalizeVariant(w))
      assert(rewritten.hset == inset.hset)
    }
  }

  test("leave a folded canonical literal alone when the rule runs again") {
    val literal = Literal(variant("1.0"), VariantType)
    Seq(EqualTo(v, literal), In(v, Seq(literal))).foreach { expression =>
      val folded = ConstantFolding(
        InsertVariantCanonicalizationInExpressions(project(expression)))
      val literals = projected(folded).collect { case Literal(value, VariantType) => value }
      assert(literals == Seq(variant("1")))
      assert(canonicalizations(folded) == Seq(CanonicalizeVariant(v)))
      assert(InsertVariantCanonicalizationInExpressions(folded) eq folded)
    }
  }

  private val collectionExpressions = Seq(
    ArrayContains(a, v),
    ArrayPosition(a, v),
    ArrayRemove(a, v),
    ArraysOverlap(a, b),
    ArrayDistinct(a),
    ArrayUnion(a, b),
    ArrayIntersect(a, b),
    ArrayExcept(a, b))

  collectionExpressions.foreach { expression =>
    test(s"canonicalize the inputs of ${expression.prettyName}") {
      val rewritten = rewrite(expression)
      assert(rewritten.getClass == expression.getClass)
      assert(rewritten.dataType == expression.dataType)
      assert(rewritten.nullable == expression.nullable)
      assert(rewritten.children.forall(isCanonicalized(_)))
      assert(rewritten.children.map(_.references) == expression.children.map(_.references))
    }
  }

  test("canonicalize the Variant inputs of a hash expression and keep the others") {
    val expressions = Seq(
      Murmur3Hash(Seq(v, s, i), 42),
      XxHash64(Seq(v, s, i), 42L),
      HiveHash(Seq(v, s, i)))
    expressions.foreach { expression =>
      val rewritten = rewrite(expression)
      assert(rewritten.getClass == expression.getClass)
      assert(rewritten.children.head == CanonicalizeVariant(v))
      assert(isCanonicalized(rewritten.children(1)))
      assert(rewritten.children.last == i)
    }
  }

  test("canonicalize an equality inside a lambda and keep the lambda variable") {
    val element = NamedLambdaVariable("element", VariantType, nullable = true)
    val expression = ArrayExists(a, LambdaFunction(EqualTo(element, v), Seq(element)))
    rewrite(expression) match {
      case ArrayExists(`a`, LambdaFunction(equality: EqualTo, Seq(argument), _), _) =>
        assert(argument == element)
        assert(equality == EqualTo(CanonicalizeVariant(element), CanonicalizeVariant(v)))
      case other => fail(s"Unexpected expression: $other")
    }
  }

  test("leave an IN subquery to the equalities of the join it becomes") {
    val rhs = LocalRelation(AttributeReference("key", VariantType)())
    val expression = InSubquery(Seq(v), ListQuery(rhs, numCols = 1))
    assert(rewrite(expression) == expression)
  }

  test("canonicalize equalities inside a subquery plan but not in its join condition") {
    // The join condition of a subquery stays as it is until a rewrite makes it a join.
    val mapping = EqualNullSafe(v, w)
    val scalar = rewrite(ScalarSubquery(project(EqualTo(v, w)), joinCond = Seq(mapping)))
      .asInstanceOf[ScalarSubquery]
    assert(scalar.joinCond == Seq(mapping))
    assertCanonicalEquality(projected(scalar.plan))

    val query = ListQuery(project(EqualTo(v, w)), numCols = 1, joinCond = Seq(mapping))
    val in = rewrite(InSubquery(Seq(EqualTo(v, w)), query)).asInstanceOf[InSubquery]
    assert(in.query.joinCond == Seq(mapping))
    assertCanonicalEquality(in.values.head)
    assertCanonicalEquality(projected(in.query.plan))
  }

  test("skip nested domain mappings until the domain joins are materialized") {
    val outerDomain = AttributeReference("outer_domain", VariantType)()
    val innerDomain = AttributeReference("inner_domain", VariantType)()
    val raw = Literal(variant("1.0"), VariantType)
    val scalar = project(EqualTo(raw, raw), LocalRelation(AttributeReference("n", IntegerType)()))
    val mapping = EqualNullSafe(innerDomain, outerDomain)
    val nested = DomainJoin(Seq(outerDomain), DomainJoin(Seq(innerDomain), scalar),
      LeftOuter, Some(mapping))
    val early = InsertVariantCanonicalizationInExpressions(nested).asInstanceOf[DomainJoin]
    // The mapping is skipped, a comparison that does not involve a domain attribute is not.
    assert(early.condition.contains(mapping))
    assert(canonicalizations(projected(early.child.asInstanceOf[DomainJoin].child)).size == 2)

    val materialized = DecorrelateInnerQuery.rewriteDomainJoins(
      input, early, Seq(EqualNullSafe(outerDomain, v)))
    assert(!materialized.exists(_.isInstanceOf[DomainJoin]))
    val late = InsertVariantCanonicalizationInExpressions(materialized)
    val joins = late.collect { case join: Join if join.condition.isDefined => join }
    assert(joins.nonEmpty)
    joins.foreach(join => assertCanonicalEquality(join.condition.get))
  }

  test("skip semi and anti join domain mappings until the domain joins are materialized") {
    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      val leftDomain = AttributeReference("left_domain", VariantType)()
      val rightDomain = AttributeReference("right_domain", VariantType)()
      val left = DomainJoin(Seq(leftDomain),
        LocalRelation(AttributeReference("left_n", IntegerType)()))
      val right = DomainJoin(Seq(rightDomain),
        LocalRelation(AttributeReference("right_n", IntegerType)()))
      val mapping = EqualNullSafe(leftDomain, rightDomain)
      val plan = Join(left, right, joinType, Some(mapping), JoinHint.NONE)
      val early = InsertVariantCanonicalizationInExpressions(plan).asInstanceOf[Join]
      assert(early.condition.contains(mapping))

      val materialized = DecorrelateInnerQuery.rewriteDomainJoins(
        input, early, Seq(EqualNullSafe(leftDomain, v)))
      assert(!materialized.exists(_.isInstanceOf[DomainJoin]))
      val late = InsertVariantCanonicalizationInExpressions(materialized).asInstanceOf[Join]
      assertCanonicalEquality(late.condition.get)
    }
  }

  test("leave an operand that a child already canonicalized untouched") {
    val canonical = Alias(CanonicalizeVariant(v), "canonical")()
    val child = Project(Seq(canonical, w), input)
    val plan = project(EqualTo(canonical.toAttribute, w), child)
    val rewritten = projected(InsertVariantCanonicalizationInExpressions(plan))

    assert(rewritten == EqualTo(canonical.toAttribute, CanonicalizeVariant(w)))
  }

  test("apply the rule twice without changing the plan again") {
    val expressions = collectionExpressions ++ Seq(
      EqualTo(v, w), EqualTo(s, t), In(v, Seq(w)), InSet(v, Set[Any](null)),
      XxHash64(Seq(s), 42L))
    expressions.foreach { expression =>
      val once = InsertVariantCanonicalizationInExpressions(project(expression))
      assert(InsertVariantCanonicalizationInExpressions(once) eq once)
    }
  }

  test("canonicalize conditional and lambda comparisons through the standalone hook") {
    val element = NamedLambdaVariable("element", VariantType, nullable = true)
    val expression = If(Literal(false),
      ArrayExists(a, LambdaFunction(EqualTo(element, v), Seq(element))), Literal(false))
    val rewritten = InsertVariantCanonicalizationInExpressions.canonicalizeExpression(expression)
    assertCanonicalEquality(rewritten)
    assert(rewritten.asInstanceOf[If].predicate == Literal(false))
    withSQLConf(enabledKey -> "false") {
      assert(InsertVariantCanonicalizationInExpressions.canonicalizeExpression(expression) eq
        expression)
    }
  }

  test("leave ordering comparisons, map keys and Variant-free inputs unchanged") {
    val expressions = Seq(
      GreaterThan(v, w),
      CreateMap(Seq(v, i)),
      ArrayCompact(a),
      EqualTo(i, Literal(1)),
      Murmur3Hash(Seq(i), 42))
    expressions.foreach { expression =>
      val plan = project(expression)
      assert(InsertVariantCanonicalizationInExpressions(plan) eq plan)
    }
  }

  // Aggregate functions that compare their inputs internally.

  private val equalityAggregates = Seq[AggregateFunction](
    CollectSet(v), CollectUnion(a), Mode(v), PandasMode(v), HyperLogLogPlusPlus(v))

  private def aggregate(function: AggregateFunction): Aggregate = {
    Aggregate(Nil, Seq(function.toAggregateExpression().as("result")), input)
  }

  private def window(function: AggregateFunction): Window = {
    val spec = WindowSpecDefinition(Nil, Nil,
      SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing))
    Window(Seq(WindowExpression(function.toAggregateExpression(), spec).as("result")),
      Nil, Nil, input)
  }

  private def aggregateExpressions(plan: LogicalPlan): Seq[AggregateExpression] = {
    plan.flatMap(_.expressions.flatMap(_.collect { case ae: AggregateExpression => ae }))
  }

  gridTest("canonicalize the argument of an aggregate that compares its inputs")(
      equalityAggregates) { function =>
    Seq(aggregate(function), window(function)).foreach { plan =>
      val rewritten = InsertVariantCanonicalizationInExpressions(plan)
      val argument = aggregateExpressions(rewritten).head.aggregateFunction.children.head

      // The argument is rewritten in place, so the plan keeps its shape and its output.
      assert(rewritten.children == Seq(input))
      assert(rewritten.output == plan.output)
      assert(argument.dataType == function.children.head.dataType)
      function match {
        case _: CollectUnion =>
          assert(isCanonicalized(argument))
          assert(argument.references == a.references)
        case _ => assert(argument == CanonicalizeVariant(v))
      }
      assert(InsertVariantCanonicalizationInExpressions(rewritten) eq rewritten)
    }
  }

  test("canonicalize nested Variants in an aggregate argument without changing its type") {
    val nestedArrayType = ArrayType(StructType(Seq(
      StructField("v", VariantType), StructField("values", ArrayType(VariantType)),
      StructField("i", IntegerType))))
    val nested = AttributeReference("nested", nestedArrayType)()
    val relation = LocalRelation(nested)
    val functions = Seq[AggregateFunction](CollectSet(nested), CollectUnion(nested),
      Mode(nested), PandasMode(nested), HyperLogLogPlusPlus(nested))
    val plan = Aggregate(Nil, functions.zipWithIndex.map { case (function, index) =>
      function.toAggregateExpression().as(s"result_$index")
    }, relation)
    val rewritten = InsertVariantCanonicalizationInExpressions(plan)

    assert(rewritten.children == Seq(relation))
    assert(rewritten.output == plan.output)
    aggregateExpressions(rewritten).foreach { expression =>
      val argument = expression.aggregateFunction.children.head
      assert(argument.dataType == nestedArrayType)
      assert(argument.nullable == nested.nullable)
      assert(canonicalizations(argument).size == 2)
    }
  }

  test("keep the canonicalization of a filtered aggregate argument inside the aggregate") {
    val filter = i > Literal(0)
    val struct = namedStruct(Literal("v"), v, Literal("i"), i)
    Seq[Expression](v, struct).foreach { argument =>
      val expression = CollectSet(argument)
        .toAggregateExpression(isDistinct = false, filter = Some(filter))
      val plan = Aggregate(Nil, Seq(expression.as("result")), input)
      val rewritten = InsertVariantCanonicalizationInExpressions(plan)
      val actual = aggregateExpressions(rewritten).head

      // A projection below the aggregate would canonicalize the rows the filter excludes.
      assert(rewritten.children == Seq(input))
      assert(actual.filter == Some(filter))
      assert(actual.mode == expression.mode)
      assert(actual.resultId == expression.resultId)
      val canonical = actual.aggregateFunction.children.head
      assert(canonical.dataType == argument.dataType)
      assert(canonicalizations(canonical).size == 1)
      // A struct that is not a plain column is evaluated once, through a common expression.
      assert(canonical.collect { case e if e == argument => e }.size == 1)
    }
  }

  test("leave an aggregate argument that a child already canonicalized untouched") {
    val projection = Project(Seq(Alias(CanonicalizeVariant(v), "canonical")()), input)
    val expression = CollectSet(projection.output.head).toAggregateExpression()
    val plan = Aggregate(Nil, Seq(expression.as("result")), projection)

    assert(InsertVariantCanonicalizationInExpressions(plan) eq plan)
  }

  test("leave other aggregates and Variant-free arguments unchanged") {
    val untouched = Seq[AggregateFunction](
      CollectList(v), Count(Seq(v)), CollectSet(i), Mode(i), PandasMode(i),
      HyperLogLogPlusPlus(i), CollectUnion(CreateArray(Seq(i))))
    untouched.foreach { function =>
      val plan = aggregate(function)
      assert(InsertVariantCanonicalizationInExpressions(plan) eq plan)
    }
  }

  test("leave every expression unchanged when the feature is disabled") {
    val subquery = ListQuery(project(EqualTo(v, w)), numCols = 1)
    val plans = Seq(
      project(EqualTo(v, w)),
      project(In(v, Seq(w))),
      project(InSubquery(Seq(EqualTo(v, w)), subquery)),
      aggregate(CollectSet(v)),
      window(CollectSet(v))) ++ collectionExpressions.map(project(_))
    withSQLConf(enabledKey -> "false") {
      plans.foreach { plan =>
        assert(InsertVariantCanonicalizationInExpressions(plan) eq plan)
      }
    }
  }

  // The tests below run the whole optimizer, to pin where the rule sits among the other rules.

  private val rows = Seq(InternalRow(null, 1), InternalRow(null, 2))

  test("canonicalize a comparison the query writes in Finish Analysis") {
    val finished = SimpleTestOptimizer.FinishAnalysis(Filter(EqualTo(v, w), input))

    // Only the Finish Analysis rules ran. That run is the one that comes before the rules that
    // evaluate inline tables and local relations.
    finished match {
      case Filter(condition, `input`) => assertCanonicalEquality(condition)
      case other => fail(s"Unexpected plan:\n$other")
    }
  }

  test("canonicalize the join equalities created for set operations and IN subqueries") {
    val left = LocalRelation(
      Seq(AttributeReference("left_v", VariantType)(),
        AttributeReference("left_i", IntegerType)()), rows)
    val right = LocalRelation(
      Seq(AttributeReference("right_v", VariantType)(),
        AttributeReference("right_i", IntegerType)()), rows)
    val in = InSubquery(Seq(left.output.head),
      ListQuery(Project(Seq(right.output.head), right), numCols = 1))
    // The plan, the join it becomes and the number of Variant equalities in the join condition.
    // NOT IN compares twice: `l = r OR isnull(l = r)`.
    val cases = Seq(
      (Intersect(left, right, isAll = false), LeftSemi, 1),
      (Except(left, right, isAll = false), LeftAnti, 1),
      (Filter(in, left), LeftSemi, 1),
      (Filter(Not(in), left), LeftAnti, 2))

    cases.foreach { case (plan, joinType, equalityCount) =>
      val optimized = optimize(plan)
      val joins = optimized.collect { case join: Join => join }
      assert(joins.map(_.joinType) == Seq(joinType), s"Unexpected plan:\n$optimized")
      val equalities = joins.head.condition.toSeq.flatMap(_.collect {
        case equality @ Equality(key, _) if key.dataType == VariantType => equality
      })
      assert(equalities.size == equalityCount, s"Unexpected plan:\n$optimized")
      equalities.foreach { equality =>
        assert(equality.children == Seq(
          CanonicalizeVariant(left.output.head), CanonicalizeVariant(right.output.head)))
      }
      // The rule runs more than once, so make sure nothing is canonicalized twice.
      assert(canonicalizations(optimized).forall(c => canonicalizations(c.child).isEmpty))
    }
  }

  test("canonicalize a set-operation equality before a constant operand is propagated") {
    val constant = Project(
      Seq(Alias(Literal(variant("1.0"), VariantType), "c")()), OneRowRelation())
    val right = LocalRelation(
      Seq(AttributeReference("right_v", VariantType)()), Seq(InternalRow(null), InternalRow(null)))
    val optimized = optimize(Intersect(constant, right, isAll = false))

    // "Replace Operators" turns the Intersect into a join on `c <=> right_v`, and operator
    // optimization then replaces `c` by its literal. The rule runs in between, so the literal
    // is canonicalized and folded. Running only afterwards would be too late: a comparison of
    // two constants would already have been folded on the raw values.
    val comparisons = optimized.flatMap(_.expressions.flatMap(_.collect {
      case comparison: EqualNullSafe => comparison
    }))
    assert(comparisons == Seq(EqualNullSafe(
      Literal(variant("1"), VariantType), CanonicalizeVariant(right.output.head))),
      s"Unexpected plan:\n$optimized")
  }

  test("fold the canonicalization of a literal operand") {
    val relation = LocalRelation(Seq(v), Seq(InternalRow(null), InternalRow(null)))
    val plan = Filter(EqualTo(v, Literal(variant("1.0"), VariantType)), relation)
    val optimized = optimize(plan)

    // The rule also runs before constant folding, so a literal operand is canonicalized once,
    // at planning time, and not for every row.
    val comparisons = optimized.flatMap(_.expressions.flatMap(_.collect {
      case comparison: EqualTo => comparison
    }))
    assert(comparisons == Seq(EqualTo(
      CanonicalizeVariant(v), Literal(variant("1"), VariantType))),
      s"Unexpected plan:\n$optimized")
  }

  test("canonicalize collect_set when the optimizer eliminates DISTINCT") {
    val relation = LocalRelation(Seq(v, i), rows)
    val expression = CollectSet(v).toAggregateExpression(isDistinct = true)
    val plan = Aggregate(Nil, Seq(expression.as("result")), relation)
    val actual = aggregateExpressions(SimpleTestOptimizer.execute(plan)).head

    assert(!actual.isDistinct)
    assert(actual.aggregateFunction == CollectSet(CanonicalizeVariant(v)))
  }

  test("produce the same plan for a query without Variant with the feature on and off") {
    val relation = LocalRelation(
      Seq(AttributeReference("x", IntegerType)(), AttributeReference("y", IntegerType)(),
        AttributeReference("z", IntegerType)()),
      Seq(InternalRow(1, 2, 3), InternalRow(4, 5, 6)))
    val Seq(x, y, z) = relation.output
    val other = LocalRelation(relation.output.map(_.newInstance()), relation.data)
    val order = Seq(SortOrder(y, Ascending))
    val rank = WindowExpression(Rank(Seq(y)), WindowSpecDefinition(Seq(x), order,
      SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow))).as("r")
    val sum = WindowExpression(Sum(z).toAggregateExpression(), WindowSpecDefinition(Seq(x), Nil,
      SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing))).as("s")
    val plans = Seq(
      // CollapseWindow merges the two windows and leaves the sum with its own, empty order.
      Window(Seq(sum), Seq(x), Nil, Window(Seq(rank), Seq(x), order, relation)),
      Aggregate(Seq(x), Seq(x, countDistinct(y).as("c1"), countDistinct(z).as("c2")), relation),
      Intersect(relation, other, isAll = false),
      Filter(InSubquery(Seq(x),
        ListQuery(Project(Seq(other.output.head), other), numCols = 1)), relation),
      RepartitionByExpression(Seq(x), relation, Some(3)))

    plans.foreach { plan =>
      val enabled = SimpleTestOptimizer.execute(plan)
      val disabled = withSQLConf(enabledKey -> "false") {
        SimpleTestOptimizer.execute(plan)
      }
      comparePlans(enabled, disabled)
    }
  }
}
