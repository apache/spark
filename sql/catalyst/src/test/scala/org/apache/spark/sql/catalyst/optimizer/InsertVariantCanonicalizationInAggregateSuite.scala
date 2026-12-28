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
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, CollectList, CollectSet, CollectUnion, Count, HyperLogLogPlusPlus, Mode, PandasMode}
import org.apache.spark.sql.catalyst.expressions.variant.{CanonicalizeVariant, IsValidVariant, ParseJson, SchemaOfVariant, VariantGet}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

class InsertVariantCanonicalizationInAggregateSuite extends VariantCanonicalizationTestBase {
  import InsertVariantCanonicalization.{canonicalizeVariantsRecursively, isCanonicalized, variantTypeExistsRecursively}

  private val input = LocalRelation(
    AttributeReference("v", VariantType)(),
    Symbol("i").int)
  private val variantAttribute = input.output.head
  private val intAttribute = input.output.last
  // Two rows, so the optimizer does not treat an aggregate over the relation as redundant.
  private val rows = Seq(InternalRow(null, 1), InternalRow(null, 2))

  private val groupingAliasName = "_groupingvariantcanonicalization"
  private val distinctAliasName = "_distinctvariantcanonicalization"

  private def aliasesNamed(plan: LogicalPlan, name: String): Seq[Alias] = {
    plan.flatMap { node =>
      node.expressions.flatMap(_.collect {
        case alias @ Alias(_, aliasName) if aliasName == name => alias
      })
    }
  }

  private def projects(plan: LogicalPlan): Seq[Project] = plan.collect { case p: Project => p }

  private def distinctArguments(plan: Aggregate): Seq[Expression] = {
    plan.aggregateExpressions.flatMap(_.collect {
      case expression: AggregateExpression if expression.isDistinct =>
        expression.aggregateFunction.children
    }).flatten
  }

  /** Follows `attribute` down the plan and checks that a canonicalization computes it. */
  private def isComputedByCanonicalization(attribute: Attribute, plan: LogicalPlan): Boolean = {
    val producers = plan match {
      case p: Project => p.projectList
      case a: Aggregate => a.aggregateExpressions
      case _ => Nil
    }
    producers.collectFirst { case a: Alias if a.exprId == attribute.exprId => a.child } match {
      case Some(source: Attribute) =>
        plan.children.exists(isComputedByCanonicalization(source, _))
      case Some(expression) => canonicalizations(expression).nonEmpty
      case None => plan.children.exists(isComputedByCanonicalization(attribute, _))
    }
  }

  /** Every Variant grouping key in the plan must be computed by a canonicalization. */
  private def assertCanonicalGroupingKeys(plan: LogicalPlan): Unit = {
    val aggregates = plan.collect {
      case aggregate: Aggregate
          if aggregate.groupingExpressions.exists(variantTypeExistsRecursively) => aggregate
    }
    assert(aggregates.nonEmpty, s"Missing aggregate with a Variant grouping key:\n$plan")
    aggregates.foreach { aggregate =>
      aggregate.groupingExpressions.filter(variantTypeExistsRecursively).foreach {
        case key: Attribute =>
          assert(isComputedByCanonicalization(key, aggregate.child),
            s"Raw grouping key $key in:\n$plan")
        case key =>
          assert(canonicalizations(key).nonEmpty, s"Raw grouping key $key in:\n$plan")
      }
    }
    assertReferencesResolved(plan)
  }

  test("canonicalize a Variant grouping key in a projection below the aggregate") {
    val plan = Aggregate(
      Seq(variantAttribute),
      Seq(variantAttribute, count(intAttribute).as("count")),
      input)
    val rewritten = InsertVariantCanonicalizationInAggregate(plan)

    // The aggregate keeps its output attributes, so references above it stay valid.
    assert(rewritten.output == plan.output)
    assertReferencesResolved(rewritten)
    val groupingAliases = aliasesNamed(rewritten, groupingAliasName)
    assert(groupingAliases.size == 1)
    assert(groupingAliases.head.child == CanonicalizeVariant(variantAttribute))
    rewritten match {
      case Aggregate(
          Seq(groupingKey: Attribute),
          Seq(keyOutput @ Alias(keyReference: Attribute, "v"), _),
          Project(projectList, `input`), _) =>
        assert(groupingKey == groupingAliases.head.toAttribute)
        assert(keyReference == groupingKey)
        assert(keyOutput.exprId == variantAttribute.exprId)
        // The projection passes on only what the aggregate still reads: the counted column,
        // but not the original key.
        assert(projectList == Seq(intAttribute, groupingAliases.head))
      case other =>
        fail(s"Unexpected plan:\n$other")
    }
  }

  test("keep the name, qualifier and metadata of a grouping key") {
    val metadata = new MetadataBuilder().putString("comment", "key").build()
    val key = AttributeReference("k", VariantType, metadata = metadata)(qualifier = Seq("t"))
    val plan = Aggregate(Seq(key), Seq(key), LocalRelation(key))
    val rewritten = InsertVariantCanonicalizationInAggregate(plan)

    assert(rewritten.output == plan.output)
    assert(rewritten.output.head.qualifier == key.qualifier)
    assert(aliasesNamed(rewritten, groupingAliasName).head.metadata == metadata)
  }

  test("canonicalize an extraction grouping expression pulled out of the aggregate") {
    val extraction = VariantGet(
      variantAttribute, Literal("$.a"), VariantType, failOnError = true, Some("UTC"))
    val plan = Aggregate(
      Seq(extraction),
      Seq(extraction.as("a"), count(intAttribute).as("count")),
      input)
    val pulledOut = PullOutGroupingExpressions(plan)
    val rewritten = InsertVariantCanonicalizationInAggregate(pulledOut)

    assert(rewritten.output == pulledOut.output)
    assertReferencesResolved(rewritten)
    val pulledOutAliases = aliasesNamed(rewritten, "_groupingexpression")
    val groupingAliases = aliasesNamed(rewritten, groupingAliasName)
    assert(pulledOutAliases.size == 1)
    assert(groupingAliases.size == 1)
    assert(pulledOutAliases.head.child == extraction)
    assert(groupingAliases.head.child == CanonicalizeVariant(pulledOutAliases.head.toAttribute))

    // The new projection sits on top of the one that computes the extraction. It passes on the
    // counted column, and the pulled-out key is read by the canonicalization alone.
    assert(projects(rewritten).size == 2)
    assert(projects(rewritten).head.projectList == Seq(intAttribute, groupingAliases.head))
  }

  test("leave a grouping expression that reads the Variant key as written") {
    val text = Cast(variantAttribute, StringType)
    val plan = Aggregate(
      Seq(variantAttribute, text),
      Seq(variantAttribute, text.as("text")),
      input)
    val rewritten = InsertVariantCanonicalizationInAggregate(plan).asInstanceOf[Aggregate]

    assertReferencesResolved(rewritten)
    val groupingAlias = aliasesNamed(rewritten, groupingAliasName).head
    // Only the Variant key is canonicalized. The other key is still grouped by as written, so
    // the output that repeats it has to stay as written too.
    assert(rewritten.groupingExpressions == Seq(groupingAlias.toAttribute, text))
    assert(rewritten.aggregateExpressions.last.asInstanceOf[Alias].child == text)
  }

  test("leave a grouping key that the child already canonicalized untouched") {
    val alias = Alias(CanonicalizeVariant(variantAttribute), "canonical")()
    val key = alias.toAttribute
    val plan = Aggregate(Seq(key), Seq(key), Project(Seq(alias), input))

    // The analyzer still rejects Variant grouping keys until SPARK-60339.
    comparePlans(InsertVariantCanonicalizationInAggregate(plan), plan, checkAnalysis = false)
  }

  test("reuse the grouping canonicalization for an identical distinct argument") {
    val plan = Aggregate(
      Seq(variantAttribute),
      Seq(variantAttribute, countDistinct(variantAttribute).as("count")),
      input)
    val rewritten = InsertVariantCanonicalizationInAggregate(plan)

    assertReferencesResolved(rewritten)
    val groupingAliases = aliasesNamed(rewritten, groupingAliasName)
    assert(groupingAliases.size == 1)
    assert(aliasesNamed(rewritten, distinctAliasName).isEmpty)
    assert(projects(rewritten).size == 1)
    rewritten match {
      case aggregate @ Aggregate(Seq(groupingKey), _, _, _) =>
        assert(groupingKey == groupingAliases.head.toAttribute)
        assert(distinctArguments(aggregate) == Seq(groupingKey))
      case other =>
        fail(s"Unexpected plan:\n$other")
    }
  }

  test("substitute the canonicalized key only outside aggregate functions") {
    val extraction = VariantGet(
      variantAttribute, Literal("$.a"), VariantType, failOnError = true, Some("UTC"))
    val extractionAlias = extraction.as("a")
    val countAlias = count(variantAttribute).as("count")
    val plan = Aggregate(Seq(variantAttribute), Seq(extractionAlias, countAlias), input)
    val rewritten = InsertVariantCanonicalizationInAggregate(plan)

    assertReferencesResolved(rewritten)
    rewritten match {
      case Aggregate(
          Seq(groupingKey: Attribute),
          Seq(extractionOutput, countOutput),
          Project(projectList, `input`), _) =>
        // Aliased outputs keep their expression IDs.
        assert(Seq(extractionOutput, countOutput).map(_.exprId) ==
          Seq(extractionAlias.exprId, countAlias.exprId))
        // An expression outside an aggregate function has to reference the grouping key.
        assert(extractionOutput.collectFirst { case g: VariantGet => g.child } ==
          Some(groupingKey))
        assert(!extractionOutput.references.contains(variantAttribute))
        // An aggregate function keeps reading the original values.
        assert(countOutput.references.contains(variantAttribute))
        assert(!countOutput.references.contains(groupingKey))
        // So the projection passes on the original key next to the canonicalized one.
        assert(projectList.map(_.toAttribute) == Seq(variantAttribute, groupingKey))
      case other =>
        fail(s"Unexpected plan:\n$other")
    }
  }

  test("keep the FILTER of a distinct aggregate reading the original values") {
    // The optimizer splits a filtered distinct aggregate before this rule runs, so this shape
    // only reaches the rule in a hand-built plan.
    val filter = IsNull(variantAttribute)
    val plan = Aggregate(
      Seq(variantAttribute),
      Seq(variantAttribute, countDistinctWithFilter(filter, variantAttribute).as("count")),
      input)
    val rewritten = InsertVariantCanonicalizationInAggregate(plan).asInstanceOf[Aggregate]

    assertReferencesResolved(rewritten)
    val groupingKey = aliasesNamed(rewritten, groupingAliasName).head.toAttribute
    assert(distinctArguments(rewritten) == Seq(groupingKey))
    val filters = rewritten.aggregateExpressions.flatMap(_.collect {
      case expression: AggregateExpression => expression.filter
    }).flatten
    assert(filters == Seq(filter))
  }

  test("canonicalize a distinct argument without grouping keys") {
    val plan = Aggregate(Nil, Seq(countDistinct(variantAttribute).as("count")), input)
    val rewritten = InsertVariantCanonicalizationInAggregate(plan)

    assert(rewritten.output == plan.output)
    assertReferencesResolved(rewritten)
    val distinctAliases = aliasesNamed(rewritten, distinctAliasName)
    assert(distinctAliases.size == 1)
    assert(distinctAliases.head.child == CanonicalizeVariant(variantAttribute))
    rewritten match {
      case aggregate @ Aggregate(Nil, Seq(Alias(_, "count")), Project(_, `input`), _) =>
        assert(distinctArguments(aggregate) == Seq(distinctAliases.head.toAttribute))
      case other =>
        fail(s"Unexpected plan:\n$other")
    }
  }

  test("share one canonicalization between distinct aggregates over the same argument") {
    val plan = Aggregate(
      Nil,
      Seq(
        countDistinct(variantAttribute).as("c1"),
        countDistinct(variantAttribute, intAttribute).as("c2")),
      input)
    val rewritten = InsertVariantCanonicalizationInAggregate(plan).asInstanceOf[Aggregate]

    assertReferencesResolved(rewritten)
    val distinctAliases = aliasesNamed(rewritten, distinctAliasName)
    assert(distinctAliases.size == 1)
    assert(projects(rewritten).size == 1)
    assert(distinctArguments(rewritten) ==
      Seq(distinctAliases.head.toAttribute, distinctAliases.head.toAttribute, intAttribute))
  }

  test("leave a constant distinct argument alone") {
    val constant = Literal(variant("1"), VariantType)
    val plan = Aggregate(
      Nil,
      Seq(
        countDistinct(variantAttribute).as("c1"),
        countDistinct(variantAttribute, constant).as("c2")),
      input)
    val rewritten = InsertVariantCanonicalizationInAggregate(plan).asInstanceOf[Aggregate]

    // The planner ignores constants when it forms the distinct group. Turning this one into a
    // column would split the single distinct group of the aggregate into two.
    val distinctAliases = aliasesNamed(rewritten, distinctAliasName)
    assert(distinctAliases.size == 1)
    assert(distinctArguments(rewritten) ==
      Seq(distinctAliases.head.toAttribute, distinctAliases.head.toAttribute, constant))
  }

  test("canonicalize a struct distinct argument through a common expression") {
    val struct = namedStruct(Literal("v"), variantAttribute, Literal("i"), intAttribute)
    val plan = Aggregate(Nil, Seq(countDistinct(struct).as("count")), input)
    val rewritten = InsertVariantCanonicalizationInAggregate(plan)

    assertReferencesResolved(rewritten)
    assert(projects(rewritten).size == 1)
    val distinctAliases = aliasesNamed(rewritten, distinctAliasName)
    assert(distinctAliases.size == 1)
    // The struct is rebuilt from a common expression, so the original expression is evaluated
    // once, and only its Variant field is canonicalized.
    distinctAliases.head.child match {
      case KnownVariantCanonicalized(With(rebuilt: CreateNamedStruct, Seq(definition))) =>
        assert(definition.child == struct)
        assert(canonicalizations(rebuilt).size == 1)
      case other =>
        fail(s"Unexpected expression:\n$other")
    }
  }

  test("leave a distinct argument that is already canonical untouched") {
    val struct = namedStruct(Literal("v"), variantAttribute, Literal("i"), intAttribute)
    val plan = Aggregate(
      Nil, Seq(countDistinct(canonicalizeVariantsRecursively(struct)).as("count")), input)

    comparePlans(InsertVariantCanonicalizationInAggregate(plan), plan)
  }

  test("canonicalize Variants nested in struct, array and map grouping keys") {
    val nestedInput = LocalRelation(
      Symbol("s").struct(StructType(Seq(
        StructField("a", VariantType), StructField("b", IntegerType)))),
      Symbol("arr").array(VariantType),
      Symbol("m").map(StringType, VariantType))
    val Seq(structAttribute, arrayAttribute, mapAttribute) = nestedInput.output
    val plan = Aggregate(nestedInput.output, nestedInput.output, nestedInput)
    val rewritten = InsertVariantCanonicalizationInAggregate(plan)

    assert(rewritten.output == plan.output)
    assertReferencesResolved(rewritten)
    val groupingAliases = aliasesNamed(rewritten, groupingAliasName)
    assert(groupingAliases.size == 3)
    groupingAliases.map(_.child) match {
      case Seq(
          KnownVariantCanonicalized(
            If(IsNull(`structAttribute`), Literal(null, _), struct: CreateNamedStruct)),
          KnownVariantCanonicalized(
            ArrayTransform(`arrayAttribute`, LambdaFunction(arrayBody, _, _))),
          KnownVariantCanonicalized(
            TransformValues(`mapAttribute`, LambdaFunction(mapBody, _, _)))) =>
        assert(struct.valExprs == Seq(
          CanonicalizeVariant(GetStructField(structAttribute, 0, Some("a"))),
          GetStructField(structAttribute, 1, Some("b"))))
        assert(arrayBody.isInstanceOf[CanonicalizeVariant])
        assert(mapBody.isInstanceOf[CanonicalizeVariant])
      case other =>
        fail(s"Unexpected canonicalization expressions:\n${other.mkString("\n")}")
    }
  }

  test("apply the rule twice without adding a second projection") {
    val plan = Aggregate(
      Seq(variantAttribute),
      Seq(variantAttribute, countDistinct(variantAttribute, intAttribute).as("count")),
      input)
    val once = InsertVariantCanonicalizationInAggregate(plan)

    assert(projects(once).size == 1)
    // The analyzer still rejects Variant grouping keys until SPARK-60339.
    comparePlans(InsertVariantCanonicalizationInAggregate(once), once, checkAnalysis = false)
  }

  test("leave scalar extractions from a Variant untouched") {
    val extraction = VariantGet(
      variantAttribute, Literal("$.a"), IntegerType, failOnError = true, Some("UTC"))
    val plan = PullOutGroupingExpressions(Aggregate(
      Seq(extraction),
      Seq(extraction.as("a"), countDistinct(extraction).as("count")),
      input))

    assert(InsertVariantCanonicalizationInAggregate(plan) eq plan)
  }

  test("leave aggregates without Variant keys or distinct arguments untouched") {
    val plan = Aggregate(
      Seq(intAttribute),
      Seq(intAttribute, count(variantAttribute).as("count")),
      input)

    assert(InsertVariantCanonicalizationInAggregate(plan) eq plan)
  }

  test("leave Variant-free aggregates untouched when another aggregate needs rewriting") {
    val scalarInput = LocalRelation(Symbol("j").int)
    val scalarAggregate = Aggregate(
      Nil,
      Seq(count(scalarInput.output.head).as("count")),
      scalarInput)
    val variantAggregate = Aggregate(
      Nil,
      Seq(countDistinct(variantAttribute).as("count")),
      input)

    InsertVariantCanonicalizationInAggregate(Union(Seq(scalarAggregate, variantAggregate))) match {
      case Union(Seq(rewrittenScalarAggregate, rewrittenVariantAggregate), _, _) =>
        assert(rewrittenScalarAggregate eq scalarAggregate)
        assert(projects(rewrittenVariantAggregate).size == 1)
      case other =>
        fail(s"Unexpected plan:\n$other")
    }
  }

  test("leave aggregates unchanged when the feature is disabled") {
    val plan = Aggregate(
      Seq(variantAttribute),
      Seq(variantAttribute, countDistinct(variantAttribute).as("count")),
      input)

    withSQLConf(enabledKey -> "false") {
      assert(InsertVariantCanonicalizationInAggregate(plan) eq plan)
    }
  }

  // Aggregate functions that compare their inputs internally.

  private val variantArray = AttributeReference("a", ArrayType(VariantType))()
  private val functionInput = LocalRelation(variantAttribute, variantArray, intAttribute)
  private val equalityAggregates = Seq[AggregateFunction](
    CollectSet(variantAttribute), CollectUnion(variantArray), Mode(variantAttribute),
    PandasMode(variantAttribute), HyperLogLogPlusPlus(variantAttribute))

  private def aggregate(function: AggregateFunction): Aggregate = {
    Aggregate(Nil, Seq(function.toAggregateExpression().as("result")), functionInput)
  }

  private def window(function: AggregateFunction): Window = {
    val spec = WindowSpecDefinition(Nil, Nil,
      SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing))
    Window(Seq(WindowExpression(function.toAggregateExpression(), spec).as("result")),
      Nil, Nil, functionInput)
  }

  private def aggregateExpressions(plan: LogicalPlan): Seq[AggregateExpression] = {
    plan.flatMap(_.expressions.flatMap(_.collect { case ae: AggregateExpression => ae }))
  }

  equalityAggregates.foreach { function =>
    test(s"canonicalize the argument of ${function.prettyName}") {
      Seq(aggregate(function), window(function)).foreach { plan =>
        val rewritten = InsertVariantCanonicalizationInAggregate(plan)
        val argument = aggregateExpressions(rewritten).head.aggregateFunction.children.head

        // The argument is rewritten in place, so the plan keeps its shape and its output.
        assert(rewritten.children == Seq(functionInput))
        assert(rewritten.output == plan.output)
        assert(argument.dataType == function.children.head.dataType)
        function match {
          case _: CollectUnion =>
            assert(isCanonicalized(argument))
            assert(argument.references == variantArray.references)
          case _ => assert(argument == CanonicalizeVariant(variantAttribute))
        }
        assert(InsertVariantCanonicalizationInAggregate(rewritten) eq rewritten)
      }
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
    val rewritten = InsertVariantCanonicalizationInAggregate(plan)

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
    val filter = intAttribute > Literal(0)
    val struct = namedStruct(Literal("v"), variantAttribute, Literal("i"), intAttribute)
    Seq[Expression](variantAttribute, struct).foreach { argument =>
      val expression = CollectSet(argument)
        .toAggregateExpression(isDistinct = false, filter = Some(filter))
      val plan = Aggregate(Nil, Seq(expression.as("result")), input)
      val rewritten = InsertVariantCanonicalizationInAggregate(plan)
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
    val canonical = Alias(CanonicalizeVariant(variantAttribute), "canonical")()
    val projection = Project(Seq(canonical), input)
    val expression = CollectSet(canonical.toAttribute).toAggregateExpression()
    val plan = Aggregate(Nil, Seq(expression.as("result")), projection)

    assert(InsertVariantCanonicalizationInAggregate(plan) eq plan)
  }

  test("leave a constant argument as it is written, except the array of collect_union") {
    val constant = Literal(variant("1.0"), VariantType)
    val functions = Seq[AggregateFunction](
      CollectSet(constant), Mode(constant), PandasMode(constant), HyperLogLogPlusPlus(constant))
    functions.foreach { function =>
      Seq(aggregate(function), window(function)).foreach { plan =>
        assert(InsertVariantCanonicalizationInAggregate(plan) eq plan)
      }
    }

    // collect_union compares the elements of each array with each other.
    val array = CreateArray(Seq(constant, Literal(variant("1"), VariantType)))
    val rewritten = InsertVariantCanonicalizationInAggregate(aggregate(CollectUnion(array)))
    val argument = aggregateExpressions(rewritten).head.aggregateFunction.children.head
    assert(argument.dataType == array.dataType)
    assert(isCanonicalized(argument))
    assert(canonicalizations(argument).size == 1)
  }

  test("leave other aggregate functions and Variant-free arguments unchanged") {
    val untouched = Seq[AggregateFunction](
      CollectList(variantAttribute), Count(Seq(variantAttribute)), CollectSet(intAttribute),
      Mode(intAttribute), PandasMode(intAttribute), HyperLogLogPlusPlus(intAttribute),
      CollectUnion(CreateArray(Seq(intAttribute))))
    untouched.foreach { function =>
      val plan = aggregate(function)
      assert(InsertVariantCanonicalizationInAggregate(plan) eq plan)
    }
  }

  test("leave every aggregate argument unchanged when the feature is disabled") {
    withSQLConf(enabledKey -> "false") {
      equalityAggregates.foreach { function =>
        Seq(aggregate(function), window(function)).foreach { plan =>
          assert(InsertVariantCanonicalizationInAggregate(plan) eq plan)
        }
      }
    }
  }

  // The tests below run the whole optimizer, to pin where the rule sits among the other rules.

  test("canonicalize the aggregates created for DISTINCT, deduplication and set operations") {
    val left = LocalRelation(input.output, rows)
    val right = LocalRelation(input.output.map(_.newInstance()), rows)
    val plans = Seq(
      Distinct(left),
      Distinct(Union(left, right)),
      Deduplicate(Seq(variantAttribute), left),
      Intersect(left, right, isAll = true),
      Except(left, right, isAll = true))

    plans.foreach { plan =>
      val optimized = optimize(plan)
      assert(optimized.schema == plan.schema)
      assertCanonicalGroupingKeys(optimized)
    }
  }

  test("canonicalize the grouping keys a split distinct aggregate gets") {
    val plan = Aggregate(
      Nil,
      Seq(
        countDistinctWithFilter(intAttribute > 0, variantAttribute).as("filtered"),
        countDistinct(intAttribute).as("other")),
      LocalRelation(input.output, rows))
    val optimized = optimize(plan)

    // RewriteDistinctAggregates runs before the rule. It splits filtered and multiple distinct
    // aggregates into an Expand with two Aggregates, where a distinct argument is a grouping
    // key of the lower one.
    assert(optimized.output == plan.output)
    assert(optimized.exists(_.isInstanceOf[Expand]), s"Unexpected plan:\n$optimized")
    assert(optimized.collect { case a: Aggregate => a }.flatMap(distinctArguments).isEmpty)
    assertCanonicalGroupingKeys(optimized)
  }

  test("canonicalize domain grouping keys created during the late subquery rewrite") {
    val outer = LocalRelation(input.output, rows)
    val innerAttribute = AttributeReference("inner_i", IntegerType)()
    val inner = LocalRelation(Seq(innerAttribute), Seq(InternalRow(1), InternalRow(2)))
    val domainAttribute = variantAttribute.newInstance()
    // Start after decorrelation: the analyzer still rejects correlated Variant comparisons.
    // RewritePredicateSubquery turns this placeholder into a new grouping Aggregate.
    val subquery = Project(Seq(innerAttribute, domainAttribute),
      DomainJoin(Seq(domainAttribute), inner))
    val query = ListQuery(subquery, numCols = 1,
      joinCond = Seq(EqualNullSafe(domainAttribute, variantAttribute)))
    val optimized = optimize(Filter(InSubquery(Seq(intAttribute), query), outer))

    assert(!optimized.exists(_.isInstanceOf[DomainJoin]), s"Unexpected plan:\n$optimized")
    assertCanonicalGroupingKeys(optimized)
  }

  test("add nothing once the optimizer has dropped DISTINCT over a single row") {
    val json = AttributeReference("json", StringType)()
    val relation = LocalRelation(Seq(json), Seq(InternalRow(UTF8String.fromString("bad"))))
    val argument = namedStruct(Literal("v"), ParseJson(json))
    val plan = Aggregate(Nil, Seq(countDistinct(argument).as("count")), relation)
    val optimized = SimpleTestOptimizer.execute(plan)

    // OptimizeOneRowPlan runs before the rule, so there is no distinct argument left.
    assert(canonicalizations(optimized).isEmpty)
    withSQLConf(enabledKey -> "false") {
      comparePlans(optimized, SimpleTestOptimizer.execute(plan))
    }
  }

  test("canonicalize collect_set when the optimizer eliminates DISTINCT") {
    val relation = LocalRelation(input.output, rows)
    val expression = CollectSet(variantAttribute).toAggregateExpression(isDistinct = true)
    val plan = Aggregate(Nil, Seq(expression.as("result")), relation)
    val actual = aggregateExpressions(SimpleTestOptimizer.execute(plan)).head

    assert(!actual.isDistinct)
    assert(actual.aggregateFunction == CollectSet(CanonicalizeVariant(variantAttribute)))
  }

  test("canonicalize a filtered argument above the Expand of a split distinct aggregate") {
    val collected = CollectSet(variantAttribute)
      .toAggregateExpression(isDistinct = false, filter = Some(IsValidVariant(variantAttribute)))
    val plan = Aggregate(
      Nil,
      Seq(
        countDistinctWithFilter(intAttribute > 0, intAttribute).as("count"),
        collected.as("set")),
      LocalRelation(input.output, rows))
    val optimized = optimize(plan)

    // RewriteDistinctAggregates runs before the rule. It moves the argument of collect_set into
    // an Expand, which evaluates it for every row, and leaves the filter in the Aggregate above.
    // The Expand has to pass the Variant on as it is, because the filter may exclude the row.
    val expands = optimized.collect { case expand: Expand => expand }
    assert(expands.size == 1, s"Unexpected plan:\n$optimized")
    assert(canonicalizations(expands.head).isEmpty, s"Unexpected plan:\n$optimized")
    val sets = aggregateExpressions(optimized)
      .filter(_.aggregateFunction.isInstanceOf[CollectSet])
    assert(sets.size == 1, s"Unexpected plan:\n$optimized")
    assert(sets.head.filter.isDefined)
    assert(canonicalizations(sets.head.aggregateFunction).size == 1)
    assert(canonicalizations(optimized).size == 1)
  }

  test("canonicalize the argument of a split distinct aggregate that compares its inputs once") {
    val relation = LocalRelation(
      Seq(variantArray, intAttribute), Seq(InternalRow(null, 1), InternalRow(null, 2)))
    val plan = Aggregate(
      Nil,
      Seq(
        CollectUnion(variantArray).toAggregateExpression(isDistinct = true).as("union"),
        countDistinct(intAttribute).as("count")),
      relation)
    val optimized = optimize(plan)

    // RewriteDistinctAggregates runs before the rule. It makes the argument of collect_union a
    // grouping key of the lower Aggregate, which the rule canonicalizes. collect_union reads that
    // key in the upper Aggregate, so it must not canonicalize it a second time.
    assert(optimized.output == plan.output)
    assert(optimized.exists(_.isInstanceOf[Expand]), s"Unexpected plan:\n$optimized")
    assertCanonicalGroupingKeys(optimized)
    val unions = aggregateExpressions(optimized)
      .filter(_.aggregateFunction.isInstanceOf[CollectUnion])
    assert(unions.size == 1, s"Unexpected plan:\n$optimized")
    assert(canonicalizations(unions.head.aggregateFunction).isEmpty,
      s"Unexpected plan:\n$optimized")
    assert(canonicalizations(optimized).size == 1, s"Unexpected plan:\n$optimized")
  }

  test("plan an aggregate that reads no row over a constant that cannot be canonicalized") {
    // Canonicalizing this constant while planning would fail the query.
    val constant = Literal(malformedVariant, VariantType)
    val filtered = CollectSet(constant)
      .toAggregateExpression(isDistinct = false, filter = Some(Literal(false)))
    val plans = Seq(
      Aggregate(Nil, Seq(filtered.as("result")), LocalRelation(input.output, rows)),
      Aggregate(Nil, Seq(CollectSet(constant).toAggregateExpression().as("result")), input))

    plans.foreach { plan =>
      assert(canonicalizations(SimpleTestOptimizer.execute(plan)).isEmpty)
    }
  }

  test("share one distinct group between a comparing DISTINCT aggregate and another DISTINCT") {
    val cases = Seq(
      Aggregate(
        Nil,
        Seq(
          CollectUnion(variantArray).toAggregateExpression(isDistinct = true).as("union"),
          countDistinct(variantArray).as("count")),
        functionInput),
      Aggregate(
        Nil,
        Seq(
          HyperLogLogPlusPlus(variantAttribute)
            .toAggregateExpression(isDistinct = true).as("approx"),
          countDistinct(variantAttribute).as("count")),
        functionInput))

    cases.foreach { plan =>
      val rewritten = InsertVariantCanonicalizationInAggregate(plan).asInstanceOf[Aggregate]
      assertReferencesResolved(rewritten)
      val distinctAliases = aliasesNamed(rewritten, distinctAliasName)
      assert(distinctAliases.size == 1)
      val distinctAttr = distinctAliases.head.toAttribute
      assert(distinctArguments(rewritten) == Seq(distinctAttr, distinctAttr))
      assert(canonicalizations(rewritten).size == 1)
    }
  }

  test("clear DISTINCT on collect_union over a constant array next to another DISTINCT") {
    val constantArray = CreateArray(Seq(
      Literal(variant("1"), VariantType), Literal(variant("1.0"), VariantType)))
    val plan = Aggregate(
      Nil,
      Seq(
        CollectUnion(constantArray).toAggregateExpression(isDistinct = true).as("union"),
        countDistinct(variantAttribute).as("count")),
      input)
    val rewritten = InsertVariantCanonicalizationInAggregate(plan).asInstanceOf[Aggregate]

    assertReferencesResolved(rewritten)
    val distinctAliases = aliasesNamed(rewritten, distinctAliasName)
    assert(distinctAliases.size == 1)
    assert(distinctArguments(rewritten) == Seq(distinctAliases.head.toAttribute))
    val unionExpr = aggregateExpressions(rewritten)
      .find(_.aggregateFunction.isInstanceOf[CollectUnion]).get
    assert(!unionExpr.isDistinct)
    assert(isCanonicalized(unionExpr.aggregateFunction.children.head))
  }

  test("keep a raw-Variant predicate above an Aggregate while still pushing canonical ones") {
    val relation = LocalRelation(input.output, rows)
    val agg = Aggregate(
      Seq(variantAttribute),
      Seq(variantAttribute, count(intAttribute).as("count")),
      relation)

    // schema_of_variant(v) reads the raw encoding and must not be pushed below grouping.
    val rawPredicate = EqualTo(SchemaOfVariant(variantAttribute), Literal("DECIMAL(1,0)"))
    val rawOptimized = optimize(Filter(rawPredicate, agg))
    rawOptimized match {
      case Filter(EqualTo(_, Literal(expected, StringType)), _: Aggregate)
          if expected.toString == "DECIMAL(1,0)" =>
      case other => fail(s"Expected raw Variant predicate to stay above Aggregate:\n$other")
    }

    // Null checks and canonicalized equalities produce the same result before and after grouping.
    Seq(
      IsNotNull(variantAttribute),
      EqualTo(variantAttribute, Literal(variant("1.0"), VariantType))
    ).foreach { pushable =>
      val optimized = optimize(Filter(pushable, agg))
      assert(optimized.isInstanceOf[Aggregate],
        s"Expected pushable predicate to move below Aggregate:\n$optimized")
    }
  }
}
