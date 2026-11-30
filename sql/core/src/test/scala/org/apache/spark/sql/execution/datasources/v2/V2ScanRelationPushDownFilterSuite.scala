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

package org.apache.spark.sql.execution.datasources.v2

import java.util
import java.util.OptionalLong

import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.catalyst.expressions.{Alias, And, AttributeReference, EqualTo, Expression, GetStructField, GreaterThan, In, IsNotNull, IsNull, Literal, Not, Or, PythonUDF, Rand}
import org.apache.spark.sql.catalyst.optimizer.{BooleanSimplification, CombineFilters}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project}
import org.apache.spark.sql.connector.catalog.{SupportsRead, Table, TableCapability}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.{Scan, ScanBuilder, Statistics, SupportsPushDownRequiredColumns, SupportsReportStatistics}
import org.apache.spark.sql.execution.python.DummyUDF
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.SupportsPushDownCatalystFilters
import org.apache.spark.sql.types.{BooleanType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class V2ScanRelationPushDownFilterSuite extends PlanTest {
  private val tableSchema = new StructType().add("value", "int").add("other", "int")

  private case class PushdownMode(name: String, isFullyPushed: Expression => Boolean) {
    override def toString: String = name
  }

  private val noPushdown = PushdownMode("none pushed", _ => false)
  private val equalityPushdown = PushdownMode("equalities pushed", _.isInstanceOf[EqualTo])
  private val fullPushdown = PushdownMode("all deterministic filters pushed", _ => true)
  private val pushdownModes = Seq(noPushdown, equalityPushdown, fullPushdown)

  // Scan fixtures

  // This source controls which predicates are fully evaluated, so the actual pushdown rule can
  // be checked both with and without the logical filters used to adjust scan statistics.
  private class FilterTestTable(
      pushdownMode: PushdownMode,
      adjustStatistics: Boolean,
      infer: Seq[Expression] => Seq[Expression],
      sourceSchema: StructType) extends Table with SupportsRead {
    override def name(): String = "filter_grouping_test"
    override def schema(): StructType = sourceSchema
    override def capabilities(): util.Set[TableCapability] =
      util.EnumSet.of(TableCapability.BATCH_READ)

    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
      new FilterTestScanBuilder(pushdownMode, adjustStatistics, infer, sourceSchema)
    }
  }

  private class FilterTestScanBuilder(
      pushdownMode: PushdownMode,
      adjustStatistics: Boolean,
      infer: Seq[Expression] => Seq[Expression],
      sourceSchema: StructType)
      extends ScanBuilder
      with SupportsPushDownCatalystFilters
      with SupportsPushDownRequiredColumns {
    private var requiredSchema = sourceSchema
    private var receivedFilters = Seq.empty[Expression]

    override def pushFilters(filters: Seq[Expression]): Seq[Expression] = {
      receivedFilters = filters
      filters.filterNot(pushdownMode.isFullyPushed)
    }

    override def pushedFilters: Array[Predicate] = Array.empty

    override def inferredFilters: Seq[Expression] = infer(receivedFilters)

    override def pruneColumns(schema: StructType): Unit = requiredSchema = schema

    override def build(): Scan = new FilterTestScan(requiredSchema, adjustStatistics)
  }

  private class FilterTestScan(requiredSchema: StructType, adjustStatistics: Boolean)
      extends Scan with SupportsReportStatistics {
    override def readSchema(): StructType = requiredSchema
    override def reflectsFullyPushedDownFilters(): Boolean = !adjustStatistics
    override def estimateStatistics(): Statistics = EmptyScanStatistics
  }

  private object EmptyScanStatistics extends Statistics {
    override def sizeInBytes(): OptionalLong = OptionalLong.empty()
    override def numRows(): OptionalLong = OptionalLong.empty()
  }

  // Plan and expression helpers

  private def newRelation(
      pushdownMode: PushdownMode = noPushdown,
      adjustStatistics: Boolean = true,
      infer: Seq[Expression] => Seq[Expression] = _ => Nil,
      sourceSchema: StructType = tableSchema): DataSourceV2Relation =
    DataSourceV2Relation.create(
      new FilterTestTable(pushdownMode, adjustStatistics, infer, sourceSchema), None, None)

  /** The relation's column as a query resolves it when spelling it `name`. */
  private def queryColumn(relation: DataSourceV2Relation, name: String): AttributeReference =
    relation.output.find(_.name.equalsIgnoreCase(name)).get.withName(name)

  // Calls are structurally equal, but each must remain a distinct predicate occurrence.
  private def newRandomPredicate(): Expression = GreaterThan(Rand(Literal(0L)), Literal(0.5))

  private def newNonDeterministicUdf(value: Expression): PythonUDF = {
    PythonUDF("f", new DummyUDF, BooleanType, Seq(value),
      PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = false)
  }

  private def inferNonNullAndPositiveFilters(filters: Seq[Expression]): Seq[Expression] = {
    val value = filters.head.references.head
    Seq(IsNotNull(value), GreaterThan(value, Literal(0)))
  }

  // Build the intermediate state so tests can change residual filters before column pruning.
  private def holderWithOriginalCondition(
      relation: DataSourceV2Relation,
      condition: Expression): ScanBuilderHolder = {
    val builder = relation.table.asInstanceOf[SupportsRead]
      .newScanBuilder(CaseInsensitiveStringMap.empty)
    val holder = ScanBuilderHolder(relation.output, relation, builder)
    holder.originalFilterCondition = Some(condition)
    holder
  }

  private def filterConditions(plan: LogicalPlan): Seq[Expression] = {
    plan.collect { case Filter(condition, _) => condition }
  }

  private def findScan(plan: LogicalPlan): DataSourceV2ScanRelation = {
    plan.collectFirst { case scan: DataSourceV2ScanRelation => scan }
      .getOrElse(fail("expected a V2 scan relation"))
  }

  private def pushDown(plan: LogicalPlan): (Seq[Expression], DataSourceV2ScanRelation) = {
    val pushedPlan = V2ScanRelationPushDown(plan)
    (filterConditions(pushedPlan), findScan(pushedPlan))
  }

  gridTest("post-scan filters keep the original grouping before BooleanSimplification")(
      Seq(false, true)) { adjustStatistics =>
    val source = newRelation(adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val firstNotIn = Not(In(value, Seq(Literal(1), Literal(2), Literal(3))))
    val secondNotIn = Not(In(value, Seq(Literal(4), Literal(5))))
    val first = Or(IsNull(value), firstNotIn)
    val second = Or(IsNull(value), secondNotIn)
    val notNull = IsNotNull(queryColumn(source, "other"))
    val condition = And(first, And(second, notNull))
    val originalPlan = Filter(condition, source)
    assert(BooleanSimplification(originalPlan) == originalPlan)

    // Regrouping AND exposes the shared IsNull expression to BooleanSimplification.
    val leftAssociatedCondition = And(And(first, second), notNull)
    val factoredCondition = And(Or(IsNull(value), And(firstNotIn, secondNotIn)), notNull)
    assert(BooleanSimplification(Filter(leftAssociatedCondition, source)) ==
      Filter(factoredCondition, source))

    val (conditions, scan) = pushDown(originalPlan)
    assert(conditions == Seq(condition))
    assert(BooleanSimplification(Filter(conditions.head, scan)) == Filter(condition, scan))
  }

  gridTest("post-scan filters keep a balanced AND tree")(
      Seq(false, true)) { adjustStatistics =>
    val source = newRelation(adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val Seq(first, second, third, fourth) = (1 to 4).map(i => GreaterThan(value, Literal(i)))
    val condition = And(And(first, second), And(third, fourth))
    val (conditions, _) = pushDown(Filter(condition, source))
    assert(conditions == Seq(condition))
  }

  test("without adjustment, removing a fully pushed predicate preserves residual grouping") {
    val source = newRelation(equalityPushdown, adjustStatistics = false)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val pushed = EqualTo(queryColumn(source, "other"), Literal(2))
    val third = GreaterThan(value, Literal(3))
    val fourth = GreaterThan(value, Literal(4))
    val condition = And(And(first, pushed), And(third, fourth))
    val (conditions, scan) = pushDown(Project(Seq(value), Filter(condition, source)))
    assert(conditions == Seq(And(first, And(third, fourth))))
    assert(scan.output.map(_.name) == Seq("value"))
  }

  test("a fully pushed condition is not restored when scan statistics already reflect it") {
    val source = newRelation(fullPushdown, adjustStatistics = false)
    val value = queryColumn(source, "value")
    val condition = And(EqualTo(value, Literal(1)),
      And(IsNotNull(value), EqualTo(queryColumn(source, "other"), Literal(2))))
    val (conditions, scan) = pushDown(Project(Seq(value), Filter(condition, source)))
    assert(conditions.isEmpty)
    assert(scan.output.map(_.name) == Seq("value"))
  }

  test("without adjustment, removing a pushed conjunct keeps matching predicates inside OR") {
    val source = newRelation(equalityPushdown, adjustStatistics = false)
    val value = queryColumn(source, "value")
    val pushed = EqualTo(value, Literal(2))
    val disjunction = Or(pushed, IsNull(value))
    val random = newRandomPredicate()
    val condition = And(pushed, And(disjunction, random))

    val (conditions, scan) = pushDown(Filter(condition, source))

    assert(conditions == Seq(And(disjunction, random)))
    assert(scan.pushedFilters == Seq(pushed))
  }

  test("restoring fully pushed adjustment filters restores the original AND grouping") {
    val source = newRelation(equalityPushdown, adjustStatistics = true)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val pushed = EqualTo(value, Literal(2))
    val third = GreaterThan(value, Literal(3))
    val fourth = GreaterThan(value, Literal(4))
    val condition = And(And(first, pushed), And(third, fourth))
    val (conditions, _) = pushDown(Filter(condition, source))
    assert(conditions == Seq(condition))
  }

  test("an entirely pushed adjustment condition keeps its original AND grouping") {
    val source = newRelation(fullPushdown, adjustStatistics = true)
    val value = queryColumn(source, "value")
    val Seq(first, second, third, fourth) = (1 to 4).map(i => GreaterThan(value, Literal(i)))
    val condition = And(And(first, second), And(third, fourth))
    // Keep the referenced column in the scan output so adjustment filters can be restored.
    val (conditions, _) = pushDown(Project(Seq(value), Filter(condition, source)))
    assert(conditions == Seq(condition))
  }

  test("pruning a fully pushed column keeps the existing adjustment filters") {
    val source = newRelation(equalityPushdown, adjustStatistics = true)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val pushed = EqualTo(queryColumn(source, "other"), Literal(2))
    val third = GreaterThan(value, Literal(3))
    val fourth = GreaterThan(value, Literal(4))
    val condition = And(And(first, pushed), And(third, fourth))
    val (conditions, scan) = pushDown(Project(Seq(value), Filter(condition, source)))
    assert(conditions == Seq(And(And(first, third), fourth)))
    assert(scan.output.map(_.name) == Seq("value"))
    assert(conditions.forall(_.references.subsetOf(scan.outputSet)))
  }

  test("preserving AND grouping keeps repeated predicates") {
    val source = newRelation()
    val first = GreaterThan(queryColumn(source, "value"), Literal(1))
    val second = GreaterThan(queryColumn(source, "other"), Literal(2))
    val condition = And(first, And(second, first))
    val (conditions, _) = pushDown(Filter(condition, source))
    assert(conditions == Seq(condition))
  }

  gridTest("inferred adjustment filters form one condition below query filters")(
      pushdownModes) { mode =>
    val source = newRelation(pushdownMode = mode, infer = inferNonNullAndPositiveFilters)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val second = EqualTo(value, Literal(2))
    val third = GreaterThan(value, Literal(3))
    val condition = And(first, And(second, third))
    val pushedPlan = V2ScanRelationPushDown(Filter(condition, source))
    val scan = findScan(pushedPlan)
    val inferredValue = queryColumn(source, "value")
    val inferred = Seq(IsNotNull(inferredValue), GreaterThan(inferredValue, Literal(0)))
    val inferredCondition = And(inferred.head, inferred.last)
    assert(pushedPlan == Filter(condition, Filter(inferredCondition, scan)))
    assert(scan.inferredFilters == inferred)

    // CombineFilters flattens the outer condition and keeps the inner condition on the left.
    val combined = Filter(And(inferredCondition, And(And(first, second), third)), scan)
    assert(CombineFilters(pushedPlan) == combined)
  }

  gridTest("an additional residual filter prevents restoring the original condition")(
      Seq(false, true)) { adjustStatistics =>
    val source = newRelation(adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val second = GreaterThan(value, Literal(2))
    val third = GreaterThan(value, Literal(3))
    val extra = GreaterThan(value, Literal(4))
    val condition = And(first, And(second, third))
    val (conditions, _) = pushDown(Filter(extra, Filter(condition, source)))
    assert(conditions == Seq(And(And(And(first, second), third), extra)))
  }

  gridTest("statistics adjustment preserves non-deterministic predicate grouping")(
      pushdownModes) { mode =>
    val source = newRelation(pushdownMode = mode)
    val value = queryColumn(source, "value")
    val udf = newNonDeterministicUdf(value)
    val first = GreaterThan(value, Literal(1))
    val second = EqualTo(value, Literal(2))
    val condition = And(udf, And(first, second))
    val (conditions, _) = pushDown(Filter(condition, source))
    assert(conditions == Seq(condition))
    assert(splitConjunctivePredicates(conditions.head).head eq udf)
  }

  gridTest("without adjustment, residual predicates keep their original order and grouping")(
      pushdownModes) { mode =>
    val source = newRelation(pushdownMode = mode, adjustStatistics = false)
    val value = queryColumn(source, "value")
    val firstCall = newRandomPredicate()
    val secondCall = newRandomPredicate()
    val greater = GreaterThan(value, Literal(1))
    val equal = EqualTo(value, Literal(2))
    val condition = And(firstCall, And(greater, And(equal, And(secondCall, firstCall))))

    val (conditions, _) = pushDown(Filter(condition, source))

    val expected = mode match {
      case `noPushdown` => condition
      case `equalityPushdown` => And(firstCall, And(greater, And(secondCall, firstCall)))
      case `fullPushdown` => And(firstCall, And(secondCall, firstCall))
      case other => fail(s"Unexpected pushdown mode: $other")
    }
    assert(conditions == Seq(expected))
    val calls = conditions.flatMap(splitConjunctivePredicates).filterNot(_.deterministic)
    assert(calls.corresponds(Seq(firstCall, secondCall, firstCall))(_ eq _))
  }

  gridTest("restored grouping keeps distinct and repeated non-deterministic calls")(
      Seq(false, true)) { adjustStatistics =>
    val source = newRelation(adjustStatistics = adjustStatistics)
    val first = newRandomPredicate()
    val second = newRandomPredicate()
    assert(first == second)
    assert(!(first eq second))
    val deterministic = GreaterThan(queryColumn(source, "value"), Literal(1))
    val condition = And(first, And(deterministic, And(second, first)))
    val (conditions, _) = pushDown(Filter(condition, source))

    assert(conditions == Seq(condition))
    val calls = conditions.flatMap(splitConjunctivePredicates).filterNot(_.deterministic)
    assert(calls.corresponds(Seq(first, second, first))(_ eq _))
  }

  test("normalizing column names preserves non-deterministic predicate grouping") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val source = newRelation()
      val value = queryColumn(source, "VALUE")
      val udf = newNonDeterministicUdf(value)
      val condition = And(udf, And(GreaterThan(value, Literal(1)), IsNotNull(value)))

      val (conditions, _) = pushDown(Filter(condition, source))

      val normalizedValue = queryColumn(source, "value")
      val expected = And(udf.copy(children = Seq(normalizedValue)),
        And(GreaterThan(normalizedValue, Literal(1)), IsNotNull(normalizedValue)))
      assert(conditions == Seq(expected))
    }
  }

  gridTest("rewritten deterministic residuals prevent condition restoration")(
      Seq(false, true)) { adjustStatistics =>
    val source = newRelation(adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val second = GreaterThan(value, Literal(2))
    val originalCondition = And(first, And(second, IsNotNull(value)))
    val holder = holderWithOriginalCondition(source, originalCondition)
    val rewritten = And(first, GreaterThan(value, Literal(3)))
    val result = V2ScanRelationPushDown.pruneColumns(Filter(rewritten, holder))
    assert(filterConditions(result) == Seq(rewritten))
  }

  gridTest("changed non-deterministic residuals prevent condition restoration")(
      for {
        adjustStatistics <- Seq(false, true)
        change <- Seq("replaced", "reordered", "duplicated", "removed")
      } yield (adjustStatistics, change)) { case (adjustStatistics, change) =>
    val source = newRelation(adjustStatistics = adjustStatistics)
    val first = newRandomPredicate()
    val second = newRandomPredicate()
    val deterministic = GreaterThan(queryColumn(source, "value"), Literal(1))
    val originalCondition = And(first, And(deterministic, second))
    val holder = holderWithOriginalCondition(source, originalCondition)
    val currentCalls = change match {
      case "replaced" => Seq(newRandomPredicate(), second)
      case "reordered" => Seq(second, first)
      case "duplicated" => Seq(first, second, first)
      case "removed" => Seq(first)
    }
    val current = (Seq(deterministic) ++ currentCalls).reduceLeft(And)
    // Model another rule changing residuals between filter pushdown and column pruning.
    val changed = Filter(current, holder)
    val result = V2ScanRelationPushDown.pruneColumns(changed)
    val conditions = filterConditions(result)

    assert(conditions == Seq(current))
    val calls = conditions.flatMap(splitConjunctivePredicates).filterNot(_.deterministic)
    assert(calls.corresponds(currentCalls)(_ eq _))
  }

  gridTest("an outer non-deterministic filter survives a fully pushed inner condition")(
      Seq(false, true)) { adjustStatistics =>
    val source = newRelation(fullPushdown, adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val originalCondition = GreaterThan(value, Literal(1))
    val randomCondition = newRandomPredicate()
    val plan = Filter(randomCondition, Filter(originalCondition, source))
    assert(CombineFilters(plan) == plan)
    val (conditions, scan) = pushDown(plan)

    val expected = if (adjustStatistics) {
      And(randomCondition, originalCondition)
    } else {
      randomCondition
    }
    assert(conditions == Seq(expected))
    assert(scan.pushedFilters == Seq(originalCondition))
  }

  gridTest("nested pruning preserves adjustment filter grouping")(
      pushdownModes) { mode =>
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val structType = new StructType().add("unused", "int").add("value", "int")
      val source = newRelation(
        pushdownMode = mode,
        sourceSchema = new StructType().add("s", structType))
      val value = GetStructField(queryColumn(source, "S"), 1, Some("value"))
      val condition = And(GreaterThan(value, Literal(1)),
        And(EqualTo(value, Literal(2)), GreaterThan(value, Literal(3))))
      val (conditions, scan) = pushDown(
        Project(Seq(Alias(value, "selected")()), Filter(condition, source)))

      val prunedType = new StructType().add("value", "int")
      assert(scan.scan.readSchema() == new StructType().add("s", prunedType))
      val prunedValue = GetStructField(scan.output.head, 0)
      val expected = And(GreaterThan(prunedValue, Literal(1)),
        And(EqualTo(prunedValue, Literal(2)), GreaterThan(prunedValue, Literal(3))))
      assert(conditions == Seq(expected))
      assert(conditions.forall(_.references.subsetOf(scan.outputSet)))
      val expectedPushed = splitConjunctivePredicates(expected).filter(mode.isFullyPushed)
      assert(scan.outputBoundPushedFilters == expectedPushed)
      val originalPushed = splitConjunctivePredicates(condition).filter(mode.isFullyPushed)
      assert(scan.pushedFilters.corresponds(originalPushed)(_.semanticEquals(_)))
    }
  }

  test("a fully pushed predicate on a pruned nested field is not restored") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      val structType = new StructType().add("pushed", "int").add("value", "int")
      val source = newRelation(
        pushdownMode = equalityPushdown,
        sourceSchema = new StructType().add("s", structType))
      val struct = queryColumn(source, "s")
      val value = GetStructField(struct, 1)
      val condition = And(GreaterThan(value, Literal(1)),
        And(EqualTo(GetStructField(struct, 0), Literal(2)), GreaterThan(value, Literal(3))))
      val (conditions, scan) = pushDown(
        Project(Seq(Alias(value, "selected")()), Filter(condition, source)))

      assert(scan.scan.readSchema() ==
        new StructType().add("s", new StructType().add("value", "int")))
      val prunedValue = GetStructField(scan.output.head, 0)
      assert(conditions == Seq(
        And(GreaterThan(prunedValue, Literal(1)), GreaterThan(prunedValue, Literal(3)))))
      assert(conditions.forall(_.references.subsetOf(scan.outputSet)))
      assert(scan.pushedFilters == Seq(EqualTo(GetStructField(struct, 0), Literal(2))))
      assert(scan.outputBoundPushedFilters.isEmpty)
    }
  }

  test("without adjustment, nested pruning preserves residual order and grouping") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      val structType = new StructType().add("pushed", "int").add("value", "int")
      val source = newRelation(
        pushdownMode = equalityPushdown,
        adjustStatistics = false,
        sourceSchema = new StructType().add("s", structType))
      val struct = queryColumn(source, "s")
      val value = GetStructField(struct, 1)
      val random = newRandomPredicate()
      val pushed = EqualTo(GetStructField(struct, 0), Literal(2))
      val condition = And(random, And(GreaterThan(value, Literal(1)),
        And(pushed, GreaterThan(value, Literal(3)))))

      val (conditions, scan) = pushDown(
        Project(Seq(Alias(value, "selected")()), Filter(condition, source)))

      assert(scan.scan.readSchema() ==
        new StructType().add("s", new StructType().add("value", "int")))
      val prunedValue = GetStructField(scan.output.head, 0)
      val expected = And(random,
        And(GreaterThan(prunedValue, Literal(1)), GreaterThan(prunedValue, Literal(3))))
      assert(conditions == Seq(expected))
      assert(conditions.forall(_.references.subsetOf(scan.outputSet)))
      assert(splitConjunctivePredicates(conditions.head).head eq random)
      assert(scan.pushedFilters == Seq(pushed))
      assert(scan.outputBoundPushedFilters.isEmpty)
    }
  }
}
