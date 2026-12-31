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

package org.apache.spark.sql.catalyst.analysis

import java.util.Collections
import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.Literal.{FalseLiteral, TrueLiteral}
import org.apache.spark.sql.catalyst.expressions.aggregate.Max
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.optimizer.{ConstantFolding, InferFiltersFromConstraints}
import org.apache.spark.sql.catalyst.plans.{LeftAnti, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.connector.catalog.InMemoryRowLevelOperationTable
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, DataType, DateType, DoubleType, LongType, MetadataBuilder, NullType, StringType, StructType, TimestampType}

class RewriteMergeIntoTableSuite extends PlanTest {
  private val source = LocalRelation($"sourceId".long)
  private val key = source.output.head
  private val table = new InMemoryRowLevelOperationTable(
    "target", new StructType().add("id", LongType), Array.empty, Collections.emptyMap())
  private val target = DataSourceV2Relation.create(table, None, None)
  private val joinCondition = key === target.output.head

  private def rewrite(
      actions: Seq[InsertAction],
      mergeCondition: Expression = joinCondition,
      input: LogicalPlan = source): InsertOnlyMerge = {
    val plan = MergeIntoTable(target, input, mergeCondition, Nil, actions, Nil,
      withSchemaEvolution = false)
    assert(plan.resolved && plan.aligned)
    RewriteMergeIntoTable(plan).asInstanceOf[InsertOnlyMerge]
  }

  private def rewriteWithFallback(
      actions: Seq[InsertAction],
      mergeCondition: Expression = joinCondition,
      input: LogicalPlan = source): InsertOnlyMerge = {
    withSQLConf(SQLConf.MERGE_SINGLE_INSERT_DEFERRED_CONSTANT_FOLDING_ENABLED.key -> "true") {
      rewrite(actions, mergeCondition, input)
    }
  }

  private def insert(condition: Expression, value: Expression = key): InsertAction = {
    InsertAction(Some(condition), Seq(Assignment(target.output.head, value)))
  }

  private def deferredCurrentCondition: Expression = {
    val bad = IntegralDivide(Literal(1L), Literal(0L))
    If(key > 0L, Cast(key, StringType) === Lower(CurrentUser()), bad === 1L)
  }

  namedGridTest("skip the single-insert folding probe when disabled")(
      Map("default" -> None, "explicit false" -> Some("false"))) { setting =>
    val settings = setting.toSeq.map(
      SQLConf.MERGE_SINGLE_INSERT_DEFERRED_CONSTANT_FOLDING_ENABLED.key -> _)
    withSQLConf((Seq(SQLConf.ANSI_ENABLED.key -> "true") ++ settings): _*) {
      assert(!SQLConf.get.getConf(SQLConf.MERGE_SINGLE_INSERT_DEFERRED_CONSTANT_FOLDING_ENABLED))
      val evaluations = new AtomicInteger()
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val condition = key > CountingConstant(evaluations) && bad === 1L
      val result = rewrite(Seq(insert(condition, bad)))
      val project = result.query.asInstanceOf[Project]
      comparePlans(project.child.asInstanceOf[Join].left, Filter(condition, source))
      assert(project.projectList.head.asInstanceOf[Alias].child == bad)
      assert(evaluations.get() == 0)
    }
  }

  namedGridTest("preserve the projection when prepared constants fold")(Map(
    "cast" -> (key > Cast(Literal("5"), LongType)),
    "runtime replaceable" ->
      (Cast(key, DoubleType) > new TryDivide(Literal(10.0), Literal(2.0))),
    "current date" ->
      (CurrentDate(Some("UTC")) === Cast(Literal("today"), DateType, Some("UTC"))),
    "current timezone" -> (CurrentTimeZone() === Literal("UTC"))
  )) { condition =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val result = rewriteWithFallback(Seq(insert(condition)))
      val project = result.query.asInstanceOf[Project]
      val join = project.child.asInstanceOf[Join]
      assert(join.joinType == LeftAnti)
      comparePlans(join.left, Filter(condition, source))
      assert(project.projectList.head.asInstanceOf[Alias].child == key)
    }
  }

  test("push a safe condition below the anti join when only the value fails to fold") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val result = rewriteWithFallback(Seq(insert(key > Cast(Literal("5"), LongType), bad)))
      val rows = result.query.asInstanceOf[MergeRows]
      assert(rows.notMatchedInstructions.head.condition == TrueLiteral)
      assert(rows.notMatchedInstructions.head.outputs.head.head == bad)
      comparePlans(rows.child.asInstanceOf[Join].left,
        Filter(key > Cast(Literal("5"), LongType), source))
    }
  }

  gridTest("preserve the projection and skip folding for lifted UDF values")(for {
    enabled <- Seq(None, Some(false), Some(true))
    conditionKind <- Seq("safe", "current user", "conjuncts", "null")
    udfKind <- Seq("Python", "external")
  } yield (enabled, conditionKind, udfKind)) { case (enabled, conditionKind, udfKind) =>
    val settings = enabled.toSeq.map(value =>
      SQLConf.MERGE_SINGLE_INSERT_DEFERRED_CONSTANT_FOLDING_ENABLED.key -> value.toString)
    withSQLConf((Seq(SQLConf.ANSI_ENABLED.key -> "true") ++ settings): _*) {
      val evaluations = new AtomicInteger()
      val rejected = Cast(key, StringType) === Lower(CurrentUser())
      val condition = conditionKind match {
        case "safe" => key > 5L
        case "current user" => rejected
        case "conjuncts" => key > 5L && rejected
        case "null" => Literal(null)
      }
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val udf = udfKind match {
        case "Python" => PythonUDF("udf", null, LongType, Seq(key), PythonEvalType.SQL_BATCHED_UDF,
          udfDeterministic = true)
        case "external" => ExternalUserDefinedFunction(Some("udf"), null, Array.emptyByteArray,
          LongType, Seq(key), udfDeterministic = true, udfNullable = true)
      }
      val value = udf + (CountingConstant(evaluations) + bad)
      val result = rewrite(Seq(insert(condition, value)))
      val project = result.query.asInstanceOf[Project]
      val booleanCond = if (condition.dataType == NullType) {
        Cast(condition, BooleanType)
      } else {
        condition
      }
      comparePlans(project.child.asInstanceOf[Join].left, Filter(booleanCond, source))
      assert(project.projectList.head.asInstanceOf[Alias].child == value)
      assert(evaluations.get() == 0)
    }
  }

  gridTest("preserve the projection and skip folding for lifted UDF conditions")(for {
    enabled <- Seq(None, Some(false), Some(true))
    udfKind <- Seq("Python", "external")
  } yield (enabled, udfKind)) { case (enabled, udfKind) =>
    val settings = enabled.toSeq.map(value =>
      SQLConf.MERGE_SINGLE_INSERT_DEFERRED_CONSTANT_FOLDING_ENABLED.key -> value.toString)
    withSQLConf((Seq(SQLConf.ANSI_ENABLED.key -> "true") ++ settings): _*) {
      val evaluations = new AtomicInteger()
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val input = key + CountingConstant(evaluations) + bad
      // Only the logical UDF nodes are needed to check eligibility; no worker is executed.
      val udf = udfKind match {
        case "Python" => PythonUDF("udf", null, LongType, Seq(input),
          PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = true)
        case "external" => ExternalUserDefinedFunction(Some("udf"), null, Array.emptyByteArray,
          LongType, Seq(input), udfDeterministic = true, udfNullable = true)
      }
      val condition = Cast(key, StringType) === Lower(CurrentUser()) &&
        If(key < 0L, Cast(RaiseError(Literal("negative")), BooleanType), TrueLiteral) && udf > 0L
      val value = CountingConstant(evaluations) + bad
      val result = rewrite(Seq(insert(condition, value)))
      val project = result.query.asInstanceOf[Project]
      assert(project.child.asInstanceOf[Join].left.asInstanceOf[Filter].condition == condition)
      assert(project.projectList.head.asInstanceOf[Alias].child == value)
      assert(evaluations.get() == 0)
    }
  }

  gridTest("push safe conjuncts of a condition that cannot be folded")(
      Seq("current user", "conditional failure", "failure")) { rejectedKind =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val rejected = rejectedKind match {
        case "current user" => deferredCurrentCondition
        case "conditional failure" => If(key > 0L, bad === 1L, FalseLiteral)
        case "failure" => bad === 1L
      }
      val lowerBound = key > Cast(Literal("5"), LongType)
      val upperBound = key < 10L
      val condition = lowerBound && rejected && upperBound
      val result = rewriteWithFallback(Seq(insert(condition)))
      val rows = result.query.asInstanceOf[MergeRows]
      comparePlans(rows.child.asInstanceOf[Join].left,
        Filter(lowerBound && upperBound, source))
      assert(rows.notMatchedInstructions.head.condition == rejected)
      assert(!rejected.exists(_.containsTag(ConstantFolding.FAILED_TO_EVALUATE)))
    }
  }

  gridTest("preserve rejected throwable condition order while pushing leading conjuncts")(for {
    conditionKind <- Seq("raise error", "assert true", "division after throwable rejection")
    withBounds <- Seq(false, true)
  } yield (conditionKind, withBounds)) { case (conditionKind, withBounds) =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val current = deferredCurrentCondition
      val error = RaiseError(Literal("negative"))
      val rejected = conditionKind match {
        case "raise error" =>
          current && If(key < 0L, Cast(error, BooleanType), TrueLiteral)
        case "assert true" =>
          current && IsNull(AssertTrue(key > 0L))
        case "division after throwable rejection" =>
          val bad = IntegralDivide(Literal(1L), Literal(0L))
          If(key > 0L, bad === 1L, IsNull(error)) &&
            Divide(Cast(key, DoubleType), Cast(key - 1L, DoubleType)) > 1.0
      }
      val condition = if (withBounds) key > 5L && rejected && key < 10L else rejected
      assert(condition.throwable)
      val result = rewriteWithFallback(Seq(insert(condition)))
      val rows = result.query.asInstanceOf[MergeRows]
      val expectedSource = if (withBounds) Filter(key > 5L && key < 10L, source) else source
      comparePlans(rows.child.asInstanceOf[Join].left, expectedSource)
      assert(rows.notMatchedInstructions.head.condition == rejected)
    }
  }

  namedGridTest("push safe conjuncts across a rejection and retain unsafe ones in order")(Map(
    "rejection first" -> true,
    "throwable first" -> false)) { rejectionFirst =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val rejected = deferredCurrentCondition
      val error = If(key < 0L, Cast(RaiseError(Literal("negative")), BooleanType), TrueLiteral)
      val lowerBound = key > Cast(Lower(Cast(key, StringType)), LongType)
      val upperBound = key < 10L
      val condition = if (rejectionFirst) {
        rejected && lowerBound && error && upperBound
      } else {
        lowerBound && error && rejected && upperBound
      }
      val result = rewriteWithFallback(Seq(insert(condition)))
      val rows = result.query.asInstanceOf[MergeRows]
      assert(!ExprUtils.canEvaluateUnconditionally(lowerBound))
      val pushed = if (rejectionFirst) upperBound else {
        lowerBound && error && upperBound
      }
      val remaining =
        if (rejectionFirst) rejected && lowerBound && error else rejected
      comparePlans(rows.child.asInstanceOf[Join].left, Filter(pushed, source))
      assert(rows.child.asInstanceOf[Join].left.asInstanceOf[Filter].condition == pushed)
      assert(rows.notMatchedInstructions.head.condition == remaining)
    }
  }

  gridTest("keep failable conjuncts behind the first rejected conjunct")(for {
    kind <- Seq("cast", "division", "UDF")
    withThrowable <- Seq(false, true)
  } yield (kind, withThrowable)) { case (kind, withThrowable) =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val rejected = deferredCurrentCondition
      val unsafe = kind match {
        case "cast" => Cast(Lower(Cast(key, StringType)), LongType) > 0L
        case "division" => IntegralDivide(Literal(1L), key) > 0L
        case "UDF" =>
          ScalaUDF((value: String) => value.toLong, LongType, Seq(Cast(key, StringType))) > 0L
      }
      assert(!unsafe.throwable && !ExprUtils.canEvaluateUnconditionally(unsafe))
      val error = If(key < 0L, Cast(RaiseError(Literal("negative")), BooleanType), TrueLiteral)
      val tail = if (withThrowable) unsafe && error else unsafe
      val condition = key > 0L && rejected && tail && key < 10L
      val rows = rewriteWithFallback(Seq(insert(condition))).query.asInstanceOf[MergeRows]
      val pushed = key > 0L && key < 10L
      val filter = rows.child.asInstanceOf[Join].left.asInstanceOf[Filter]
      assert(filter.condition == pushed)
      val remaining = if (withThrowable) rejected && unsafe && error else rejected && unsafe
      assert(rows.notMatchedInstructions.head.condition == remaining)
    }
  }

  test("preserve source filtering when a throwable condition passes the whole folding check") {
    val condition = key > 0L && If(key < 0L,
      Cast(RaiseError(Literal("negative")), BooleanType), TrueLiteral)
    assert(condition.throwable)
    val result = rewriteWithFallback(Seq(insert(condition)))
    val project = result.query.asInstanceOf[Project]
    comparePlans(project.child.asInstanceOf[Join].left, Filter(condition, source))
  }

  gridTest("defer current-function casts only when they can fail")(for {
    current <- Seq(CurrentDatabase(), CurrentCatalog(), CurrentUser(), CurrentPath())
    inCondition <- Seq(false, true)
    ansiEnabled <- Seq(false, true)
  } yield (current, inCondition, ansiEnabled)) { case (current, inCondition, ansiEnabled) =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
      val value = Cast(current, LongType)
      val action = if (inCondition) insert(key > value) else insert(TrueLiteral, value)
      val result = rewriteWithFallback(Seq(action))
      assert(result.query.isInstanceOf[MergeRows] == ansiEnabled)
      val join = result.query.children.head.asInstanceOf[Join]
      val expected = if (inCondition && ansiEnabled) source else {
        Filter(action.condition.get, source)
      }
      comparePlans(join.left, expected)
    }
  }

  gridTest("push conditions comparing a source column with a current function")(for {
    current <- Seq(CurrentDatabase(), CurrentCatalog(), CurrentUser(), CurrentPath())
    failingValue <- Seq(false, true)
  } yield (current, failingValue)) { case (current, failingValue) =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val condition = Cast(key, StringType) === current
      val value = if (failingValue) IntegralDivide(Literal(1L), Literal(0L)) else key
      val result = rewriteWithFallback(Seq(insert(condition, value)))
      val join = result.query match {
        case rows: MergeRows =>
          assert(failingValue)
          assert(rows.notMatchedInstructions.head.condition == TrueLiteral)
          rows.child.asInstanceOf[Join]
        case project: Project =>
          assert(!failingValue)
          project.child.asInstanceOf[Join]
      }
      comparePlans(join.left, Filter(condition, source))
    }
  }

  namedGridTest("preserve the projection for subquery and window values")(Map(
    "scalar subquery" -> ScalarSubquery(LocalRelation($"subqueryId".long)),
    "window" -> Cast(WindowExpression(RowNumber(), WindowSpecDefinition(
      Nil, Seq(SortOrder(key, Ascending)),
      SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow))), LongType)
  )) { value =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val condition = If(key > 0L, TrueLiteral, bad === 1L)
      val result = rewriteWithFallback(Seq(insert(condition, value)))
      val project = result.query.asInstanceOf[Project]
      comparePlans(project.child.asInstanceOf[Join].left, Filter(condition, source))
      assert(project.projectList.head.asInstanceOf[Alias].child == value)
    }
  }

  gridTest("reject aggregate INSERT values before the folding probe")(Seq(false, true)) { enabled =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.MERGE_SINGLE_INSERT_DEFERRED_CONSTANT_FOLDING_ENABLED.key -> enabled.toString) {
      val evaluations = new AtomicInteger()
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val condition = If(key > 0L, TrueLiteral, bad === 1L)
      val value = Max(key).toAggregateExpression() + CountingConstant(evaluations)
      val error = intercept[AnalysisException] {
        rewrite(Seq(insert(condition, value)))
      }
      assert(error.getCondition == "UNSUPPORTED_MERGE_ACTION_VALUE.AGGREGATE")
      assert(evaluations.get() == 0)
    }
  }

  gridTest("reject unsupported single INSERT conditions before probing")(for {
    enabled <- Seq(false, true)
    kind <- Seq("NON_DETERMINISTIC", "SUBQUERY", "AGGREGATE")
  } yield (enabled, kind)) { case (enabled, kind) =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.MERGE_SINGLE_INSERT_DEFERRED_CONSTANT_FOLDING_ENABLED.key -> enabled.toString) {
      val condition = kind match {
        case "NON_DETERMINISTIC" => Rand(Literal(0L)) > 0.5
        case "SUBQUERY" => Exists(LocalRelation($"subqueryId".long))
        case "AGGREGATE" => Max(key).toAggregateExpression() > 0L
      }
      val evaluations = new AtomicInteger()
      val error = intercept[AnalysisException] {
        rewrite(Seq(insert(condition, CountingConstant(evaluations))))
      }
      assert(error.getCondition == s"UNSUPPORTED_MERGE_CONDITION.$kind")
      assert(evaluations.get() == 0)
    }
  }

  gridTest("reuse folded constants in the condition and values")(Seq(false, true)) { aliased =>
    val evaluations = new AtomicInteger()
    val condition = CountingConstant(evaluations) > 0L
    val metadata = new MetadataBuilder().putString("source", "assignment").build()
    val alias = Alias(CountingConstant(evaluations), "id")(explicitMetadata = Some(metadata))
    val value = if (aliased) alias else CountingConstant(evaluations)
    val result = rewriteWithFallback(Seq(insert(condition, value)))
    assert(evaluations.get() == 2)
    ConstantFolding(result)
    assert(evaluations.get() == 2)
    if (aliased) {
      val folded = result.query.asInstanceOf[Project].projectList.head.asInstanceOf[Alias]
        .child.asInstanceOf[Alias]
      assert(folded.child == Literal(5L))
      assert(folded.exprId == alias.exprId)
      assert(folded.metadata == metadata)
    }
  }

  gridTest("preserve source filtering for failable joins")(Seq("cast", "division")) { kind =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val unsafe = kind match {
        case "cast" => target.output.head === Cast(Lower(Cast(key, StringType)), LongType)
        case "division" => joinCondition && IntegralDivide(key, key - 1L) > 0L
      }
      assert(!ExprUtils.canEvaluateUnconditionally(unsafe))
      val condition = deferredCurrentCondition
      val result = rewriteWithFallback(Seq(insert(condition)), unsafe)
      val project = result.query.asInstanceOf[Project]
      assert(project.child.asInstanceOf[Join].left.asInstanceOf[Filter].condition == condition)
    }
  }

  test("defer values with failable joins when the whole condition filters the source") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val unsafe = joinCondition && IntegralDivide(key, key - 1L) > 0L
      val condition = key > 5L
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val result = rewriteWithFallback(Seq(insert(condition, bad)), unsafe)
      val rows = result.query.asInstanceOf[MergeRows]
      assert(rows.child.asInstanceOf[Join].left.asInstanceOf[Filter].condition == condition)
      assert(rows.notMatchedInstructions.head.condition == TrueLiteral)
    }
  }

  gridTest("preserve source filtering for failable source expressions")(
      Seq("cast", "Python", "filter", "constant")) { kind =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val evaluations = new AtomicInteger()
      val input = kind match {
        case "filter" => Filter(IntegralDivide(key, key - 1L) > 0L, source)
        case _ =>
          val value = kind match {
            case "cast" => Cast(Lower(Cast(key, StringType)), LongType)
            // A plan-only UDF checks source eligibility without executing a Python worker.
            case "Python" => PythonUDF("udf", null, LongType, Seq(key),
              PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = true)
            case "constant" => CountingConstant(evaluations)
          }
          Project(Seq(Alias(value, key.name)(exprId = key.exprId)), source)
      }
      val condition = deferredCurrentCondition
      val result = rewriteWithFallback(Seq(insert(condition)), input = input)
      val project = result.query.asInstanceOf[Project]
      comparePlans(project.child.asInstanceOf[Join].left, Filter(condition, input))
      assert(evaluations.get() == 0)
    }
  }

  test("keep source and inferred target filters when only an INSERT value needs deferral") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true") {
      val condition = key > 5L
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val input = Project(Seq(Alias(key, key.name)(exprId = key.exprId)), source)
      val result = rewriteWithFallback(Seq(insert(condition, bad)), input = input)
      val rows = result.query.asInstanceOf[MergeRows]
      val join = InferFiltersFromConstraints(rows.child).asInstanceOf[Join]
      val inferred = target.output.head > 5L
      assert(join.right.collect { case Filter(predicate, _) => predicate }.exists { predicate =>
        predicate.exists(_.semanticEquals(inferred))
      })
      comparePlans(rows.child.asInstanceOf[Join].left, Filter(condition, input))
    }
  }

  gridTest("preserve the projection for total casts of current functions")(
      Seq(CurrentUser(), CurrentDatabase(), CurrentCatalog(), CurrentPath())) { current =>
    val collated = StringType("UTF8_LCASE")
    val condition = Cast(key, collated) === Cast(current, collated)
    val result = rewriteWithFallback(Seq(insert(condition)))
    val project = result.query.asInstanceOf[Project]
    comparePlans(project.child.asInstanceOf[Join].left, Filter(condition, source))
  }

  test("preserve runtime-replaceable wrappers in analyzed values") {
    val value = new Nvl(key, Literal(0L))
    val result = rewriteWithFallback(Seq(insert(TrueLiteral, value)))
    val project = result.query.asInstanceOf[Project]
    assert(project.projectList.head.asInstanceOf[Alias].child == value)
  }

  test("do not fold expressions when ConstantFolding is excluded") {
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConstantFolding.ruleName) {
      val evaluations = new AtomicInteger()
      val condition = key > CountingConstant(evaluations)
      val value = CountingConstant(evaluations)
      val result = rewriteWithFallback(Seq(insert(condition, value)))
      val project = result.query.asInstanceOf[Project]
      comparePlans(project.child.asInstanceOf[Join].left, Filter(condition, source))
      assert(project.projectList.head.asInstanceOf[Alias].child == value)
      assert(evaluations.get() == 0)
    }
  }

  test("preserve the projection for failing constants when ConstantFolding is excluded") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConstantFolding.ruleName) {
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val condition = bad === 1L
      val result = rewriteWithFallback(Seq(insert(condition, bad)))
      val project = result.query.asInstanceOf[Project]
      comparePlans(project.child.asInstanceOf[Join].left, Filter(condition, source))
      assert(project.projectList.head.asInstanceOf[Alias].child == bad)
    }
  }

  test("leave current-time values for the optimizer") {
    val value = Cast(CurrentTimestamp(), LongType, Some("UTC"))
    val result = rewriteWithFallback(Seq(insert(TrueLiteral, value)))
    val project = result.query.asInstanceOf[Project]
    assert(project.projectList.head.asInstanceOf[Alias].child == value)
  }

  gridTest("keep failed folds in MergeRows")(Seq("condition", "value", "if input", "if branch")) {
      position =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val action = position match {
        case "condition" => insert(bad === 1L)
        case "value" => insert(TrueLiteral, bad)
        case "if input" => insert(If(bad === 1L, key > 0L, key < 0L))
        case "if branch" => insert(If(key > 0L, bad === 1L, FalseLiteral))
      }
      val result = rewriteWithFallback(Seq(action))
      assert(result.query.isInstanceOf[MergeRows])
      assert(!action.exists(_.containsTag(ConstantFolding.FAILED_TO_EVALUATE)))
    }
  }

  test("multiple insert actions keep MergeRows") {
    val result = rewrite(Seq(insert(key < 0L, Literal(0L)), insert(TrueLiteral)))
    assert(result.query.isInstanceOf[MergeRows])
  }

  test("a conditional insert value keeps its own failed folds protected") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val value = If(key > 0L, key, IntegralDivide(Literal(1L), Literal(0L)))
      val result = rewriteWithFallback(Seq(insert(TrueLiteral, value)))
      val project = result.query.asInstanceOf[Project]
      assert(project.projectList.head.asInstanceOf[Alias].child == value)
    }
  }

  namedGridTest("preserve false and null insert conditions")(
      Map("false" -> FalseLiteral, "boolean null" -> Literal.create(null, BooleanType),
        "void null" -> Literal(null))) { condition =>
    val result = rewriteWithFallback(Seq(insert(condition)))
    val project = result.query.asInstanceOf[Project]
    val expected = if (condition.dataType == NullType) Cast(condition, BooleanType) else condition
    comparePlans(project.child.asInstanceOf[Join].left, Filter(expected, source))
  }

  gridTest("cast rejected null-type conditions in insert-only MergeRows")(Seq(false, true)) {
      multipleClauses =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val condition = AssertTrue(deferredCurrentCondition)
      assert(condition.dataType == NullType)
      val actions = if (multipleClauses) Seq(insert(condition), insert(TrueLiteral)) else {
        Seq(insert(condition))
      }
      val result = rewriteWithFallback(actions)
      val rows = result.query.asInstanceOf[MergeRows]
      assert(rows.notMatchedInstructions.head.condition == Cast(condition, BooleanType))
    }
  }

  gridTest("keep current-like source filters without a detected failure")(for {
    current <- Seq(CurrentUser(), CurrentDatabase(), CurrentCatalog(), CurrentPath())
    kind <- Seq("comparison", "IN", "prefix", "split_part", "map", "struct")
  } yield (current, kind)) { case (current, kind) =>
    val value = Cast(key, StringType)
    val condition = kind match {
      case "comparison" => value === Lower(current)
      case "IN" => In(value, Seq(Lower(current)))
      case "prefix" => StartsWith(value, Lower(current))
      case "split_part" => value === SplitPart(current, Literal("@"), Literal(1))
      case "map" =>
        value === ElementAt(StringToMap(Concat(Seq(Literal("u:"), current)),
          Literal(","), Literal(":")), Literal("u"))
      case "struct" =>
        val schema = new StructType().add("u", StringType)
        value === GetStructField(JsonToStructs(schema, Map.empty, current, Some("UTC")), 0)
    }
    val project = rewriteWithFallback(Seq(insert(condition))).query.asInstanceOf[Project]
    assert(project.child.asInstanceOf[Join].left.asInstanceOf[Filter].condition == condition)
  }

  test("defer numeric current-function casts inside string folds") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val value = Cast(Cast(CurrentUser(), LongType), StringType)
      val condition = Cast(key, StringType) === value
      val rows = rewriteWithFallback(Seq(insert(condition))).query.asInstanceOf[MergeRows]
      comparePlans(rows.child.asInstanceOf[Join].left, source)
      assert(rows.notMatchedInstructions.head.condition == condition)
    }
  }

  gridTest("push prepared current-function conjuncts across a rejection")(for {
    kind <- Seq("user", "date", "timestamp", "timezone", "literal cast")
    currentFirst <- Seq(false, true)
  } yield (kind, currentFirst)) { case (kind, currentFirst) =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val extra = kind match {
        case "user" | "timezone" => AttributeReference("context", StringType)()
        case "date" => AttributeReference("context", DateType)()
        case "timestamp" => AttributeReference("context", TimestampType)()
        case "literal cast" => AttributeReference("context", LongType)()
      }
      val input = LocalRelation(key, extra)
      val current = kind match {
        case "user" => Lower(CurrentUser())
        case "date" => CurrentDate(Some("UTC"))
        case "timestamp" => CurrentTimestamp()
        case "timezone" => CurrentTimeZone()
        case "literal cast" => Cast(Literal("5"), LongType)
      }
      val accepted = extra === current
      val rejected = deferredCurrentCondition
      val condition = if (currentFirst) accepted && rejected else rejected && accepted
      val rows = rewriteWithFallback(Seq(insert(condition)), input = input)
        .query.asInstanceOf[MergeRows]
      val filter = rows.child.asInstanceOf[Join].left.asInstanceOf[Filter]
      assert(filter.condition == accepted)
      assert(rows.notMatchedInstructions.head.condition == rejected)

      val failable = Cast(Lower(Cast(key, StringType)), extra.dataType, Some("UTC"))
      val failableInput = Project(
        Seq(key, Alias(failable, extra.name)(exprId = extra.exprId)), source)
      val guarded = rewriteWithFallback(Seq(insert(condition)), input = failableInput)
        .query.asInstanceOf[Project]
      comparePlans(guarded.child.asInstanceOf[Join].left, Filter(condition, failableInput))
    }
  }

  gridTest("probe each INSERT conjunct once even when folding fails")(Seq(false, true)) {
      withConjunction =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val evaluations = new AtomicInteger()
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val rejected = If(key > CountingConstant(evaluations), TrueLiteral, bad === 1L)
      val condition = if (withConjunction) key < 10L && rejected else rejected
      rewriteWithFallback(Seq(insert(condition)))
      assert(evaluations.get() == 1)
    }
  }

  gridTest("defer current-function conditional values with failed alternatives")(
      Seq("coalesce", "nvl")) { kind =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val current = Cast(CurrentDatabase(), LongType, evalMode = EvalMode.TRY)
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val value = kind match {
        case "coalesce" => Coalesce(Seq(current, bad))
        case "nvl" => new Nvl(current, bad)
      }
      val rows = rewriteWithFallback(Seq(insert(TrueLiteral, value)))
        .query.asInstanceOf[MergeRows]
      assert(rows.notMatchedInstructions.head.outputs.head.head == value)
    }
  }

  gridTest("defer values while retaining a guard on failable inputs")(Seq(false, true)) {
      inSource =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val bad = IntegralDivide(Literal(1L), Literal(0L))
      val condition = If(key > 0L, TrueLiteral, bad === 1L)
      val input = if (inSource) Filter(IntegralDivide(key, key - 1L) > 0L, source) else source
      val join = if (inSource) joinCondition else {
        joinCondition && IntegralDivide(key, key - 1L) > 0L
      }
      val rows = rewriteWithFallback(Seq(insert(condition, bad)), join, input)
        .query.asInstanceOf[MergeRows]
      assert(rows.notMatchedInstructions.head.condition == TrueLiteral)
      assert(rows.notMatchedInstructions.head.outputs.head.head == bad)
      assert(rows.child.asInstanceOf[Join].left.asInstanceOf[Filter].condition == condition)
    }
  }

  private case class CountingConstant(evaluations: AtomicInteger)
      extends LeafExpression with CodegenFallback {
    override def foldable: Boolean = true
    override def nullable: Boolean = false
    override def dataType: DataType = LongType
    override def eval(input: InternalRow): Any = {
      evaluations.incrementAndGet()
      5L
    }
  }
}
