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

import java.time.Instant

import org.apache.spark.SparkException
import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{EmptyFunctionRegistry, EmptyTableFunctionRegistry, FakeSystemCatalog, FakeV2SessionCatalog, ResolvedIdentifier, TempResolvedColumn}
import org.apache.spark.sql.catalyst.catalog.{InMemoryCatalog, SessionCatalog}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.catalyst.expressions.variant.ParseJson
import org.apache.spark.sql.catalyst.plans.{Inner, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical.{CreateVariable, DefaultValueExpression, DeleteFromTable, ExternalLookupCacheOptions, ExternalLookupJoin, LocalRelation, LogicalPlan, MergeRows, Project}
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.connector.catalog.{DefaultCatalogManager, Identifier}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.connector.catalog.functions.ScalarFunction
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, DataType, DateType, IntegerType, ObjectType, StringType, StructType, TimestampNTZType, TimestampType, TimeType}

class RewriteWithExpressionSuite extends PlanTest {

  object Optimizer extends RuleExecutor[LogicalPlan] {
    val batches = Batch("Rewrite With expression", FixedPoint(5),
      PullOutGroupingExpressions,
      RewriteWithExpression) :: Nil
  }

  private val testRelation = LocalRelation($"a".int, $"b".int)
  private val testRelation2 = LocalRelation($"x".int, $"y".int)

  private val catalogManager = new DefaultCatalogManager(
    FakeV2SessionCatalog,
    new SessionCatalog(new InMemoryCatalog, EmptyFunctionRegistry, EmptyTableFunctionRegistry))

  /**
   * Runs the expression-level rewrites in the same order as the optimizer's `FinishAnalysis`
   * batch, then inlines the `With`.
   */
  private def finishAnalysisAndInline(expr: Expression, instant: Instant): Expression = {
    val afterReplace = ReplaceExpressions.replace(expr)
    val afterCurrentTime = ComputeCurrentTime.applyForExpression(afterReplace, instant)
    val afterCurrentLike = ReplaceCurrentLike(catalogManager).applyForExpression(afterCurrentTime)
    RewriteWithExpression.applyForExpression(
      SpecialDatetimeValues.applyForExpression(afterCurrentLike))
  }

  private def normalizeCommonExpressionIds(plan: LogicalPlan): LogicalPlan = {
    plan.transformAllExpressions {
      case a: Alias if a.name.startsWith("_common_expr") =>
        a.withName("_common_expr_0")
      case a: AttributeReference if a.name.startsWith("_common_expr") =>
        a.withName("_common_expr_0")
    }
  }

  override def comparePlans(
    plan1: LogicalPlan, plan2: LogicalPlan, checkAnalysis: Boolean = true): Unit = {
    super.comparePlans(normalizeCommonExpressionIds(plan1), normalizeCommonExpressionIds(plan2))
  }

  test("simple common expression") {
    val a = testRelation.output.head
    val expr = With(a) { case Seq(ref) =>
      ref + ref
    }
    val plan = testRelation.select(expr.as("col"))
    comparePlans(Optimizer.execute(plan), testRelation.select((a + a).as("col")))
  }

  test("applyForExpression inlines a literal referenced more than once") {
    val expr = With(Literal(1)) { case Seq(ref) =>
      ref + ref
    }
    val rewritten = RewriteWithExpression.applyForExpression(expr)
    assert(!rewritten.isInstanceOf[With])
    assert(rewritten == Literal(1) + Literal(1))
  }

  test("applyForExpression inlines a non-literal referenced at most once") {
    // Inlining does not duplicate the definition here, so it is safe whatever the definition is.
    val a = testRelation.output.head
    val referencedOnce = With(a + a) { case Seq(ref) =>
      ref * Literal(2)
    }
    assert(RewriteWithExpression.applyForExpression(referencedOnce) == (a + a) * Literal(2))
    val neverReferenced = With(a + a) { case Seq(_) =>
      Literal(3)
    }
    assert(RewriteWithExpression.applyForExpression(neverReferenced) == Literal(3))
  }

  test("applyForExpression rejects a non-literal referenced more than once") {
    // Inlining would duplicate `a + a` at every reference, violating the evaluate-once contract.
    val a = testRelation.output.head
    val expr = With(a + a) { case Seq(ref) =>
      ref * ref
    }
    intercept[SparkException] {
      RewriteWithExpression.applyForExpression(expr)
    }
  }

  test("applyForExpression inlines a tree of literals referenced more than once") {
    val expr = With(Literal(1) + Literal(1)) { case Seq(ref) =>
      ref * ref
    }
    val rewritten = RewriteWithExpression.applyForExpression(expr)
    assert(rewritten == (Literal(1) + Literal(1)) * (Literal(1) + Literal(1)))
  }

  test("applyForExpression rejects an impure foldable definition referenced more than once") {
    // aes_encrypt becomes a foldable StaticInvoke that draws a fresh random IV on every eval, so
    // two inlined copies would encrypt to different values.
    val aes = ReplaceExpressions.replace(
      new AesEncrypt(Literal("abc".getBytes), Literal("1234567890123456".getBytes)))
    assert(aes.foldable, "the AES rewrite is only interesting while it stays foldable")
    val expr = With(aes) { case Seq(ref) =>
      EqualTo(ref, ref)
    }
    intercept[SparkException] {
      RewriteWithExpression.applyForExpression(expr)
    }
  }

  test("applyForExpression rejects canonicalized common expression ids") {
    // Canonicalization re-numbers ids per `With`, starting from 1, so these two siblings both get
    // id 1: the safe (literal) definition would otherwise mark id 1 safe in the flat `safeIds` set
    // and authorize duplicating the unsafe (per-row attribute) definition with the same id.
    val a = testRelation.output.head
    val safe = With(Literal(1)) { case Seq(ref) => ref + ref }
    val unsafe = With(a) { case Seq(ref) => ref + ref }
    val expr = (safe + unsafe).canonicalized
    intercept[SparkException] {
      RewriteWithExpression.applyForExpression(expr)
    }
  }

  test("applyForExpression rejects current_time referenced more than once") {
    // CurrentTime is not a leaf and its only leaf is a literal precision, so the structural check
    // alone would accept it.
    val expr = With(CurrentTime()) { case Seq(ref) =>
      EqualTo(ref, ref)
    }
    intercept[SparkException] {
      RewriteWithExpression.applyForExpression(expr)
    }
  }

  test("applyForExpression rejects a TIME -> TIMESTAMP cast referenced more than once") {
    // The cast fills its date fields from the current date, so it is not safe to duplicate even
    // though its only leaf is a literal.
    val expr = With(Cast(Literal(0L, TimeType(6)), TimestampNTZType, Some("UTC"))) {
      case Seq(ref) => EqualTo(ref, ref)
    }
    intercept[SparkException] {
      RewriteWithExpression.applyForExpression(expr)
    }
  }

  test("applyForExpression rejects a TIME -> TIMESTAMP_LTZ cast referenced more than once") {
    // Same TimestampType target as the inlined string cast below; only the TIME source makes it
    // unsafe, so the node-level check must key on the source type, not the target.
    val expr = With(Cast(Literal(0L, TimeType(6)), TimestampType, Some("UTC"))) {
      case Seq(ref) => EqualTo(ref, ref)
    }
    intercept[SparkException] {
      RewriteWithExpression.applyForExpression(expr)
    }
  }

  test("applyForExpression inlines a non-TIME timestamp-target cast referenced more than once") {
    // A string -> TIMESTAMP cast carries the CAST_TO_TIMESTAMP tree pattern (keyed on target type
    // alone) but is an ordinary deterministic cast, so it must inline rather than be rejected.
    val cast = Cast(Literal("1970-01-01"), TimestampType, Some("UTC"))
    val expr = With(cast) { case Seq(ref) =>
      EqualTo(ref, ref)
    }
    assert(RewriteWithExpression.applyForExpression(expr) == EqualTo(cast, cast))
  }

  test("applyForExpression inlines an inner def referencing a foldable outer def") {
    val outer = With(Literal(1)) { case Seq(outerRef) =>
      With(outerRef + Literal(1)) { case Seq(innerRef) =>
        innerRef + innerRef
      }
    }
    val rewritten = RewriteWithExpression.applyForExpression(outer)
    assert(!rewritten.exists(_.isInstanceOf[With]))
    assert(!rewritten.exists(_.isInstanceOf[CommonExpressionRef]))
    val inlinedInner = Literal(1) + Literal(1)
    assert(rewritten == inlinedInner + inlinedInner)
  }

  test("applyForExpression rejects an inner def referencing a per-row outer def") {
    // A ref is only safe to duplicate when its definition is: here the outer definition is an
    // attribute, so duplicating `a + 1` would evaluate it once per reference.
    val a = testRelation.output.head
    val outer = With(a) { case Seq(outerRef) =>
      With(outerRef + Literal(1)) { case Seq(innerRef) =>
        innerRef + innerRef
      }
    }
    intercept[SparkException] {
      RewriteWithExpression.applyForExpression(outer)
    }
  }

  test("applyForExpression handles nested With") {
    val inner = With(Literal(1)) { case Seq(ref) =>
      ref * ref
    }
    val outer = With(inner + Literal(2)) { case Seq(ref) =>
      ref + ref
    }
    val rewritten = RewriteWithExpression.applyForExpression(outer)
    assert(!rewritten.exists(_.isInstanceOf[With]))
    assert(!rewritten.exists(_.isInstanceOf[CommonExpressionRef]))
    val inlinedInner = Literal(1) * Literal(1) + Literal(2)
    assert(rewritten == inlinedInner + inlinedInner)
  }

  test("applyForExpression leaves expressions without With unchanged") {
    val a = testRelation.output.head
    assert(RewriteWithExpression.applyForExpression(a + a) == a + a)
  }

  test("applyForExpression defers a ref to an outer common expression to the enclosing With") {
    // The inner `With` is rewritten first, so the outer ref it references is not yet in scope
    // and must be left for the enclosing `With` to inline.
    val outer = With(Literal(1)) { case Seq(outerRef) =>
      With(Literal(2)) { case Seq(innerRef) =>
        outerRef + innerRef
      }
    }
    val rewritten = RewriteWithExpression.applyForExpression(outer)
    assert(!rewritten.exists(_.isInstanceOf[With]))
    assert(!rewritten.exists(_.isInstanceOf[CommonExpressionRef]))
    assert(rewritten == Literal(1) + Literal(2))
  }

  test("applyForExpression rejects current_timestamp that ComputeCurrentTime has not folded") {
    // current_timestamp() is foldable, but each eval re-reads the clock, so inlining it at two
    // references could produce two different values.
    val expr = With(CurrentTimestamp()) { case Seq(ref) =>
      EqualTo(ref, ref)
    }
    intercept[SparkException] {
      RewriteWithExpression.applyForExpression(expr)
    }
  }

  test("applyForExpression inlines current_timestamp folded to one shared literal") {
    val instant = Instant.now()
    val expr = With(CurrentTimestamp()) { case Seq(ref) =>
      EqualTo(ref, ref)
    }
    val expected = Literal.create(DateTimeUtils.instantToMicros(instant), TimestampType)
    assert(finishAnalysisAndInline(expr, instant) == EqualTo(expected, expected))
  }

  test("applyForExpression inlines current_database folded by ReplaceCurrentLike") {
    val expr = With(CurrentDatabase()) { case Seq(ref) =>
      EqualTo(ref, ref)
    }
    val expected = Literal.create(catalogManager.currentNamespace.quoted, StringType)
    assert(finishAnalysisAndInline(expr, Instant.now()) == EqualTo(expected, expected))
  }

  test("applyForExpression inlines a special datetime value folded by SpecialDatetimeValues") {
    val expr = With(Cast(Literal("epoch"), DateType, Some("UTC"))) { case Seq(ref) =>
      EqualTo(ref, ref)
    }
    val expected = Literal(0, DateType)
    assert(finishAnalysisAndInline(expr, Instant.now()) == EqualTo(expected, expected))
  }

  test("applyForExpression inlines a TIME -> TIMESTAMP cast stabilized by ComputeCurrentTime") {
    // ComputeCurrentTime rewrites the cast to a pure makeTimestamp* builder StaticInvoke anchored
    // on a query-stable current-date literal. Even though ConstantFolding (not part of this
    // pipeline) has not folded it to a single literal, inlining it at both references is safe.
    val expr = With(Cast(Literal(0L, TimeType(6)), TimestampNTZType, Some("UTC"))) {
      case Seq(ref) => EqualTo(ref, ref)
    }
    val rewritten = finishAnalysisAndInline(expr, Instant.now())
    assert(!rewritten.exists(_.isInstanceOf[With]))
    val EqualTo(left, right) = rewritten: @unchecked
    assert(ComputeCurrentTime.isMakeTimestampBuilder(left))
    assert(left == right)
  }

  test("applyForExpression inlines a stabilized TIME -> TIMESTAMP_LTZ cast") {
    // The LTZ target reaches isMakeTimestampBuilder through the same gate as the NTZ case above.
    val expr = With(Cast(Literal(0L, TimeType(6)), TimestampType, Some("UTC"))) {
      case Seq(ref) => EqualTo(ref, ref)
    }
    val rewritten = finishAnalysisAndInline(expr, Instant.now())
    assert(!rewritten.exists(_.isInstanceOf[With]))
    val EqualTo(left, right) = rewritten: @unchecked
    assert(ComputeCurrentTime.isMakeTimestampBuilder(left))
    assert(left == right)
  }

  test("non-cheap common expression") {
    val a = testRelation.output.head
    val expr = With(a + a) { case Seq(ref) =>
      ref * ref
    }
    val plan = testRelation.select(expr.as("col"))
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .select((testRelation.output :+ (a + a).as("_common_expr_0")): _*)
        .select(($"_common_expr_0" * $"_common_expr_0").as("col"))
        .analyze
    )
  }

  test("nested WITH expression in the definition expression") {
    val Seq(a, b) = testRelation.output
    val innerExpr = With(a + a) { case Seq(ref) =>
      ref + ref
    }
    val outerExpr = With(innerExpr + b) { case Seq(ref) =>
      ref * ref
    }

    comparePlans(
      Optimizer.execute(testRelation.select(outerExpr.as("col"))),
      testRelation
        .select(star(), (a + a).as("_common_expr_0"))
        .select(a, b, ($"_common_expr_0" + $"_common_expr_0" + b).as("_common_expr_1"))
        .select(($"_common_expr_1" * $"_common_expr_1").as("col"))
        .analyze
    )
  }

  test("nested WITH expression in the main expression") {
    val Seq(a, b) = testRelation.output
    val innerExpr = With(a + a) { case Seq(ref) =>
      ref + ref
    }
    val outerExpr = With(b + b) { case Seq(ref) =>
      ref * ref + innerExpr
    }
    val finalExpr = $"_common_expr_1" * $"_common_expr_1" + ($"_common_expr_0" + $"_common_expr_0")
    comparePlans(
      Optimizer.execute(testRelation.select(outerExpr.as("col"))),
      testRelation
        .select(star(), (b + b).as("_common_expr_1"))
        .select(star(), (a + a).as("_common_expr_0"))
        .select(finalExpr.as("col"))
        .analyze
    )
  }

  test("correlated nested WITH expression is supported") {
    val Seq(a, b) = testRelation.output
    val outerCommonExprDef = CommonExpressionDef(b + b, CommonExpressionId(0))
    val outerRef = new CommonExpressionRef(outerCommonExprDef)
    val rewrittenOuterExpr = (b + b).as("_common_expr_0")

    // The inner expression definition references the outer expression
    val commonExprDef1 = CommonExpressionDef(a + a + outerRef, CommonExpressionId(1))
    val ref1 = new CommonExpressionRef(commonExprDef1)
    val innerExpr1 = With(ref1 + ref1, Seq(commonExprDef1))
    val outerExpr1 = With(outerRef + innerExpr1, Seq(outerCommonExprDef))
    comparePlans(
      Optimizer.execute(testRelation.select(outerExpr1.as("col"))),
      testRelation
        // The first Project contains the common expression of the outer With
        .select(star(), rewrittenOuterExpr)
        // The second Project contains the common expression of the inner With, which references
        // the common expression of the outer With.
        .select(star(), (a + a + $"_common_expr_0").as("_common_expr_1"))
        // The final Project contains the final result expression, which references both common
        // expressions.
        .select(($"_common_expr_0" + ($"_common_expr_1" + $"_common_expr_1")).as("col"))
        .analyze
    )

    val commonExprDef2 = CommonExpressionDef(a + a, CommonExpressionId(2))
    val ref2 = new CommonExpressionRef(commonExprDef2)
    // The inner main expression references the outer expression
    val innerExpr2 = With(ref2 + ref2 + outerRef, Seq(commonExprDef2))
    val outerExpr2 = With(outerRef + innerExpr2, Seq(outerCommonExprDef))
    comparePlans(
      Optimizer.execute(testRelation.select(outerExpr2.as("col"))),
      testRelation
        // The first Project contains the common expression of the outer With
        .select(star(), rewrittenOuterExpr)
        // The second Project contains the common expression of the inner With, which does not
        // reference the common expression of the outer With.
        .select(star(), (a + a).as("_common_expr_2"))
        // The final Project contains the final result expression, which references both common
        // expressions.
        .select(($"_common_expr_0" +
          ($"_common_expr_2" + $"_common_expr_2" + $"_common_expr_0")).as("col"))
        .analyze
    )
  }

  test("WITH expression in filter") {
    val a = testRelation.output.head
    val condition = With(a + a) { case Seq(ref) =>
      ref < 10 && ref > 0
    }
    val plan = testRelation.where(condition)
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .select((testRelation.output :+ (a + a).as("_common_expr_0")): _*)
        .where($"_common_expr_0" < 10 && $"_common_expr_0" > 0)
        .select(testRelation.output: _*)
        .analyze
    )
  }

  test("WITH expression in join condition: only reference left child") {
    val a = testRelation.output.head
    val condition = With(a + a) { case Seq(ref) =>
      ref < 10 && ref > 0
    }
    val plan = testRelation.join(testRelation2, condition = Some(condition))
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .select((testRelation.output :+ (a + a).as("_common_expr_0")): _*)
        .join(testRelation2, condition = Some($"_common_expr_0" < 10 && $"_common_expr_0" > 0))
        .select((testRelation.output ++ testRelation2.output): _*)
        .analyze
    )
  }

  test("WITH expression in join condition: only reference right child") {
    val x = testRelation2.output.head
    val condition = With(x + x) { case Seq(ref) =>
      ref < 10 && ref > 0
    }
    val plan = testRelation.join(testRelation2, condition = Some(condition))
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .join(
          testRelation2.select((testRelation2.output :+ (x + x).as("_common_expr_0")): _*),
          condition = Some($"_common_expr_0" < 10 && $"_common_expr_0" > 0)
        )
        .select((testRelation.output ++ testRelation2.output): _*)
        .analyze
    )
  }

  test("WITH expression in join condition: reference both children") {
    val a = testRelation.output.head
    val x = testRelation2.output.head
    val condition = With(a + x) { case Seq(ref) =>
      ref < 10 && ref > 0
    }
    val plan = testRelation.join(testRelation2, condition = Some(condition))
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .join(
          testRelation2,
          // Can't pre-evaluate, have to inline
          condition = Some((a + x) < 10 && (a + x) > 0)
        )
    )
  }

  test("SPARK-59962: a With in a command's condition is inlined instead of hoisted") {
    val a = testRelation.output.head
    // The condition is translated into source predicates, not evaluated over the child's rows, so a
    // `Project` under the command would sit where the planner expects the table.
    val condition = With(a + a) { case Seq(ref) => ref < 10 && ref > 0 }
    val inlined = (a + a) < 10 && (a + a) > 0
    comparePlans(
      Optimizer.execute(DeleteFromTable(testRelation, condition)),
      DeleteFromTable(testRelation, inlined))

    // Nor is one in a conditional branch kept: a `With` translates to no source predicate.
    comparePlans(
      Optimizer.execute(DeleteFromTable(testRelation, If(a > 0, condition, Literal(false)))),
      DeleteFromTable(testRelation, If(a > 0, inlined, Literal(false))))
  }

  test("SPARK-59962: a nondeterministic definition in a command keeps its With if read twice") {
    // Analysis keeps nondeterministic expressions out of every command but `CreateVariable`, so
    // this only pins that the rule would not read such a definition twice.
    val a = testRelation.output.head
    val definition = Rand(Literal(0L)) + a
    val delete = DeleteFromTable(testRelation, With(definition) { case Seq(ref) =>
      ref < 10 && ref > 0
    })
    assert(Optimizer.execute(delete) == delete)

    // Read once, it is inlined as anywhere else. `copy` keeps the command's output attributes,
    // which the rule must not replace.
    val deleteReadOnce = DeleteFromTable(testRelation,
      With(definition) { case Seq(ref) => ref < 10 })
    assert(Optimizer.execute(deleteReadOnce) == deleteReadOnce.copy(condition = definition < 10))
  }

  test("SPARK-59962: a definition in a DECLARE VARIABLE default is not inlined like a command's") {
    // The default is evaluated rather than stored, so a definition there that is worth memoizing
    // stays in its `With` rather than being substituted at each of its references as a command's.
    val ident = ResolvedIdentifier(FakeSystemCatalog, Identifier.of(Array("session"), "v"))
    // Deterministic but not cheap: the command case would inline it.
    val plusOne = ScalaUDF((i: Int) => i + 1, IntegerType, Seq(Literal(1)), udfName = Some("f"))
    val declare = CreateVariable(
      Seq(ident), DefaultValueExpression(With(plusOne) { case Seq(ref) => ref * ref }, "v"),
      replace = true)
    comparePlans(Optimizer.execute(declare), declare)
  }

  test("SPARK-59954: a With in a DECLARE VARIABLE default leaves the variable names alone") {
    val ident = ResolvedIdentifier(FakeSystemCatalog, Identifier.of(Array("session"), "v"))
    def declare(default: Expression): CreateVariable =
      CreateVariable(Seq(ident), DefaultValueExpression(default, "v"), replace = true)

    // The children are the variable names, not rows, so there is no `Project` to pre-evaluate a
    // definition in. One worth memoizing stays in the default for `CreateVariableExec` to evaluate.
    val kept = declare(With(Rand(Literal(0L))) { case Seq(ref) => ref * ref })
    comparePlans(Optimizer.execute(kept), kept)

    // One that gains nothing from memoizing is inlined, as anywhere else.
    comparePlans(
      Optimizer.execute(declare(With(Literal(3)) { case Seq(ref) => ref * ref })),
      declare(Literal(3) * Literal(3)))
  }

  test("SPARK-58902: a With left in a conditional branch of an aggregate still converges") {
    val Seq(a, b) = testRelation.output
    // Not cheap and referenced twice, so it stays a memoizing `With` rather than being inlined.
    val inBranch = With(a + b) { case Seq(ref) => ref * ref }
    val plan = testRelation.groupBy(a)(max(Coalesce(Seq(a, inBranch))).as("col"))
    // The `PhysicalAggregation` arm restructures the aggregate into a `Project` above it, and its
    // guard is "the expressions contain a `With`", which a surviving one keeps true on every
    // iteration of this fixed-point batch. Without the eq check in the rule this raises
    // `Max iterations (5) reached for batch Rewrite With expression`, one `Project` per iteration.
    val rewritten = Optimizer.execute(plan)
    // Idempotent: running the batch again changes nothing.
    comparePlans(Optimizer.execute(rewritten), rewritten)
    assert(rewritten.collect { case p: Project => p }.size <= 1,
      s"the rule stacked a Project per iteration:\n$rewritten")
  }

  test("SPARK-58902: a cheap or single-reference definition in a branch is still inlined") {
    val Seq(a, b) = testRelation.output
    // A bare attribute is cheap, so inlining it costs nothing.
    val cheap = With(a) { case Seq(ref) => ref * ref }
    comparePlans(
      Optimizer.execute(testRelation.select(Coalesce(Seq(b, cheap)).as("col"))),
      testRelation.select(Coalesce(Seq(b, a * a)).as("col")))

    // Referenced once, so memoizing it would save nothing.
    val singleRef = With(a + b) { case Seq(ref) => ref * Literal(2) }
    comparePlans(
      Optimizer.execute(testRelation.select(Coalesce(Seq(b, singleRef)).as("col"))),
      testRelation.select(Coalesce(Seq(b, (a + b) * Literal(2))).as("col")))

    // Expensive and referenced twice: this is the one worth a `With`.
    val kept = With(a + b) { case Seq(ref) => ref * ref }
    val keptPlan = testRelation.select(Coalesce(Seq(b, kept)).as("col"))
    comparePlans(Optimizer.execute(keptPlan), keptPlan)
  }

  test("SPARK-58902: an inner substitution that duplicates an outer reference is counted") {
    val Seq(a, b) = testRelation.output
    def udf(e: Expression, deterministic: Boolean): PythonUDF =
      PythonUDF("udf", null, IntegerType, Seq(e), PythonEvalType.SQL_BATCHED_UDF, deterministic)

    // With this conf off, `CollapseProject.isCheap` calls any `PythonUDF` cheap whatever its
    // children are, which is what lets an inner definition carrying an outer reference be
    // substituted at both of its references. Counting the outer reference before that happens says
    // once, and the branch path runs bottom-up, so a plan-wide count taken up front would inline
    // the nondeterministic outer definition into both copies -- two draws where there must be one.
    withSQLConf(SQLConf.AVOID_COLLAPSE_UDF_WITH_EXPENSIVE_EXPR.key -> "false") {
      val outerDef = CommonExpressionDef(udf(a, deterministic = false))
      val outerRef = new CommonExpressionRef(outerDef)
      val innerDef = CommonExpressionDef(udf(outerRef, deterministic = true))
      val innerRef = new CommonExpressionRef(innerDef)
      val inner = With(Add(innerRef, innerRef), Seq(innerDef))
      val outer = With(inner, Seq(outerDef))
      val rewritten = Optimizer.execute(testRelation.select(Coalesce(Seq(b, outer)).as("col")))

      val nondet = rewritten.expressions.flatMap(_.collect {
        case u: PythonUDF if !u.udfDeterministic => u
      })
      assert(nondet.length == 1, s"the nondeterministic definition was inlined twice:\n$rewritten")
      // It stayed memoized: the surviving `With` still defines it, and both reads go through a
      // reference to it.
      val withs = rewritten.expressions.flatMap(_.collect { case w: With => w })
      assert(withs.length == 1, s"expected one surviving With:\n$rewritten")
      assert(withs.head.defs.map(_.child) == nondet, s"the wrong definition survived:\n$rewritten")
      assert(withs.head.child.collect { case r: CommonExpressionRef => r }.length == 2,
        s"expected two references to the surviving definition:\n$rewritten")
    }
  }

  test("SPARK-58902: a reference inside a sibling definition keeps that definition memoized") {
    val Seq(a, b) = testRelation.output
    def udf(e: Expression, deterministic: Boolean): PythonUDF =
      PythonUDF("udf", null, IntegerType, Seq(e), PythonEvalType.SQL_BATCHED_UDF, deterministic)

    // The reference to the first definition sits inside the second one, once. Substituting the
    // second definition at both of its references would duplicate it, so counting it as read once
    // would inline the nondeterministic first definition into both copies. Nothing builds this
    // shape -- the helper puts references only in `child` -- but the rewrite is what would have to
    // survive it, and it cannot fall back on evaluation failing.
    withSQLConf(SQLConf.AVOID_COLLAPSE_UDF_WITH_EXPENSIVE_EXPR.key -> "false") {
      val firstDef = CommonExpressionDef(udf(a, deterministic = false))
      val firstRef = new CommonExpressionRef(firstDef)
      val secondDef = CommonExpressionDef(udf(firstRef, deterministic = true))
      val secondRef = new CommonExpressionRef(secondDef)
      val w = With(Add(secondRef, secondRef), Seq(firstDef, secondDef))
      val rewritten = Optimizer.execute(testRelation.select(Coalesce(Seq(b, w)).as("col")))

      val nondet = rewritten.expressions.flatMap(_.collect {
        case u: PythonUDF if !u.udfDeterministic => u
      })
      assert(nondet.length == 1,
        s"the nondeterministic definition was inlined more than once:\n$rewritten")
      // The count alone would also hold on a plan that kept nothing, or that kept the definition
      // with references the rebuilt `With` does not bind, so pin the structure the memoization
      // needs: one surviving `With`, the nondeterministic definition inside it, and every reference
      // left in the tree naming an id that `With` defines.
      val withs = rewritten.expressions.flatMap(_.collect { case w: With => w })
      assert(withs.length == 1, s"expected one surviving With, got ${withs.length}:\n$rewritten")
      assert(withs.head.defs.exists(d => d.child.exists {
        case u: PythonUDF => !u.udfDeterministic
        case _ => false
      }), s"the surviving With does not hold the nondeterministic definition:\n$rewritten")
      val definedIds = withs.head.defs.map(_.id).toSet
      val refIds = rewritten.expressions.flatMap(_.collect { case r: CommonExpressionRef => r.id })
      assert(refIds.nonEmpty && refIds.forall(definedIds.contains),
        s"a reference is left without a With that defines it:\n$rewritten")
    }
  }

  test("SPARK-58902: a branch-local With keeps only the definitions worth memoizing") {
    val Seq(a, b) = testRelation.output
    // Two definitions in one `With`, one of each kind, so the rule has to rebuild the `With` around
    // what is left rather than inline all of them or keep all of them. The other branch-local tests
    // each use a single definition, which only exercises those two ends.
    val expr = With(a, a + b) { case Seq(cheap, expensive) =>
      Add(cheap * cheap, expensive * expensive)
    }
    val plan = testRelation.select(Coalesce(Seq(b, expr)).as("col"))
    val rewritten = Optimizer.execute(plan)

    val withs = rewritten.expressions.flatMap(_.collect { case w: With => w })
    assert(withs.length == 1, s"expected one surviving With:\n$rewritten")
    val kept = withs.head
    assert(kept.defs.map(_.child) == Seq(a + b), s"the wrong definition was kept:\n$rewritten")
    // The inlined definition's id is gone from the tree, not left as a reference nobody binds.
    val keptIds = kept.defs.map(_.id).toSet
    val refIds = rewritten.expressions.flatMap(_.collect { case r: CommonExpressionRef => r.id })
    assert(refIds.nonEmpty && refIds.forall(keptIds.contains),
      s"a reference to an inlined definition survived:\n$rewritten")
    // The cheap definition was substituted at both of its references, not just the first.
    assert(kept.child.collectFirst { case Add(l, _, _) => l }.contains(a * a),
      s"the cheap definition was not inlined at every reference:\n$rewritten")
    // The rebuilt `With` binds the references it carried over from the one it replaced, which is
    // what the value proves: a = 2 inlined twice, a + b = 5 memoized and squared.
    val bound = BindReferences.bindReference(
      rewritten.expressions.head.children.head.asInstanceOf[Coalesce].children.last,
      testRelation.output)
    assert(bound.eval(InternalRow(2, 3)) == 2 * 2 + 5 * 5)
    // Running the batch again changes nothing: the rebuilt `With` is a fixed point.
    comparePlans(Optimizer.execute(rewritten), rewritten)
  }

  test("SPARK-58902: a cheap definition is only inlined if it is also deterministic") {
    val Seq(a, b) = testRelation.output
    def udf(e: Expression, deterministic: Boolean): PythonUDF =
      PythonUDF("udf", null, IntegerType, Seq(e), PythonEvalType.SQL_BATCHED_UDF, deterministic)

    // `CollapseProject.isCheap` admits a `PythonUDF` whose arguments are cheap, but it answers what
    // one evaluation costs, not whether a second one would agree with the first. A nondeterministic
    // one referenced twice has to stay memoized.
    val nondet = With(udf(a, deterministic = false)) { case Seq(ref) => ref * ref }
    val nondetPlan = testRelation.select(Coalesce(Seq(b, nondet)).as("col"))
    comparePlans(Optimizer.execute(nondetPlan), nondetPlan)

    // The deterministic one is inlined, as cheapness alone would have it.
    val det = With(udf(a, deterministic = true)) { case Seq(ref) => ref * ref }
    comparePlans(
      Optimizer.execute(testRelation.select(Coalesce(Seq(b, det)).as("col"))),
      testRelation.select(
        Coalesce(Seq(b, udf(a, deterministic = true) * udf(a, deterministic = true))).as("col")))

    // The same conjunct governs the main rewrite path, which has no `Coalesce` above it: there the
    // definition is hoisted into a child `Project` instead of being substituted. Nothing in this
    // batch sends it back -- `PlanHelper.specialExpressionsInUnsupportedOperator` collects only
    // window, aggregate and generator expressions, so the `fakeProj` check does not force the
    // substitution. What keeps `CollapseProject` from copying the alias back into its two consumers
    // is that it requires a deterministic producer, which this suite's batch does not exercise.
    val nondetMainPath = With(udf(a, deterministic = false)) { case Seq(ref) => ref * ref }
    comparePlans(
      Optimizer.execute(testRelation.select(nondetMainPath.as("col"))),
      testRelation
        .select((testRelation.output :+ udf(a, deterministic = false).as("_common_expr_0")): _*)
        .select(($"_common_expr_0" * $"_common_expr_0").as("col"))
        .analyze)
  }

  test("WITH expression inside conditional expression") {
    val a = testRelation.output.head
    val inBranch = With(a + a) { case Seq(ref) => ref * ref }
    val expr = Coalesce(Seq(a, inBranch))
    val plan = testRelation.select(expr.as("col"))
    // A `With` in a conditional branch is left where it is: it cannot go into a project, which is
    // always evaluated, and it memoizes its definition per row itself, so the definition is still
    // evaluated once rather than once per reference.
    comparePlans(Optimizer.execute(plan), testRelation.select(expr.as("col")))

    val expr2 = Coalesce(Seq(With(a + a) { case Seq(ref) =>
      ref * ref
    }, a))
    val plan2 = testRelation.select(expr2.as("col"))
    // With in the always-evaluated branches can still be optimized.
    comparePlans(
      Optimizer.execute(plan2),
      testRelation
        .select((testRelation.output :+ (a + a).as("_common_expr_0")): _*)
        .select(Coalesce(Seq(($"_common_expr_0" * $"_common_expr_0"), a)).as("col"))
        .analyze
    )
  }

  test("WITH in a conditional branch referencing an outer common expression") {
    val a = testRelation.output.head
    // The conditional branch holds a nested `With` referencing the outer common expression.
    // Both are inlined; the outer ref must survive the inner rewrite.
    val expr = With(a + a) { case Seq(outerRef) =>
      Coalesce(Seq(a, With(a * a) { case Seq(innerRef) =>
        outerRef + innerRef
      }))
    }
    val plan = testRelation.select(expr.as("col"))
    val inlinedExpr = Coalesce(Seq(a, (a + a) + (a * a)))
    comparePlans(Optimizer.execute(plan), testRelation.select(inlinedExpr.as("col")))
  }

  test("SPARK-61920: a With in a MERGE instruction is not pre-evaluated under MergeRows") {
    val Seq(a, b) = testRelation.output
    def mergeRows(instruction: MergeRows.Instruction): MergeRows = MergeRows(
      isSourceRowPresent = TrueLiteral,
      isTargetRowPresent = TrueLiteral,
      matchedInstructions = Seq(MergeRows.Discard(a === 0), instruction),
      notMatchedInstructions = Nil,
      notMatchedBySourceInstructions = Nil,
      checkCardinality = false,
      output = testRelation.output,
      child = testRelation)

    // `MergeRowsExec` evaluates an instruction only for the rows that reach it, here the rows the
    // `Discard` does not take, while a `Project` under `MergeRows` would evaluate the definition
    // for every row. Not cheap and referenced twice, it stays a `With` in the instruction.
    val kept = mergeRows(MergeRows.Keep(MergeRows.Update,
      With(a + b) { case Seq(ref) => ref >= 1 && ref <= 10 }, testRelation.output))
    comparePlans(Optimizer.execute(kept), kept)

    // A definition that gains nothing from memoizing is inlined, as in a conditional branch.
    def nullIfZero(e: Expression): Expression = If(e === 0, Literal(null, IntegerType), e)
    val inlined = mergeRows(MergeRows.Keep(MergeRows.Update, TrueLiteral,
      Seq(With(a) { case Seq(ref) => nullIfZero(ref) }, b)))
    comparePlans(
      Optimizer.execute(inlined),
      mergeRows(MergeRows.Keep(MergeRows.Update, TrueLiteral, Seq(nullIfZero(a), b))))
  }

  test("SPARK-62323: a With in a higher-order function is hoisted only if always evaluated") {
    val Seq(a, b) = testRelation.output
    val x = NamedLambdaVariable("x", IntegerType, nullable = true)
    val y = NamedLambdaVariable("y", IntegerType, nullable = true)
    val arr = CreateArray(Seq(a, b))
    def transform(arg: Expression, body: Expression, v: NamedLambdaVariable = x): Expression =
      ArrayTransform(arg, LambdaFunction(body, Seq(v)))
    def select(e: Expression): LogicalPlan = testRelation.select(e.as("col"))

    // Expensive and referenced twice, so it stays a `With` in the lambda function, whether
    // or not it reads a lambda variable.
    val xJoined = ArrayJoin(CreateArray(Seq(x.cast(StringType))), Literal("-"), None)
    val kept = select(transform(arr, With(xJoined) { case Seq(ref) => ref === ref }))
    comparePlans(Optimizer.execute(kept), kept)
    val joined = ArrayJoin(CreateArray(Seq(a.cast(StringType))), Literal("-"), None)
    val expensivePlan = select(transform(arr, With(joined) { case Seq(ref) => ref === ref }))
    comparePlans(Optimizer.execute(expensivePlan), expensivePlan)

    // A definition that gains nothing from memoizing is inlined: the variable, a field of it, a
    // collation of it, or one referenced once. In a lambda function reached through the
    // higher-order function case, these are also cheap to duplicate; the conditional-branch case
    // below is the one that depends on counting a lambda variable as an attribute.
    comparePlans(
      Optimizer.execute(select(transform(arr, With(x) { case Seq(ref) => ref * ref }))),
      select(transform(arr, x * x)))
    val s = NamedLambdaVariable("s", new StructType().add("f", IntegerType), nullable = true)
    val structs = CreateArray(Seq(CreateNamedStruct(Seq(Literal("f"), a))))
    val field = GetStructField(s, 0, Some("f"))
    comparePlans(
      Optimizer.execute(select(transform(structs, With(field) { case Seq(ref) => ref * ref }, s))),
      select(transform(structs, field * field, s)))
    val t = NamedLambdaVariable("t", StringType, nullable = true)
    val strs = CreateArray(Seq(Literal("a")))
    val collated = Collate(t, ResolvedCollation("UTF8_LCASE"))
    val compared = With(collated) { case Seq(ref) => ref === ref }
    comparePlans(
      Optimizer.execute(select(transform(strs, compared, t))),
      select(transform(strs, collated === collated, t)))
    comparePlans(
      Optimizer.execute(select(transform(arr, With(x + 1) { case Seq(ref) => ref * Literal(2) }))),
      select(transform(arr, (x + 1) * Literal(2))))
    // In a conditional branch, the higher-order function case is not reached and only the
    // definitions that gain nothing are inlined. A lambda variable counts as an attribute there.
    comparePlans(
      Optimizer.execute(select(If(a > 0, transform(arr, With(x) { case Seq(ref) => ref * ref }),
        arr))),
      select(If(a > 0, transform(arr, x * x), arr)))

    // Any other deterministic definition that is not expensive is inlined too, whether or not it
    // reads a lambda variable: a kept `With` is `Unevaluable`, which stops the rules that would
    // otherwise rewrite the plan. That includes a non-SQL expression, such as the `StaticInvoke`
    // that `base64` becomes.
    comparePlans(
      Optimizer.execute(select(transform(arr, With(x + 1) { case Seq(ref) => ref * ref }))),
      select(transform(arr, (x + 1) * (x + 1))))
    comparePlans(
      Optimizer.execute(select(transform(arr, With(a + 1) { case Seq(ref) => ref * ref }))),
      select(transform(arr, (a + 1) * (a + 1))))
    val invoked =
      StaticInvoke(classOf[java.lang.Math], IntegerType, "abs", Seq(a), Seq(IntegerType))
    comparePlans(
      Optimizer.execute(select(transform(arr, With(invoked) { case Seq(ref) => ref * ref }))),
      select(transform(arr, invoked * invoked)))

    // A user-defined function that is deterministic and not expensive keeps its `With`, whether it
    // is a `UserDefinedExpression`, such as a Hive UDF, or a DSv2 function's magic method.
    val identity = new ScalarFunction[Integer] {
      override def inputTypes(): Array[DataType] = Array(IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "identity"
      override def produceResult(input: InternalRow): Integer = input.getInt(0)
    }
    val applied = ApplyFunctionExpression(identity, Seq(a))
    val staticMagic = StaticInvoke(classOf[java.lang.Math], IntegerType, "abs", Seq(a),
      Seq(IntegerType), scalarFunction = Some(identity))
    val magic = Invoke(Literal.create(identity, ObjectType(identity.getClass)), "invoke",
      IntegerType, Seq(a), Seq(IntegerType))
    Seq(applied, staticMagic, magic).foreach { udf =>
      val keptUdf = select(transform(arr, With(udf) { case Seq(ref) => ref * ref }))
      comparePlans(Optimizer.execute(keptUdf), keptUdf)
    }

    // `aes_encrypt` keeps its `With` only when it may generate a random IV (a mode other than a
    // constant ECB, with an empty or non-constant IV). ECB, explicit non-empty IVs and a NULL mode
    // or IV inline.
    def aesEncryptCall(mode: Expression, iv: Expression): Expression = {
      val emptyBin = Cast(Literal(""), BinaryType)
      val key = Cast(Literal("abcdefghijklmnop"), BinaryType)
      StaticInvoke(classOf[ExpressionImplUtils], BinaryType, "aesEncrypt",
        Seq(a.cast(StringType).cast(BinaryType), key, mode, Literal("DEFAULT"), iv, emptyBin),
        Seq(BinaryType, BinaryType, StringType, StringType, BinaryType, BinaryType))
    }
    val emptyIv = Cast(Literal(""), BinaryType)
    val dynamicIv = a.cast(StringType).cast(BinaryType)
    val unhexIv = Unhex(Literal("000000000000000000000000"))
    val literalIv = Literal(Array.fill[Byte](12)(1))
    val castIv = Cast(Literal("0123456789abcdef"), BinaryType)
    Seq(
      aesEncryptCall(Literal("GCM"), emptyIv),
      aesEncryptCall(Literal("CBC"), emptyIv),
      aesEncryptCall(a.cast(StringType), emptyIv),
      aesEncryptCall(Literal("GCM"), dynamicIv)
    ).foreach { randomIvAes =>
      val keptAes = select(transform(arr, With(randomIvAes) { case Seq(ref) => ref === ref }))
      comparePlans(Optimizer.execute(keptAes), keptAes)
    }
    Seq(
      aesEncryptCall(Literal("ECB"), emptyIv),
      aesEncryptCall(Literal("ecb"), emptyIv),
      aesEncryptCall(Literal("GCM"), unhexIv),
      aesEncryptCall(Literal("GCM"), literalIv),
      aesEncryptCall(Literal("CBC"), castIv),
      aesEncryptCall(a.cast(StringType), unhexIv),
      aesEncryptCall(Literal(null, StringType), emptyIv),
      aesEncryptCall(Literal("GCM"), Literal(null, BinaryType))
    ).foreach { deterministicAes =>
      comparePlans(
        Optimizer.execute(select(transform(arr,
          With(deterministicAes) { case Seq(ref) => ref === ref }))),
        select(transform(arr, deterministicAes === deterministicAes)))
    }

    // A `With` in a conditional branch of an always-evaluated argument is left for the main
    // rewrite to hoist where it can, not duplicated here.
    val branch = With(a + 1) { case Seq(ref) => ref * ref }
    val inBranch = If(a > 0, CreateArray(Seq(branch)), CreateArray(Seq(a)))
    val keptBranch = select(transform(inBranch, x))
    comparePlans(Optimizer.execute(keptBranch), keptBranch)

    // The array argument is always evaluated, so a definition there is hoisted into a `Project`.
    val common = (a + b).as("_common_expr_0")
    comparePlans(
      Optimizer.execute(select(transform(With(a + b) { case Seq(ref) =>
        CreateArray(Seq(ref, ref))
      }, x))),
      testRelation
        .select((testRelation.output :+ common): _*)
        .select(transform(CreateArray(Seq(common.toAttribute, common.toAttribute)), x).as("col")))

    // `zip_with` and `map_zip_with` evaluate their second argument only if the first one is not
    // null, so an expensive `With` there stays where it is, while one in the first argument is
    // hoisted.
    val skipped = With(joined) { case Seq(ref) => Concat(Seq(ref, ref)) }
    val zipWith = LambdaFunction(y, Seq(x, y))
    comparePlans(
      Optimizer.execute(select(ZipWith(
        With(a + b) { case Seq(ref) => CreateArray(Seq(ref, ref)) },
        CreateArray(Seq(skipped)),
        zipWith))),
      testRelation
        .select((testRelation.output :+ common): _*)
        .select(ZipWith(
          CreateArray(Seq(common.toAttribute, common.toAttribute)),
          CreateArray(Seq(skipped)),
          zipWith).as("col")))
    val k = NamedLambdaVariable("k", IntegerType, nullable = false)
    val mapZipWith = LambdaFunction(y, Seq(k, x, y))
    comparePlans(
      Optimizer.execute(select(MapZipWith(
        With(a + b) { case Seq(ref) => CreateMap(Seq(Literal(1), ref, Literal(2), ref)) },
        CreateMap(Seq(Literal(1), skipped)),
        mapZipWith))),
      testRelation
        .select((testRelation.output :+ common): _*)
        .select(MapZipWith(
          CreateMap(Seq(Literal(1), common.toAttribute, Literal(2), common.toAttribute)),
          CreateMap(Seq(Literal(1), skipped)),
          mapZipWith).as("col")))
    // `aggregate` evaluates its start value only if the array is not null.
    val acc = NamedLambdaVariable("acc", StringType, nullable = true)
    val finishAcc = NamedLambdaVariable("acc", StringType, nullable = true)
    val aggregate = select(ArrayAggregate(arr, skipped,
      LambdaFunction(Concat(Seq(acc, Cast(x, StringType))), Seq(acc, x)),
      LambdaFunction(finishAcc, Seq(finishAcc))))
    comparePlans(Optimizer.execute(aggregate), aggregate)
    // A definition that is not expensive is inlined even in a skipped argument.
    val cheapSkipped = With(a + 1) { case Seq(ref) => ref * ref }
    comparePlans(
      Optimizer.execute(select(ZipWith(arr, CreateArray(Seq(cheapSkipped)), zipWith))),
      select(ZipWith(arr, CreateArray(Seq((a + 1) * (a + 1))), zipWith)))
  }

  test("WITH expression in grouping exprs") {
    val a = testRelation.output.head
    val expr1 = With(a + 1) { case Seq(ref) =>
      ref * ref
    }
    val expr2 = With(a + 1) { case Seq(ref) =>
      ref * ref
    }
    val expr3 = With(a + 1) { case Seq(ref) =>
      ref * ref
    }
    val plan = testRelation.groupBy(expr1)(
      (expr2 + 2).as("col1"),
      count(expr3 - 3).as("col2")
    )
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .select(testRelation.output :+ (a + 1).as("_common_expr_0"): _*)
        .select(testRelation.output :+
          ($"_common_expr_0" * $"_common_expr_0").as("_groupingexpression"): _*)
        .select(testRelation.output ++ Seq($"_groupingexpression",
          (a + 1).as("_common_expr_1")): _*)
        .groupBy($"_groupingexpression")(
          $"_groupingexpression",
          count($"_common_expr_1" * $"_common_expr_1" - 3).as("_aggregateexpression")
        )
        .select(($"_groupingexpression" + 2).as("col1"), $"_aggregateexpression".as("col2"))
        .analyze
    )
    // Running CollapseProject after the rule cleans up the unnecessary projections.
    comparePlans(
      CollapseProject(Optimizer.execute(plan)),
      testRelation
        .select(testRelation.output :+ (a + 1).as("_common_expr_0"): _*)
        .select(testRelation.output ++ Seq(
          ($"_common_expr_0" * $"_common_expr_0").as("_groupingexpression"),
          (a + 1).as("_common_expr_1")): _*)
        .groupBy($"_groupingexpression")(
          ($"_groupingexpression" + 2).as("col1"),
          count($"_common_expr_1" * $"_common_expr_1" - 3).as("col2")
        )
        .analyze
    )
  }

  test("WITH expression in aggregate exprs") {
    val Seq(a, b) = testRelation.output
    val expr1 = With(a + 1) { case Seq(ref) =>
      ref * ref
    }
    val expr2 = With(b + 2) { case Seq(ref) =>
      ref * ref
    }
    val plan = testRelation.groupBy(a)(
      (a + 3).as("col1"),
      expr1.as("col2"),
      max(expr2).as("col3")
    )
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .select(testRelation.output :+ (b + 2).as("_common_expr_0"): _*)
        .groupBy(a)(a, max($"_common_expr_0" * $"_common_expr_0").as("_aggregateexpression"))
        .select(a, $"_aggregateexpression", (a + 1).as("_common_expr_1"))
        .select(
          (a + 3).as("col1"),
          ($"_common_expr_1" * $"_common_expr_1").as("col2"),
          $"_aggregateexpression".as("col3")
        )
        .analyze
    )
  }

  test("WITH common expression is aggregate function") {
    val a = testRelation.output.head
    val expr = With(count(a - 1)) { case Seq(ref) =>
      ref * ref
    }
    val plan = testRelation.groupBy(a)(
      (a - 1).as("col1"),
      expr.as("col2")
    )
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .groupBy(a)(a, count(a - 1).as("_aggregateexpression"))
        .select(
          (a - 1).as("col1"),
          ($"_aggregateexpression" * $"_aggregateexpression").as("col2")
        )
        .analyze
    )
  }

  test("aggregate functions in child of WITH expression with ref is not supported") {
    val a = testRelation.output.head
    intercept[java.lang.AssertionError] {
      val expr = With(a - 1) { case Seq(ref) =>
        sum(ref * ref)
      }
      val plan = testRelation.groupBy(a)(
        (a - 1).as("col1"),
        expr.as("col2")
      )
      Optimizer.execute(plan)
    }
  }

  test("WITH expression nested in aggregate function") {
    val a = testRelation.output.head
    val expr = With(a + 1) { case Seq(ref) =>
      ref * ref
    }
    val nestedExpr = With(a - 1) { case Seq(ref) =>
      ref * max(expr) + ref
    }
    val plan = testRelation.groupBy(a)(nestedExpr.as("col")).analyze
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .select(testRelation.output :+ (a + 1).as("_common_expr_0"): _*)
        .groupBy(a)(a, max($"_common_expr_0" * $"_common_expr_0").as("_aggregateexpression"))
        .select($"a", $"_aggregateexpression", (a - 1).as("_common_expr_1"))
        .select(($"_common_expr_1" * $"_aggregateexpression" + $"_common_expr_1").as("col"))
        .analyze
    )
  }

  test("WITH expression in window exprs") {
    val Seq(a, b) = testRelation.output
    val expr1 = With(a + 1) { case Seq(ref) =>
      ref * ref
    }
    val expr2 = With(b + 2) { case Seq(ref) =>
      ref * ref
    }
    val frame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
    val plan = testRelation
      .window(
        Seq(windowExpr(count(a), windowSpec(Seq(expr2), Nil, frame)).as("col2")),
        Seq(expr2),
        Nil
      )
      .window(
        Seq(windowExpr(sum(expr1), windowSpec(Seq(a), Nil, frame)).as("col3")),
        Seq(a),
        Nil
      )
      .select((a - 1).as("col1"), $"col2", $"col3")
      .analyze
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .select(a, b, (b + 2).as("_common_expr_0"))
        .window(
          Seq(windowExpr(count(a), windowSpec(Seq($"_common_expr_0" * $"_common_expr_0"), Nil,
            frame)).as("col2")),
          Seq($"_common_expr_0" * $"_common_expr_0"),
          Nil
        )
        .select(a, b, $"col2")
        .select(a, b, $"col2", (a + 1).as("_common_expr_1"))
        .window(
          Seq(windowExpr(sum($"_common_expr_1" * $"_common_expr_1"),
            windowSpec(Seq(a), Nil, frame)).as("col3")),
          Seq(a),
          Nil
        )
        .select(a, b, $"col2", $"col3")
        .select((a - 1).as("col1"), $"col2", $"col3")
        .analyze
    )
  }

  test("WITH common expression is window function") {
    val a = testRelation.output.head
    val frame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
    val winExpr = windowExpr(sum(a), windowSpec(Seq(a), Nil, frame))
    val expr = With(winExpr) {
      case Seq(ref) => ref * ref
    }
    val plan = testRelation.select(expr.as("col")).analyze
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .select(a)
        .window(Seq(winExpr.as("_we0")), Seq(a), Nil)
        .select(a, $"_we0", ($"_we0" * $"_we0").as("col"))
        .select($"col")
        .analyze
    )
  }

  test("window functions in child of WITH expression with ref is not supported") {
    val a = testRelation.output.head
    intercept[java.lang.AssertionError] {
      val expr = With(a - 1) { case Seq(ref) =>
        ref + windowExpr(sum(ref), windowSpec(Seq(a), Nil, UnspecifiedFrame))
      }
      val plan = testRelation.window(Seq(expr.as("col")), Seq(a), Nil)
      Optimizer.execute(plan)
    }
  }

  test("SPARK-48252: TempResolvedColumn in common expression") {
    val a = testRelation.output.head
    val tempResolved = TempResolvedColumn(a, Seq("a"))
    val expr = With(tempResolved) { case Seq(ref) =>
      ref === 1
    }
    val plan = testRelation.having($"b")(avg("a").as("a"))(expr).analyze
    comparePlans(
      Optimizer.execute(plan),
      testRelation.groupBy($"b")(avg("a").as("a")).where($"a" === 1).analyze
    )
  }

  test("SPARK-50679: duplicated common expressions in different With") {
    val a = testRelation.output.head
    val exprDef = CommonExpressionDef(a + a)
    val exprRef = new CommonExpressionRef(exprDef)
    val expr1 = With(exprRef * exprRef, Seq(exprDef))
    val expr2 = With(exprRef - exprRef, Seq(exprDef))
    val plan = testRelation.select(expr1.as("c1"), expr2.as("c2")).analyze
    comparePlans(
      Optimizer.execute(plan),
      testRelation
        .select(star(), (a + a).as("_common_expr_0"))
        .select(
          ($"_common_expr_0" * $"_common_expr_0").as("c1"),
          ($"_common_expr_0" - $"_common_expr_0").as("c2"))
        .analyze
    )

    val wrongExprDef = CommonExpressionDef(a * a, exprDef.id)
    val wrongExprRef = new CommonExpressionRef(wrongExprDef)
    val expr3 = With(wrongExprRef + wrongExprRef, Seq(wrongExprDef))
    val wrongPlan = testRelation.select(expr1.as("c1"), expr3.as("c3")).analyze
    intercept[AssertionError](Optimizer.execute(wrongPlan))
  }

  test("SPARK-50683: inline the common expression in With if used once") {
    val a = testRelation.output.head
    val exprDef = CommonExpressionDef(a + a)
    val exprRef = new CommonExpressionRef(exprDef)
    val expr = With(exprRef + 1, Seq(exprDef))
    val plan = testRelation.select(expr.as("col"))
    comparePlans(Optimizer.execute(plan), testRelation.select((a + a + 1).as("col")))
  }

  test("a common expression in an external lookup join's condition is inlined at its references") {
    // A projection below the join would evaluate the definition over the lookup column in a
    // lookup-side stage, which cannot hold every expression that a join condition can, such as a
    // Python UDF. So the definition is inlined, and neither side gets a projection.
    val stream = LocalRelation($"streamId".int, $"streamCode".string)
    val lookup = LocalRelation($"id".int, $"department".string)
    val keysEqual = stream.output.head === lookup.output.head
    val department = Upper(lookup.output(1))
    val noCache = ExternalLookupCacheOptions(enabled = false, maxBytes = 1, ttlMillis = 0)
    val join = ExternalLookupJoin(stream, lookup, Inner,
      Some(keysEqual && With(department) { case Seq(ref) => ref >= "A" && ref <= "Z" }),
      noCache, lookup.output)
    assert(RewriteWithExpression(join) ===
      join.copy(condition = Some(keysEqual && (department >= "A" && department <= "Z"))))
  }

  test("SPARK-60338: a With in a Variant canonicalization stays in a filtered aggregate") {
    val relation = LocalRelation($"json".string, $"i".int, $"ok".boolean)
    val Seq(json, i, ok) = relation.output
    // The struct is not cheap and the canonicalization reads it once per field, so it is the
    // definition of a With that is worth memoizing.
    val struct = namedStruct(Literal("v"), ParseJson(json), Literal("i"), i)
    val canonical = InsertVariantCanonicalization.canonicalizeVariantsRecursively(struct)
    assert(canonical.exists(_.isInstanceOf[With]))
    val plan = relation.groupBy()(collectSet(canonical, Some(ok)).as("col"))
    // A projection below the aggregate would evaluate the struct for the rows that the filter
    // excludes too, and fail the query on a row whose JSON is invalid.
    assert(RewriteWithExpression(plan) === plan)
  }

  test("SPARK-62678: a row value ordering reads its leading field in place after a rebuild") {
    val a = testRelation.output.head
    // `(rand(0), a) < (0.5D, 2)` reads its nondeterministic leading field through a `With`.
    val replacement = RowValueComparison(
      "<", Seq(Rand(0L), a), Seq(Literal(0.5D), Literal(2))).replacement
    assert(replacement.exists(_.isInstanceOf[With]), replacement)
    // Rebuild every `With` with `copy`, which carries no tree-node tags, as a rule may.
    def rebuild(e: Expression): Expression = {
      val children = e.children.map(rebuild)
      e match {
        case w: With =>
          val defs = children.tail.map(_.asInstanceOf[CommonExpressionDef])
          w.copy(child = children.head, defs = defs)
        case other => other.withNewChildren(children)
      }
    }
    val rebuilt = rebuild(replacement)
    assert(rebuilt.collect {
      case w: With => w.getTagValue(MemoizeSimpleCaseOperand.READ_IN_PLACE)
    }.forall(_.isEmpty), rebuilt)
    // A projection below the filter would read the field for every row, also where the comparison
    // does not reach it, so the `With` stays in the condition.
    val plan = testRelation.where(rebuilt)
    assert(RewriteWithExpression(plan) === plan)
  }
}
