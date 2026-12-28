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

import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.variant.{CanonicalizeVariant, VariantExpressionEvalUtils}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}

/** Helpers shared by the suites of the rules that insert `CanonicalizeVariant`. */
trait VariantCanonicalizationTestBase extends PlanTest {
  protected val enabledKey: String = SQLConf.INSERT_VARIANT_CANONICALIZATION_ENABLED.key

  /** A Variant that cannot be decoded: canonicalizing it fails with MALFORMED_VARIANT. */
  protected val malformedVariant = new VariantVal(Array.emptyByteArray, Array.emptyByteArray)

  protected def variant(json: String): VariantVal =
    VariantExpressionEvalUtils.parseJson(UTF8String.fromString(json))

  protected def canonicalizations(expression: Expression): Seq[CanonicalizeVariant] =
    expression.collect { case c: CanonicalizeVariant => c }

  protected def canonicalizations(plan: LogicalPlan): Seq[CanonicalizeVariant] =
    plan.flatMap(_.expressions.flatMap(e => canonicalizations(e)))

  /** Every node must only reference attributes produced by its children. */
  protected def assertReferencesResolved(plan: LogicalPlan): Unit = {
    plan.foreach { node =>
      assert(node.missingInput.isEmpty, s"Missing input in node:\n$node\nin plan:\n$plan")
    }
  }

  /**
   * Runs the whole optimizer on a hand-built plan. Local-relation folding is excluded so the
   * plan keeps its shape. The test-only plan validation is switched off, because it applies the
   * analyzer checks that reject Variant comparisons and grouping keys until SPARK-60339, and
   * because a plan stops being resolved once a rule creates such a comparison.
   */
  protected def optimize(plan: LogicalPlan): LogicalPlan = withSQLConf(
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConvertToLocalRelation.ruleName,
      SQLConf.PLAN_CHANGE_VALIDATION.key -> "false",
      SQLConf.LIGHTWEIGHT_PLAN_CHANGE_VALIDATION.key -> "false") {
    SimpleTestOptimizer.execute(plan)
  }
}
