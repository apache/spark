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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{ATTRIBUTE_REFERENCE, DATASET_COLUMN_REFERENCE}
import org.apache.spark.sql.catalyst.util.CharPaddingMetadata

/**
 * Refreshes the CHAR/VARCHAR read policy of a resolved Dataset Column. Such a column is already
 * resolved when the plan is built, but its ExprId can now denote a mixed-mode union output, so
 * this runs before `ResolveReferences` resolves projections, generators and
 * predicates that use it. Ordinary SQL has no captured columns and skips the walk.
 */
object BindCapturedCharReferences extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = {
    if (plan.analyzed || !plan.containsPattern(DATASET_COLUMN_REFERENCE)) return plan
    val p = plan.mapChildrenWithReferenceEquality(apply)
    if (p.children.isEmpty || !p.childrenResolved || hasConflictingInputs(p)) return p
    // A reference resolved by name copies the child's output attribute, including its policy,
    // so while the children are unchanged only captured columns can be stale. Rebinding a
    // child changes the policy of its output, which makes every reference to it stale,
    // including those resolved by name in a previous iteration.
    val pattern = if (p eq plan) DATASET_COLUMN_REFERENCE else ATTRIBUTE_REFERENCE
    lazy val inputs = AttributeMap(p.children.flatMap(_.output).map(a => a -> a))
    def bind(e: Expression): Expression = e match {
      case a: AttributeReference if a.containsPattern(pattern) =>
        val bound = inputs.get(a).fold(a)(CharPaddingMetadata.bind(a, _))
        if (bound ne a) bound.copyTagsFrom(a)
        bound
      case _: SubqueryExpression | _: OuterReference => e
      case _ if e.containsPattern(pattern) => e.mapChildrenWithReferenceEquality(bind)
      case _ => e
    }
    // Structural equality deliberately ignores runtime metadata.
    p.mapExpressionsWithReferenceEquality(bind)
  }

  // Like `ResolveReferences.hasConflictingAttrs`: an ExprId output by two children is ambiguous.
  private def hasConflictingInputs(p: LogicalPlan): Boolean = p.children.length > 1 && {
    val outputs = p.children.map(_.outputSet)
    outputs.map(_.size).sum != AttributeSet.fromAttributeSets(outputs).size
  }
}
