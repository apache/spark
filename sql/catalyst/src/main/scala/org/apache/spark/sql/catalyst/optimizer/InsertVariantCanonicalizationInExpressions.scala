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

import org.apache.spark.sql.catalyst.expressions.{ArrayContains, ArrayDistinct, ArrayExcept, ArrayIntersect, ArrayPosition, ArrayRemove, ArraysOverlap, ArrayUnion, AttributeSet, Equality, Expression, HashExpression, In, InSet, Literal, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{CollectSet, CollectUnion, HyperLogLogPlusPlus, Mode, PandasMode}
import org.apache.spark.sql.catalyst.plans.logical.{DomainJoin, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag

/**
 * Adds `CanonicalizeVariant` to the operands of expressions that compare or hash Variant values,
 * so logically equal Variants compare equal:
 *
 * SELECT * FROM a JOIN b ON a.variant_column = b.variant_column =>
 * SELECT * FROM a JOIN b
 *   ON canonicalize_variant(a.variant_column) = canonicalize_variant(b.variant_column)
 *
 * The expressions are equality (`=` and `<=>`), IN, the array functions that compare elements,
 * hash expressions, and the aggregate functions that compare their inputs internally, such as
 * collect_set. Rewriting equality also covers the expressions that are defined through it, join
 * conditions and comparisons inside lambdas. Rewriting an aggregate argument in place applies
 * independently of DISTINCT, keeps the argument inside the FILTER of the aggregate and also
 * handles window aggregates.
 *
 * IN subqueries need no case of their own: they are rewritten into joins, whose equality
 * conditions are canonicalized like any other.
 *
 * This rule runs three times, each time before the next rule that can evaluate a comparison: in
 * FinishAnalysis, for the comparisons a query writes; right after the "Replace Operators" batch,
 * for the joins that set operations become; and in the "Insert Variant Canonicalization" batch,
 * for the joins that subqueries become.
 */
object InsertVariantCanonicalizationInExpressions extends Rule[LogicalPlan] {
  import InsertVariantCanonicalization._

  // Marks an expression whose operands this rule has canonicalized. Later rules keep the tag
  // while constant folding turns a canonicalized literal operand into a plain literal, or an IN
  // list into an InSet. Such literals and stored values are canonical and are not wrapped again.
  private val canonicalOperands = TreeNodeTag[Unit]("variantCanonicalOperands")

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.insertVariantCanonicalizationEnabled) {
      return plan
    }

    val domainAttributes = AttributeSet(plan.collectWithSubqueries {
      case domain: DomainJoin => domain.domainAttrs
    }.flatten)
    plan.transformUpWithSubqueries { case node =>
      // Finding these attributes walks the plan below the node, so it is done only if the node
      // has an operand that holds a Variant.
      lazy val known = AttributeSet(node.children.flatMap(canonicalizedOutputAttributes(_).toSeq))
      // Subquery join conditions also carry synthetic domain-to-outer attribute mappings.
      // DecorrelateInnerQuery needs their bare attributes until they become actual join predicates.
      // The enclosing plan traversal still canonicalizes expressions inside each subquery plan.
      node.transformExpressionsUpWithPruning(
        expression => !expression.isInstanceOf[SubqueryExpression])(
        canonicalizeOperands(() => known, domainAttributes))
    }
  }

  /**
   * Applies this rule to a single expression. EvalInlineTables uses it, because an inline table
   * can be evaluated during analysis, before this rule has run.
   */
  private[optimizer] def canonicalizeExpression(expression: Expression): Expression = {
    if (conf.insertVariantCanonicalizationEnabled) {
      expression.transformUpWithPruning(
        e => !e.isInstanceOf[SubqueryExpression])(
        canonicalizeOperands(() => AttributeSet.empty, AttributeSet.empty))
    } else {
      expression
    }
  }

  /**
   * Rewrites the expressions this rule covers. `known` returns the attributes whose Variants the
   * plan below has already canonicalized, and is called only for an operand that holds a Variant.
   */
  private def canonicalizeOperands(
      known: () => AttributeSet,
      domainAttributes: AttributeSet): PartialFunction[Expression, Expression] = {
    // Domain conditions can also travel through semi/anti joins or nested domain joins.
    // Their attribute mappings must survive until decorrelation materializes the real joins.
    case equality @ Equality(_, _)
        if equality.references.intersect(domainAttributes).isEmpty =>
      canonicalizeChildren(equality, known)

    case in: In =>
      canonicalizeChildren(in, known)

    case in: InSet if variantTypeExistsRecursively(in.child) =>
      if (in.containsTag(canonicalOperands)) {
        in.withNewChildren(Seq(canonicalizeVariantsRecursively(in.child, known())))
      } else {
        // The set is not an expression child. Rebuild it as an IN list so both the probe and
        // the stored values are canonicalized, without evaluating new expressions in this rule.
        val list = In(in.child, in.hset.toSeq.map(Literal.create(_, in.child.dataType)))
        list.copyTagsFrom(in)
        canonicalizeChildren(list, known)
      }

    case expression @ (_: ArrayContains | _: ArrayPosition | _: ArrayRemove |
        _: ArraysOverlap | _: ArrayDistinct | _: ArrayUnion | _: ArrayIntersect |
        _: ArrayExcept | _: HashExpression[_] | _: CollectSet | _: CollectUnion | _: Mode |
        _: PandasMode | _: HyperLogLogPlusPlus) =>
      canonicalizeChildren(expression, known)
  }

  /**
   * Canonicalizes the children of `expression` and tags the result. A literal under a tagged
   * expression is the folded result of an earlier canonicalization and is left as it is.
   */
  private def canonicalizeChildren(
      expression: Expression,
      known: () => AttributeSet): Expression = {
    val canonicalLiterals = expression.containsTag(canonicalOperands)
    val result = expression.mapChildren {
      case literal: Literal if canonicalLiterals => literal
      case child if variantTypeExistsRecursively(child) =>
        canonicalizeVariantsRecursively(child, known())
      case child => child
    }
    if (result.children.exists(variantTypeExistsRecursively)) {
      result.setTagValue(canonicalOperands, ())
    }
    result
  }
}
