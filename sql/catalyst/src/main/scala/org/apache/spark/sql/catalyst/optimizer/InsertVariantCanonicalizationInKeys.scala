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

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeSet, Expression, ExprId, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.{Deduplicate, DeduplicateWithinWatermark, LogicalPlan, Project, RebalancePartitions, RepartitionByExpression}
import org.apache.spark.sql.catalyst.rules.Rule

/**
 * Adds `CanonicalizeVariant` to the keys of operators that partition or deduplicate rows without
 * a logical Aggregate, so logically equal Variants hash to the same partition and state entry.
 *
 * The keys of [[RepartitionByExpression]] and [[RebalancePartitions]] are expressions and are
 * rewritten in place:
 *
 * SELECT * FROM TABLE DISTRIBUTE BY variant_column =>
 * SELECT * FROM TABLE DISTRIBUTE BY canonicalize_variant(variant_column)
 *
 * Streaming [[Deduplicate]] and [[DeduplicateWithinWatermark]] only accept attributes as keys,
 * so they receive canonicalized aliases projected below them, while their output keeps the
 * original columns. Batch deduplication is an Aggregate by the time this rule runs.
 *
 * Window operators are not handled: a window sorts by its partition keys, and Variant has no
 * ordering.
 */
object InsertVariantCanonicalizationInKeys extends Rule[LogicalPlan] {
  import InsertVariantCanonicalization._

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.insertVariantCanonicalizationEnabled) {
      return plan
    }
    plan.transformUp {
      case r: RepartitionByExpression
          if r.partitionExpressions.exists(variantTypeExistsRecursively) =>
        val known = canonicalizedOutputAttributes(r.child)
        r.copy(partitionExpressions = canonicalizePartitioning(r.partitionExpressions, known))

      case r: RebalancePartitions
          if r.partitionExpressions.exists(variantTypeExistsRecursively) =>
        val known = canonicalizedOutputAttributes(r.child)
        r.copy(partitionExpressions = canonicalizePartitioning(r.partitionExpressions, known))

      case d: Deduplicate if d.child.isStreaming =>
        val (keys, child) = projectKeys(d.keys, d.child)
        if (child eq d.child) d else Project(d.output, d.copy(keys = keys, child = child))

      case d: DeduplicateWithinWatermark =>
        val (keys, child) = projectKeys(d.keys, d.child)
        if (child eq d.child) d else Project(d.output, d.copy(keys = keys, child = child))
    }
  }

  private def canonicalizePartitioning(
      expressions: Seq[Expression],
      known: AttributeSet): Seq[Expression] = expressions.map {
    // Range partitioning keys are wrapped in `SortOrder`, which only exposes its child's data
    // type and cannot be evaluated itself.
    case order: SortOrder =>
      order.copy(child = canonicalizeVariantsRecursively(order.child, known))
    case expression => canonicalizeVariantsRecursively(expression, known)
  }

  /**
   * Projects canonicalized aliases of the Variant keys on top of `child` and returns the new
   * keys with the new child. An alias keeps the name, type and metadata of its key, so the key
   * schema of the operator does not change.
   */
  private def projectKeys(
      keys: Seq[Attribute],
      child: LogicalPlan): (Seq[Attribute], LogicalPlan) = {
    val known = canonicalizedOutputAttributes(child)
    val aliases = new mutable.LinkedHashMap[ExprId, Alias]
    val newKeys = keys.map { key =>
      val canonical = canonicalizeVariantsRecursively(key, known)
      if (canonical eq key) {
        key
      } else {
        aliases.getOrElseUpdate(key.exprId,
          Alias(canonical, key.name)(explicitMetadata = Some(key.metadata))).toAttribute
      }
    }
    val newChild = if (aliases.isEmpty) child else Project(child.output ++ aliases.values, child)
    (newKeys, newChild)
  }
}
