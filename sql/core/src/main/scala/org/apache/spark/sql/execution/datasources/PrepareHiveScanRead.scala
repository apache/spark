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

package org.apache.spark.sql.execution.datasources

import scala.annotation.tailrec

import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, AttributeSet, BinaryComparison, Expression, ExprUtils, IsNotNull, IsNull, Literal, Not, Or}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.HIVE_SCAN_WITH_READ_MODE
import org.apache.spark.sql.catalyst.util.CharVarcharReadNormalization
import org.apache.spark.sql.types.AtomicType

/**
 * Decide for the whole query whether the Hive scan may materialize its normalized output.
 * A direct read needs all selected columns of each surviving row. Its optional filter must
 * be safe to evaluate on raw values before any check; this includes untreated partition keys.
 * Other consumers, such as a conditional or a join, may never read a checked value. Give them
 * the ordinary padding projection before optimization, so inference, column pruning, and code
 * generation preserve when that value (including a nested field) is actually evaluated.
 */
private[sql] class PrepareHiveScanRead(allowDirectRead: () => Boolean) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    // Excluding rules can keep a filter above the padding projection it normally moves through.
    if (!plan.containsPattern(HIVE_SCAN_WITH_READ_MODE) ||
        (allowDirectRead() && conf.optimizerExcludedRules.forall(_.trim.isEmpty) &&
          isDirectRead(plan))) {
      plan
    } else {
      plan.transformUpWithSubqueriesAndPruning(_.containsPattern(HIVE_SCAN_WITH_READ_MODE)) {
        case r: HiveTableRelation if r.charVarcharReadMode.isDefined =>
          ApplyCharTypePadding.withReadModeAsProjection(r)
      }
    }
  }

  @tailrec
  private def stripAliases(plan: LogicalPlan): LogicalPlan = plan match {
    case a: SubqueryAlias => stripAliases(a.child)
    case other => other
  }

  private def isDirectRead(plan: LogicalPlan): Boolean = stripAliases(plan) match {
    case p: Project =>
      p.projectList.forall(_.isInstanceOf[AttributeReference]) &&
        p.outputSet.size == p.projectList.size && p.outputSet.subsetOf(p.child.outputSet) &&
        isScanOrFilter(stripAliases(p.child))
    case other => isScanOrFilter(other)
  }

  private def isScanOrFilter(plan: LogicalPlan): Boolean = plan match {
    case _: HiveTableRelation => true
    case Filter(condition, child) if isSimplePredicate(condition) &&
        ExprUtils.canEvaluateUnconditionally(condition) =>
      stripAliases(child) match {
        case r: HiveTableRelation =>
          val normalized = AttributeSet(CharVarcharReadNormalization.normalizedAttributes(
            r.readNormalization, r.output))
          condition.references.forall { a =>
            a.dataType.isInstanceOf[AtomicType] &&
              r.outputSet.contains(a) && !normalized.contains(a)
          }
        case _ => false
      }
    case _ => false
  }

  // Limit the proof to ordinary comparisons and null tests. Other expressions can introduce
  // new projections during optimization (for instance, extracting a field of a VARIANT).
  private def isSimplePredicate(e: Expression): Boolean = e match {
    case _: AttributeReference | _: Literal => true
    case _: BinaryComparison | _: IsNull | _: IsNotNull | _: And | _: Or | _: Not =>
      e.children.forall(isSimplePredicate)
    case _ => false
  }
}
