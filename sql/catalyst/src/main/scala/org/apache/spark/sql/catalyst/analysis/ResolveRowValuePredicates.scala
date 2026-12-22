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

import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.expressions.{Expression, GroupingAnalytics, NamedExpression, RowValueComparison, RowValuePredicate}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LogicalPlan, Sort}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{ROW_VALUE_PREDICATE, UNRESOLVED_FUNCTION}

/**
 * Replaces each [[RowValuePredicate]], an `=`, `<>`, IS NULL or IS NOT NULL of row value
 * constructors, with the predicate of its fields. It runs right after `ResolveFunctions`, which
 * builds them, so that the rules after it, such as [[ResolveTableSpec]], which stores the
 * predicate of a CHECK constraint, and `ResolveAliases`, and the analyzed plan see that predicate.
 *
 * The expressions an [[Aggregate]] resolves against its grouping, its own and those of a HAVING
 * or ORDER BY over it, wait until the grouping is resolved. Then each row value comparison and null
 * test in them reads a row that the aggregate groups by as a whole from the grouping expression
 * (see [[RowValueComparison.readGroupedRows]]), so that
 * `SELECT (a, b) = (1, 2), count(*) FROM t GROUP BY (a, b)` is valid, as it was when row values
 * compared as structs. `ResolveGroupingAnalytics` does the same before it expands ROLLUP, CUBE and
 * GROUPING SETS. The single-pass resolver replaces a [[RowValuePredicate]] as soon as it builds
 * one, and `ResolverGuard` leaves the expressions an aggregate resolves to this rule.
 */
object ResolveRowValuePredicates extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsUpWithPruning(
      _.containsPattern(ROW_VALUE_PREDICATE)) {
    case a: Aggregate =>
      a.copy(
        groupingExpressions = a.groupingExpressions.map(replace),
        aggregateExpressions = a.aggregateExpressions.map(e =>
          readOrWait(e, a).asInstanceOf[NamedExpression]))
    case h @ UnresolvedHaving(condition, aggregate: Aggregate) =>
      h.copy(havingCondition = readOrWait(condition, aggregate))
    case f @ Filter(condition, aggregate: Aggregate) =>
      f.copy(condition = readOrWait(condition, aggregate))
    case s @ Sort(order, _, OverAggregate(aggregate), _) =>
      s.copy(order = order.map(o => o.copy(child = readOrWait(o.child, aggregate))))
    case other =>
      other.transformExpressionsUpWithPruning(_.containsPattern(ROW_VALUE_PREDICATE)) {
        case p: RowValuePredicate => p.predicate
      }
  }

  /**
   * `e` with every row value comparison and null test of a row in `groupingExpressions` reading it
   * from them, and each [[RowValuePredicate]] replaced with the predicate of its fields.
   * `groupingSets` says that the expressions are those of ROLLUP, CUBE or GROUPING SETS (see
   * [[RowValueComparison.readGroupedRows]]).
   */
  def readGroupedRows(
      e: Expression,
      groupingExpressions: Seq[Expression],
      groupingSets: Boolean): Expression =
    replace(RowValueComparison.readGroupedRows(e, groupingExpressions, groupingSets))

  /**
   * `e` with each internal row value function whose fields are resolved built, as
   * `ResolveFunctions` builds it. `ResolveGroupingAnalytics` calls it on a HAVING condition, whose
   * columns it resolves before it expands ROLLUP, CUBE and GROUPING SETS.
   */
  def buildFunctions(e: Expression): Expression =
    e.transformUpWithPruning(_.containsPattern(UNRESOLVED_FUNCTION)) {
      case f: UnresolvedFunction if f.isInternal && f.childrenResolved &&
          f.nameParts.size == 1 && RowValueComparison.functionNames.contains(f.nameParts.head) =>
        FunctionRegistry.internal.lookupFunction(FunctionIdentifier(f.nameParts.head), f.arguments)
    }

  private def replace(e: Expression): Expression =
    e.transformUpWithPruning(_.containsPattern(ROW_VALUE_PREDICATE)) {
      case p: RowValuePredicate => p.predicate
    }

  /**
   * `e`, an expression `aggregate` resolves, through [[readGroupedRows]] once the grouping of
   * `aggregate`, or of its ROLLUP, CUBE or GROUPING SETS, is resolved, and as it is before then.
   */
  private def readOrWait(e: Expression, aggregate: Aggregate): Expression =
    aggregate.groupingExpressions match {
      case GroupingAnalytics(_, groupByExpressions) =>
        readGroupedRows(e, groupByExpressions, groupingSets = true)
      case grouping if grouping.forall(_.resolved) =>
        readGroupedRows(e, grouping, groupingSets = false)
      case _ => e
    }

  /** The aggregate an ORDER BY is resolved against, as in `ResolveAggregateFunctions`. */
  private object OverAggregate {
    def unapply(plan: LogicalPlan): Option[Aggregate] = plan match {
      case aggregate: Aggregate => Some(aggregate)
      case Filter(_, aggregate: Aggregate) => Some(aggregate)
      case UnresolvedHaving(_, aggregate: Aggregate) => Some(aggregate)
      case _ => None
    }
  }
}
