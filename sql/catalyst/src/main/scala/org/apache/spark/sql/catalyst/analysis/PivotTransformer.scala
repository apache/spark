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

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  AliasHelper,
  And,
  Attribute,
  AttributeSet,
  Cast,
  EmptyRow,
  EqualNullSafe,
  Expression,
  ExtractValue,
  If,
  Literal,
  NamedExpression,
  UserDefinedExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  AggregateFunction,
  AnyValue,
  ApproximatePercentile,
  CollectList,
  CollectSet,
  First,
  Last,
  ListAgg,
  PivotFirst,
  V2Aggregator
}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.util.toPrettySQL
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StringType

/**
 * Object used to transform [[Pivot]] node into a [[Project]] or [[Aggregate]] (based on the tree
 * structure below the [[Pivot]]).
 */
object PivotTransformer extends AliasHelper with SQLConfHelper {

  /**
   * Transform a pivot operation into an [[Aggregate]] or a combination of [[Aggregate]]s and
   * [[Project]] operators.
   *
   *  1. Check all pivot values are literal and match pivot column data type.
   *
   *  2. Deduce group-by expressions. Group-by expressions coming from SQL are implicit and need to
   *     be deduced by filtering out pivot column and aggregate references from child output.
   *     In case of:
   *     {{{
   *       SELECT year, region, q1, q2, q3, q4
   *       FROM sales
   *       PIVOT (sum(sales) AS sales
   *         FOR quarter
   *         IN (1 AS q1, 2 AS q2, 3 AS q3, 4 AS q4));
   *     }}}
   *     where table `sales` has `year`, `quarter`, `region`, `sales` as columns.
   *     In this example: pivot column would be `quarter`, aggregate would be `sales` and because
   *     of that, `year` and `region` would be grouping expressions.
   *
   *  3. Choose between two execution strategies based on aggregate data types:
   *
   *     a) If all aggregates support [[PivotFirst]] data types (fast path):
   *        Since evaluating `pivotValues` `IF` statements for each input row can get slow, use an
   *        alternate plan that instead uses two steps of aggregation:
   *        - First aggregation: group by original grouping expressions + pivot column, compute
   *          aggregates
   *        - Second aggregation: group by original grouping expressions only, use [[PivotFirst]]
   *          to extract values for each pivot value
   *        - Final projection: extract individual pivot outputs using [[ExtractValue]]
   *
   *     b) Otherwise (standard path):
   *        Create a single [[Aggregate]] with filtered aggregates for each pivot value. For each
   *        aggregate and pivot value combination:
   *        - Wrap aggregate children with `If(pivotColumn == pivotValue, expr, null)` expressions.
   *        - Handle special cases for [[First]], [[Last]], and [[ApproximatePercentile]] which
   *          have specific semantics around null handling.
   *        - Restrict the aggregates for which the If is not a filter, such as listagg, to the
   *          pivot value with the filter of their aggregate expression instead, see
   *          [[isRestrictedByFilter]].
   */
  def apply(
      child: LogicalPlan,
      pivotValues: Seq[Expression],
      pivotColumn: Expression,
      groupByExpressionsOpt: Option[Seq[NamedExpression]],
      aggregates: Seq[Expression],
      childOutput: Seq[Attribute],
      newAlias: (Expression, Option[String]) => Alias): LogicalPlan = {
    // The values are evaluated here, before the analyzed plan is checked.
    pivotValues.foreach(NanosTimestampSubtractionCheck.checkExpression)
    val evalPivotValues = pivotValues.map { value =>
      val foldable = trimAliases(value).foldable
      if (!foldable) {
        throw QueryCompilationErrors.nonLiteralPivotValError(value)
      }
      if (!Cast.canCast(value.dataType, pivotColumn.dataType)) {
        throw QueryCompilationErrors.pivotValDataTypeMismatchError(value, pivotColumn)
      }
      Cast(value, pivotColumn.dataType, Some(conf.sessionLocalTimeZone)).eval(EmptyRow)
    }
    val groupByExpressions = groupByExpressionsOpt.getOrElse {
      val pivotColumnAndAggregatesRefs = pivotColumn.references ++ AttributeSet(aggregates)
      childOutput.filterNot(pivotColumnAndAggregatesRefs.contains)
    }
    if (aggregates.forall(aggregate => PivotFirst.supportsDataType(aggregate.dataType))) {
      val namedAggExps: Seq[NamedExpression] = aggregates.map { aggregate =>
        newAlias(aggregate, Some(aggregate.sql))
      }
      val namedPivotCol = pivotColumn match {
        case namedExpression: NamedExpression => namedExpression
        case _ =>
          newAlias(pivotColumn, Some("__pivot_col"))
      }
      val extendedGroupingExpressions = groupByExpressions :+ namedPivotCol
      val firstAgg =
        Aggregate(extendedGroupingExpressions, extendedGroupingExpressions ++ namedAggExps, child)
      val pivotAggregates = namedAggExps.map { a =>
        newAlias(
          PivotFirst(namedPivotCol.toAttribute, a.toAttribute, evalPivotValues)
            .toAggregateExpression(),
          Some("__pivot_" + a.sql)
        )
      }
      val groupByExpressionsAttributes = groupByExpressions.map(_.toAttribute)
      val secondAgg =
        Aggregate(
          groupByExpressionsAttributes,
          groupByExpressionsAttributes ++ pivotAggregates,
          firstAgg
        )
      val pivotAggregatesAttributes = pivotAggregates.map(_.toAttribute)
      val pivotOutputs = pivotValues.zipWithIndex.flatMap {
        case (value, i) =>
          aggregates.zip(pivotAggregatesAttributes).map {
            case (aggregate, pivotAtt) =>
              newAlias(
                ExtractValue(pivotAtt, Literal(i), conf.resolver),
                Some(outputName(value, aggregate, isSingleAggregate = aggregates.size == 1))
              )
          }
      }
      Project(groupByExpressionsAttributes ++ pivotOutputs, secondAgg)
    } else {
      val pivotAggregates: Seq[NamedExpression] = pivotValues.flatMap { value =>
        aggregates.map { aggregate =>
          val filteredAggregate = aggregate
            .transformDown {
              // TODO: Restricting by FILTER creates one generated predicate per pivot value in
              // each task, a separate class for each pivot value of a primitive type such as INT
              // or DATE, and makes any_value test every pivot condition on every row. Evaluating
              // all FILTERs of an aggregation operator with one generated projection per task,
              // and an any_value update that stops testing the pivot condition once a value is
              // set, would avoid both.
              case aggregateExpression: AggregateExpression
                  if isRestrictedByFilter(aggregateExpression.aggregateFunction) =>
                val condition = pivotValueCondition(pivotColumn, value)
                aggregateExpression.copy(
                  // A copy for each pivot value, because a declarative aggregate, such as the
                  // First that replaces any_value, identifies its buffer by the attributes of
                  // its instance.
                  aggregateFunction =
                    aggregateExpression.aggregateFunction.clone().asInstanceOf[AggregateFunction],
                  filter = Some(aggregateExpression.filter.map(And(_, condition))
                    .getOrElse(condition)))
              // Restricted by the filter of its aggregate expression, by the case above.
              case aggregateFunction: AggregateFunction
                  if isRestrictedByFilter(aggregateFunction) =>
                aggregateFunction
              case First(expression, _) =>
                First(createIfExpression(expression, pivotColumn, value), true)
              case Last(expression, _) =>
                Last(createIfExpression(expression, pivotColumn, value), true)
              case approximatePercentile: ApproximatePercentile =>
                approximatePercentile.withNewChildren(
                  createIfExpression(approximatePercentile.first, pivotColumn, value) ::
                  approximatePercentile.second ::
                  approximatePercentile.third ::
                  Nil
                )
              case aggregateFunction: AggregateFunction =>
                aggregateFunction.withNewChildren(aggregateFunction.children.map { child =>
                  createIfExpression(child, pivotColumn, value)
                })
            }
            .transform {
              // TODO: Don't construct the physical container until after analysis.
              case aggregateExpression: AggregateExpression =>
                aggregateExpression.copy(resultId = NamedExpression.newExprId)
            }
          newAlias(
            filteredAggregate,
            Some(outputName(value, aggregate, isSingleAggregate = aggregates.size == 1))
          )
        }
      }
      Aggregate(groupByExpressions, groupByExpressions ++ pivotAggregates, child)
    }
  }

  private def outputName(
      value: Expression,
      aggregate: Expression,
      isSingleAggregate: Boolean): String = {
    val stringValue = value match {
      case namedExpression: NamedExpression => namedExpression.name
      case _ =>
        val utf8Value =
          Cast(value, StringType, Some(conf.sessionLocalTimeZone)).eval(EmptyRow)
        Option(utf8Value).map(_.toString).getOrElse("null")
    }
    if (isSingleAggregate) {
      stringValue
    } else {
      val suffix = aggregate match {
        case namedExpression: NamedExpression => namedExpression.name
        case _ => toPrettySQL(aggregate)
      }
      stringValue + "_" + suffix
    }
  }

  /**
   * Returns true if `aggregateFunction` is restricted to a pivot value by the filter of its
   * aggregate expression instead of by wrapping its children in If, which only filters an
   * aggregate that skips NULL inputs and does not check the shape of its children. Every listagg
   * needs its delimiter to stay foldable and its ORDER BY keys to stay as written, and with
   * DISTINCT also checks that its input is its ORDER BY key or a cast of it. An ordered
   * collect_list needs its ORDER BY keys to stay as written too. collect_list and collect_set
   * with RESPECT NULLS, and any_value without IGNORE NULLS, would keep the NULLs of the If, and so
   * may a user-defined or DataSource V2 aggregate function; for all of these, the legacy setting
   * LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES keeps the If. Any other aggregate function with
   * a constant argument beside one that is not, such as histogram_numeric(v, 2), needs the
   * constant to stay foldable. One whose arguments are all constants, such as count(*), keeps the
   * If, which works for it. first, last and approx_percentile wrap only their input in If.
   */
  private def isRestrictedByFilter(aggregateFunction: AggregateFunction): Boolean = {
    def restrictsNulls: Boolean =
      !conf.getConf(SQLConf.LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES)
    def hasConstantBesideInput: Boolean =
      aggregateFunction.children.exists(_.foldable) &&
        aggregateFunction.children.exists(!_.foldable)
    aggregateFunction match {
      case _: ListAgg => true
      case collectList: CollectList =>
        collectList.orderingFilled || (!collectList.ignoreNulls && restrictsNulls)
      case collectSet: CollectSet => !collectSet.ignoreNulls && restrictsNulls
      case anyValue: AnyValue => !anyValue.ignoreNulls && restrictsNulls
      case _: First | _: Last | _: ApproximatePercentile => false
      // The legacy setting restores the If for these, whatever their arguments.
      case _: UserDefinedExpression | _: V2Aggregator[_, _] => restrictsNulls
      case _ => hasConstantBesideInput
    }
  }

  /** Returns the condition that the pivot column has the pivot value `value`. */
  private def pivotValueCondition(pivotColumn: Expression, value: Expression): Expression = {
    EqualNullSafe(
      pivotColumn,
      Cast(value, pivotColumn.dataType, Some(conf.sessionLocalTimeZone))
    )
  }

  private def createIfExpression(
      expression: Expression,
      pivotColumn: Expression,
      value: Expression) = {
    If(pivotValueCondition(pivotColumn, value), expression, Literal(null))
  }
}
