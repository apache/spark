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

import scala.collection.immutable.HashSet

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Attribute,
  AttributeSet,
  Cast,
  CreateArray,
  EmptyRow,
  EqualNullSafe,
  Expression,
  ExprUtils,
  ExtractValue,
  If,
  InSet,
  IsNull,
  Literal,
  NamedExpression,
  Or,
  PredicateHelper,
  RuntimeReplaceableAggregate,
  SortOrder,
  UserDefinedExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  AggregateFunction,
  AnyValue,
  ApproximatePercentile,
  CollectList,
  CollectSet,
  DeclarativeAggregate,
  First,
  Last,
  ListAgg,
  PivotFirst,
  V2Aggregator
}
import org.apache.spark.sql.catalyst.optimizer.ConstantFolding
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.trees.TreePattern.CURRENT_LIKE
import org.apache.spark.sql.catalyst.util.toPrettySQL
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StringType

/**
 * Object used to transform [[Pivot]] node into a [[Project]] or [[Aggregate]] (based on the tree
 * structure below the [[Pivot]]).
 */
object PivotTransformer extends PredicateHelper with SQLConfHelper {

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
   *        - Use a FILTER instead of the If for some aggregates, such as listagg, see
   *          [[isRestrictedByFilter]], when the pivot column is deterministic.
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
      if (!Cast.canCast(value.dataType, pivotColumn.dataType) ||
          Cast.convertsUuid(value.dataType, pivotColumn.dataType)) {
        throw QueryCompilationErrors.pivotValDataTypeMismatchError(value, pivotColumn)
      }
      Cast(value, pivotColumn.dataType, Some(conf.sessionLocalTimeZone)).eval(EmptyRow)
    }
    // PivotFirst and InSet store raw keys. A view or a later action can reuse this analyzed
    // plan with a different query time. Keep such keys visible to ComputeCurrentTime.
    // Keep the state layout of existing streaming aggregates.
    val dynamicKeys = !child.isStreaming && pivotValues.exists(_.containsPattern(CURRENT_LIKE))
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
      lazy val keyConditions = pivotValues.map { value =>
        // A foldable key may refer to an input (e.g. typeof(v)) that firstAgg no longer
        // outputs. Resolve those references before moving the key to the second aggregate.
        val key = trimAliases(value).transformUp {
          case e if e.references.nonEmpty && e.contextIndependentFoldable =>
            ConstantFolding.evalToLiteral(e)
        }
        pivotValueCondition(namedPivotCol.toAttribute, key)
      }
      val pivotAggregates = namedAggExps.map { a =>
        val result = if (dynamicKeys) {
          // The first aggregate produces at most one row per key. Filtering that result
          // preserves a missing key as NULL even for COUNT, which would return 0 if filtered
          // on the original rows.
          CreateArray(keyConditions.map { matches =>
            First(a.toAttribute, ignoreNulls = true).toAggregateExpression(
              isDistinct = false, filter = Some(matches))
          })
        } else {
          PivotFirst(namedPivotCol.toAttribute, a.toAttribute, evalPivotValues)
            .toAggregateExpression()
        }
        newAlias(result, Some("__pivot_" + a.sql))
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
      // The FILTERs would evaluate a non-deterministic pivot column once per pivot value.
      def restrictsByFilter(function: AggregateFunction): Boolean =
        pivotColumn.deterministic && isRestrictedByFilter(function)
      // Shared by the DISTINCT copies, see guardArguments. An InSet keeps the plan linear, and
      // ApplyCharTypePadding pads it as it pads the FILTERs.
      lazy val listedCondition: Expression = if (dynamicKeys) {
        buildBalancedPredicate(pivotValues.map(pivotValueCondition(pivotColumn, _)), Or)
      } else {
        val (nullValues, values) = evalPivotValues.partition(_ == null)
        val listed = Option.when(values.nonEmpty)(InSet(pivotColumn, HashSet() ++ values))
        (listed ++ Option.when(nullValues.nonEmpty)(IsNull(pivotColumn))).reduce(Or)
      }
      val hasSeveralPivotValues = pivotValues.lengthCompare(1) > 0
      val pivotAggregates: Seq[NamedExpression] = pivotValues.flatMap { value =>
        aggregates.map { aggregate =>
          val filteredAggregate = aggregate
            .transformDown {
              // TODO: Evaluate these FILTERs with one generated projection per task instead of one
              // predicate per pivot value, and let any_value stop testing them once it has a value.
              case aggregateExpression: AggregateExpression
                  if restrictsByFilter(aggregateExpression.aggregateFunction) =>
                val condition = pivotValueCondition(pivotColumn, value)
                val isDistinct = aggregateExpression.isDistinct
                aggregateExpression.copy(
                  // One copy per pivot value: a runtime-replaceable aggregate such as any_value
                  // becomes a declarative one such as First, whose buffer is tied to its instance.
                  aggregateFunction = guardArguments(
                    aggregateExpression.aggregateFunction.clone().asInstanceOf[AggregateFunction],
                    condition,
                    if (isDistinct && hasSeveralPivotValues) listedCondition else condition,
                    guardsAll = isDistinct),
                  filter = Some(aggregateExpression.filter.map(And(_, condition))
                    .getOrElse(condition)))
              // Already restricted by the FILTER added above.
              case aggregateFunction: AggregateFunction
                  if restrictsByFilter(aggregateFunction) =>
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
                aggregateFunction.withNewChildren(aggregateFunction.children.map {
                  case order: SortOrder =>
                    order.copy(child = createIfExpression(order.child, pivotColumn, value))
                  case child => createIfExpression(child, pivotColumn, value)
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
   * Returns true if `aggregateFunction` is restricted to a pivot value by a FILTER instead of by
   * wrapping its children in If. The If breaks constant arguments, as in listagg or
   * histogram_numeric(v, 2), and the cast of listagg's DISTINCT value that its ORDER BY key must
   * match. An ordered collect_list always takes the FILTER, since the legacy setting has no earlier
   * behavior to restore for it. The If also passes a NULL for each row of another pivot value to
   * aggregates that keep NULLs, such as collect_list with RESPECT NULLS, any_value, and
   * user-defined and V2 aggregates; the legacy setting keeps the If for those. Other declarative
   * aggregates, and others replaced by one such as regr_count, keep the If: none needs a constant
   * to stay foldable, and a FILTER would make a DISTINCT one with a single pivot value plan an
   * Expand.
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
      case _: DeclarativeAggregate => false
      case replaceable: RuntimeReplaceableAggregate
          if replaceable.replacement.isInstanceOf[DeclarativeAggregate] => false
      case _ => hasConstantBesideInput
    }
  }

  /**
   * Wraps the arguments and ORDER BY keys of `function` that can fail or are not deterministic in
   * `If(condition, argument, NULL)`, as the If alone did: some plans evaluate them outside the
   * FILTER, such as the Expand of a DISTINCT aggregate. A deterministic one is wrapped in
   * `If(deterministicCondition, argument, NULL)` instead: a DISTINCT copy passes the condition that
   * the pivot column has one of the listed pivot values, so that its copies share one distinct
   * group. A DISTINCT copy wraps every one that is not a constant (`guardsAll`), so that the rows
   * of unlisted pivot values make one NULL distinct key. A cast of the only ORDER BY key
   * gets the If inside it, as the key does, so that listagg's DISTINCT check still sees a cast of
   * the key.
   */
  private def guardArguments(
      function: AggregateFunction,
      condition: Expression,
      deterministicCondition: Expression,
      guardsAll: Boolean): AggregateFunction = {
    def isSafe(e: Expression): Boolean =
      e.foldable || (!guardsAll && ExprUtils.canEvaluateUnconditionally(e))
    def guard(e: Expression): Expression = If(
      if (e.deterministic) deterministicCondition else condition,
      e,
      Literal.create(null, e.dataType))
    // Without aliases, as in listagg's DISTINCT check.
    def isSameKey(left: Expression, right: Expression): Boolean =
      trimAliases(left).semanticEquals(trimAliases(right))
    val castKey = function.children.collect { case order: SortOrder => order.child } match {
      case Seq(key) => function.children.collectFirst {
        case cast: Cast if isSameKey(cast.child, key) && !(isSafe(cast) && isSafe(key)) => key
      }
      case _ => None
    }
    def isCastKey(e: Expression): Boolean = castKey.exists(isSameKey(_, e))
    function.withNewChildren(function.children.map {
      case order: SortOrder if isCastKey(order.child) || !isSafe(order.child) =>
        order.copy(child = guard(order.child))
      case cast: Cast if isCastKey(cast.child) => cast.copy(child = guard(cast.child))
      case child if child.isInstanceOf[SortOrder] || isSafe(child) => child
      case child => guard(child)
    }).asInstanceOf[AggregateFunction]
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
