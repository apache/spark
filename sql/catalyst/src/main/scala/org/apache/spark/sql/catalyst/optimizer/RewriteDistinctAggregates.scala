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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Expand, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, CASE_WHEN, IF, PLAN_EXPRESSION}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.util.collection.Utils

/**
 * This rule rewrites an aggregate query with distinct aggregations into an expanded double
 * aggregation in which the regular aggregation expressions and every distinct clause is aggregated
 * in a separate group. The results are then combined in a second aggregate.
 *
 * First example: query without filter clauses (in scala):
 * {{{
 *   val data = Seq(
 *     ("a", "ca1", "cb1", 10),
 *     ("a", "ca1", "cb2", 5),
 *     ("b", "ca1", "cb1", 13))
 *     .toDF("key", "cat1", "cat2", "value")
 *   data.createOrReplaceTempView("data")
 *
 *   val agg = data.groupBy($"key")
 *     .agg(
 *       count_distinct($"cat1").as("cat1_cnt"),
 *       count_distinct($"cat2").as("cat2_cnt"),
 *       sum($"value").as("total"))
 * }}}
 *
 * This translates to the following (pseudo) logical plan:
 * {{{
 * Aggregate(
 *    key = ['key]
 *    functions = [COUNT(DISTINCT 'cat1),
 *                 COUNT(DISTINCT 'cat2),
 *                 sum('value)]
 *    output = ['key, 'cat1_cnt, 'cat2_cnt, 'total])
 *   LocalTableScan [...]
 * }}}
 *
 * This rule rewrites this logical plan to the following (pseudo) logical plan:
 * {{{
 * Aggregate(
 *    key = ['key]
 *    functions = [count('cat1) FILTER (WHERE 'gid = 1),
 *                 count('cat2) FILTER (WHERE 'gid = 2),
 *                 first('total) ignore nulls FILTER (WHERE 'gid = 0)]
 *    output = ['key, 'cat1_cnt, 'cat2_cnt, 'total])
 *   Aggregate(
 *      key = ['key, 'cat1, 'cat2, 'gid]
 *      functions = [sum('value)]
 *      output = ['key, 'cat1, 'cat2, 'gid, 'total])
 *     Expand(
 *        projections = [('key, null, null, 0, cast('value as bigint)),
 *                       ('key, 'cat1, null, 1, null),
 *                       ('key, null, 'cat2, 2, null)]
 *        output = ['key, 'cat1, 'cat2, 'gid, 'value])
 *       LocalTableScan [...]
 * }}}
 *
 * Second example: aggregate function without distinct and with filter clauses (in sql):
 * {{{
 *   SELECT
 *     COUNT(DISTINCT cat1) as cat1_cnt,
 *     COUNT(DISTINCT cat2) as cat2_cnt,
 *     SUM(value) FILTER (WHERE id > 1) AS total
 *   FROM
 *     data
 *   GROUP BY
 *     key
 * }}}
 *
 * This translates to the following (pseudo) logical plan:
 * {{{
 * Aggregate(
 *    key = ['key]
 *    functions = [COUNT(DISTINCT 'cat1),
 *                 COUNT(DISTINCT 'cat2),
 *                 sum('value) FILTER (WHERE 'id > 1)]
 *    output = ['key, 'cat1_cnt, 'cat2_cnt, 'total])
 *   LocalTableScan [...]
 * }}}
 *
 * This rule rewrites this logical plan to the following (pseudo) logical plan:
 * {{{
 * Aggregate(
 *    key = ['key]
 *    functions = [count('cat1) FILTER (WHERE 'gid = 1),
 *                 count('cat2) FILTER (WHERE 'gid = 2),
 *                 first('total) ignore nulls FILTER (WHERE 'gid = 0)]
 *    output = ['key, 'cat1_cnt, 'cat2_cnt, 'total])
 *   Aggregate(
 *      key = ['key, 'cat1, 'cat2, 'gid]
 *      functions = [sum('value) FILTER (WHERE 'id > 1)]
 *      output = ['key, 'cat1, 'cat2, 'gid, 'total])
 *     Expand(
 *        projections = [('key, null, null, 0, cast('value as bigint), 'id),
 *                       ('key, 'cat1, null, 1, null, null),
 *                       ('key, null, 'cat2, 2, null, null)]
 *        output = ['key, 'cat1, 'cat2, 'gid, 'value, 'id])
 *       LocalTableScan [...]
 * }}}
 *
 * Third example: aggregate function with distinct and filter clauses (in sql):
 * {{{
 *   SELECT
 *     COUNT(DISTINCT cat1) FILTER (WHERE id > 1) as cat1_cnt,
 *     COUNT(DISTINCT cat2) FILTER (WHERE id > 2) as cat2_cnt,
 *     SUM(value) FILTER (WHERE id > 3) AS total
 *   FROM
 *     data
 *   GROUP BY
 *     key
 * }}}
 *
 * This translates to the following (pseudo) logical plan:
 * {{{
 * Aggregate(
 *    key = ['key]
 *    functions = [COUNT(DISTINCT 'cat1) FILTER (WHERE 'id > 1),
 *                 COUNT(DISTINCT 'cat2) FILTER (WHERE 'id > 2),
 *                 sum('value) FILTER (WHERE 'id > 3)]
 *    output = ['key, 'cat1_cnt, 'cat2_cnt, 'total])
 *   LocalTableScan [...]
 * }}}
 *
 * This rule rewrites this logical plan to the following (pseudo) logical plan:
 * {{{
 * Aggregate(
 *    key = ['key]
 *    functions = [count('cat1) FILTER (WHERE 'gid = 1 and 'max_cond1),
 *                 count('cat2) FILTER (WHERE 'gid = 2 and 'max_cond2),
 *                 first('total) ignore nulls FILTER (WHERE 'gid = 0)]
 *    output = ['key, 'cat1_cnt, 'cat2_cnt, 'total])
 *   Aggregate(
 *      key = ['key, 'cat1, 'cat2, 'gid]
 *      functions = [max('cond1), max('cond2), sum('value) FILTER (WHERE 'id > 3)]
 *      output = ['key, 'cat1, 'cat2, 'gid, 'max_cond1, 'max_cond2, 'total])
 *     Expand(
 *        projections = [('key, null, null, 0, null, null, cast('value as bigint), 'id),
 *                       ('key, if('id > 1, 'cat1, null), null, 1, 'id > 1, null, null, null),
 *                       ('key, null, if('id > 2, 'cat2, null), 2, null, 'id > 2, null, null)]
 *        output = ['key, 'cat1, 'cat2, 'gid, 'cond1, 'cond2, 'value, 'id])
 *       LocalTableScan [...]
 * }}}
 *
 * The rule does the following things here:
 * 1. Expand the data. There are three aggregation groups in this query:
 *    i. the non-distinct group;
 *    ii. the distinct 'cat1 group;
 *    iii. the distinct 'cat2 group.
 *    An expand operator is inserted to expand the child data for each group. The expand will null
 *    out all unused columns for the given group; this must be done in order to ensure correctness
 *    later on. Groups can by identified by a group id (gid) column added by the expand operator.
 *    If distinct group exists filter clause, the expand will calculate the filter and output it's
 *    result (e.g. cond1) which will be used to calculate the global conditions (e.g. max_cond1)
 *    equivalent to filter clauses. When rewriteCountDistinctConditional is enabled, the distinct
 *    key of a group whose aggregates are all filtered, whose filters are deterministic and
 *    subquery-free, and whose children are safe to evaluate unconditionally, is guarded by the
 *    union of their filters (e.g. if('id > 1, 'cat1, null)):
 *    rows matching no predicate project NULL as the key and collapse into a single key of the
 *    first aggregate, keeping its output cardinality bounded by the un-rewritten plan. A
 *    child that is not safe to evaluate unconditionally stays the raw key.
 * 2. De-duplicate the distinct paths and aggregate the non-aggregate path. The group by clause of
 *    this aggregate consists of the original group by clause, all the requested distinct columns
 *    and the group id. Both de-duplication of distinct column and the aggregation of the
 *    non-distinct group take advantage of the fact that we group by the group id (gid) and that we
 *    have nulled out all non-relevant columns the given group. If distinct group exists filter
 *    clause, we will use max to aggregate the results (e.g. cond1) of the filter output in the
 *    previous step. These aggregate will output the global conditions (e.g. max_cond1) equivalent
 *    to filter clauses.
 * 3. Aggregating the distinct groups and combining this with the results of the non-distinct
 *    aggregation. In this step we use the group id and the global condition to filter the inputs
 *    for the aggregate functions. If the global condition (e.g. max_cond1) is true, it means at
 *    least one row of a distinct value satisfies the filter. This distinct value should be included
 *    in the aggregate function. The result of the non-distinct group are 'aggregated' by using
 *    the first operator, it might be more elegant to use the native UDAF merge mechanism for this
 *    in the future.
 *
 * This rule duplicates the input data by two or more times (# distinct groups + an optional
 * non-distinct group). This will put quite a bit of memory pressure of the used aggregate and
 * exchange operators. Keeping the number of distinct groups as low as possible should be priority,
 * we could improve this in the current rule by applying more advanced expression canonicalization
 * techniques.
 */
object RewriteDistinctAggregates extends Rule[LogicalPlan] {
  private def evalChildren(exprs: Seq[Expression]): Seq[Expression] = {
    exprs.flatMap {
      case so: SortOrder => so.children
      case other => Seq(other)
    }
  }

  private def mustRewrite(
      distinctAggs: Seq[AggregateExpression],
      groupingExpressions: Seq[Expression]): Boolean = {
    // If there are any distinct AggregateExpressions with filter, we need to rewrite the query.
    // Also, if there are no grouping expressions and all distinct aggregate expressions are
    // foldable, we need to rewrite the query, e.g. SELECT COUNT(DISTINCT 1). Without this case,
    // non-grouping aggregation queries with distinct aggregate expressions will be incorrectly
    // handled by the aggregation strategy, causing wrong results when working with empty tables.
    // An ordered distinct aggregate whose arguments and WITHIN GROUP keys are all constants
    // (e.g. listagg(DISTINCT 'x', ',') WITHIN GROUP (ORDER BY 'x')) counts as all-foldable here
    // because evalChildren unwraps SortOrder before checking foldability. The rule must not rely
    // on the planner keeping a SortOrder-wrapped constant as the single-distinct key, and the
    // extra Expand cost for such queries is accepted to guarantee correct empty-table results.
    distinctAggs.exists(_.filter.isDefined) || (groupingExpressions.isEmpty &&
      distinctAggs.exists(e => evalChildren(e.aggregateFunction.children).forall(_.foldable)))
  }

  private def mayNeedtoRewrite(a: Aggregate): Boolean = {
    val aggExpressions = collectAggregateExprs(a)
    val distinctAggs = aggExpressions.filter(_.isDistinct)
    // We need at least two distinct aggregates or the single distinct aggregate group exists filter
    // clause for this rule because aggregation strategy can handle a single distinct aggregate
    // group without filter clause.
    distinctAggs.size > 1 || mustRewrite(distinctAggs, a.groupingExpressions)
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsPattern(AGGREGATE)) {
    case a: Aggregate if mayNeedtoRewrite(a) => rewrite(a)
  }

  /**
   * Groups distinct aggregate expressions by their unfoldable children. Aggregates that
   * share a key can share one Expand projection (or the single-distinct physical path).
   */
  private def groupDistinctAggs(
      aggExpressions: Seq[AggregateExpression]): Map[ExpressionSet, Seq[AggregateExpression]] = {
    aggExpressions.filter(_.isDistinct).groupBy { e =>
      val unfoldableChildren = ExpressionSet(
        evalChildren(e.aggregateFunction.children).filter(!_.foldable))
      if (unfoldableChildren.nonEmpty) {
        // Only expand the unfoldable children
        unfoldableChildren
      } else {
        // If aggregateFunction's children are all foldable
        // we must expand at least one of the children (here we take the first child),
        // or If we don't, we will get the wrong result, for example:
        // count(distinct 1) will be explained to count(1) after the rewrite function.
        // Generally, the distinct aggregateFunction should not run
        // foldable TypeCheck for the first child.
        ExpressionSet(evalChildren(e.aggregateFunction.children).take(1))
      }
    }
  }

  private def numDistinctAggGroups(a: Aggregate): Int =
    groupDistinctAggs(collectAggregateExprs(a)).size

  def rewrite(origAgg: Aggregate): Aggregate = {
    // Keep the normalized form only when it strictly reduces the number of distinct
    // groups. Otherwise shapes like COUNT(DISTINCT IF) + SUM(DISTINCT IF) (same IF)
    // or a repeated COUNT(DISTINCT IF) next to COUNT(*) would move from the
    // single-distinct path onto an Expand with no fan-out win.
    val normalized = normalizeCountDistinctConditional(origAgg)
    val a =
      if (numDistinctAggGroups(normalized) < numDistinctAggGroups(origAgg)) {
        normalized
      } else {
        origAgg
      }
    val aggExpressions = collectAggregateExprs(a)
    val distinctAggs = aggExpressions.filter(_.isDistinct)
    val distinctAggGroups = groupDistinctAggs(aggExpressions)

    // Aggregation strategy can handle queries with a single distinct group without filter clause.
    if (distinctAggGroups.size > 1 || mustRewrite(distinctAggs, a.groupingExpressions)) {
      // Create the attributes for the grouping id and the group by clause.
      val gid = AttributeReference("gid", IntegerType, nullable = false)()
      val groupByMap = a.groupingExpressions.collect {
        case ne: NamedExpression => ne -> ne.toAttribute
        case e => e -> AttributeReference(e.sql, e.dataType, e.nullable)()
      }
      val groupByAttrs = groupByMap.map(_._2)

      def patchAggregateFunctionChildren(
          af: AggregateFunction)(
          attrs: Expression => Option[Expression]): AggregateFunction = {
        val newChildren = af.children.map {
          case so: SortOrder =>
            so.withNewChildren(so.children.map(c => attrs(c).getOrElse(c)))
          case c =>
            attrs(c).getOrElse(c)
        }
        af.withNewChildren(newChildren).asInstanceOf[AggregateFunction]
      }

      // Setup unique distinct aggregate children.
      val distinctAggChildren = distinctAggGroups.keySet.flatten.toSeq.distinct
      val distinctAggChildAttrMap = distinctAggChildren.map { e =>
        e.canonicalized -> AttributeReference(e.sql, e.dataType, nullable = true)()
      }
      val distinctAggChildAttrs = distinctAggChildAttrMap.map(_._2)
      // Setup all the filters in distinct aggregate.
      val (distinctAggFilters, distinctAggFilterAttrs, maxConds) = distinctAggs.collect {
        case AggregateExpression(_, _, _, filter, _) if filter.isDefined =>
          val (e, attr) = expressionAttributePair(filter.get)
          val aggregateExp = Max(attr).toAggregateExpression()
          (e, attr, Alias(aggregateExp, attr.name)())
      }.unzip3

      // Setup expand & aggregate operators for distinct aggregate expressions.
      val distinctAggChildAttrLookup = distinctAggChildAttrMap.filter(!_._1.foldable).toMap
      val distinctAggFilterAttrLookup = Utils.toMap(distinctAggFilters, maxConds.map(_.toAttribute))
      val distinctAggOperatorMap = distinctAggGroups.toSeq.zipWithIndex.map {
        case ((group, expressions), i) =>
          val id = Literal(i + 1)

          // Expand projection for filter
          val filters = expressions.filter(_.filter.isDefined).map(_.filter.get)
          val filterProjection = distinctAggFilters.map {
            case e if filters.contains(e) => e
            case e => nullify(e)
          }

          // Union-of-filters guard for the shared distinct key. Without the guard, the
          // Expand projects the raw child for every row, so every distinct child value
          // becomes a key of the first aggregate, no matter how few rows the filters
          // select. Guarding the key with the union of the filters restores the
          // NULL-collapse: rows matching no predicate project NULL as the key and merge
          // into one key, keeping the first aggregate's output bounded by the
          // pre-rewrite plan:
          //   distinct(child | Or(filters)) + 1 <= sum_i distinct(child | filter_i) + n
          // The guard must not apply when the group contains an unfiltered aggregate
          // (it needs the raw child over all rows). The guard re-evaluates each
          // filter, so every filter must be deterministic and free of subqueries.
          // IN, EXISTS, and NOT IN are still subquery expressions here:
          // RewritePredicateSubquery runs later and builds one ExistenceJoin per
          // occurrence, with no dedup, so copying the filter into the key would
          // join the input twice. The guard also evaluates the child only when the
          // union is true, so every child must pass canEvaluateUnconditionally. A
          // child that fails, such as a division in ANSI mode, stays raw and keeps
          // today's evaluation count and error behavior. The guard shares the
          // rewriteCountDistinctConditional kill switch so conf=false restores the
          // pre-feature Expand key (raw child) for user-written FILTER distincts too.
          val canGuard = SQLConf.get.rewriteCountDistinctConditionalEnabled &&
            expressions.forall(_.filter.isDefined) &&
            filters.forall { f =>
              f.deterministic && !f.containsPattern(PLAN_EXPRESSION)
            } &&
            group.forall(ExprUtils.canEvaluateUnconditionally)
          val guardCondOpt = if (canGuard) {
            Some(filters.distinctBy(_.canonicalized).reduce(Or))
          } else {
            None
          }

          // Expand projection
          val projection = distinctAggChildren.map {
            case e if group.contains(e) =>
              guardCondOpt.fold(e) { cond =>
                If(cond, e, Literal.create(null, e.dataType))
              }
            case e => nullify(e)
          } :+ id

          // Final aggregate
          val operators = expressions.map { e =>
            val af = e.aggregateFunction
            val condition = e.filter.flatMap(distinctAggFilterAttrLookup.get)
            val naf = if (evalChildren(af.children).forall(_.foldable)) {
              af
            } else {
              patchAggregateFunctionChildren(af) { x =>
                distinctAggChildAttrLookup.get(x.canonicalized)
              }
            }
            val newCondition = if (condition.isDefined) {
              And(EqualTo(gid, id), condition.get)
            } else {
              EqualTo(gid, id)
            }

            (e, e.copy(aggregateFunction = naf, isDistinct = false, filter = Some(newCondition)))
          }

          (projection ++ filterProjection, operators)
      }

      // Setup expand for the 'regular' aggregate expressions.
      // only expand unfoldable children
      val regularAggExprs = aggExpressions
        .filter(e => !e.isDistinct && e.children.exists(!_.foldable))
      val regularAggFunChildren = regularAggExprs
        .flatMap(e => evalChildren(e.aggregateFunction.children).filter(!_.foldable))
      val regularAggFilterAttrs = regularAggExprs.flatMap(_.filterAttributes)
      val regularAggChildren = (regularAggFunChildren ++ regularAggFilterAttrs).distinct
      val regularAggChildAttrMap = regularAggChildren.map(expressionAttributePair)

      // Setup aggregates for 'regular' aggregate expressions.
      val regularGroupId = Literal(0)
      val regularAggChildAttrLookup = regularAggChildAttrMap.toMap
      val regularAggOperatorMap = regularAggExprs.map { e =>
        // Perform the actual aggregation in the initial aggregate.
        val af = patchAggregateFunctionChildren(e.aggregateFunction)(regularAggChildAttrLookup.get)
        // We changed the attributes in the [[Expand]] output using expressionAttributePair.
        // So we need to replace the attributes in FILTER expression with new ones.
        val filterOpt = e.filter.map(_.transform {
          case a: Attribute => regularAggChildAttrLookup.getOrElse(a, a)
        })
        val operator = Alias(e.copy(aggregateFunction = af, filter = filterOpt), e.sql)()

        // Select the result of the first aggregate in the last aggregate.
        val result = aggregate.First(operator.toAttribute, ignoreNulls = true)
          .toAggregateExpression(isDistinct = false, filter = Some(EqualTo(gid, regularGroupId)))

        // Some aggregate functions (COUNT) have the special property that they can return a
        // non-null result without any input. We need to make sure we return a result in this case.
        val resultWithDefault = af.defaultResult match {
          case Some(lit) => Coalesce(Seq(result, lit))
          case None => result
        }

        // Return a Tuple3 containing:
        // i. The original aggregate expression (used for look ups).
        // ii. The actual aggregation operator (used in the first aggregate).
        // iii. The operator that selects and returns the result (used in the second aggregate).
        (e, operator, resultWithDefault)
      }

      // The Expand evaluates the arguments of the regular aggregates on every row, before their
      // FILTERs run, so an argument that can fail, such as an ANSI division, can fail on rows
      // its FILTER rejects. Wrap such an argument in IF(f1 OR f2 ..., arg, NULL), using the
      // filters of the aggregates that read it. Skip this if one of those aggregates has no
      // filter, or if the argument or a filter is non-deterministic or has a subquery.
      def guardRegularAggChild(child: Expression): Expression = {
        val aggsWithChild = regularAggExprs.filter(e =>
          evalChildren(e.aggregateFunction.children).contains(child))
        val filters = aggsWithChild.flatMap(_.filter)
        if (aggsWithChild.nonEmpty && aggsWithChild.forall(_.filter.isDefined) &&
            child.deterministic && !child.containsPattern(PLAN_EXPRESSION) &&
            !ExprUtils.canEvaluateUnconditionally(child) &&
            filters.forall(f => f.deterministic && !f.containsPattern(PLAN_EXPRESSION))) {
          If(filters.distinctBy(_.canonicalized).reduce(Or), child, nullify(child))
        } else {
          child
        }
      }

      // Construct the regular aggregate input projection only if we need one.
      val regularAggProjection = if (regularAggExprs.nonEmpty) {
        Seq(a.groupingExpressions ++
          distinctAggChildren.map(nullify) ++
          Seq(regularGroupId) ++
          distinctAggFilters.map(nullify) ++
          regularAggChildren.map(guardRegularAggChild))
      } else {
        Seq.empty[Seq[Expression]]
      }

      // Construct the distinct aggregate input projections.
      val regularAggNulls = regularAggChildren.map(nullify)
      val distinctAggProjections = distinctAggOperatorMap.map {
        case (projection, _) =>
          a.groupingExpressions ++
            projection ++
            regularAggNulls
      }

      // Construct the expand operator.
      val expand = Expand(
        regularAggProjection ++ distinctAggProjections,
        groupByAttrs ++ distinctAggChildAttrs ++ Seq(gid) ++ distinctAggFilterAttrs ++
          regularAggChildAttrMap.map(_._2),
        a.child)

      // Construct the first aggregate operator. This de-duplicates all the children of
      // distinct operators, and applies the regular aggregate operators.
      val firstAggregateGroupBy = groupByAttrs ++ distinctAggChildAttrs :+ gid
      val firstAggregate = Aggregate(
        firstAggregateGroupBy,
        firstAggregateGroupBy ++ maxConds ++ regularAggOperatorMap.map(_._2),
        expand)

      // Construct the second aggregate
      val transformations: Map[Expression, Expression] =
        (distinctAggOperatorMap.flatMap(_._2) ++
          regularAggOperatorMap.map(e => (e._1, e._3))).toMap

      val groupByMapNonFoldable = groupByMap.filter(!_._1.foldable)
      val patchedAggExpressions = a.aggregateExpressions.map { e =>
        e.transformDown {
          case e: Expression =>
            // The same GROUP BY clauses can have different forms (different names for instance) in
            // the groupBy and aggregate expressions of an aggregate. This makes a map lookup
            // tricky. So we do a linear search for a semantically equal group by expression.
            groupByMapNonFoldable
              .find(ge => e.semanticEquals(ge._1))
              .map(_._2)
              .getOrElse(transformations.getOrElse(e, e))
        }.asInstanceOf[NamedExpression]
      }
      Aggregate(groupByAttrs, patchedAggExpressions, firstAggregate)
    } else {
      a
    }
  }

  /**
   * Canonicalizes COUNT(DISTINCT IF(cond, base, NULL)) and
   * COUNT(DISTINCT CASE WHEN cond THEN base END) to COUNT(DISTINCT base) FILTER (WHERE cond).
   * Multiple conditional counts on the same base then share one distinct group, shrinking
   * Expand fan-out from Nx to 1x. [[rewrite]] only keeps this form when it strictly
   * reduces the number of distinct groups.
   *
   * With the union-of-filters guard enabled, an all-filtered group whose children
   * pass [[ExprUtils.canEvaluateUnconditionally]] projects `IF(Or(conds), base, NULL)`.
   * `base` then runs on the union of the member filters: a row where some `cond_i`
   * holds, which is a row whose original `IF(cond_i, base, NULL)` already evaluated
   * `base`. The guard does not apply when any filter is non-deterministic, contains
   * a subquery, or when a child fails that check (a user-written FILTER on a
   * division in ANSI mode, for example). Expand then projects the raw child on
   * every row. A group that also has an unfiltered aggregate on the same base
   * projects the raw base for every row too, matching the uncollapsed plan, which
   * already evaluated it for that unfiltered member.
   *
   * A condition that itself contains a subquery is not normalized. Guarding that
   * group would duplicate the predicate into a second existence join, and collapsing
   * it without the guard would project the raw base.
   *
   * A count whose IF/CASE child is also the distinct child of an aggregate that is
   * not normalized (e.g. SUM(DISTINCT IF(...)) on the same expression) is skipped:
   * collapsing it would duplicate that child across the guarded {base} group and
   * the surviving shared group, inflating the first aggregate's output for rows
   * matching its condition. Keeping the count in the shared group preserves the
   * original key sharing.
   */
  private def normalizeCountDistinctConditional(a: Aggregate): Aggregate = {
    if (!SQLConf.get.rewriteCountDistinctConditionalEnabled) return a
    // Distinct children (canonicalized) of aggregates this method will not
    // normalize. A conditional count sharing one of these children stays put, so
    // the shared group survives instead of its keys being carried twice.
    val protectedChildren = collectAggregateExprs(a)
      .filter(ae => ae.isDistinct && !isConditionalCount(ae))
      .flatMap(_.aggregateFunction.children.map(_.canonicalized))
      .toSet
    a.transformExpressionsUpWithPruning(
      _.containsAnyPattern(IF, CASE_WHEN)) {
      case ae @ AggregateExpression(count: Count, _, true, None, _)
          if count.children.size == 1 &&
            !protectedChildren.contains(count.children.head.canonicalized) =>
        extractCondAndBase(count.children.head) match {
          case Some((cond, base)) =>
            ae.copy(
              aggregateFunction = Count(base),
              filter = Some(cond))
          case None => ae
        }
    }
  }

  /**
   * Whether `ae` is a COUNT(DISTINCT IF/CASE) that
   * [[normalizeCountDistinctConditional]] can canonicalize to FILTER form.
   */
  private def isConditionalCount(ae: AggregateExpression): Boolean = ae match {
    case AggregateExpression(count: Count, _, true, None, _) if count.children.size == 1 =>
      extractCondAndBase(count.children.head).isDefined
    case _ => false
  }

  /**
   * Matches IF(cond, base, null), CASE WHEN cond THEN base END, and
   * CASE WHEN cond THEN base ELSE NULL END (including null wrapped in Cast).
   * Multi-branch CaseWhen is intentionally not rewritten -- Or-flattening is out of scope.
   * The base must pass [[ExprUtils.canEvaluateUnconditionally]]. The condition must
   * not contain a subquery: normalizing one would merge the counts into a group
   * that cannot be guarded, so Expand would project the raw base. The condition
   * needs no [[ExprUtils.canEvaluateUnconditionally]] check, because it is already
   * evaluated unconditionally as the IF/CASE WHEN predicate. A non-deterministic
   * filter skips the guard and the raw base is projected for every row
   * (see [[normalizeCountDistinctConditional]]).
   * Returns None for anything else.
   */
  private def extractCondAndBase(expr: Expression): Option[(Expression, Expression)] = {
    def eligible(cond: Expression, base: Expression): Boolean = {
      !cond.containsPattern(PLAN_EXPRESSION) && ExprUtils.canEvaluateUnconditionally(base)
    }

    expr match {
      case If(cond, base, e) if isNullExpr(e) && eligible(cond, base) =>
        Some((cond, base))
      case CaseWhen(Seq((cond, base)), None) if eligible(cond, base) =>
        Some((cond, base))
      case CaseWhen(Seq((cond, base)), Some(e)) if isNullExpr(e) && eligible(cond, base) =>
        Some((cond, base))
      case _ => None
    }
  }

  private def isNullExpr(e: Expression): Boolean = e match {
    case Literal(null, _) => true
    case Cast(child, _, _, _) => isNullExpr(child)
    case _ => false
  }

  private def collectAggregateExprs(a: Aggregate): Seq[AggregateExpression] = {
    // Collect all aggregate expressions.
    a.aggregateExpressions.flatMap { _.collect {
        case ae: AggregateExpression => ae
    }}
  }

  private def nullify(e: Expression) = Literal.create(null, e.dataType)

  private def expressionAttributePair(e: Expression) =
    // We are creating a new reference here instead of reusing the attribute in case of a
    // NamedExpression. This is done to prevent collisions between distinct and regular aggregate
    // children, in this case attribute reuse causes the input of the regular aggregate to bound to
    // the (nulled out) input of the distinct aggregate.
    e -> AttributeReference(e.sql, e.dataType, nullable = true)()
}
