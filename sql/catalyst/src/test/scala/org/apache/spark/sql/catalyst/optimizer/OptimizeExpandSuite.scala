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

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{
  Alias, Attribute, AttributeReference, Exists, Expression, If, Literal,
  NamedExpression, Rand, TypeOf}
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression, Complete, Max, Min, Partial}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType}

class OptimizeExpandSuite extends PlanTest {

  private object Optimize extends RuleExecutor[LogicalPlan] {
    val batches = Batch("Rewrite", Once,
      RewriteDistinctAggregates, OptimizeExpand) :: Nil
  }

  val testRelation = LocalRelation(
    $"key".string, $"col1".int, $"col2".int, $"col3".int,
    $"col4".int, $"col5".int, $"value".double)

  private def hasPreAggBeforeExpand(plan: LogicalPlan): Boolean = {
    plan.collect {
      case e: Expand => e.child.isInstanceOf[Aggregate]
    }.exists(identity)
  }

  test("inserts pre-aggregate when expand ratio >= threshold (pure distinct)") {
    // 3 distinct groups -> Expand ratio = 3, threshold set to 3
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "3") {
      val query = testRelation
        .groupBy($"key")(
          countDistinct($"col1").as("cd1"),
          countDistinct($"col2").as("cd2"),
          countDistinct($"col3").as("cd3"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(hasPreAggBeforeExpand(optimized),
        "Should insert pre-aggregation for pure distinct query above threshold")
    }
  }

  test("does not insert pre-aggregate when below threshold") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "10") {
      val query = testRelation
        .groupBy($"key")(
          countDistinct($"col1").as("cd1"),
          countDistinct($"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(!hasPreAggBeforeExpand(optimized),
        "Should not insert pre-aggregation when below threshold")
    }
  }

  test("disabled when threshold is -1") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
      val query = testRelation
        .groupBy($"key")(
          countDistinct($"col1").as("cd1"),
          countDistinct($"col2").as("cd2"),
          countDistinct($"col3").as("cd3"),
          countDistinct($"col4").as("cd4"),
          countDistinct($"col5").as("cd5"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(!hasPreAggBeforeExpand(optimized),
        "Should not insert pre-aggregation when disabled")
    }
  }

  test("skips when non-distinct agg references columns outside group by") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      // sum(value) references 'value' which is not in groupBy or distinct cols
      val query = testRelation
        .groupBy($"key")(
          countDistinct($"col1").as("cd1"),
          countDistinct($"col2").as("cd2"),
          sum($"value").as("total"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(!hasPreAggBeforeExpand(optimized),
        "Should skip when non-distinct agg children are outside group by + distinct")
    }
  }

  test("applies for pure count distinct (no non-distinct aggs)") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinct($"col1").as("cd1"),
          countDistinct($"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(hasPreAggBeforeExpand(optimized),
        "Should apply for pure count distinct queries")
    }
  }

  test("idempotent: does not insert double pre-aggregate") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinct($"col1").as("cd1"),
          countDistinct($"col2").as("cd2"),
          countDistinct($"col3").as("cd3"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(hasPreAggBeforeExpand(optimized))
      // Run again - should not insert another Aggregate
      val optimizedAgain = Optimize.execute(optimized)
      val expandChildren = optimizedAgain.collect {
        case e: Expand => e.child
      }
      assert(expandChildren.nonEmpty)
      // The Expand's child should be an Aggregate, but its child
      // should NOT be another Aggregate (no double pre-agg)
      expandChildren.foreach { child =>
        assert(child.isInstanceOf[Aggregate])
        assert(!child.asInstanceOf[Aggregate].child.isInstanceOf[Aggregate],
          "Should not insert double pre-aggregation")
      }
    }
  }

  test("pre-aggregate groups by all expand input attributes") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinct($"col1").as("cd1"),
          countDistinct($"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      val preAgg = optimized.collect {
        case e: Expand => e.child
      }.head.asInstanceOf[Aggregate]
      val groupByNames = preAgg.groupingExpressions
        .collect { case a: Attribute => a.name }.toSet
      assert(groupByNames.contains("key"),
        "Pre-aggregate should include grouping key")
      assert(groupByNames.contains("col1"),
        "Pre-aggregate should include distinct col1")
      assert(groupByNames.contains("col2"),
        "Pre-aggregate should include distinct col2")
    }
  }

  test("inserts pre-aggregate for filtered distinct aggregates") {
    withSQLConf(
      SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2",
      SQLConf.REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED.key -> "true") {
      val query = testRelation
        .groupBy($"key")(
          countDistinctWithFilter($"col4" > 0, $"col1").as("cd1"),
          countDistinct($"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      val expand = optimized.collectFirst { case e: Expand => e }.get
      assert(expand.child.isInstanceOf[Aggregate])
      val preAgg = expand.child.asInstanceOf[Aggregate]
      assert(preAgg.groupingExpressions.size == 4)
      assert(preAgg.groupingExpressions.exists(_.isInstanceOf[If]),
        "Pre-aggregate should preserve the NULL-guarded distinct key")
      assert(preAgg.groupingExpressions.exists(_.dataType == BooleanType),
        "Pre-aggregate should group by the Boolean filter flag instead of raw col4")
      assert(expand.projections.flatten.forall(e => e.isInstanceOf[Attribute] || e.foldable),
        "Rewritten Expand should project only pre-aggregate attributes and literals")
    }
  }

  test("deduplicates shared filter flags and preserves NULL-guarded keys") {
    withSQLConf(
      SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2",
      SQLConf.REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED.key -> "true") {
      val query = testRelation
        .groupBy($"key")(
          countDistinctWithFilter($"col4" === 1, $"col1").as("cd1"),
          countDistinctWithFilter($"col4" === 1, $"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      val expand = optimized.collectFirst { case e: Expand => e }.get
      assert(expand.child.isInstanceOf[Aggregate])
      val preAgg = expand.child.asInstanceOf[Aggregate]
      // Expect: key, If(col4 === 1, col1, null), If(col4 === 1, col2, null), col4 === 1
      assert(preAgg.groupingExpressions.size == 4)
      assert(preAgg.groupingExpressions.count(_.isInstanceOf[If]) == 2)
      assert(preAgg.groupingExpressions.count(_.dataType == BooleanType) == 1)
      assert(expand.projections.flatten.forall(e => e.isInstanceOf[Attribute] || e.foldable))
    }
  }

  test("inserts pre-aggregate after conditional distinct normalization") {
    withSQLConf(
      SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "3",
      SQLConf.REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED.key -> "true") {
      val query = testRelation
        .groupBy($"key")(
          countDistinct(If($"col4" === 1, $"col1", Literal(null))).as("cd1"),
          countDistinct(If($"col5" === 2, $"col1", Literal(null))).as("cd2"),
          countDistinct($"col2").as("cd3"),
          countDistinct($"col3").as("cd4"))
        .analyze
      val optimized = Optimize.execute(query)
      val expand = optimized.collectFirst { case e: Expand => e }.get
      assert(expand.projections.size == 3,
        "The conditional counts should share one distinct group")
      assert(expand.child.isInstanceOf[Aggregate])
      val preAgg = expand.child.asInstanceOf[Aggregate]
      // Expect: key, If(col4 === 1 || col5 === 2, col1, null), col2, col3,
      // col4 === 1, col5 === 2
      assert(preAgg.groupingExpressions.size == 6)
      assert(preAgg.groupingExpressions.count(_.isInstanceOf[If]) == 1)
      assert(preAgg.groupingExpressions.count(_.dataType == BooleanType) == 2)
      assert(expand.projections.flatten.forall(e => e.isInstanceOf[Attribute] || e.foldable))
    }
  }

  test("collapses multi-column filter predicate into one Boolean pre-aggregate key") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinctWithFilter($"col4" + $"col5" > 0, $"col1").as("cd1"),
          countDistinct($"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      val expand = optimized.collectFirst { case e: Expand => e }.get
      assert(expand.child.isInstanceOf[Aggregate])
      val preAgg = expand.child.asInstanceOf[Aggregate]
      assert(preAgg.groupingExpressions.size == 4)
      assert(preAgg.groupingExpressions.count(_.dataType == BooleanType) == 1)
    }
  }

  test("skips when overlapping guarded distinct keys exceed pre-aggregate width bound") {
    withSQLConf(
      SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2",
      SQLConf.REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED.key -> "true") {
      // Positive control: disjoint distinct columns keep preAggGroupBy.size == 5 <= 4 + 1.
      val disjointQuery = testRelation
        .groupBy($"key")(
          countDistinctWithFilter($"col4" > 0, $"col3").as("cd1"),
          countDistinct($"col1", $"col2").as("cd2"))
        .analyze
      assert(hasPreAggBeforeExpand(Optimize.execute(disjointQuery)))

      // Overlapping col1 projects both If(col4 > 0, col1, null) and raw col1 in
      // the same Expand slot, so preAggGroupBy.size (5) > innerGroupBySize (3)
      // + filterFlags.size (1) rejects it.
      val overlappingQuery = testRelation
        .groupBy($"key")(
          countDistinctWithFilter($"col4" > 0, $"col1").as("cd1"),
          countDistinct($"col1", $"col2").as("cd2"))
        .analyze
      assert(!hasPreAggBeforeExpand(Optimize.execute(overlappingQuery)),
        "Pre-aggregate width exceeding innerGroupBySize + filterFlags.size must be skipped")
    }
  }

  test("skips filtered distinct with a regular aggregate path") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinctWithFilter($"col4" > 0, $"col1").as("cd1"),
          countDistinct($"col2").as("cd2"),
          max($"col5" > 0).as("max_flag"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(!hasPreAggBeforeExpand(optimized),
        "The regular aggregate leg must be rejected even for Boolean MAX")
    }
  }

  test("skips non-distinct count with no regular input attributes") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinct($"col1").as("cd1"),
          countDistinct($"col2").as("cd2"),
          count(Literal(1)).as("rows"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(!hasPreAggBeforeExpand(optimized),
        "Pre-aggregation must not reduce rows consumed by COUNT(1)")
    }
  }

  test("accepts only MAX operators over their corresponding filter flags") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      // Build an otherwise valid pure-distinct layout with only positive gids.
      val key = testRelation.output(0)
      val value = testRelation.output(1)
      val predicate = testRelation.output(4) > 0
      val flag = AttributeReference("flag", BooleanType)()
      val gid = AttributeReference("gid", IntegerType, nullable = false)()
      val groupBy = Seq(key.newInstance(), value.newInstance(), gid)
      val expand = Expand(
        Seq(1, 2).map(i => Seq(key, value, Literal(i), predicate)),
        groupBy :+ flag,
        testRelation)

      // Vary the trailing aggregate expression on an identical positive-gid Expand.
      def optimizeAgg(aggExpr: AggregateExpression): LogicalPlan = {
        val innerAgg = Aggregate(groupBy, groupBy :+ Alias(aggExpr, "agg")(), expand)
        OptimizeExpand.apply(Aggregate(Nil, Nil, innerAgg))
      }

      // MAX must consume the trailing Boolean flag in Complete mode without DISTINCT or FILTER.
      assert(hasPreAggBeforeExpand(optimizeAgg(
        AggregateExpression(Max(flag), Complete, false, None, NamedExpression.newExprId))))
      assert(!hasPreAggBeforeExpand(optimizeAgg(
        AggregateExpression(
          Max(groupBy.head), Complete, false, None, NamedExpression.newExprId))))
      assert(!hasPreAggBeforeExpand(optimizeAgg(
        AggregateExpression(Min(flag), Complete, false, None, NamedExpression.newExprId))))
      assert(!hasPreAggBeforeExpand(optimizeAgg(
        AggregateExpression(Max(flag), Partial, false, None, NamedExpression.newExprId))))
      assert(!hasPreAggBeforeExpand(optimizeAgg(
        AggregateExpression(Max(flag), Complete, true, None, NamedExpression.newExprId))))
      assert(!hasPreAggBeforeExpand(optimizeAgg(
        AggregateExpression(
          Max(flag), Complete, false, Some(flag), NamedExpression.newExprId))))

      // Non-Boolean trailing payload must also be rejected even when consumed by MAX.
      val intFlag = AttributeReference("int_flag", IntegerType)()
      val intExpand = Expand(
        Seq(1, 2).map(i => Seq(key, value, Literal(i), testRelation.output(4))),
        groupBy :+ intFlag,
        testRelation)
      val maxIntFlag = Alias(
        AggregateExpression(Max(intFlag), Complete, false, None, NamedExpression.newExprId),
        "max_int")()
      val intInnerAgg = Aggregate(groupBy, groupBy :+ maxIntFlag, intExpand)
      assert(!hasPreAggBeforeExpand(
        OptimizeExpand.apply(Aggregate(Nil, Nil, intInnerAgg))))
    }
  }

  test("skips non-rewrite Expand layouts") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val key = testRelation.output(0)
      val value = testRelation.output(1)
      val predicate = testRelation.output(4) > 0
      val flag = AttributeReference("flag", BooleanType)()
      val extraFlag = AttributeReference("extra_flag", BooleanType)()
      val validGid = AttributeReference("gid", IntegerType, nullable = false)()
      val keyGroup = key.newInstance()
      val valueGroup = value.newInstance()
      val groupBy = Seq(keyGroup, valueGroup, validGid)

      def maxAlias(input: Attribute, name: String = "max"): Alias = Alias(
        AggregateExpression(
          Max(input), Complete, false, None, NamedExpression.newExprId),
        name)()

      def run(innerAgg: Aggregate): Boolean =
        hasPreAggBeforeExpand(OptimizeExpand.apply(Aggregate(Nil, Nil, innerAgg)))

      // Positive control: valid pure-distinct layout with trailing gid and paired MAX.
      val baseProjections = Seq(1, 2).map(i => Seq(key, value, Literal(i), predicate))
      val validExpand = Expand(baseProjections, groupBy :+ flag, testRelation)
      assert(run(Aggregate(groupBy, groupBy :+ maxAlias(flag), validExpand)))

      // Empty inner grouping keys must be skipped rather than throwing on groupBy.last.
      assert(!run(Aggregate(Nil, Nil, validExpand)))

      // Trailing grouping key must be a non-null Int gid produced by Expand.
      def runWithGid(gid: Attribute, child: LogicalPlan = testRelation): Boolean = {
        val gb = Seq(key.newInstance(), value.newInstance(), gid)
        val exp = Expand(baseProjections, gb :+ flag, child)
        run(Aggregate(gb, gb :+ maxAlias(flag), exp))
      }
      assert(!runWithGid(AttributeReference("leg_id", IntegerType, nullable = false)()))
      assert(!runWithGid(AttributeReference("gid", IntegerType, nullable = true)()))
      assert(!runWithGid(AttributeReference("gid", LongType, nullable = false)()))
      val childGid = AttributeReference("gid", IntegerType, nullable = false)()
      val childWithGid = LocalRelation(testRelation.output ++ Seq(childGid): _*)
      assert(!runWithGid(childGid, childWithGid))

      // Grouping keys must be the common prefix of Expand.output and innerAgg expressions.
      val badExpandPrefix = Expand(
        baseProjections, Seq(key, valueGroup, validGid, flag), testRelation)
      assert(!run(Aggregate(groupBy, groupBy :+ maxAlias(flag), badExpandPrefix)))
      assert(!run(Aggregate(groupBy, Seq(key, valueGroup, validGid, maxAlias(flag)), validExpand)))

      // Filter flag count must match trailing MAX count in both directions.
      assert(!run(Aggregate(
        groupBy, groupBy ++ Seq(maxAlias(flag, "max1"), maxAlias(flag, "max2")), validExpand)))
      val extraFlagExpand = Expand(
        Seq(1, 2).map(i => Seq(key, value, Literal(i), predicate, predicate)),
        groupBy ++ Seq(flag, extraFlag),
        testRelation)
      assert(!run(Aggregate(groupBy, groupBy :+ maxAlias(flag), extraFlagExpand)))

      // Reusing a filter flag inside grouping keys must not pass via empty nonGroupingAttrs.
      val reusedFlagOutput = Seq(keyGroup, valueGroup, flag, validGid, flag)
      val reusedFlagExpand = Expand(
        Seq(1, 2).map(i => Seq(key, value, predicate, Literal(i), predicate)),
        reusedFlagOutput,
        testRelation)
      val reusedGroupBy = reusedFlagOutput.take(4)
      assert(!run(Aggregate(reusedGroupBy, reusedGroupBy :+ maxAlias(flag), reusedFlagExpand)))
    }
  }

  test("skips filtered distinct with a nondeterministic predicate") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinctWithFilter(Rand(42) < 0.5, $"col1").as("cd1"),
          countDistinct($"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(!hasPreAggBeforeExpand(optimized),
        "Duplicate input tuples need not produce the same nondeterministic flag")
    }
  }

  test("skips filtered distinct with a predicate subquery") {
    val dimension = LocalRelation($"x".int)
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinctWithFilter(Exists(dimension), $"col1").as("cd1"),
          countDistinct($"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(!hasPreAggBeforeExpand(optimized),
        "Predicate subqueries are rewritten after OptimizeExpand")
    }
  }

  test("skips foldable projection with non-empty attribute references") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val key = testRelation.output(0)
      val value = testRelation.output(1)
      val tier = testRelation.output(4)
      val flag = AttributeReference("flag", BooleanType)()
      val gid = AttributeReference("gid", IntegerType, nullable = false)()
      val groupBy = Seq(key.newInstance(), value.newInstance(), gid)
      val maxFlag = Alias(
        AggregateExpression(
          Max(flag), Complete, false, None, NamedExpression.newExprId),
        "max")()

      def optimize(flagExpr: Expression): LogicalPlan = {
        val expand = Expand(
          Seq(1, 2).map(i => Seq(key, value, Literal(i), flagExpr)),
          groupBy :+ flag,
          testRelation)
        val innerAgg = Aggregate(groupBy, groupBy :+ maxFlag, expand)
        OptimizeExpand.apply(Aggregate(Nil, Nil, innerAgg))
      }

      // Positive control: plain Literal flag is foldable with empty references.
      assert(hasPreAggBeforeExpand(optimize(Literal(true))))

      // TypeOf(tier) === "int" is foldable yet references tier; keeping it in
      // Expand above preAggregate would leave tier unbound.
      val optimized = optimize(TypeOf(tier) === Literal("int"))
      assert(!hasPreAggBeforeExpand(optimized))
      assert(optimized.collectFirst { case e: Expand => e }.get.missingInput.isEmpty)
    }
  }

  test("skips all-foldable global distinct with an empty pre-aggregate key") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy()(
          countDistinct(Literal(1)).as("cd1"),
          countDistinct(Literal(2)).as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(!hasPreAggBeforeExpand(optimized),
        "A global pre-aggregate would produce a row for empty input")
    }
  }

  test("inserts pre-aggregate when distinct expression is composite (col1 + col2)") {
    // Hoisting Expand's projected expressions groups on (key, col1 + col2, col3)
    // as 3 keys rather than exploding col1 and col2 into separate leaf keys.
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinct($"col1" + $"col2").as("cd_expr"),
          countDistinct($"col3").as("cd3"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(hasPreAggBeforeExpand(optimized),
        "Expression-based distinct should pre-aggregate on the projected expression")
      val preAgg = optimized.collectFirst { case Expand(_, _, agg: Aggregate) => agg }.get
      assert(preAgg.groupingExpressions.size == 3)

      val filteredQuery = testRelation
        .groupBy($"key")(
          countDistinctWithFilter($"col4" > 0, $"col1" + $"col2").as("cd_expr"),
          countDistinct($"col3").as("cd3"))
        .analyze
      val filteredOptimized = Optimize.execute(filteredQuery)
      assert(hasPreAggBeforeExpand(filteredOptimized),
        "Filtered composite distinct should pre-aggregate on the projected expression")
      val filteredPreAgg = filteredOptimized.collectFirst {
        case Expand(_, _, agg: Aggregate) => agg
      }.get
      assert(filteredPreAgg.groupingExpressions.size == 4)
    }
  }

  test("avoids quadratic indexing over List-backed Expand projections") {
    class CountingListSeq(private val underlying: List[Expression]) extends Seq[Expression] {
      var applyCalls: Long = 0L
      override def length: Int = underlying.length
      override def apply(idx: Int): Expression = {
        applyCalls += 1L
        underlying(idx)
      }
      override def iterator: Iterator[Expression] = underlying.iterator
    }

    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val n = 20
      val attrs = (0 until n).map(i => AttributeReference(s"c$i", IntegerType)())
      val rel = LocalRelation(attrs)
      val aggs = attrs.zipWithIndex.map { case (a, i) =>
        countDistinctWithFilter(a > Literal(0), a).as(s"cd$i")
      }
      val rewritten = RewriteDistinctAggregates(rel.groupBy()(aggs: _*).analyze)
      val expand = rewritten.collectFirst { case e: Expand => e }.get
      val wrappedProjections = expand.projections.map(p => new CountingListSeq(p.toList))
      val wrappedPlan = rewritten match {
        case outer @ Aggregate(_, _, inner @ Aggregate(_, _, e: Expand, _), _) =>
          outer.copy(child = inner.copy(child = e.copy(projections = wrappedProjections)))
        case other =>
          fail(s"Unexpected plan shape: $other")
      }

      val optimized = OptimizeExpand(wrappedPlan)
      assert(hasPreAggBeforeExpand(optimized))
      // Only matchDistinctOnlyExpand's single gid lookup per projection should
      // index into the List-backed projection; planPreAggregate must not call
      // projection(colIdx) across all columns.
      assert(wrappedProjections.map(_.applyCalls).sum == n)
    }
  }
}
