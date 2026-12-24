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
  Alias, Attribute, AttributeReference, Exists, If, Literal, NamedExpression, Rand}
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression, Complete, Max}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{
  BooleanType, DataType, FileType, IntegerType, StructField, StructType, VariantType}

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

  test("applies for pure count distinct with floating-point passthrough") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinct($"value").as("cd1"),
          countDistinct($"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(hasPreAggBeforeExpand(optimized),
        "Direct floating-point attributes should remain eligible")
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
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinctWithFilter($"col4" > 0, $"col1").as("cd1"),
          countDistinct($"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      val expand = optimized.collectFirst { case e: Expand => e }.get
      assert(expand.child.isInstanceOf[Aggregate])
      val groupByNames = expand.child.asInstanceOf[Aggregate].groupingExpressions
        .collect { case a: Attribute => a.name }.toSet
      assert(groupByNames == Set("key", "col1", "col2", "col4"))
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
      val groupByNames = expand.child.asInstanceOf[Aggregate].groupingExpressions
        .collect { case a: Attribute => a.name }.toSet
      assert(groupByNames == Set("key", "col1", "col2", "col3", "col4", "col5"))
    }
  }

  test("skips filtered distinct when predicate exceeds the adjusted width budget") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinctWithFilter($"col4" + $"col5" > 0, $"col1").as("cd1"),
          countDistinct($"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(!hasPreAggBeforeExpand(optimized),
        "Two predicate-only attributes exceed the single filter-flag allowance")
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

      // Vary only the MAX input, keeping the Expand and grouping layout identical.
      def optimize(maxInput: Attribute): LogicalPlan = {
        val maxFlag = Alias(
          AggregateExpression(
            Max(maxInput), Complete, false, None, NamedExpression.newExprId),
          "max")()
        val innerAgg = Aggregate(groupBy, groupBy :+ maxFlag, expand)
        OptimizeExpand.apply(Aggregate(Nil, Nil, innerAgg))
      }

      // MAX must consume the trailing flag, not another Expand output attribute.
      assert(hasPreAggBeforeExpand(optimize(flag)))
      assert(!hasPreAggBeforeExpand(optimize(groupBy.head)))
    }
  }

  test("skips pre-aggregation for unsupported key types recursively") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      // Vary only a grouping input's type in an otherwise eligible Expand layout.
      def optimize(dataType: DataType): LogicalPlan = {
        val key = AttributeReference("key", IntegerType)()
        val value = AttributeReference("value", dataType)()
        val predicateInput = AttributeReference("predicate_input", IntegerType)()
        val relation = LocalRelation(key, value, predicateInput)
        val flag = AttributeReference("flag", BooleanType)()
        val gid = AttributeReference("gid", IntegerType, nullable = false)()
        val groupBy = Seq(key.newInstance(), value.newInstance(), gid)
        val expand = Expand(
          Seq(1, 2).map(i => Seq(key, value, Literal(i), predicateInput > 0)),
          groupBy :+ flag,
          relation)
        val maxFlag = Alias(
          AggregateExpression(
            Max(flag), Complete, false, None, NamedExpression.newExprId),
          "max")()
        val innerAgg = Aggregate(groupBy, groupBy :+ maxFlag, expand)
        OptimizeExpand.apply(Aggregate(Nil, Nil, innerAgg))
      }

      // The positive control proves that rejection below comes from the key type.
      assert(hasPreAggBeforeExpand(optimize(IntegerType)))
      assert(!hasPreAggBeforeExpand(optimize(FileType())))
      val nestedVariant = StructType(Seq(StructField("nested", VariantType)))
      assert(!hasPreAggBeforeExpand(optimize(nestedVariant)))
    }
  }

  test("skips non-rewrite layout with a filter flag in the grouping keys") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      // Reuse one flag in both the grouping prefix and filter suffix.
      val key = testRelation.output(0)
      val value = testRelation.output(1)
      val predicate = testRelation.output(4) > 0
      val flag = AttributeReference("flag", BooleanType)()
      val gid = AttributeReference("gid", IntegerType, nullable = false)()
      val expandOutput = Seq(key.newInstance(), value.newInstance(), flag, gid, flag)
      val expand = Expand(
        Seq(1, 2).map(i => Seq(key, value, predicate, Literal(i), predicate)),
        expandOutput,
        testRelation)
      val groupBy = expandOutput.take(4)
      val maxFlag = Alias(
        AggregateExpression(
          Max(flag), Complete, false, None, NamedExpression.newExprId),
        "max")()
      val innerAgg = Aggregate(groupBy, groupBy :+ maxFlag, expand)

      // Reusing the flag as a grouping key removes it from nonGroupingAttrs.
      // The exact-layout matcher must not accept the remaining empty set as a
      // subset of the filter flags.
      val optimized = OptimizeExpand.apply(Aggregate(Nil, Nil, innerAgg))
      assert(!hasPreAggBeforeExpand(optimized))
    }
  }

  test("skips filtered distinct with a floating-point predicate input") {
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinctWithFilter($"value" > 0.0, $"col1").as("cd1"),
          countDistinct($"col2").as("cd2"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(!hasPreAggBeforeExpand(optimized),
        "Grouping can normalize the predicate input before Expand evaluates it")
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

  test("skips when distinct expression is composite (col1 + col2)") {
    // col1 + col2 fans out into leaf attributes (col1, col2), inflating
    // the pre-aggregate's Cartesian product beyond effective dedup.
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val query = testRelation
        .groupBy($"key")(
          countDistinct($"col1" + $"col2").as("cd_expr"),
          countDistinct($"col3").as("cd3"))
        .analyze
      val optimized = Optimize.execute(query)
      assert(!hasPreAggBeforeExpand(optimized),
        "Should skip optimization for expression-based distinct")
    }
  }
}
