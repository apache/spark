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

import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{AttributeMap, AttributeReference, EqualTo, If, Literal, Rand, ScalarSubquery, Size}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.statsEstimation.{StatsEstimationTestBase, StatsTestPlan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DoubleType, IntegerType, MapType, StringType, TestUDT, VariantType}

class DeduplicateRightSideOfLeftSemiAntiJoinSuite extends StatsEstimationTestBase with PlanTest {

  // None of testRelation1/testRelation2 carry CBO stats, so estimatedReductionRatio always falls
  // back to exactly 1.0; pin both the benefit-ratio threshold and broadcast threshold explicitly
  // rather than mutating global SQLConf state in beforeAll/afterAll.
  private val defaultConfs: Seq[(String, String)] = Seq(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
    SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "1.0")

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Subqueries", Once,
        EliminateSubqueryAliases) ::
      Batch("Push Partial Aggregation", FixedPoint(10),
        PullOutGroupingExpressions,
        CombineFilters,
        PushPredicateThroughNonJoin,
        BooleanSimplification,
        PushPredicateThroughJoin,
        ColumnPruning,
        CollapseProject,
        DeduplicateRightSideOfLeftSemiAntiJoin,
        ResolveTimeZone,
        SimplifyCasts) :: Nil
  }

  private val testRelation1 = LocalRelation($"a".int, $"b".int, $"c".int)
  private val testRelation2 = LocalRelation($"x".int, $"y".int, $"z".int)

  test("Deduplicate the right side of left semi/anti join") {
    withSQLConf(defaultConfs: _*) {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = testRelation1
          .join(testRelation2, joinType = joinType, condition = Some($"a" === $"x"))
          .analyze

        val prunedRight = testRelation2.select($"x")
        val correctRight = PartialAggregate(Seq($"x"), Nil, Nil, prunedRight).as("r")
        val correctAnswer = EliminateSubqueryAliases(testRelation1.join(correctRight,
          joinType = joinType, condition = Some($"a" === $"x")).analyze)

        comparePlans(Optimize.execute(originalQuery), correctAnswer)
      }
    }
  }

  test("Do not deduplicate if right side is already an aggregate") {
    withSQLConf(defaultConfs: _*) {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = testRelation1
          .join(testRelation2.groupBy($"x", $"y")($"x", $"y"), joinType = joinType,
            condition = Some($"a" === $"x"))
          .analyze

        comparePlans(Optimize.execute(originalQuery),
          CollapseProject(ColumnPruning(originalQuery)))
      }
    }
  }

  test("Do not deduplicate if right side output is empty") {
    withSQLConf(defaultConfs: _*) {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = testRelation1
          .join(testRelation2, joinType = joinType, condition = None)
          .analyze

        comparePlans(Optimize.execute(originalQuery),
          CollapseProject(ColumnPruning(originalQuery)))
      }
    }
  }

  test("Do not deduplicate a non-binary-collation column") {
    withSQLConf(defaultConfs: _*) {
      val left = LocalRelation($"p".int, $"q".string("UTF8_LCASE"))
      val right = LocalRelation($"x".int, $"s".string("UTF8_LCASE"))
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = left
          .join(right, joinType = joinType, condition = Some($"p" === $"x" && $"q" === $"s"))
          .analyze

        comparePlans(Optimize.execute(originalQuery),
          CollapseProject(ColumnPruning(originalQuery)))
      }
    }
  }

  test("Do not deduplicate non-orderable or floating-point columns") {
    withSQLConf(defaultConfs: _*) {
      val mapRight = LocalRelation(
        $"x".int, AttributeReference("m", MapType(StringType, IntegerType))())
      val variantRight = LocalRelation($"x".int, AttributeReference("v", VariantType)())
      val doubleRight = LocalRelation($"x".int, AttributeReference("d", DoubleType)())
      // Reference both sides in the non-equi conjunct so PushPredicateThroughJoin cannot push it
      // below the join and prune the non-orderable/floating-point column out of `right.output`.
      Seq(
        (mapRight, $"a" === $"x" && EqualTo($"b", Size($"m"))),
        (variantRight, $"a" === $"x" && EqualTo($"b", If($"v".isNull, Literal(0), Literal(1)))),
        (doubleRight, $"a" === $"x" && $"b".cast(DoubleType) > $"d")
      ).foreach { case (right, cond) =>
        Seq(LeftSemi, LeftAnti).foreach { joinType =>
          val originalQuery = testRelation1
            .join(right, joinType = joinType, condition = Some(cond))
            .analyze

          val optimized = Optimize.execute(originalQuery)
          assert(!optimized.exists(_.isInstanceOf[PartialAggregate]),
            s"expected no PartialAggregate for ${right.output}, got:\n$optimized")
        }
      }
    }
  }

  test("Do not deduplicate with a non-deterministic join condition") {
    withSQLConf(defaultConfs: _*) {
      val a = testRelation1.output.head
      val x = testRelation2.output.head
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = Join(
          testRelation1, testRelation2, joinType,
          Some((a === x) && (Rand(1L) > 0.5)), JoinHint.NONE)

        assert(DeduplicateRightSideOfLeftSemiAntiJoin(originalQuery) === originalQuery)
      }
    }
  }

  test("Do not deduplicate across a streaming join") {
    withSQLConf(defaultConfs: _*) {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val streamingRight = LocalRelation(testRelation2.output, isStreaming = true)
        val originalQuery = testRelation1
          .join(streamingRight, joinType = joinType, condition = Some($"a" === $"x"))
          .analyze

        comparePlans(Optimize.execute(originalQuery),
          CollapseProject(ColumnPruning(originalQuery)))
      }
    }
  }

  test("Do not deduplicate if right side can be planned as a broadcast hash join") {
    withSQLConf(
      SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "1.0",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10MB") {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = testRelation1
          .join(testRelation2, joinType = joinType, condition = Some($"a" === $"x"))
          .analyze

        comparePlans(Optimize.execute(originalQuery),
          CollapseProject(ColumnPruning(originalQuery)))
      }
    }
  }

  test("CBO gating, disabled/non-semi joins, UDT, and useHashAggregation guard") {
    val lk = attr("lk")
    val rk = attr("rk")
    val left = StatsTestPlan(
      outputList = Seq(lk),
      rowCount = BigInt(1000),
      size = Some(BigInt(12000)),
      attributeStats = AttributeMap(Seq(
        lk -> ColumnStat(distinctCount = Some(1000), min = Some(1), max = Some(1000),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))
    val lowNdvRight = StatsTestPlan(
      outputList = Seq(rk),
      rowCount = BigInt(1000),
      size = Some(BigInt(12000)),
      attributeStats = AttributeMap(Seq(
        rk -> ColumnStat(distinctCount = Some(100), min = Some(1), max = Some(100),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))
    val highNdvRight = StatsTestPlan(
      outputList = Seq(rk),
      rowCount = BigInt(1000),
      size = Some(BigInt(12000)),
      attributeStats = AttributeMap(Seq(
        rk -> ColumnStat(distinctCount = Some(800), min = Some(1), max = Some(800),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))

    // Ratio 0.1 <= 0.5 pushes; ratio 0.8 > 0.5 skips; disabled (0.0) and non-semi joins skip.
    withSQLConf(
      SQLConf.CBO_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.5") {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val lowPlan = left.join(lowNdvRight, joinType, Some(lk === rk)).analyze
        assert(Optimize.execute(lowPlan).exists(_.isInstanceOf[PartialAggregate]))

        val highPlan = left.join(highNdvRight, joinType, Some(lk === rk)).analyze
        assert(!Optimize.execute(highPlan).exists(_.isInstanceOf[PartialAggregate]))
      }
      Seq(Inner, LeftOuter).foreach { joinType =>
        val nonSemi = left.join(lowNdvRight, joinType, Some(lk === rk)).analyze
        assert(!Optimize.execute(nonSemi).exists(_.isInstanceOf[PartialAggregate]))
      }
    }

    // Disabled (0.0) and useHashAggregation = false both skip pushdown.
    withSQLConf(
      SQLConf.CBO_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.0") {
      val lowPlan = left.join(lowNdvRight, LeftSemi, Some(lk === rk)).analyze
      assert(!Optimize.execute(lowPlan).exists(_.isInstanceOf[PartialAggregate]))
    }
    withSQLConf(
      SQLConf.CBO_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.USE_HASH_AGG.key -> "false",
      SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.5") {
      val lowPlan = left.join(lowNdvRight, LeftSemi, Some(lk === rk)).analyze
      assert(!Optimize.execute(lowPlan).exists(_.isInstanceOf[PartialAggregate]))
    }

    // UserDefinedType column in right output is rejected by tryPartialDeduplicate.
    withSQLConf(defaultConfs: _*) {
      val udtAttr = AttributeReference("u", new TestUDT.MyDenseVectorUDT())()
      val udtRight = LocalRelation($"x".int, udtAttr)
      val udtPlan = testRelation1
        .join(udtRight, LeftSemi,
          Some($"a" === $"x" && EqualTo($"b", If(udtAttr.isNull, Literal(0), Literal(1)))))
        .analyze
      assert(!Optimize.execute(udtPlan).exists(_.isInstanceOf[PartialAggregate]))
    }
  }

  test("Defer rewriting plans rooted at Subquery and rewrite semi/anti inside subqueries") {
    withSQLConf(defaultConfs: _*) {
      val semiJoin = testRelation1
        .join(testRelation2.select($"x"), LeftSemi, Some($"a" === $"x")).analyze

      // Plans rooted at `Subquery` (as `OptimizeSubqueries`'s early per-subquery pass presents
      // them) must be returned unchanged so `MergeSubplans` compares unrewritten subqueries.
      val wrapped = Subquery(semiJoin, correlated = false)
      assert(DeduplicateRightSideOfLeftSemiAntiJoin(wrapped) === wrapped)

      // The exact same semi-join outside a `Subquery` root is deduplicated.
      val direct = DeduplicateRightSideOfLeftSemiAntiJoin(semiJoin)
      assert(direct.exists(_.isInstanceOf[PartialAggregate]))

      // A plan whose only LeftSemi join sits inside a ScalarSubquery still passes the early
      // `LEFT_SEMI_OR_ANTI_JOIN` pattern guard and gets deduplicated inside the subquery.
      val subAgg = semiJoin.groupBy()(count(1).as("c")).analyze
      val outer = Filter(ScalarSubquery(subAgg) > 0L, LocalRelation($"k".int))
      val optOuter = DeduplicateRightSideOfLeftSemiAntiJoin(outer)
      assert(optOuter.subqueriesAll.exists(_.exists(_.isInstanceOf[PartialAggregate])))

      // `isAlreadyDeduplicated` skips both a non-Aggregate globally-unique child (`Distinct`,
      // `distinctKeys.nonEmpty`) and a `Project` directly over a `PartialAggregate`.
      val distinctRight = Distinct(testRelation2.select($"x"))
      val qDistinctRight = testRelation1
        .join(distinctRight, LeftSemi, Some($"a" === $"x")).analyze
      assert(!DeduplicateRightSideOfLeftSemiAntiJoin(qDistinctRight)
        .exists(_.isInstanceOf[PartialAggregate]))

      val xAttr = testRelation2.output.head
      val projOverPa = Project(Seq(xAttr.as("x2")),
        PartialAggregate(Seq(xAttr), Nil, Nil, testRelation2.select(xAttr)))
      val qProjOverPa = Join(
        testRelation1, projOverPa, LeftSemi,
        Some(testRelation1.output.head === projOverPa.output.head), JoinHint.NONE)
      assert(DeduplicateRightSideOfLeftSemiAntiJoin(qProjOverPa) === qProjOverPa)
    }

    // Compressed non-equi LeftSemi right side keeps `sizeInBytes <= autoBroadcastJoinThreshold`
    // after deduplication (not inflated past threshold by uncompressed `getOutputSize`).
    val (la, lx, rx, ry) = (attr("la"), attr("lx"), attr("rx"), attr("ry"))
    val bigLeft = StatsTestPlan(
      Seq(la, lx), rowCount = 1000000,
      attributeStats = AttributeMap(Seq(lx -> ColumnStat(distinctCount = Some(1000)))),
      size = Some(BigInt(100L * 1024 * 1024)))
    val compressedRight = StatsTestPlan(
      Seq(rx, ry), rowCount = 500000,
      attributeStats = AttributeMap(Seq(
        rx -> ColumnStat(distinctCount = Some(10)),
        ry -> ColumnStat(distinctCount = Some(10)))),
      size = Some(BigInt(2L * 1024 * 1024)))
    withSQLConf(
      SQLConf.CBO_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> s"${10L * 1024 * 1024}",
      SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.5") {
      val nonEquiSemi = Join(
        bigLeft, compressedRight, LeftSemi, Some(lx >= rx && lx <= ry), JoinHint.NONE)
      val opt = DeduplicateRightSideOfLeftSemiAntiJoin(nonEquiSemi)
      val j = opt.collectFirst { case join: Join => join }.get
      assert(j.right.isInstanceOf[PartialAggregate])
      assert(j.right.stats.sizeInBytes <= 10L * 1024 * 1024)
    }
  }
}
