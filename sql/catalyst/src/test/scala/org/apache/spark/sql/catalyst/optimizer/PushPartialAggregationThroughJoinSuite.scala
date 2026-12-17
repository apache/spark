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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.statsEstimation.{StatsEstimationTestBase, StatsTestPlan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class PushPartialAggregationThroughJoinSuite
  extends StatsEstimationTestBase with PlanTest {

  private def withPushConf(
      ratio: Double = 0.5,
      ansi: Boolean = true,
      broadcastThreshold: Long = -1L,
      extra: Seq[(String, String)] = Nil)(f: => Unit): Unit = {
    withSQLConf(
      (Seq(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> s"$broadcastThreshold",
        SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> s"$ratio",
        SQLConf.ANSI_ENABLED.key -> s"$ansi") ++ extra): _*)(f)
  }

  private def colStat(ndv: BigInt, nulls: BigInt = 0, maxVal: Option[BigInt] = None): ColumnStat =
    ColumnStat(
      distinctCount = Some(ndv), min = Some(1), max = Some(maxVal.getOrElse(ndv)),
      nullCount = Some(nulls), avgLen = Some(4), maxLen = Some(4))

  private def statsPlan(
      rows: BigInt,
      sizePerRow: Int,
      cols: (Attribute, Option[ColumnStat])*): StatsTestPlan = {
    StatsTestPlan(
      outputList = cols.map(_._1),
      rowCount = rows,
      size = Some(rows * sizePerRow),
      attributeStats = AttributeMap(cols.collect { case (a, Some(s)) => a -> s }))
  }

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Subqueries", Once,
        EliminateSubqueryAliases) ::
      Batch("Operator Optimization", FixedPoint(100),
        PullOutGroupingExpressions,
        ColumnPruning,
        CollapseProject,
        PushDownPredicates,
        PushPredicateThroughNonJoin,
        PushPredicateThroughJoin,
        RemoveNoopOperators) ::
      Batch("Decimal Optimizations", FixedPoint(10),
        DecimalAggregates) ::
      Batch("Partial Aggregation Optimization", Once,
        PushPartialAggregationThroughJoin,
        DeduplicateRightSideOfLeftSemiAntiJoin) :: Nil
  }

  private val rowCount = BigInt(1000)
  private val attrA = attr("a")
  private val attrB = attr("b")
  private val attrC = attr("c")
  private val attrX = attr("x")
  private val attrY = attr("y")
  private val attrZ = attr("z")
  private val uniqueAttrP = attr("p")

  private val testRelation1 = statsPlan(rowCount, 12,
    attrA -> Some(colStat(10, maxVal = Some(100))),
    attrB -> Some(colStat(100)),
    attrC -> Some(colStat(1000)))
  private val testRelation2 = statsPlan(rowCount, 12,
    attrX -> Some(colStat(10, maxVal = Some(100))),
    attrY -> Some(colStat(100)),
    attrZ -> Some(colStat(1000, nulls = 4)))
  private val testRelationUnique = statsPlan(rowCount, 8,
    uniqueAttrP -> Some(colStat(rowCount)))

  private def partialAggs(plan: LogicalPlan): Seq[PartialAggregate] =
    plan.collect { case pa: PartialAggregate => pa }

  private def mergeAggs(plan: LogicalPlan): Seq[Aggregate] =
    plan.collect {
      case a: Aggregate if a.aggregateExpressions.exists(_.exists(_.isInstanceOf[MergeBuffer])) => a
    }

  private def assertValidOptimized(orig: LogicalPlan, opt: LogicalPlan): Unit =
    assert(LogicalPlanIntegrity.validateOptimizedPlan(orig, opt, lightweight = false).isEmpty)

  test("Push down single-sided sum, count, avg, min, max, first, last") {
    Seq(true, false).foreach { ansi =>
      withPushConf(ansi = ansi) {
        // Right side `testRelationUnique` has unique key `p` (ratio 1.0 > 0.5) so only left pushes.
        val q = testRelation1
          .join(testRelationUnique, joinType = Inner, condition = Some($"a" === $"p"))
          .groupBy($"p")(
            sum($"c").as("s"), count($"c").as("cnt"), avg($"c").as("a"),
            min($"c").as("mn"), max($"c").as("mx"), first($"c").as("f"), last($"c").as("l"))
          .analyze

        val opt = Optimize.execute(q)
        val pas = partialAggs(opt)
        assert(pas.size === 1 && mergeAggs(opt).size === 1)
        assert(pas.head.groupingExpressions.map(_.name) === Seq("a"))
        assert(pas.head.aggregateExpressions.size === 7)
        // ANSI integral Sum uses DeferredIntegralSum; non-ANSI uses plain Sum.
        assert(pas.head.aggregateExpressions.exists(
          _.aggregateFunction.isInstanceOf[DeferredIntegralSum]) === ansi)
        assertValidOptimized(q, opt)
      }
    }
  }

  test("Push down opposite non-agg side only (Q24a/b pattern) and dual-sided with multiplicity") {
    Seq(true, false).foreach { ansi =>
      withPushConf(ansi = ansi) {
        // Left side has high cardinality (`c` NDV=1000 -> ratio 1.0 > 0.5),
        // right side (`x` NDV=10, `y` NDV=100 -> ratio 0.316 <= 0.5) shrinks.
        val oppositeQ = testRelation1
          .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
          .groupBy($"c", $"y")(
            sum($"b").as("s"), count($"b").as("cnt"), avg($"b").as("av"), min($"b").as("mn"))
          .analyze

        val optOpposite = Optimize.execute(oppositeQ)
        val joinOpposite = optOpposite.collectFirst { case j: Join => j }.get
        assert(!joinOpposite.left.isInstanceOf[PartialAggregate])
        assert(joinOpposite.right.isInstanceOf[PartialAggregate])
        val rightPa = joinOpposite.right.asInstanceOf[PartialAggregate]
        assert(rightPa.aggregateExpressions.size === 1)
        assert(rightPa.aggregateExpressions.head.aggregateFunction.isInstanceOf[Count])
        // Min stays unrewritten (idempotent for m >= 1); Sum/Count/Avg use MergeBuffer.
        assert(mergeAggs(optOpposite).head.aggregateExpressions.exists(_.exists {
          case AggregateExpression(_: Min, Complete, _, _, _) => true
          case _ => false
        }))
        assertValidOptimized(oppositeQ, optOpposite)

        // Both sides shrink AND have aggregates from both sides (dual-sided pushdown).
        val dualQ = testRelation1
          .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
          .groupBy($"b", $"y")(sum($"c").as("s1"), sum($"z").as("s2"), count(1).as("cnt"))
          .analyze

        val optDual = Optimize.execute(dualQ)
        val joinDual = optDual.collectFirst { case j: Join => j }.get
        assert(joinDual.left.isInstanceOf[PartialAggregate])
        assert(joinDual.right.isInstanceOf[PartialAggregate])
        val mergeBuffers = mergeAggs(optDual).head.aggregateExpressions.flatMap(_.collect {
          case mb: MergeBuffer => mb
        })
        assert(mergeBuffers.size === 3 && mergeBuffers.forall(_.multiplicity.isDefined))
        // MergeBuffer forwards defaultResult (Some(0L) for Count, None for Sum).
        assert(mergeBuffers.exists(mb =>
          mb.aggFunc.isInstanceOf[Count] && mb.defaultResult == Some(Literal(0L))))
        assert(mergeBuffers.exists(mb =>
          !mb.aggFunc.isInstanceOf[Count] && mb.defaultResult.isEmpty))
        assertValidOptimized(dualQ, optDual)
      }
    }
  }

  test("Push down decimal SUM/AVG and global (ungrouped) aggregates under ANSI and non-ANSI") {
    Seq(true, false).foreach { ansi =>
      Seq(7, 17).foreach { precision =>
        // No CBO stats on LocalRelation -> ratio = 1.0; pin ratio = 1.0 explicitly.
        withPushConf(ratio = 1.0, ansi = ansi) {
          val rel1 = LocalRelation($"a".int, $"b".int, $"c".decimal(precision, 2))
          val rel2 = LocalRelation($"x".int, $"y".int)
          val q = rel1.join(rel2, Inner, Some($"a" === $"x"))
            .groupBy($"y")(sum($"c").as("s"), avg($"c").as("a")).analyze
          val opt = Optimize.execute(q)
          assert(partialAggs(opt).size === 2 && mergeAggs(opt).size === 1)
          assertValidOptimized(q, opt)
        }
      }

      withPushConf(ansi = ansi) {
        val globalQ = testRelation1
          .join(testRelation2, Inner, Some($"a" === $"x"))
          .groupBy()(
            sum($"c").as("s"), count($"c").as("cnt"), count(1).as("cnt1"), avg($"c").as("a"))
          .analyze
        val opt = Optimize.execute(globalQ)
        assert(partialAggs(opt).size === 2 && mergeAggs(opt).size === 1)
        assert(mergeAggs(opt).head.groupingExpressions.isEmpty)
        assert(opt.output.filter(_.name.startsWith("cnt")).forall(!_.nullable))
        assertValidOptimized(globalQ, opt)
      }
    }
  }

  test("Reject cross-side aggregates, cross-side GROUP BY, and non-mutable buffers") {
    // 1. Cross-side aggregate (safe expression so crossSideAggs.nonEmpty is the sole guard).
    Seq(true, false).foreach { ansi =>
      withPushConf(ratio = 1.0, ansi = ansi) {
        val q = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
          .groupBy($"b")(sum(Coalesce(Seq($"c", $"z"))).as("s_cross")).analyze
        val opt = Optimize.execute(q)
        assert(partialAggs(opt).isEmpty && mergeAggs(opt).isEmpty)
      }
    }

    // 2. Cross-side GROUP BY (`a + p` -> remainingProjectList.nonEmpty bail-out).
    withPushConf(ratio = 1.0) {
      val q = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"a" + $"p")(($"a" + $"p").as("key"), count(1).as("cnt")).analyze
      val opt = Optimize.execute(q)
      assert(partialAggs(opt).isEmpty && mergeAggs(opt).isEmpty)
    }

    // 3. Non-hash-aggregatable buffer (MIN(string)) to avoid SortAggregateExec fallback.
    withPushConf() {
      val strRel = statsPlan(rowCount, 16,
        attrA -> Some(colStat(10, maxVal = Some(100))),
        attrB -> Some(colStat(100)),
        $"s".string -> None)
      val q = strRel.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(min($"s").as("min_s")).analyze
      val opt = Optimize.execute(q)
      assert(partialAggs(opt).isEmpty && mergeAggs(opt).isEmpty)
    }
  }

  test("Push down SUM(CASE WHEN ...) but reject unsafe CASE WHEN THEN 1/0 or raise_error") {
    withPushConf() {
      def optAgg(aggExpr: NamedExpression): LogicalPlan = {
        val q = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
          .groupBy($"p")(aggExpr).analyze
        Optimize.execute(q)
      }
      val ansiDiv0 = Divide(Literal(1), Literal(0), NumericEvalContext(EvalMode.ANSI))

      assert(partialAggs(optAgg(
        sum(CaseWhen(Seq(($"c" > 0, $"c")), Some(Literal(0)))).as("s"))).size === 1)
      assert(partialAggs(optAgg(
        sum(CaseWhen(Seq(($"b" === 1, ansiDiv0)), Some($"c"))).as("s"))).isEmpty)
      assert(partialAggs(optAgg(
        sum(If($"b" === 1, RaiseError(Literal("boom")), $"c")).as("s"))).isEmpty)
      // Zero-ref throwing aggregates (noRefAggs) must also be rejected.
      assert(partialAggs(optAgg(count(RaiseError(Literal("boom"))).as("cnt"))).isEmpty)
      assert(partialAggs(optAgg(sum(ansiDiv0).as("s"))).isEmpty)
    }
  }

  test("Non-pushed side unsafe projection stays above join and does not block pushdown") {
    withPushConf() {
      val q = testRelation1
        .join(testRelation2, Inner, Some($"a" === $"x"))
        .select($"c", Divide($"z", $"y", NumericEvalContext(EvalMode.ANSI)).as("zy"))
        .groupBy($"zy")(sum($"c").as("s"))
        .analyze
      val opt = Optimize.execute(q)
      val joinNode = opt.collectFirst { case j: Join => j }.get
      assert(joinNode.left.isInstanceOf[PartialAggregate])
      assert(!joinNode.right.isInstanceOf[PartialAggregate])
      assert(!joinNode.exists(_.expressions.exists(_.exists(_.isInstanceOf[Divide]))))
      assertValidOptimized(q, opt)
    }
  }

  test("Symmetric: non-pushed left side unsafe projection stays above join and does not block" +
      " pushdown") {
    withPushConf() {
      // Mirrors "Non-pushed side unsafe projection stays above join..." above with the sides
      // swapped: here the non-trivial `Divide(z, y)` projection is built from the join's LEFT
      // (non-pushed) child, so the alias-handling code paths (`splitByChild`, `leftProjectList`)
      // are exercised symmetrically, not only for a non-pushed right side.
      val q = testRelation2
        .join(testRelation1, Inner, Some($"x" === $"a"))
        .select($"c", Divide($"z", $"y", NumericEvalContext(EvalMode.ANSI)).as("zy"))
        .groupBy($"zy")(sum($"c").as("s"))
        .analyze
      val opt = Optimize.execute(q)
      val joinNode = opt.collectFirst { case j: Join => j }.get
      assert(!joinNode.left.isInstanceOf[PartialAggregate])
      assert(joinNode.right.isInstanceOf[PartialAggregate])
      assert(!joinNode.exists(_.expressions.exists(_.exists(_.isInstanceOf[Divide]))))
      assertValidOptimized(q, opt)
    }
  }

  test("Per-side isAlreadyReduced skips unique/renamed Aggregate side without blocking other") {
    // Run at ratio = 1.0 so `isAlreadyReduced` (not CBO ratio 1.0 > 0.5) is what rejects
    // `renamedAgg` and the grouping-key-dropping Aggregate below.
    withPushConf(ratio = 1.0) {
      val renamedAgg = testRelation1.groupBy($"a")($"a", sum($"c").as("sc"))
        .select($"a".as("a2"), $"sc")

      // 1. Renamed Aggregate joined with globally-unique right side: neither side pushes even at
      //    ratio = 1.0 (both skipped by `isAlreadyReduced`, not CBO).
      val qUniqueRight = renamedAgg.join(Distinct(testRelationUnique), Inner, Some($"a2" === $"p"))
        .groupBy($"a2")(sum($"sc").as("total")).analyze
      assert(partialAggs(Optimize.execute(qUniqueRight)).isEmpty)

      // 2. Renamed Aggregate joined with high-duplication right side: left skipped, right pushes.
      val qDupRight = renamedAgg.join(testRelation2, Inner, Some($"a2" === $"x"))
        .groupBy($"a2")(sum($"sc").as("total")).analyze
      val optDupRight = Optimize.execute(qDupRight)
      val joinDupRight = optDupRight.collectFirst { case j: Join => j }.get
      assert(!joinDupRight.left.isInstanceOf[PartialAggregate])
      assert(joinDupRight.right.isInstanceOf[PartialAggregate])
      assertValidOptimized(qDupRight, optDupRight)

      // 3. Aggregate that drops a grouping key (`distinctKeys` is empty, low CBO ratio) is still
      //    rejected by `isAlreadyReduced`'s `case _: Aggregate => true` branch.
      val droppedKeyAgg = testRelation1.groupBy($"a", $"b")($"a", sum($"c").as("sc"))
      val qDroppedKey = droppedKeyAgg
        .join(Distinct(testRelationUnique), Inner, Some($"a" === $"p"))
        .groupBy($"p")(sum($"sc").as("total")).analyze
      assert(partialAggs(Optimize.execute(qDroppedKey)).isEmpty)

      // 4. Large unaggregated fact joined with distinct/projected dimension (even at ratio 1.0):
      //    fact (left) pushes while already-unique dimension (right) is NOT wrapped.
      val distinctDim = Distinct(testRelation2.select($"x")).select($"x".as("x2"))
      val qFactDistinct = testRelation1.join(distinctDim, Inner, Some($"a" === $"x2"))
        .groupBy($"x2")(sum($"c").as("total")).analyze
      val optFactDistinct = Optimize.execute(qFactDistinct)
      val joinFactDistinct = optFactDistinct.collectFirst { case j: Join => j }.get
      assert(joinFactDistinct.left.isInstanceOf[PartialAggregate])
      assert(!joinFactDistinct.right.isInstanceOf[PartialAggregate])
      assertValidOptimized(qFactDistinct, optFactDistinct)

      // 5. Left distinctKeys = {a, b}, joined on (a, b), outer GROUP BY a:
      //    isAlreadyReduced checks sideKeys ++ sideGroupingExps ({a, b}), not just outer {a}.
      val distinctAB = Distinct(testRelation1.select($"a", $"b")).select($"a", $"b")
      val qCompositeKey = distinctAB
        .join(testRelation2, Inner, Some($"a" === $"x" && $"b" === $"y"))
        .groupBy($"a")(sum($"z").as("sz")).analyze
      val joinComposite = Optimize.execute(qCompositeKey).collectFirst { case j: Join => j }.get
      assert(!joinComposite.left.isInstanceOf[PartialAggregate])
      assert(joinComposite.right.isInstanceOf[PartialAggregate])
    }
  }

  test("Do not push down streaming join or non-deterministic join/grouping expressions") {
    withPushConf() {
      val streamingRight = LocalRelation(testRelation2.output, isStreaming = true)
      val streamingQuery = testRelation1.join(streamingRight, Inner, Some($"a" === $"x"))
        .groupBy($"y")(sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(streamingQuery)).isEmpty)

      // Use benefitRatio = 1.0 so the non-deterministic guard (not CBO ratio) decides pushdown.
      withPushConf(ratio = 1.0) {
        val detDistinct = Aggregate(
          Seq(attrB), Seq(attrB),
          Join(testRelation1, testRelation2, Inner, Some(attrA === attrX), JoinHint.NONE))
        assert(partialAggs(PushPartialAggregationThroughJoin(detDistinct)).size === 2)

        val nonDetDistinct = Aggregate(
          Seq(attrB), Seq(attrB),
          Join(testRelation1, testRelation2, Inner,
            Some((attrA === attrX) && (Rand(1L) > 0.5)), JoinHint.NONE))
        assert(partialAggs(PushPartialAggregationThroughJoin(nonDetDistinct)).isEmpty)

        val nonDetGroup = Aggregate(
          Seq(MonotonicallyIncreasingID()), Seq(Alias(Literal(1), "c")()),
          Join(testRelation1, testRelation2, Inner, Some(attrA === attrX), JoinHint.NONE))
        assert(partialAggs(PushPartialAggregationThroughJoin(nonDetGroup)).isEmpty)
      }
    }
  }

  test("Push down distinct-only aggregate through joins (skipping empty-output cross side)") {
    withPushConf() {
      Seq(Inner, LeftOuter, RightOuter, FullOuter, Cross).foreach { joinType =>
        val cond = if (joinType == Cross) None else Some($"a" === $"x")
        val q = testRelation1.join(testRelation2, joinType, cond)
          .groupBy($"b", $"y")($"b", $"y").analyze
        val opt = Optimize.execute(q)
        val pas = partialAggs(opt)
        assert(pas.size === 2 && pas.forall(_.aggregateExpressions.isEmpty))
        assertValidOptimized(q, opt)
      }

      // Cross join where right side output is pruned to empty: only left side is deduplicated.
      val crossEmptyRight = testRelation1.join(testRelation2, Cross, None)
        .groupBy($"b")($"b").analyze
      val joinNode = Optimize.execute(crossEmptyRight).collectFirst { case j: Join => j }.get
      assert(joinNode.left.isInstanceOf[PartialAggregate])
      assert(!joinNode.right.isInstanceOf[PartialAggregate])
    }
  }

  test("isSupportedJoin broadcast threshold boundaries (<= 2x skipped, > 2x pushed)") {
    withPushConf(broadcastThreshold = 10L * 1024 * 1024) {
      val fact = statsPlan(1000, 12,
        attr("fa") -> Some(colStat(10)),
        attr("fb") -> Some(colStat(100)),
        attr("fc") -> Some(colStat(1000)))
      def runDim(dim: LogicalPlan, keyName: String): LogicalPlan = {
        val q = fact.join(dim, Inner, Some($"fa" === UnresolvedAttribute(keyName)))
          .groupBy(UnresolvedAttribute(keyName))(sum($"fc").as("s")).analyze
        Optimize.execute(q)
      }

      // 1. 1:1 (10 rows, NDV=10 -> 1000 <= 2000): skipped under broadcast, pushed when disabled.
      val dim1x = statsPlan(10, 12, attr("k1") -> Some(colStat(10)))
      assert(partialAggs(runDim(dim1x, "k1")).isEmpty)
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        assert(partialAggs(runDim(dim1x, "k1")).size === 1)
      }
      // 2. Exact 2x boundary (20 rows -> 2000 <= 2000): skipped.
      assert(partialAggs(runDim(statsPlan(20, 12, attr("k2") -> Some(colStat(10))), "k2")).isEmpty)
      // 3. Expanding > 2x (30 rows -> 3000 > 2000): pushed.
      assert(partialAggs(runDim(statsPlan(30, 12, attr("k3") -> Some(colStat(10))), "k3")).nonEmpty)
      // 4. Broadcastable join with missing rowCount stats (LocalRelation): skipped.
      assert(partialAggs(runDim(LocalRelation($"kx".int), "kx")).isEmpty)
    }
  }

  test("noRefAggs prefers stronger reduction side and DeduplicateRelations renews buffer ExprIds") {
    // Left ratio on (a, b) = 0.316; right ratio on (x) = 0.01 -> COUNT(*) goes to right side.
    withPushConf() {
      val q = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
        .groupBy($"b")(count(1).as("cnt"), sum($"c").as("s")).analyze
      val opt = Optimize.execute(q)
      val joinNode = opt.collectFirst { case j: Join => j }.get
      val leftPa = joinNode.left.asInstanceOf[PartialAggregate]
      val rightPa = joinNode.right.asInstanceOf[PartialAggregate]
      val countMb = mergeAggs(opt).head.aggregateExpressions.flatMap(_.collect {
        case mb @ MergeBuffer(_: Count, _, _, _) => mb
      }).head
      assert(rightPa.bufferAttributes.contains(countMb.bufferExprs.head))
      assert(leftPa.bufferAttributes.contains(countMb.multiplicity.get))

      // DeduplicateRelations must renew PartialAggregate.bufferAttributes on cloned plans.
      val cloned = DeduplicateRelations.deduplicateRight(opt, opt)
      val origBufIds = partialAggs(opt).flatMap(_.bufferAttributes.map(_.exprId)).toSet
      val clonedBufIds = partialAggs(cloned).flatMap(_.bufferAttributes.map(_.exprId)).toSet
      assert(origBufIds.nonEmpty && origBufIds.intersect(clonedBufIds).isEmpty)
      // The clone must also still be a well-formed, resolved plan, not merely have fresh IDs.
      assert(cloned.resolved)
      assertValidOptimized(opt, cloned)
    }
  }

  test("CBO benefit check: Yao occupancy rejects a push whose own filter already reduces it" +
      " enough") {
    withPushConf() {
      // Filtered left shrinks 1000 -> 100 rows; Yao occupancy ~65.1/100 = 0.65 > 0.5 -> skipped.
      val filteredQ = testRelation1.where($"a" === 1)
        .join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"b")(sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(filteredQ)).isEmpty)
    }
  }

  test("CBO benefit check: single-reference deterministic alias is resolved back to the" +
      " underlying column") {
    withPushConf() {
      // Single-reference deterministic alias (mirrors CHAR read-side padding): ratio 0.316 <= 0.5.
      val castQ = testRelation1.select($"a", $"c", $"b".cast(LongType).as("b2"))
        .join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"b2")(sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(castQ)).size === 1)
    }
  }

  test("CBO benefit check: Q24a correlated composite keys use same-leaf NDV backoff") {
    withPushConf() {
      // Q24a correlated composite keys on same leaf: 10000 * 212^0.5 * 51^0.25 / 4.75M = 0.082.
      val customerAddress = statsPlan(4750000, 32,
        attr("ca_zip") -> Some(colStat(10000)),
        attr("ca_country") -> Some(colStat(212)),
        attr("ca_state") -> Some(colStat(51)))
      val factUnique = statsPlan(10000000, 32,
        attr("f_zip") -> Some(colStat(10000)),
        attr("f_country") -> Some(colStat(212)),
        attr("f_v") -> Some(colStat(10000000)))
      val q24Cond = Some($"f_zip" === $"ca_zip" && $"f_country" === $"ca_country")
      val q24Like = factUnique.join(customerAddress, Inner, q24Cond)
        .groupBy($"f_v", $"ca_state")(sum($"f_v").as("netpaid")).analyze
      val optQ24 = Optimize.execute(q24Like)
      val joinQ24 = optQ24.collectFirst { case j: Join => j }.get
      assert(!joinQ24.left.isInstanceOf[PartialAggregate])
      assert(joinQ24.right.isInstanceOf[PartialAggregate])
      assertValidOptimized(q24Like, optQ24)
    }
  }

  test("Non-leaf unpushed aggregate child is extracted once before MergeBuffer") {
    withPushConf() {
      val customerAddress = statsPlan(4750000, 32,
        attr("ca_zip") -> Some(colStat(10000)),
        attr("ca_country") -> Some(colStat(212)),
        attr("ca_state") -> Some(colStat(51)))
      val factUnique = statsPlan(10000000, 32,
        attr("f_zip") -> Some(colStat(10000)),
        attr("f_country") -> Some(colStat(212)),
        attr("f_v") -> Some(colStat(10000000)))
      val q24Cond = Some($"f_zip" === $"ca_zip" && $"f_country" === $"ca_country")

      // Non-leaf unpushed aggregate child (`f_v + 1`) is extracted once before MergeBuffer.
      val qNonLeaf = factUnique.join(customerAddress, Inner, q24Cond)
        .groupBy($"f_v", $"ca_state")(sum($"f_v" + 1).as("netpaid")).analyze
      val mb = mergeAggs(Optimize.execute(qNonLeaf)).head.aggregateExpressions.flatMap(_.collect {
        case m: MergeBuffer => m
      }).head
      assert(!mb.exists(_.isInstanceOf[Add]),
        s"Expected non-leaf extracted before MergeBuffer: $mb")
    }
  }

  test("CBO benefit check: 3-way join traverses through Join children for origin stats") {
    // 3-way join with grouping attributes from BOTH leaves of the inner join (`a`, `b` from
    // `testRelation1` and `y` from `testRelation2`, ~100,000 inner-join rows):
    //  - With `resolveOriginStats` traversing `Join` children, `(a, b)` combine via same-leaf
    //    backoff (`100 * 10^0.5 ~= 316.2`) and multiply independently by `y` (100) from
    //    `testRelation2` -> ratio ~= 0.316.
    //  - Without `case Join` traversal, all 3 would map to the inner `Join` node and backoff to
    //    `100 * 100^0.5 * 10^0.25 / 100000 ~= 0.0178`, wrongly pushing at ratio = 0.2.
    val threeWayCrossLeaf = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
      .join(testRelationUnique, Inner, Some($"a" === $"p"))
      .groupBy($"b", $"y")(sum($"c").as("s")).analyze
    withPushConf(ratio = 0.2) {
      assert(partialAggs(Optimize.execute(threeWayCrossLeaf)).isEmpty)
    }
    withPushConf(ratio = 0.4) {
      val optThreeWay = Optimize.execute(threeWayCrossLeaf)
      assert(partialAggs(optThreeWay).size === 1)
      assertValidOptimized(threeWayCrossLeaf, optThreeWay)
    }
  }

  test("useHashAggregation = false skips pushdown to avoid SortAggregateExec fallback") {
    withPushConf() {
      val threeWay = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
        .join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(sum($"c").as("s")).analyze
      withSQLConf(SQLConf.USE_HASH_AGG.key -> "false") {
        assert(partialAggs(Optimize.execute(threeWay)).isEmpty)
      }
    }
  }

  test("PropagateEmptyRelation and runtime-filter CBO stats traversal with PartialAggregate") {
    val emptyRel = LocalRelation($"a".int)
    assert(PropagateEmptyRelation(PartialAggregate(emptyRel.output, Nil, Nil, emptyRel))
      .isInstanceOf[LocalRelation])

    // Runtime filters on the join key must not block `resolveOriginStats` for Yao's formula.
    withPushConf() {
      val filteredWithRuntime = Filter(
        And(EqualTo(attrB, Literal(1)),
          BloomFilterMightContain(Literal(null, BinaryType), Cast(attrA, LongType))),
        testRelation1)
      val q = filteredWithRuntime.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(sum($"c").as("s")).analyze
      // Filtered to ~10 rows with raw D0(a) = 10 -> Yao ~6.5/10 = 0.65 > 0.5 -> skipped.
      assert(partialAggs(Optimize.execute(q)).isEmpty)
    }
  }

  test("DeferredIntegralSum 128-bit add128 and scale128 handle signed high-word boundaries") {
    val aggFn = DeferredIntegralSum(
      Literal.create(null, LongType), NumericEvalContext(EvalMode.TRY))
    val loIn = AttributeReference("lo", LongType, nullable = false)()
    val hiIn = AttributeReference("hi", LongType, nullable = true)()
    val emptyIn = AttributeReference("isEmpty", BooleanType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val mb = MergeBuffer(aggFn, Seq(loIn, hiIn, emptyIn), Some(multIn))
    assert(mb.checkInputDataTypes().isSuccess)

    val allInputAttrs = mb.aggBufferAttributes ++ Seq(loIn, hiIn, emptyIn, multIn)
    val updateBound = mb.updateExpressions.map(BindReferences.bindReference(_, allInputAttrs))
    val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)

    // 1. scale128: hiBuf = -2, loBuf = -1 (V = -2^64 - 1), m = 2^62 + 1 must not underflow
    //    `hiBuf * m` and must cancel with +(2^64 + 1) * (2^62 + 1) back to 0L.
    val m = (1L << 62) + 1L
    val afterNeg = updateBound.map(_.eval(InternalRow(0L, 0L, true, -1L, -2L, false, m)))
    assert(afterNeg === Seq(-m, -m - 1L, false))
    val afterCancel = updateBound.map(_.eval(
      InternalRow(afterNeg(0), afterNeg(1), afterNeg(2), 1L, 1L, false, m)))
    assert(afterCancel === Seq(0L, 0L, false))
    assert(evalBound.eval(InternalRow.fromSeq(afterCancel)) === 0L)

    // 2. add128: (hi1 = Long.MinValue, lo1 = 1) + (hi2 = -1, lo2 = -1) -> -2^127 without underflow.
    val mergeBound = mb.mergeExpressions.map(
      BindReferences.bindReference(_, mb.aggBufferAttributes ++ mb.inputAggBufferAttributes))
    assert(mergeBound.map(_.eval(InternalRow(1L, Long.MinValue, false, -1L, -1L, false))) ===
      Seq(0L, Long.MinValue, false))
  }

  test("ANSI overflow-free decimal and double arithmetic pushdown vs overflowing rejection") {
    val kAttr = attr("k")
    val qtyAttr = AttributeReference("qty", IntegerType)()
    val d7Attr = AttributeReference("d7", DecimalType(7, 2))()
    val d10Attr = AttributeReference("d10", DecimalType(10, 2))()
    val d20s10Attr = AttributeReference("d20s10", DecimalType(20, 10))()
    val d20s2Attr = AttributeReference("d20s2", DecimalType(20, 2))()
    val d20s0Attr = AttributeReference("d20s0", DecimalType(20, 0))()
    val d26s10Attr = AttributeReference("d26s10", DecimalType(26, 10))()
    val d38s0Attr = AttributeReference("d38s0", DecimalType(38, 0))()
    val d38s2Attr = AttributeReference("d38s2", DecimalType(38, 2))()
    val d38s38Attr = AttributeReference("d38s38", DecimalType(38, 38))()
    val dblAttr = AttributeReference("dbl", DoubleType)()
    val fact = statsPlan(rowCount, 64,
      (kAttr -> Some(colStat(10))) +:
        Seq(qtyAttr, d7Attr, d10Attr, d20s10Attr, d20s2Attr,
          d20s0Attr, d26s10Attr, d38s0Attr, d38s2Attr, d38s38Attr, dblAttr).map(_ -> None): _*)

    def planFor(expr: Expression, allowLoss: Boolean = true): LogicalPlan = {
      val ansiCtx = NumericEvalContext(EvalMode.ANSI, allowLoss)
      val aggExpr = expr match {
        case Add(l, r, _) => Add(l, r, ansiCtx)
        case Subtract(l, r, _) => Subtract(l, r, ansiCtx)
        case Multiply(l, r, _) => Multiply(l, r, ansiCtx)
        case Divide(l, r, _) => Divide(l, r, ansiCtx)
        case other => other
      }
      Optimize.execute(fact.join(testRelationUnique, Inner, Some(kAttr === uniqueAttrP))
        .groupBy(uniqueAttrP)(sum(aggExpr).as("s")).analyze)
    }

    withPushConf() {
      val dec2 = Literal.create(Decimal(2, 1, 0), DecimalType(1, 0))
      val dec1 = Literal.create(Decimal(1, 1, 0), DecimalType(1, 0))
      val dec0 = Literal.create(Decimal(0, 1, 0), DecimalType(1, 0))
      val decHalf = Literal.create(Decimal(5, 1, 1), DecimalType(1, 1))
      val decTiny = Literal.create(Decimal(1, 2, 2), DecimalType(2, 2))

      // Provably overflow-free under ANSI mode: must push.
      Seq[(String, Expression, Boolean)](
        ("Q23: DECIMAL(10,0) * DECIMAL(7,2)",
          Multiply(Cast(qtyAttr, DecimalType(10, 0), evalMode = EvalMode.ANSI), d7Attr), true),
        ("Q11: DECIMAL(7,2) - DECIMAL(7,2)", Subtract(d7Attr, d7Attr), true),
        ("Q64: DECIMAL(7,2) + DECIMAL(7,2)", Add(d7Attr, d7Attr), true),
        ("Q4: DECIMAL(10,2) / 2", Divide(d10Attr, dec2), true),
        ("DECIMAL(7,2) / 0.5", Divide(d7Attr, decHalf), true),
        ("DECIMAL(20,10) * DECIMAL(20,10)", Multiply(d20s10Attr, d20s10Attr), true),
        ("DECIMAL(38,38) + DECIMAL(38,38) allowLoss", Add(d38s38Attr, d38s38Attr), true),
        ("DOUBLE / 2.0", Divide(dblAttr, Literal(2.0)), true)
      ).foreach { case (label, expr, allowLoss) =>
        assert(partialAggs(planFor(expr, allowLoss)).size === 1, s"Expected pushdown for $label")
      }

      // Can overflow or divide by zero under ANSI mode: must NOT push.
      Seq[(String, Expression, Boolean)](
        ("DECIMAL(38,0) + DECIMAL(38,0)", Add(d38s0Attr, d38s0Attr), true),
        ("DECIMAL(38,0) - DECIMAL(38,0)", Subtract(d38s0Attr, d38s0Attr), true),
        ("DECIMAL(38,38) + DECIMAL(38,38) noLoss", Add(d38s38Attr, d38s38Attr), false),
        ("DECIMAL(20,0) * DECIMAL(20,0)", Multiply(d20s0Attr, d20s0Attr), true),
        ("DECIMAL(20,2) * DECIMAL(20,2)", Multiply(d20s2Attr, d20s2Attr), true),
        // Exact +1 rounding-carry boundary: outInt = 32 == i1 + i2 (16 + 16), outS = 6 < 20.
        ("DECIMAL(26,10) * DECIMAL(26,10)", Multiply(d26s10Attr, d26s10Attr), true),
        ("DECIMAL(38,2) / 1", Divide(d38s2Attr, dec1), true),
        ("DECIMAL(38,0) / 0.01", Divide(d38s0Attr, decTiny), true),
        ("DECIMAL(10,2) / 0", Divide(d10Attr, dec0), true),
        ("DECIMAL(10,2) / col", Divide(d10Attr, d7Attr), true),
        ("DOUBLE / 0.0", Divide(dblAttr, Literal(0.0)), true),
        ("DOUBLE / -0.0", Divide(dblAttr, Literal(-0.0)), true),
        ("INT * INT", Multiply(qtyAttr, qtyAttr), true),
        ("UnscaledValue(DECIMAL(20,2))", UnscaledValue(d20s2Attr), true)
      ).foreach { case (label, expr, allowLoss) =>
        assert(partialAggs(planFor(expr, allowLoss)).isEmpty, s"Expected no pushdown for $label")
      }
    }
  }

  test("Once batch idempotence on nested Aggregate -> Join under SizeInBytesOnly stats") {
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024,
      extra = Seq(SQLConf.CBO_ENABLED.key -> "false")) {
      val (ak, v1, v2, v3) = (attr("ak"), attr("v1"), attr("v2"), attr("v3"))
      val (bk, ok, ov) = (attr("bk"), attr("ok"), attr("ov"))
      val innerA = StatsTestPlan(Seq(ak, v1, v2, v3), rowCount = 100, AttributeMap(Nil), Some(2400))
      val innerB = StatsTestPlan(Seq(bk), rowCount = 250, AttributeMap(Nil), Some(3000))
      val innerAgg = Join(innerA, innerB, Inner, Some(ak === bk),
        JoinHint(Some(HintInfo(Some(SHUFFLE_HASH))), None))
        .groupBy(ak)(ak, sum(v1).as("s1"), sum(v2).as("s2"), sum(v3).as("s3")).analyze
      assert(innerAgg.stats.sizeInBytes <= 10L * 1024 * 1024)

      val outerBig = StatsTestPlan(
        Seq(ok, ov), rowCount = 1000000, AttributeMap(Nil), Some(50L * 1024 * 1024))
      val outerAgg = outerBig
        .join(innerAgg.where($"s1" > 0), Inner, Some(ok === innerAgg.output.head))
        .groupBy(ok)(sum(ov).as("so")).analyze

      val pass1 = Optimize.execute(outerAgg)
      val pass2 = PushPartialAggregationThroughJoin(pass1)
      comparePlans(pass1, pass2)
      assert(partialAggs(pass1).size >= 2)
    }
  }

  test("Do not demote expanding BroadcastHashJoin to SortMergeJoin via PartialAggregate width") {
    val (fk, fv, dk, dv) = (attr("fk"), attr("fv"), attr("dk"), attr("dv"))
    val fact = statsPlan(100000000, 16, fk -> Some(colStat(1000)), fv -> None)
    val dim = statsPlan(400000, 16, dk -> Some(colStat(1000)), dv -> None)

    withPushConf(broadcastThreshold = 10L * 1024 * 1024) {
      val q = fact.join(dim, Inner, Some(fk === dk))
        .groupBy(fk)(sum(fv).as("sf"), sum(dv).as("sd")).analyze
      // Pushing DeferredIntegralSum + count widens dim from 6.4 MB to 14.8 MB (> 10 MB),
      // which would demote BroadcastHashJoin to SortMergeJoin; pushdown must be skipped.
      assert(partialAggs(Optimize.execute(q)).isEmpty)
    }
  }

  test("PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO rejects non-finite values and values >" +
      " 1.0") {
    Seq(Double.NegativeInfinity, Double.PositiveInfinity, Double.NaN, 1.1).foreach { bad =>
      intercept[IllegalArgumentException] {
        withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> bad.toString) {}
      }
    }
  }

  test("Dynamic partition pruning protects the broadcast build side from being pushed into") {
    val (fk, fv, dk, dg) = (attr("fk"), attr("fv"), attr("dk"), attr("dg"))
    val fact = statsPlan(1000000, 16, fk -> Some(colStat(1000)), fv -> None)
    val dim = statsPlan(400000, 16, dk -> Some(colStat(1000)), dg -> Some(colStat(10)))

    withPushConf(broadcastThreshold = 10L * 1024 * 1024) {
      // Without a DPP filter protecting it, `dim`'s low-NDV `dg` benefits from pushdown.
      val plainQ = fact.join(dim, Inner, Some(fk === dk))
        .groupBy(dg)(dg, sum(fv).as("s")).analyze
      val plainJoin = Optimize.execute(plainQ).collectFirst { case j: Join => j }.get
      assert(plainJoin.right.exists(_.isInstanceOf[PartialAggregate]))

      // `PartitionPruning` would have frozen `dim` as the `DynamicPruningSubquery`'s `buildQuery`
      // snapshot before this rule runs. `PlanDynamicPruningFilters` later matches the broadcast's
      // build side against that snapshot by `sameResult`; wrapping `dim` in a `PartialAggregate`
      // would make the two diverge and silently turn the filter into `true` (no pruning) instead
      // of failing loudly. The pruned (left) side is unaffected by the DPP filter and may still
      // be pushed.
      //
      // Built directly (no `.analyze()`) reusing the exact same `dim` object in both
      // `DynamicPruningSubquery.buildQuery` and `join.right`, as `PartitionPruning` would: every
      // piece here is already a resolved `AttributeReference`, so the DSL builds a fully resolved
      // plan without the analyzer. Calling `.analyze()` on a plan that references the same `dim`
      // object twice would instead run `DeduplicateRelations`, which renews one copy's ExprIds
      // while leaving `StatsTestPlan.attributeStats` keyed by the old ones -- silently starving
      // that copy of CBO stats and hiding the real pushdown decision this test checks for behind
      // an unrelated "no stats" rejection.
      val dpp = DynamicPruningSubquery(fk, dim, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val dppQ = fact.where(dpp).join(dim, Inner, Some(fk === dk)).groupBy(dg)(dg, sum(fv).as("s"))
      val dppJoin = Optimize.execute(dppQ).collectFirst { case j: Join => j }.get
      assert(!dppJoin.right.exists(_.isInstanceOf[PartialAggregate]))
      assert(dppJoin.left.isInstanceOf[PartialAggregate])
    }
  }

  test("Differently aggregated UNION ALL branches sharing a join are not pushed") {
    val (fk, fv, dk, dg) = (attr("fk"), attr("fv"), attr("dk"), attr("dg"))
    val fact = statsPlan(rowCount, 16, fk -> Some(colStat(100)), fv -> None)
    val dim = statsPlan(rowCount, 16, dk -> Some(colStat(100)), dg -> Some(colStat(2)))

    withPushConf() {
      val join = fact.join(dim, Inner, Some(fk === dk))
      // Same join, different aggregate functions (SUM vs MAX) above it: build without `.analyze`
      // so both branches keep their `StatsTestPlan` column stats and each proposes a distinct
      // `PartialAggregate` (`{Some(PA_sum), Some(PA_max)}`). Pushing each branch independently
      // would diverge and break `ReuseExchange`, so neither side is pushed in either branch.
      val sumBranch = join.groupBy(dg)(dg, sum(fv).as("s"))
      val maxBranch = join.groupBy(dg)(dg, max(fv).as("m"))
      assert(partialAggs(Optimize.execute(sumBranch)).size === 2)
      assert(partialAggs(Optimize.execute(maxBranch)).size === 2)
      val unionQ = Union(Seq(sumBranch, maxBranch))
      assert(partialAggs(Optimize.execute(unionQ)).isEmpty)

      // With `spark.sql.exchange.reuse = false`, both branches push independently.
      withSQLConf(SQLConf.EXCHANGE_REUSE_ENABLED.key -> "false") {
        assert(partialAggs(Optimize.execute(unionQ)).size === 4)
      }

      // The exact same branch repeated verbatim is safe: build without `.analyze`, because
      // `DeduplicateRelations` would renew the second copy's `StatsTestPlan` ExprIds while its
      // `attributeStats` stay keyed by the old ones, leaving that copy without column statistics
      // so it would propose no push, conflict with the pushed copy over their shared exchanges,
      // and leave both unpushed. Built this way, both branches keep their CBO stats and BOTH are
      // pushed identically (4 PartialAggregates total).
      val sumBranch1 = fact.join(dim, Inner, Some(fk === dk)).groupBy(dg)(dg, sum(fv).as("s"))
      val identicalQ = Union(Seq(sumBranch1, sumBranch1))
      val optIdentical = Optimize.execute(identicalQ)
      assert(partialAggs(optIdentical).size === 4)
      assert(optIdentical.children.head.sameResult(optIdentical.children(1)))
    }
  }

  test("LazyList aggregateExpressions does not drop the _single_row_input alias") {
    val (fk, fv, dk, dp) = (attr("fk"), attr("fv"), attr("dk"), attr("dp"))
    // `fact` (low NDV `fk`) benefits from pushdown; `dim` (unique `dk`) does not, and its own
    // aggregate wraps a non-trivial expression (`dp + 1`) over a column from the unpushed side,
    // which must be materialized once, above the join, via a `_single_row_input` alias.
    val fact = statsPlan(rowCount, 16, fk -> Some(colStat(10)), fv -> None)
    val dim = statsPlan(rowCount, 16, dk -> Some(colStat(rowCount)), dp -> None)

    withPushConf() {
      val agg = fact.join(dim, Inner, Some(fk === dk))
        .groupBy(fk)(sum(fv).as("sf"), sum(dp + 1).as("sd")).analyze.asInstanceOf[Aggregate]
      // `aggregateExpressions.map` (building `newAggExprs` in `pushAggThroughJoin`) populates
      // `extraPostAliases` as a side effect; if the input sequence is lazily evaluated (as a
      // `LazyList` built by `Dataset.select`/`GlobalAggregates` would be, and tree transforms
      // keep lazy), that side effect must not run after `mergeChild` has already decided whether
      // to add the `Project` materializing it.
      val lazyAgg = agg.copy(aggregateExpressions = agg.aggregateExpressions.to(LazyList))
      val optimized = Optimize.execute(lazyAgg)
      assert(partialAggs(optimized).nonEmpty)
      assertValidOptimized(agg, optimized)
    }
  }

  test("CBO reduction ratio walks through a DynamicPruningSubquery filter on the grouping key") {
    val (fk, fv, dk, sel) = (attr("fk"), attr("fv"), attr("dk"), attr("sel"))
    val fact = statsPlan(rowCount, 16, fk -> Some(colStat(1000)), fv -> None)
    // The test runs at a 0.85 benefit threshold. The `Filter` keeps 10 of 1000 rows through its
    // selective, unrelated conjunct on `sel`, so its own linearly scaled estimate for `dk`, 8
    // distinct values in 10 rows or 0.8, would push, while walking through the pruning predicate
    // like `IsNotNull` to the dimension's own statistics gives Yao's estimate of about 0.999,
    // which does not: the assertion fails if the walk stops at this `Filter`.
    val dim = statsPlan(rowCount, 16, dk -> Some(colStat(800)), sel -> Some(colStat(100)))
    val buildSide = statsPlan(5, 8, attr("bk") -> None)
    val dpp = DynamicPruningSubquery(
      dk, buildSide, Seq(attr("bk")), Seq(0), onlyInBroadcast = true)()
    val filteredDim = Filter(And(sel === 1, dpp), dim)

    withPushConf(ratio = 0.85) {
      val q = fact.join(filteredDim, Inner, Some(fk === dk)).groupBy(dk)(dk, sum(fv).as("s"))
      val join = Optimize.execute(q).collectFirst { case j: Join => j }.get
      assert(!join.right.exists(_.isInstanceOf[PartialAggregate]))
    }
  }

  test("FILTER clause and mixed DISTINCT aggregates over a join are left unpushed") {
    withPushConf(ratio = 1.0) {
      // `isPushableAggExpr`'s `AggregateExpression(fn, Complete, false, None, _)` pattern requires
      // `filter = None`, so a FILTER-clause aggregate fails the whole Aggregate's
      // `aggExprs.forall(isPushableAggExpr)` check and blocks the push entirely.
      val qFilter = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(sum($"c", filter = Some($"b" > 0)).as("s")).analyze
      assert(partialAggs(Optimize.execute(qFilter)).isEmpty)

      // `RewriteDistinctAggregates.mayNeedtoRewrite` leaves a single distinct aggregate group
      // without a FILTER clause untouched (even mixed with a non-distinct aggregate), so
      // `COUNT(DISTINCT a)` reaches this rule as-is; `isPushableAggExpr`'s `isDistinct = false`
      // guard rejects it, blocking the push of `SUM(c)` in the same Aggregate too.
      val qMixedDistinct = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(countDistinct($"a").as("cd"), sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(qMixedDistinct)).isEmpty)
    }
  }

  test("GROUP BY expression of the pushed side is evaluated below the PartialAggregate") {
    withPushConf() {
      // `PullOutGroupingExpressions` turns `GROUP BY CAST(a AS LONG)` into an alias in a `Project`
      // between the `Join` and the `Aggregate`; `buildPartialSide` must still evaluate that
      // expression below the pushed `PartialAggregate` and group by it there, or the grouping
      // reference would dangle above a join side that no longer computes it. A deterministic
      // widening cast (rather than e.g. `a + 1`, which ANSI mode cannot prove overflow-free) keeps
      // `canPushUnconditionally` satisfied so the left side (low-NDV `a`) still qualifies to push.
      val q = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"a".cast(LongType))(($"a".cast(LongType)).as("ak"), sum($"c").as("s")).analyze
      val opt = Optimize.execute(q)
      val pas = partialAggs(opt)
      assert(pas.nonEmpty, s"expected a push for GROUP BY of an expression: $opt")
      assert(pas.exists(_.exists(_.expressions.exists(_.exists(_.isInstanceOf[Cast])))),
        s"expected CAST(a AS LONG) evaluated below the PartialAggregate: $opt")
      assertValidOptimized(q, opt)

      // Pairing case for the side-projection no-throw guard (`sideProjectList.forall(...)`):
      // `testRelation1`'s `a` has ratio 0.01 <= 0.5, so without that guard `GROUP BY a + 1`
      // (which can overflow under ANSI mode) would push `testRelation1` and evaluate `a + 1` on
      // rows the join discards.
      val unsafeGroupExpr = Add($"a", Literal(1), NumericEvalContext(EvalMode.ANSI))
      val qUnsafeGroup = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy(unsafeGroupExpr)(unsafeGroupExpr.as("a1"), sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(qUnsafeGroup)).isEmpty)
    }

    withPushConf(ratio = 1.0) {
      // `dim`'s own (`dk`, `p`) pair is jointly unique (`Distinct`), but `dk` alone is not, and
      // `p` is never the join key. `benefitRatioForSide` must check uniqueness against `YEAR(p)`
      // itself, not the bare column `p`, or `{dk, p} subsetOf {dk, p}` would wrongly treat this
      // side as "already reduced" under the join key plus the *unwrapped* grouping column and
      // skip a push it should make, purely because the `YEAR(...)` wrapper was dropped (see the
      // `unwrappedGroupExps` comment in `benefitRatioForSide`). `buildPartialSide` must also
      // evaluate `YEAR(p)` below the pushed `PartialAggregate`, or its grouping reference would
      // dangle above a join side that no longer computes it.
      val fk = attr("fk")
      val dk = attr("dk")
      val p = AttributeReference("p", DateType)()
      val fact = statsPlan(rowCount, 16, fk -> Some(colStat(10)))
      val dim = Distinct(statsPlan(rowCount, 16, dk -> Some(colStat(10)), p -> None))

      val qManyToOne = fact.join(dim, Inner, Some(fk === dk))
        .groupBy(Year(p))(Year(p).as("yr"), count(1).as("cnt")).analyze
      val optManyToOne = Optimize.execute(qManyToOne)
      val joinManyToOne = optManyToOne.collectFirst { case j: Join => j }.get
      assert(joinManyToOne.right.isInstanceOf[PartialAggregate],
        s"expected YEAR(p) grouping to still push despite dim's own (dk, p) uniqueness:" +
          s" $optManyToOne")
      assert(joinManyToOne.right.exists(_.expressions.exists(_.exists(_.isInstanceOf[Year]))),
        s"expected YEAR(p) evaluated below the PartialAggregate: $optManyToOne")
      assertValidOptimized(qManyToOne, optManyToOne)
    }
  }

  test("Q24a/b pattern: BHJ streamed side and differently-filtered SMJs keep pushing shared dim") {
    val (sz1, caZ, caS, fZ1, fV1) =
      (attr("sz"), attr("ca_zip"), attr("ca_state"), attr("f_zip"), attr("f_v"))
    val (fZ2, fV2, fC2) = (attr("f_zip"), attr("f_v"), attr("f_color"))
    val smallStore = statsPlan(10, 16, sz1 -> Some(colStat(10)))
    // Reuse the same `ca` StatsTestPlan across both occurrences (without `.analyze`) so both
    // copies canonicalize identically while retaining CBO column stats.
    val ca = statsPlan(500000, 32, caZ -> Some(colStat(1000)), caS -> Some(colStat(50)))
    val fact1 = statsPlan(2000000, 32, fZ1 -> Some(colStat(1000)), fV1 -> Some(colStat(2000000)))
    val fact2 = statsPlan(2000000, 32,
      fZ2 -> Some(colStat(1000)), fV2 -> Some(colStat(2000000)), fC2 -> Some(colStat(20)))

    // 1. Q24a sf100 shape: `ca` is the streamed side of a BroadcastHashJoin with `store` in the
    //    main query (no Exchange on `ca`) and the right side of a SortMergeJoin in a scalar
    //    subquery. The BHJ streamed occurrence has no Exchange and must not block pushing `ca`.
    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024) {
      val netpaid = Alias(sum(fV1), "netpaid")()
      val subAgg = Aggregate(
        Seq(fV1, caS), Seq(fV1, caS, netpaid), fact1.join(ca, Inner, Some(fZ1 === caZ)))
      val subScalar = Aggregate(Nil, Seq(Alias(avg(netpaid.toAttribute), "a")()), subAgg)
      val mainBranch = smallStore.join(ca, Inner, Some(sz1 === caZ))
        .where(ScalarSubquery(subScalar) > 0.0)
      val opt = Optimize.execute(mainBranch)
      val subOpt = opt.subqueriesAll.head
      val subJoin = subOpt.collectFirst { case j: Join => j }.get
      assert(subJoin.right.isInstanceOf[PartialAggregate],
        s"expected customer_address pushed in HAVING subquery despite BHJ streamed use: $subOpt")
    }

    // 2. Q24a scale-1000 shape: both copies use SortMergeJoin on `ca`, with different filters on
    //    the left (`fC2 === 1` vs unfiltered). Both compute the exact same PartialAggregate on
    //    `ca` (`count(1)` grouped by `(ca_zip, ca_state)`), so both push and share the exchange.
    withPushConf(ratio = 0.5) {
      val branch1 = fact1.join(ca, Inner, Some(fZ1 === caZ))
        .groupBy(fV1, caS)(fV1, caS, sum(fV1).as("netpaid"))
      val branch2 = fact2.where(fC2 === 1).join(ca, Inner, Some(fZ2 === caZ))
        .groupBy(fV2, caS)(fV2, caS, sum(fV2).as("netpaid"))
      val opt = Optimize.execute(Union(Seq(branch1, branch2)))
      val joins = opt.collect { case j: Join => j }
      assert(joins.size === 2 && joins.forall(_.right.isInstanceOf[PartialAggregate]),
        s"expected both copies of customer_address pushed identically: $opt")
    }
  }

  test("DPP protection: build-side flip, subqueries inside build side, and nested/combined cases") {
    // 1. Build-side flip: pushing COUNT(wide_str) narrows `fact` (14.8 MB -> ~4 MB) below a
    //    DPP-protected `dim` (6.4 MB), which would flip BHJ build side from right to left and
    //    drop DPP. The rewrite must be rejected so `dim` stays the broadcast build side.
    val (fk, dk, dg) = (attr("fk"), attr("dk"), attr("dg"))
    val wideStr = AttributeReference("comment", StringType)()
    val wideColStat = ColumnStat(
      distinctCount = Some(100000), avgLen = Some(50), maxLen = Some(50), nullCount = Some(0))
    val wideFact = StatsTestPlan(
      Seq(fk, wideStr), rowCount = 200000,
      attributeStats = AttributeMap(Seq(fk -> colStat(1000), wideStr -> wideColStat)),
      size = Some(14800000))
    val dppDim = StatsTestPlan(
      Seq(dk, dg), rowCount = 400000,
      attributeStats = AttributeMap(Seq(dk -> colStat(1000), dg -> colStat(10))),
      size = Some(6400000))
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      val dpp = DynamicPruningSubquery(fk, dppDim, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qFlip = wideFact.where(dpp).join(dppDim, Inner, Some(fk === dk))
        .groupBy(dg)(dg, count(wideStr).as("cnt"))
      assert(partialAggs(Optimize.execute(qFlip)).isEmpty)
    }

    // 2. Subquery inside a DPP-protected broadcast build side must not be rewritten by either
    //    PushPartialAggregationThroughJoin or DeduplicateRightSideOfLeftSemiAntiJoin.
    val (rk, rv, qk, sk, lk) = (attr("rk"), attr("rv"), attr("qk"), attr("sk"), attr("lk"))
    val rRel = statsPlan(rowCount, 16, rk -> Some(colStat(10)), rv -> None)
    val qRel = statsPlan(rowCount, 16, qk -> Some(colStat(10)))
    val sRel = StatsTestPlan(
      Seq(sk), rowCount = 1000000,
      attributeStats = AttributeMap(Seq(sk -> colStat(10))),
      size = Some(20L * 1024 * 1024))
    val lRel = statsPlan(rowCount, 16, lk -> Some(colStat(1000)))
    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024) {
      val scalarInner = ScalarSubquery(
        rRel.join(qRel, Inner, Some(rk === qk)).groupBy()(max(rv).as("m")))
      val filteredBuild = dppDim.where(dg === scalarInner)
      val dppSub = DynamicPruningSubquery(
        fk, filteredBuild, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qSub = wideFact.where(dppSub).join(filteredBuild, Inner, Some(fk === dk))
      val optSub = Optimize.execute(qSub)
      assert(optSub.subqueriesAll.forall(p => partialAggs(p).isEmpty))

      // LeftSemi join inside a subquery on a DPP-protected broadcast build side. `sRel` is
      // larger than the 10 MB broadcast threshold (while `filteredSemiBuild` stays broadcastable)
      // so `DeduplicateRightSideOfLeftSemiAntiJoin` would otherwise deduplicate `sRel` if DPP
      // protection did not block it.
      val plainSemi = lRel.join(sRel, LeftSemi, Some(lk === sk))
      assert(partialAggs(Optimize.execute(plainSemi)).size === 1)
      val semiSub = ScalarSubquery(plainSemi.groupBy()(count(1).as("c")))
      val filteredSemiBuild = dppDim.where(dg === semiSub)
      val dppSemi = DynamicPruningSubquery(
        fk, filteredSemiBuild, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qSemiSub = wideFact.where(dppSemi).join(filteredSemiBuild, Inner, Some(fk === dk))
      val optSemiSub = Optimize.execute(qSemiSub)
      assert(optSemiSub.subqueriesAll.forall(p => partialAggs(p).isEmpty))

      // 3. Nested Aggregate(Join) as DPP build side: blockedDescendants protects inner join.
      //    Include `.select(rk, rv)` so ColumnPruning does not reshape `nestedBuild` relative to
      //    the pre-captured `dppNested.buildQuery` (mirroring PartitionPruning after OpOpt).
      val nestedBuild = rRel.join(qRel, Inner, Some(rk === qk)).select(rk, rv)
        .groupBy(rk)(rk, sum(rv).as("sr"))
      val dppNested = DynamicPruningSubquery(
        fk, nestedBuild, Seq(rk), Seq(0), onlyInBroadcast = true)()
      val qNested = wideFact.where(dppNested).join(nestedBuild, Inner, Some(fk === rk))
      assert(partialAggs(Optimize.execute(qNested)).isEmpty)

      // 4. DPP build side carrying its own DPP conjunct in a combined Filter.
      //    Use a >10 MB `bigFact` so `dppDim` (6.4 MB) stays the broadcast build side after
      //    ColumnPruning; asserting `left` IS pushed proves the rule fired on the join.
      val bigFact = statsPlan(1000000, 16, fk -> Some(colStat(1000)))
      val ob = attr("ob")
      val otherBuild = statsPlan(5, 8, ob -> None)
      val dppOnDim = DynamicPruningSubquery(
        dg, otherBuild, Seq(ob), Seq(0), onlyInBroadcast = true)()
      val combinedDim = Filter(And(dg === 1, dppOnDim), dppDim)
      val strippedDim = Filter(dg === 1, dppDim)
      val dppOuter = DynamicPruningSubquery(
        fk, strippedDim, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qCombined = bigFact.where(dppOuter).join(combinedDim, Inner, Some(fk === dk))
        .groupBy(dg)(dg, count(1).as("c"))
      val joinCombined = Optimize.execute(qCombined).collectFirst { case j: Join => j }.get
      assert(joinCombined.left.isInstanceOf[PartialAggregate])
      assert(!joinCombined.right.exists(_.isInstanceOf[PartialAggregate]))

      // 5. BroadcastValueProjection sourcePlan is protected just like buildQuery.
      val proj = BroadcastValueProjection(dppDim, Seq(dk), dk)
      val dppProj = DynamicPruningSubquery(
        fk, otherBuild, Seq(ob), Seq(0), onlyInBroadcast = true)(Some(proj))
      val qProj = bigFact.where(dppProj).join(dppDim, Inner, Some(fk === dk))
        .groupBy(dg)(dg, count(1).as("c"))
      val joinProj = Optimize.execute(qProj).collectFirst { case j: Join => j }.get
      assert(joinProj.left.isInstanceOf[PartialAggregate])
      assert(!joinProj.right.exists(_.isInstanceOf[PartialAggregate]))

      // 6. Under AQE, a single-column null-aware anti join's build side is not DPP-reusable,
      //    so it is left unprotected under AQE=true (while protected under AQE=false).
      val naaLeft = statsPlan(rowCount, 16, rk -> Some(colStat(10)))
      val naaBuild = naaLeft.join(qRel, Inner, Some(rk === qk)).select(rk).groupBy(rk)(rk)
      val dppOnlyNaa = DynamicPruningSubquery(
        fk, naaBuild, Seq(rk), Seq(0), onlyInBroadcast = true)()
      val qOnlyNaa = bigFact.where(dppOnlyNaa).join(naaBuild, LeftAnti,
        Some(Or(EqualTo(fk, rk), IsNull(EqualTo(fk, rk)))))
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
        assert(partialAggs(Optimize.execute(qOnlyNaa)).nonEmpty)
      }
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        assert(partialAggs(Optimize.execute(qOnlyNaa)).isEmpty)
      }

      // 7. DPP-protected broadcast build side stays undeduplicated under group-only and
      //    all-DISTINCT aggregates (`tryPushDistinct`), while the probe side still deduplicates.
      val dppDist = DynamicPruningSubquery(fk, dppDim, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qDppGroupOnly = bigFact.where(dppDist).join(dppDim, Inner, Some(fk === dk))
        .groupBy(dg)(dg)
      val joinDppGroupOnly = Optimize.execute(qDppGroupOnly).collectFirst { case j: Join => j }.get
      assert(joinDppGroupOnly.left.isInstanceOf[PartialAggregate])
      assert(!joinDppGroupOnly.right.exists(_.isInstanceOf[PartialAggregate]))

      val qDppAllDistinct = bigFact.where(dppDist).join(dppDim, Inner, Some(fk === dk))
        .groupBy(dg)(dg, countDistinct(fk).as("cd"))
      val joinDppAllDistinct =
        Optimize.execute(qDppAllDistinct).collectFirst { case j: Join => j }.get
      assert(joinDppAllDistinct.left.isInstanceOf[PartialAggregate])
      assert(!joinDppAllDistinct.right.exists(_.isInstanceOf[PartialAggregate]))
    }
  }

  test("Exchange reuse: nested repeated input, Window/PythonUDAF/bypassed Agg, distinct & semi") {
    // Use `LocalRelation` at `ratio = 1.0` so two independently constructed branches with fresh
    // ExprIds canonicalize identically (unlike `StatsTestPlan`, whose `attributeStats` map keeps
    // raw ExprId keys during `doCanonicalize`).
    val (fk, fg, fh, fv, dk, ek, ex) =
      (attr("fk"), attr("fg"), attr("fh"), attr("fv"), attr("dk"), attr("ek"), attr("ex"))
    val (fk2, fg2, fh2, fv2, dk2, ek2, ex2) =
      (attr("fk"), attr("fg"), attr("fh"), attr("fv"), attr("dk"), attr("ek"), attr("ex"))
    val f1 = LocalRelation(fk, fg, fh, fv)
    val f2 = LocalRelation(fk2, fg2, fh2, fv2)
    val d1 = LocalRelation(dk)
    val d2 = LocalRelation(dk2)
    val e1 = LocalRelation(ek, ex)
    val e2 = LocalRelation(ek2, ex2)

    // 1. Bottom-up rewrite inside a repeated join input must not let the outer node escape block.
    withPushConf(ratio = 1.0) {
      val s1 = Alias(sum(fv), "s")()
      val s2 = Alias(sum(fv2), "s")()
      val c1 = Filter(s1.toAttribute > 0L,
        Aggregate(Seq(fg, fh), Seq(fg, fh, s1), f1.join(d1, Inner, Some(fk === dk))))
      val c2 = Filter(s2.toAttribute > 0L,
        Aggregate(Seq(fg2, fh2), Seq(fg2, fh2, s2), f2.join(d2, Inner, Some(fk2 === dk2))))
      val b1 = c1.join(e1, Inner, Some(fh === ek))
        .groupBy(ex)(ex, sum(s1.toAttribute).as("res"))
      val b2 = c2.join(e2, Inner, Some(fh2 === ek2))
        .groupBy(ex2)(ex2, max(s2.toAttribute).as("res"))
      val optNested = Optimize.execute(Union(Seq(b1, b2)))
      assert(partialAggs(optNested).isEmpty,
        s"expected repeated CTE body and its descendants to stay unpushed: $optNested")

      // 2. Join side shared with Window partitioned by the SAME key is blocked, while a Window
      //    partitioned by a DIFFERENT key does not block pushdown.
      val winFrame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
      val winSpecSame = WindowSpecDefinition(Seq(fk2), Nil, winFrame)
      val wsSame = Alias(WindowExpression(sum(fv2), winSpecSame), "ws")()
      val winSame = Window(Seq(wsSame), Seq(fk2), Nil, f2)
        .select(fk2.as("k"), wsSame.toAttribute.as("v"))
      val joinBranch = f1.join(d1, Inner, Some(fk === dk)).groupBy(fk)(fk.as("k"), sum(fv).as("v"))
      val optWinSame = Optimize.execute(Union(Seq(joinBranch, winSame)))
      val joinWinSame = optWinSame.collectFirst { case j: Join => j }.get
      assert(!joinWinSame.left.isInstanceOf[PartialAggregate])

      val winSpecDiff = WindowSpecDefinition(Seq(fg2), Nil, winFrame)
      val wsDiff = Alias(WindowExpression(sum(fv2), winSpecDiff), "ws")()
      val winDiff = Window(Seq(wsDiff), Seq(fg2), Nil, f2)
        .select(fk2.as("k"), wsDiff.toAttribute.as("v"))
      val optWinDiff = Optimize.execute(Union(Seq(joinBranch, winDiff)))
      val joinWinDiff = optWinDiff.collectFirst { case j: Join => j }.get
      assert(joinWinDiff.left.isInstanceOf[PartialAggregate])

      // 3. Join side shared with grouped PythonUDAF on the same key is blocked.
      val pyUdaf = PythonUDAF("pyUDAF", null, LongType, Seq(fv2), udfDeterministic = true)
      val pyAgg = Aggregate(
        Seq(fk2), Seq(fk2.as("k"), Alias(pyUdaf.toAggregateExpression(), "v")()), f2)
      val optPy = Optimize.execute(Union(Seq(joinBranch, pyAgg)))
      assert(!optPy.collectFirst { case j: Join => j }.get.left.isInstanceOf[PartialAggregate])

      // 4. Join side shared with bypassed grouped Aggregate on the same key is blocked, while
      //    PythonAggregate always plans a two-phase PythonIncrementalAggregateExec (no direct
      //    shuffle over `f2`) and therefore does not block pushing `f1`.
      withSQLConf(SQLConf.BYPASS_PARTIAL_AGGREGATION.key -> "true") {
        val plainAgg = Aggregate(Seq(fk2), Seq(fk2.as("k"), sum(fv2).as("v")), f2)
        val optBypass = Optimize.execute(Union(Seq(joinBranch, plainAgg)))
        assert(
          !optBypass.collectFirst { case j: Join => j }.get.left.isInstanceOf[PartialAggregate])

        val pyInc = PythonAggregate(
          "pyInc", null, LongType, Seq(fv2), udfDeterministic = true, StructType(Nil))
        val pyIncAgg = Aggregate(
          Seq(fk2), Seq(fk2.as("k"), Alias(pyInc.toAggregateExpression(), "v")()), f2)
        val optPyInc = Optimize.execute(Union(Seq(joinBranch, pyIncAgg)))
        assert(
          optPyInc.collectFirst { case j: Join => j }.get.left.isInstanceOf[PartialAggregate])
      }

      // 5. Repeated side under distinct-only (tryPushDistinct) and LeftSemi stays undeduplicated
      //    when shared with a conflicting non-dedup consumer.
      val distBranch = f1.join(d1, Inner, Some(fk === dk)).groupBy(fk, dk)(fk, dk)
      val plainJoin = f2.join(d2, Inner, Some(fk2 === dk2)).select(fk2, dk2)
      assert(partialAggs(Optimize.execute(Union(Seq(distBranch, plainJoin)))).isEmpty)

      val semiBranch = f1.join(d1, LeftSemi, Some(fk === dk)).select(fk)
      val innerBranch = f2.join(d2, Inner, Some(fk2 === dk2)).select(fk2)
      assert(partialAggs(Optimize.execute(Union(Seq(semiBranch, innerBranch)))).isEmpty)
    }
  }

  test("Exchange reuse protection covers a shared side keyed on a complex pulled-out expression") {
    // Use `LocalRelation` (same rationale as the "Exchange reuse" test above) so two independently
    // constructed branches with fresh ExprIds canonicalize identically.
    val fs = AttributeReference("fs", StringType)()
    val fs2 = AttributeReference("fs", StringType)()
    val fv = attr("fv")
    val fv2 = attr("fv")
    val dx = attr("dx")
    val dx2 = attr("dx")
    val f1x = LocalRelation(fs, fv)
    val f2x = LocalRelation(fs2, fv2)
    val d1x = LocalRelation(dx)
    val d2x = LocalRelation(dx2)

    withPushConf(ratio = 1.0) {
      // The pushable branch groups by the join's own complex key, requiring `pullOutJoinKeys`;
      // the census that decides whether to push must still key on the original `Upper(fs)`
      // expression (built before any alias is pulled out), not on post-rewrite attribute identity.
      val pushableBranch = f1x.join(d1x, Inner, Some(Upper(fs) === dx))
        .groupBy(dx)(dx, sum(fv).as("s"))
      // The conflicting branch shares the same base relation, keyed by the same expression, and
      // needs the same columns (`fs2`, `fv2`) so the two occurrences' scans canonicalize to the
      // same shape -- otherwise ColumnPruning alone would already make them differ, and this test
      // would not be exercising exchange-reuse protection at all.
      val conflictingBranch =
        f2x.join(d2x, Inner, Some(Upper(fs2) === dx2)).select(fs2, fv2, dx2)
      val opt = Optimize.execute(Union(Seq(pushableBranch, conflictingBranch)))
      val j = opt.collectFirst { case j: Join => j }.get
      assert(!j.left.isInstanceOf[PartialAggregate],
        s"UPPER(fs) shared with another occurrence on the same key must stay unpushed: $opt")
    }
  }

  test("Push guards reject unsupported shapes and all-DISTINCT deduplicates eligible join sides") {
    withPushConf(ratio = 1.0) {
      // 1. Residual cross-side non-equality predicate (`b > y`).
      val qResidual = testRelation1
        .join(testRelation2, Inner, Some($"a" === $"x" && $"b" > $"y"))
        .groupBy($"y")(sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(qResidual)).isEmpty)

      // 2. Outer equi-join with non-distinct aggregate (`LeftOuter` + `SUM`).
      val qLeftOuter = testRelation1.join(testRelation2, LeftOuter, Some($"a" === $"x"))
        .groupBy($"y")(sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(qLeftOuter)).isEmpty)

      // 3. Non-deterministic aggregate argument and non-deterministic intermediate projection.
      //    Build the non-deterministic aggregate directly (CheckAnalysis rejects it before Opt).
      val qNonDetAgg = Aggregate(
        Seq(uniqueAttrP),
        Seq(Alias(sum(attrC.cast(DoubleType) + Rand(1L)), "s")()),
        Join(testRelation1, testRelationUnique, Inner, Some(attrA === uniqueAttrP), JoinHint.NONE))
      assert(partialAggs(PushPartialAggregationThroughJoin(qNonDetAgg)).isEmpty)
      val qNonDetProj = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .select($"p", ($"c" + Rand(1L)).as("cr"))
        .groupBy($"p")(sum($"cr").as("s")).analyze
      assert(partialAggs(Optimize.execute(qNonDetProj)).isEmpty)

      // 4. Unsupported aggregate functions (`StddevSamp`, `CollectList`).
      val qStddev = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(StddevSamp($"c").toAggregateExpression().as("sd")).analyze
      assert(partialAggs(Optimize.execute(qStddev)).isEmpty)
      val qCollect = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(CollectList($"c").toAggregateExpression().as("cl")).analyze
      assert(partialAggs(Optimize.execute(qCollect)).isEmpty)

      // 5. Right-side non-hash-aggregatable buffer (`MIN(string)`) keeps right side unwrapped.
      val rx = attr("rx")
      val rs = AttributeReference("rs", StringType)()
      val strRight = statsPlan(rowCount, 16, rx -> Some(colStat(10)), rs -> None)
      val qRightMinStr = testRelationUnique
        .join(strRight, Inner, Some(uniqueAttrP === rx))
        .groupBy(uniqueAttrP)(min(rs).as("ms")).analyze
      val rightMinJoin = Optimize.execute(qRightMinStr).collectFirst { case j: Join => j }.get
      assert(!rightMinJoin.right.isInstanceOf[PartialAggregate])

      // 6. Zero-reference aggregate with non-mutable buffer (`MIN('abc')`) leaves no push.
      val qZeroRefStr = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(min(Literal("abc")).as("ms")).analyze
      assert(partialAggs(Optimize.execute(qZeroRefStr)).isEmpty)

      // 7. Positive all-DISTINCT aggregate (`COUNT(DISTINCT c)`) deduplicates join children.
      val qAllDistinct = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
        .groupBy($"y")(countDistinct($"c").as("cd")).analyze
      val optDistinct = Optimize.execute(qAllDistinct)
      assert(partialAggs(optDistinct).size === 2)
      assertValidOptimized(qAllDistinct, optDistinct)
    }
  }

  test("Exchange census covers hinted equi-joins, non-equi BNLJ, and subquery walks") {
    val (fk, dk, dg) = (attr("fk"), attr("dk"), attr("dg"))
    val (fk2, dk2, dg2) = (attr("fk"), attr("dk"), attr("dg"))
    val (fk3, dk3, dg3) = (attr("fk"), attr("dk"), attr("dg"))
    // Use LongType for `fv` so `bigF` and `d` have distinct schemas and do not canonicalize to
    // the same `LocalRelation` (which would turn `bigF JOIN d` into a self-join).
    val fv = AttributeReference("fv", LongType)()
    val fv2 = AttributeReference("fv", LongType)()
    val fv3 = AttributeReference("fv", LongType)()
    val bigF1 = LocalRelation(fk, fv)
    val bigF2 = LocalRelation(fk2, fv2)
    val bigF3 = LocalRelation(fk3, fv3)
    val d1 = LocalRelation(dk, dg)
    val d2 = LocalRelation(dk2, dg2)
    val d3 = LocalRelation(dk3, dg3)

    // 1. Sort-merge-hinted inner equi-join whose right side is small enough to broadcast still
    //    shuffles `f` on `fk`, so a Window over `f` partitioned by `fk` blocks pushing `f`.
    val smallDim = StatsTestPlan(
      Seq(dk, dg), rowCount = 100,
      attributeStats = AttributeMap(Seq(dk -> colStat(10), dg -> colStat(2))),
      size = Some(1600))
    val largeFact = StatsTestPlan(
      Seq(fk, fv), rowCount = 1000000,
      attributeStats = AttributeMap(Seq(fk -> colStat(10), fv -> colStat(1000))),
      size = Some(20L * 1024 * 1024))
    val winFrame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
    val winSpec = WindowSpecDefinition(Seq(fk), Nil, winFrame)
    val mergeHint = JoinHint(None, Some(HintInfo(Some(SHUFFLE_MERGE))))
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      val ws = Alias(WindowExpression(sum(fv), winSpec), "ws")()
      val winBranch = Window(Seq(ws), Seq(fk), Nil, largeFact)
        .select(fk.as("k"), ws.toAttribute.as("v"))
      val hintedJoinBranch = Aggregate(
        Seq(dg), Seq(dg.as("k"), sum(fv).as("v")),
        Join(largeFact, smallDim, Inner, Some(fk === dk), mergeHint))
      // Control: without the Window sharing `largeFact`'s shuffle, the hinted join pushes it.
      assert(PushPartialAggregationThroughJoin(hintedJoinBranch)
        .collectFirst { case j: Join => j }.get.left.isInstanceOf[PartialAggregate])
      val optHinted = PushPartialAggregationThroughJoin(Union(Seq(hintedJoinBranch, winBranch)))
      val j = optHinted.collectFirst { case join: Join => join }.get
      assert(!j.left.isInstanceOf[PartialAggregate],
        s"expected MERGE-hinted join's shuffled left side to stay unpushed: $optHinted")

      // Non-binary-stable join keys (e.g. non-binary collation) cannot use BroadcastHashJoin even
      // when the right side fits `autoBroadcastJoinThreshold`; JoinSelection falls through to
      // SortMergeJoin, so a Window partitioning the left side on the same key must block pushing.
      val fkCol = AttributeReference("fk_col", StringType("UTF8_LCASE"))()
      val dkCol = AttributeReference("dk_col", StringType("UTF8_LCASE"))()
      val largeColFact = StatsTestPlan(
        Seq(fkCol, fv), rowCount = 1000000,
        attributeStats = AttributeMap(Seq(fkCol -> colStat(10), fv -> colStat(1000))),
        size = Some(20L * 1024 * 1024))
      val smallColDim = StatsTestPlan(
        Seq(dkCol, dg), rowCount = 100,
        attributeStats = AttributeMap(Seq(dkCol -> colStat(10), dg -> colStat(2))),
        size = Some(1600))
      val colJoinBranch = Aggregate(
        Seq(dg), Seq(dg.as("k"), sum(fv).as("v")),
        Join(largeColFact, smallColDim, Inner, Some(fkCol === dkCol), JoinHint.NONE))
      val wsCol = Alias(
        WindowExpression(sum(fv), WindowSpecDefinition(Seq(fkCol), Nil, winFrame)), "ws")()
      val winColBranch = Window(Seq(wsCol), Seq(fkCol), Nil, largeColFact)
        .select(Literal(1).as("k"), wsCol.toAttribute.as("v"))
      assert(PushPartialAggregationThroughJoin(colJoinBranch)
        .collectFirst { case join: Join => join }.get.left.isInstanceOf[PartialAggregate])
      val optCol = PushPartialAggregationThroughJoin(Union(Seq(colJoinBranch, winColBranch)))
      assert(!optCol.collectFirst { case join: Join => join }.get.left
        .isInstanceOf[PartialAggregate],
        s"expected non-binary-stable key SMJ left side to stay unpushed: $optCol")
    }

    // 2. Non-equi inner join whose smaller input BNLJ broadcasts: when another non-equi inner
    //    join broadcasts the same smaller input without deduplicating it, both leave it unwrapped.
    val smallNonEqui = StatsTestPlan(
      Seq(dk, dg), rowCount = 100,
      attributeStats = AttributeMap(Seq(dk -> colStat(10), dg -> colStat(2))),
      size = Some(1600))
    val distNonEqui = Aggregate(
      Seq(fk, dk), Seq(fk, dk),
      Join(largeFact, smallNonEqui, Inner, Some(fk < dk), JoinHint.NONE))
    val plainNonEqui = Project(
      Seq(fk, dk),
      Join(largeFact, smallNonEqui, Inner, Some(fk < dk), JoinHint.NONE))
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      // Control: alone, `distNonEqui` deduplicates `smallNonEqui`.
      assert(PushPartialAggregationThroughJoin(distNonEqui)
        .collectFirst { case j: Join => j }.get.right.isInstanceOf[PartialAggregate])
      val optBnlj = PushPartialAggregationThroughJoin(Union(Seq(distNonEqui, plainNonEqui)))
      val joins = optBnlj.collect { case j: Join => j }
      assert(joins.size === 2 && joins.forall(!_.right.isInstanceOf[PartialAggregate]),
        s"expected shared BNLJ broadcast side to stay undeduplicated: $optBnlj")
    }

    // 3. All three subquery walks in `computeBlockedPlans`: a join input shared between the main
    //    query and a non-DPP scalar subquery aggregated differently stays unpushed in both scopes
    //    whether the subquery is hosted on (a) a Filter above the Aggregate, (b) an intermediate
    //    Project between the Aggregate and Join, or (c) the Join condition itself.
    withPushConf(ratio = 1.0) {
      val subMax = Aggregate(Nil, Seq(Alias(max(fv2), "m")()),
        bigF2.join(d2, Inner, Some(fk2 === dk2)))
      val subSum = Aggregate(Nil, Seq(Alias(sum(fv3), "s")()),
        bigF3.join(d3, Inner, Some(fk3 === dk3)))
      // Control: each subquery pushes both sides on its own.
      assert(partialAggs(PushPartialAggregationThroughJoin(subMax)).size === 2)
      assert(partialAggs(PushPartialAggregationThroughJoin(subSum)).size === 2)

      // (a) Subquery on an ordinary Filter above the main Aggregate.
      val mainSum = Aggregate(Seq(dg), Seq(dg, Alias(sum(fv), "s")()),
        bigF1.join(d1, Inner, Some(fk === dk)))
      val qFilterSub = Filter(ScalarSubquery(subMax) > 0L, mainSum)
      val optFilterSub = PushPartialAggregationThroughJoin(qFilterSub)
      assert(partialAggs(optFilterSub).isEmpty &&
        optFilterSub.subqueriesAll.forall(p => partialAggs(p).isEmpty),
        s"expected conflict with Filter-hosted subquery to block both scopes: $optFilterSub")

      // (b) Subquery in an intermediate Project between the matched Aggregate and Join.
      val sqAlias = Alias(ScalarSubquery(subSum), "sq")()
      val mainProjDist = Aggregate(Seq(fk, dk, sqAlias.toAttribute),
        Seq(fk, dk, sqAlias.toAttribute),
        Project(Seq(fk, dk, sqAlias), bigF1.join(d1, Inner, Some(fk === dk))))
      val optProjSub = PushPartialAggregationThroughJoin(mainProjDist)
      assert(partialAggs(optProjSub).isEmpty &&
        optProjSub.subqueriesAll.forall(p => partialAggs(p).isEmpty),
        s"expected conflict with Project-hosted subquery to block both scopes: $optProjSub")

      // (c) Subquery in the matched Join's condition under a group-only Aggregate.
      val mainJoinCondDist = Aggregate(Seq(fk, dk), Seq(fk, dk),
        Join(bigF1, d1, Inner, Some(fk === dk && fv === ScalarSubquery(subSum)), JoinHint.NONE))
      val optJoinCondSub = PushPartialAggregationThroughJoin(mainJoinCondDist)
      assert(partialAggs(optJoinCondSub).isEmpty &&
        optJoinCondSub.subqueriesAll.forall(p => partialAggs(p).isEmpty),
        s"expected conflict with Join-condition subquery to block both scopes: $optJoinCondSub")
    }

    // 4. Census skips dry runs when no ExchangeKey is shared, and when one is shared, walks a
    //    LeftSemi join's left-input subqueries once per round, not twice.
    withPushConf(ratio = 1.0) {
      val subLeaf = LocalRelation(attr("sk"))
      val uniqueSubPlan = Aggregate(Nil, Seq(Alias(count(1), "c")()), subLeaf)
      val uniqueSemiPlan = Filter(ScalarSubquery(uniqueSubPlan) > 0L, bigF1)
        .join(d1, LeftSemi, Some(fk === dk))
      val sharedSubJoin = bigF2.join(d2, LeftSemi, Some(fk2 === dk2))
      val sharedSubPlan = Aggregate(Nil, Seq(Alias(count(1), "c")()), sharedSubJoin)
      val sharedSemiPlan = Filter(ScalarSubquery(sharedSubPlan) > 0L, bigF1)
        .join(d1, LeftSemi, Some(fk === dk))
      var uniqueVisits = 0
      var sharedSubJoinVisits = 0
      object CensusHelper extends PartialAggregationHelper {
        def runUnique(): Set[LogicalPlan] =
          computeBlockedPlans(uniqueSemiPlan, Set.empty) { (p, _) =>
            uniqueVisits += 1
            p match {
              case j @ Join(_, right, LeftSemi, _, _) =>
                tryPartialDeduplicate(right).map(r => ProposedJoinRewrite(j, None, Some(r)))
              case _ => None
            }
          }
        def runShared(): Set[LogicalPlan] =
          computeBlockedPlans(sharedSemiPlan, Set.empty) { (p, _) =>
            if (p eq sharedSubJoin) {
              sharedSubJoinVisits += 1
            }
            p match {
              case j @ Join(_, right, LeftSemi, _, _) =>
                tryPartialDeduplicate(right).map(r => ProposedJoinRewrite(j, None, Some(r)))
              case _ => None
            }
          }
      }
      CensusHelper.runUnique()
      assert(uniqueVisits === 0,
        s"expected census to skip proposals when no ExchangeKey is shared, got $uniqueVisits")
      CensusHelper.runShared()
      assert(sharedSubJoinVisits === 1,
        s"expected left-input subquery of LeftSemi join to be visited once, " +
          s"got $sharedSubJoinVisits")
    }
  }

  test("Unpushed non-nullable COUNT column does not reshape DPP or shared side") {
    val fk = attr("fk")
    val dk = attr("dk")
    val dg = attr("dg")
    val da = AttributeReference("da", IntegerType, nullable = false)()
    val db = AttributeReference("db", IntegerType, nullable = true)()
    val bigFact = statsPlan(1000000, 16, fk -> Some(colStat(10)))
    val dppDim = StatsTestPlan(
      Seq(dk, dg, da, db), rowCount = 400000,
      attributeStats = AttributeMap(Seq(dk -> colStat(1000), dg -> colStat(10))),
      size = Some(6400000))

    // 1. DPP-protected unpushed right side with non-nullable `da` referenced only by COUNT(da, db).
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      val dpp = DynamicPruningSubquery(fk, dppDim, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qDppCount = Aggregate(
        Seq(dg), Seq(dg, Alias(Count(Seq(da, db)).toAggregateExpression(), "cnt")()),
        bigFact.where(dpp).join(dppDim, Inner, Some(fk === dk)))
      val opt = PushPartialAggregationThroughJoin(qDppCount)
      val j = opt.collectFirst { case join: Join => join }.get
      assert(j.left.isInstanceOf[PartialAggregate], s"expected probe side pushed: $opt")
      assert(j.right.sameResult(dppDim), s"DPP build side was reshaped: ${j.right}")
      assert(j.right.output === dppDim.output, s"DPP build side output pruned: ${j.right.output}")
      assertValidOptimized(qDppCount, opt)
    }

    // 2. Shared unpushed right side under COUNT(da) stays canonically equal to its exchange twin.
    withPushConf(ratio = 1.0) {
      val (fk2, dk2, dg2) = (attr("fk"), attr("dk"), attr("dg"))
      val da2 = AttributeReference("da", IntegerType, nullable = false)()
      val db2 = AttributeReference("db", IntegerType, nullable = true)()
      val f1 = LocalRelation(fk)
      val r1 = LocalRelation(dk, dg, da, db)
      val r2 = LocalRelation(dk2, dg2, da2, db2)
      val winFrame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
      val ws = Alias(WindowExpression(count(da2), WindowSpecDefinition(Seq(dk2), Nil, winFrame)),
        "ws")()
      val winBranch = Window(Seq(ws), Seq(dk2), Nil, r2)
        .select(dg2.as("g"), ws.toAttribute.as("c"))
      val joinBranch = Aggregate(
        Seq(dg), Seq(dg.as("g"), Alias(Count(Seq(da)).toAggregateExpression(), "c")()),
        f1.join(r1, Inner, Some(fk === dk)))
      val opt = PushPartialAggregationThroughJoin(Union(Seq(joinBranch, winBranch)))
      val j = opt.collectFirst { case join: Join => join }.get
      val w = opt.collectFirst { case win: Window => win }.get
      assert(j.left.isInstanceOf[PartialAggregate], s"expected left side pushed: $opt")
      assert(j.right.canonicalized === w.child.canonicalized,
        s"unpushed shared right side diverged from Window child:\n${j.right}\nvs\n${w.child}")
    }
  }

  test("No RuleId pruning across shared Aggregate instances and pattern-pruned subquery push") {
    val (fk, dk, dg) = (attr("fk"), attr("dk"), attr("dg"))
    val fv = AttributeReference("fv", LongType)()
    val f = LocalRelation(fk, fv)
    val d = LocalRelation(dk, dg)

    withPushConf(ratio = 1.0) {
      val agg = Aggregate(Seq(dg), Seq(dg, Alias(sum(fv), "s")()),
        f.join(d, Inner, Some(fk === dk)))
      val conflicting = Aggregate(Seq(dg), Seq(dg, Alias(max(fv), "m")()),
        f.join(d, Inner, Some(fk === dk)))

      // First invocation leaves `agg` unchanged only because `conflicting` blocks its sides.
      val first = PushPartialAggregationThroughJoin(Union(Seq(agg, conflicting)))
      assert(partialAggs(first).isEmpty)

      // Re-applying to the exact same `agg` instance without `conflicting` must still push it
      // (would be wrongly skipped if `transformUpWithPruning` marked `agg` with a `RuleId`).
      val second = PushPartialAggregationThroughJoin(agg)
      assert(partialAggs(second).size === 2)

      // Compatibility of the early `containsAllPatterns(AGGREGATE, JOIN)` guard: a query whose
      // only Aggregate-over-Join sits inside a ScalarSubquery still gets pushed there.
      val subAgg = Aggregate(Nil, Seq(Alias(sum(fv), "s")()),
        f.join(d, Inner, Some(fk === dk)))
      val outerOnlyFilter = Filter(ScalarSubquery(subAgg) > 0L, LocalRelation(attr("x")))
      val optSub = PushPartialAggregationThroughJoin(outerOnlyFilter)
      assert(optSub.subqueriesAll.exists(p => partialAggs(p).size === 2),
        s"expected ScalarSubquery Aggregate-over-Join to be pushed: $optSub")
    }
  }

  test("Throwable complex equi-join keys and NullType <=> keys are not pushed") {
    val sAttr = AttributeReference("s", StringType)()
    val vAttr = AttributeReference("v", IntegerType)()
    val dkAttr = attr("dk")
    val dsAttr = AttributeReference("ds", StringType)()
    val leftRel = statsPlan(rowCount, 16, sAttr -> Some(colStat(10)), vAttr -> None)
    val rightRel = statsPlan(rowCount, 16, dkAttr -> Some(colStat(10)), dsAttr -> Some(colStat(10)))

    // 1. ANSI CAST(s AS INT) as equi-join key can throw -> left side must not be pushed.
    withPushConf(ratio = 0.5) {
      val ansiCastKey = Cast(sAttr, IntegerType, evalMode = EvalMode.ANSI)
      val qThrowKey = Aggregate(
        Nil, Seq(Alias(sum(vAttr), "sv")()),
        Join(leftRel, rightRel, Inner, Some(ansiCastKey === dkAttr), JoinHint.NONE))
      val optThrow = PushPartialAggregationThroughJoin(qThrowKey)
      val jThrow = optThrow.collectFirst { case j: Join => j }.get
      assert(!jThrow.left.isInstanceOf[PartialAggregate],
        s"throwable ANSI CAST join key must not be pushed: $optThrow")
      assert(jThrow.right.isInstanceOf[PartialAggregate])

      // Safe Upper/Lower equi-join key (Q24a/b pattern) still pushes.
      val qUpperKey = Aggregate(
        Nil, Seq(Alias(sum(vAttr), "sv")()),
        Join(leftRel, rightRel, Inner, Some(Upper(sAttr) === dsAttr), JoinHint.NONE))
      val optUpper = PushPartialAggregationThroughJoin(qUpperKey)
      assert(partialAggs(optUpper).size === 2,
        s"safe UPPER join key must still push: $optUpper")
    }

    // 2. NullType EqualNullSafe (<=>) must not be rewritten to EqualTo.
    withPushConf(ratio = 1.0) {
      val nk1 = AttributeReference("nk1", NullType)()
      val nk2 = AttributeReference("nk2", NullType)()
      val lNull = LocalRelation(nk1, vAttr)
      val rNull = LocalRelation(nk2)
      val qNullSafe = Aggregate(
        Nil, Seq(Alias(sum(vAttr), "sv")()),
        Join(lNull, rNull, Inner, Some(EqualNullSafe(nk1, nk2)), JoinHint.NONE))
      assert(partialAggs(PushPartialAggregationThroughJoin(qNullSafe)).isEmpty)
    }
  }

  test("Duplicate complex equi-join keys on the same side are pulled out only once") {
    val sAttr = AttributeReference("s", StringType)()
    val vAttr = AttributeReference("v", IntegerType)()
    val dxAttr = attr("dx")
    val dyAttr = attr("dy")
    val leftRel = statsPlan(rowCount, 16, sAttr -> Some(colStat(10)), vAttr -> None)
    val rightRel = statsPlan(rowCount, 16, dxAttr -> Some(colStat(10)), dyAttr -> Some(colStat(10)))

    // `ON UPPER(s) = dx AND UPPER(s) = dy` repeats the same complex left key twice.
    withPushConf(ratio = 0.5) {
      val dupKeyCond = And(EqualTo(Upper(sAttr), dxAttr), EqualTo(Upper(sAttr), dyAttr))
      val q = Aggregate(
        Nil, Seq(Alias(sum(vAttr), "sv")()),
        Join(leftRel, rightRel, Inner, Some(dupKeyCond), JoinHint.NONE))
      val opt = PushPartialAggregationThroughJoin(q)
      val j = opt.collectFirst { case j: Join => j }.get
      val leftPa = j.left.asInstanceOf[PartialAggregate]
      // Both key positions must resolve to the same pulled-out grouping column, not one each.
      assert(leftPa.groupingExpressions.size === 1,
        s"duplicate UPPER(s) keys must share one pulled-out grouping column: $opt")
      assert(j.condition.exists {
        case And(EqualTo(l1: Attribute, _), EqualTo(l2: Attribute, _)) => l1.exprId == l2.exprId
        case _ => false
      }, s"both join key positions must reference the same pulled-out attribute: $opt")

      // Tier 1: when `UPPER(s)` is already an aliased grouping key in the intermediate Project
      // (as `PullOutGroupingExpressions` produces), reuse that alias instead of creating a second
      // `_pullout_left` attribute so SMJ's HashPartitioning stays aligned with the post-join Agg.
      val grpAlias = Alias(Upper(sAttr), "_groupingexpression")()
      val qGrpMatch = Aggregate(
        Seq(grpAlias.toAttribute), Seq(grpAlias.toAttribute, Alias(sum(vAttr), "sv")()),
        Project(
          Seq(vAttr, grpAlias),
          Join(leftRel, rightRel, Inner, Some(EqualTo(Upper(sAttr), dxAttr)), JoinHint.NONE)))
      val optGrpMatch = PushPartialAggregationThroughJoin(qGrpMatch)
      val jGrp = optGrpMatch.collectFirst { case j: Join => j }.get
      val paGrp = jGrp.left.asInstanceOf[PartialAggregate]
      assert(paGrp.groupingExpressions === Seq(grpAlias.toAttribute),
        s"expected PartialAggregate to reuse existing grouping alias: $optGrpMatch")
      assert(jGrp.condition === Some(EqualTo(grpAlias.toAttribute, dxAttr)),
        s"expected Join condition to reuse existing grouping alias: $optGrpMatch")

      // Tier 2: when every column referenced by a complex join key is already an exact
      // (binary-stable, non-float) grouping attribute, keep the key expression directly on the
      // join instead of pulling it out, avoiding a redundant grouping key and keeping original
      // column partitioning/ordering info intact.
      val kInt = AttributeReference("k", IntegerType)()
      val dkLong = AttributeReference("dk_l", LongType)()
      val leftIntRel = statsPlan(rowCount, 16, kInt -> Some(colStat(10)), vAttr -> None)
      val rightLongRel = statsPlan(rowCount, 16, dkLong -> Some(colStat(10)))
      val castKey = Cast(kInt, LongType, evalMode = EvalMode.ANSI)
      val qKeepOrig = Aggregate(
        Seq(kInt), Seq(kInt, Alias(sum(vAttr), "sv")()),
        Join(leftIntRel, rightLongRel, Inner, Some(EqualTo(castKey, dkLong)), JoinHint.NONE))
      val optKeepOrig = PushPartialAggregationThroughJoin(qKeepOrig)
      val jKeep = optKeepOrig.collectFirst { case j: Join => j }.get
      val paKeep = jKeep.left.asInstanceOf[PartialAggregate]
      assert(paKeep.groupingExpressions === Seq(kInt),
        s"expected PartialAggregate to group only by exact original column k: $optKeepOrig")
      assert(jKeep.condition === Some(EqualTo(castKey, dkLong)),
        s"expected Join condition to keep original Cast(k AS BIGINT) expression: $optKeepOrig")

      // Safety guard on Tier 2: non-binary-collated columns (e.g. UTF8_LCASE, where U+212A Kelvin
      // sign (3 UTF-8 bytes) and 'k' (1 byte) compare equal yet have different OCTET_LENGTH) are
      // NOT bit-exact, so OCTET_LENGTH(cs) must still be pulled out rather than omitted from keys.
      val csAttr = AttributeReference("cs", StringType("UTF8_LCASE"))()
      val leftColRel = statsPlan(rowCount, 16, csAttr -> Some(colStat(10)), vAttr -> None)
      val qCollated = Aggregate(
        Seq(csAttr), Seq(csAttr, Alias(sum(vAttr), "sv")()),
        Join(leftColRel, rightRel, Inner, Some(EqualTo(OctetLength(csAttr), dxAttr)),
          JoinHint.NONE))
      val optCollated = PushPartialAggregationThroughJoin(qCollated)
      val jCollated = optCollated.collectFirst { case j: Join => j }.get
      val paCollated = jCollated.left.asInstanceOf[PartialAggregate]
      assert(paCollated.groupingExpressions.size === 2,
        s"non-binary-collated key must still pull out OCTET_LENGTH(cs): $optCollated")
    }
  }

  test("Reference-free deterministic alias in the intermediate Project does not block pushdown") {
    val fkAttr = attr("fk")
    val faAttr = attr("fa")
    val fvAttr = AttributeReference("fv", IntegerType)()
    val dkAttr = attr("dk")
    val leftRel = statsPlan(rowCount, 16,
      fkAttr -> Some(colStat(10)), faAttr -> Some(colStat(10)), fvAttr -> None)
    val rightRel = statsPlan(rowCount, 16, dkAttr -> Some(colStat(10)))
    val labelAlias = Alias(Literal("lbl"), "label")()

    // `label` is a deterministic, reference-free grouping column: it stays above the join in the
    // post-join Project rather than aborting the push or polluting either PartialAggregate's keys.
    withPushConf(ratio = 0.5) {
      val project = Project(
        Seq(labelAlias, faAttr, fvAttr),
        Join(leftRel, rightRel, Inner, Some(fkAttr === dkAttr), JoinHint.NONE))
      val q = Aggregate(
        Seq(labelAlias.toAttribute, faAttr),
        Seq(labelAlias.toAttribute, faAttr, Alias(sum(fvAttr), "sv")()),
        project)
      val opt = PushPartialAggregationThroughJoin(q)
      val pas = partialAggs(opt)
      assert(pas.size === 2,
        s"reference-free `label` alias must not abort the whole push: $opt")
      assert(pas.forall(!_.groupingExpressions.contains(labelAlias.toAttribute)),
        s"reference-free `label` alias must stay above the join, not in PartialAggregate: $opt")

      // Symmetric safety: a throwable reference-free alias (e.g. ANSI 1 / 0) stays above the join
      // and must not asymmetrically block pushing the left side.
      val badConst = Alias(Divide(Literal(1.0), Literal(0.0), NumericEvalContext(EvalMode.ANSI)),
        "bad")()
      val qBadConst = Aggregate(
        Seq(badConst.toAttribute, faAttr),
        Seq(badConst.toAttribute, faAttr, Alias(sum(fvAttr), "sv")()),
        Project(
          Seq(badConst, faAttr, fvAttr),
          Join(leftRel, rightRel, Inner, Some(fkAttr === dkAttr), JoinHint.NONE)))
      val optBad = PushPartialAggregationThroughJoin(qBadConst)
      val jBad = optBad.collectFirst { case j: Join => j }.get
      assert(jBad.left.isInstanceOf[PartialAggregate] && jBad.right.isInstanceOf[PartialAggregate],
        s"reference-free throwable alias must stay above join without blocking left push: $optBad")
    }
  }

  test("bypassPartialAggregation BHJ child reuse, nested DPP pushdown, and compressed dedup") {
    val (aid, ak, av, bid) = (attr("aid"), attr("ak"), attr("av"), attr("bid"))
    val (aid2, ak2, av2, bid2) = (attr("aid"), attr("ak"), attr("av"), attr("bid"))

    // 1. bypassPartialAggregation = true: expanding BHJ shared between Aggregate(SUM) and Window
    //    on the same grouping/partition key must block rewriting the streamed side, while two
    //    identical Aggregate(SUM) branches still both push.
    val largeA = StatsTestPlan(
      Seq(aid, ak, av), rowCount = 100000,
      attributeStats = AttributeMap(Seq(
        aid -> colStat(10), ak -> colStat(5), av -> colStat(1000))),
      size = Some(20L * 1024 * 1024))
    val smallB = StatsTestPlan(
      Seq(bid), rowCount = 1000,
      attributeStats = AttributeMap(Seq(bid -> colStat(10))),
      size = Some(16000))
    val bhj = Join(largeA, smallB, Inner, Some(aid === bid), JoinHint.NONE)
    val aggOnBhj = Aggregate(Seq(ak), Seq(ak.as("k"), Alias(sum(av), "v")()), bhj)
    val winFrame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
    val ws = Alias(WindowExpression(sum(av), WindowSpecDefinition(Seq(ak), Nil, winFrame)), "ws")()
    val winOnBhj = Window(Seq(ws), Seq(ak), Nil, bhj).select(ak.as("k"), ws.toAttribute.as("v"))

    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024,
        extra = Seq(SQLConf.BYPASS_PARTIAL_AGGREGATION.key -> "true")) {
      // Control: standalone expanding BHJ pushes.
      assert(partialAggs(PushPartialAggregationThroughJoin(aggOnBhj)).nonEmpty)
      // Conflicting Window sharing the direct shuffle over `bhj` blocks rewriting `bhj`.
      assert(partialAggs(PushPartialAggregationThroughJoin(Union(Seq(aggOnBhj, winOnBhj))))
        .isEmpty)
      // Identical Aggregate branches over `bhj` both push identically.
      assert(partialAggs(PushPartialAggregationThroughJoin(Union(Seq(aggOnBhj, aggOnBhj))))
        .size === 4)
    }

    // 2. DPP filter pushed below a Project on a broadcast build side (`Project(Filter(dpp1))`)
    //    while `dpp2.buildQuery` froze `Filter(dpp1, Project(...))` (or without `dpp1`).
    val (fk, dk, dg, flag, d2k) = (attr("fk"), attr("dk"), attr("dg"), attr("flag"), attr("d2k"))
    val bigFact = statsPlan(1000000, 16, fk -> Some(colStat(10)))
    val dim1 = StatsTestPlan(
      Seq(dk, dg, flag), rowCount = 400000,
      attributeStats = AttributeMap(Seq(
        dk -> colStat(1000), dg -> colStat(10), flag -> colStat(2))),
      size = Some(6400000))
    val dim2 = statsPlan(5, 8, d2k -> None)
    val dpp1 = DynamicPruningSubquery(dg, dim2, Seq(d2k), Seq(0), onlyInBroadcast = true)()
    val pushedBuild = Project(Seq(dk, dg), Filter(And(flag === 1, dpp1), dim1))
    val frozenAboveProj = Filter(dpp1, Project(Seq(dk, dg), Filter(flag === 1, dim1)))
    val frozenWithoutDpp1 = Project(Seq(dk, dg), Filter(flag === 1, dim1))

    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      Seq(frozenAboveProj, frozenWithoutDpp1).foreach { frozen =>
        val dpp2 = DynamicPruningSubquery(fk, frozen, Seq(dk), Seq(0), onlyInBroadcast = true)()
        val q = Aggregate(
          Seq(dg), Seq(dg, Alias(count(1), "c")()),
          bigFact.where(dpp2).join(pushedBuild, Inner, Some(fk === dk)))
        val j = PushPartialAggregationThroughJoin(q).collectFirst { case join: Join => join }.get
        assert(j.left.isInstanceOf[PartialAggregate])
        assert(!j.right.exists(_.isInstanceOf[PartialAggregate]),
          s"DPP build side with pushed-down DPP filter must stay protected: $j")
      }
      // With `spark.sql.exchange.reuse = false`, DPP protection turns off and right side pushes.
      withSQLConf(SQLConf.EXCHANGE_REUSE_ENABLED.key -> "false") {
        val dpp2 = DynamicPruningSubquery(
          fk, frozenAboveProj, Seq(dk), Seq(0), onlyInBroadcast = true)()
        val q = Aggregate(
          Seq(dg), Seq(dg, Alias(count(1), "c")()),
          bigFact.where(dpp2).join(pushedBuild, Inner, Some(fk === dk)))
        val j = PushPartialAggregationThroughJoin(q).collectFirst { case join: Join => join }.get
        assert(j.right.isInstanceOf[PartialAggregate])
      }
    }

    // 3. Compressed small build side of non-equi inner join keeps `sizeInBytes <= threshold`
    //    after `tryPushDistinct` deduplication (no demotion to CartesianProduct).
    val (rx, ry) = (attr("rx"), attr("ry"))
    val rz = AttributeReference("rz", LongType)()
    val compressedSmall = StatsTestPlan(
      Seq(rx, ry, rz), rowCount = 500000,
      attributeStats = AttributeMap(Seq(
        rx -> colStat(10), ry -> colStat(10), rz -> colStat(10))),
      size = Some(BigInt(2L * 1024 * 1024)))
    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024) {
      val qNonEqui = Aggregate(
        Seq(fk), Seq(fk),
        Join(bigFact, compressedSmall, Inner, Some(fk < rx), JoinHint.NONE))
      val j = PushPartialAggregationThroughJoin(qNonEqui)
        .collectFirst { case join: Join => join }.get
      assert(j.right.isInstanceOf[PartialAggregate])
      assert(j.right.stats.sizeInBytes <= 10L * 1024 * 1024)
    }

    // 4. Additional `joinExchangeKeys` census arms: LeftSingle BNLJ fallback & broadcast NAAJ.
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      val bigRight = StatsTestPlan(
        Seq(bid2), rowCount = 1000000,
        attributeStats = AttributeMap(Seq(bid2 -> colStat(10))),
        size = Some(20L * 1024 * 1024))
      val leftSingle = Join(largeA, bigRight, LeftSingle, Some(aid === bid2), JoinHint.NONE)
      // Non-equi LeftOuter builds right via BNLJ (same BNLJ broadcast key as LeftSingle fallback).
      val nonEquiBnlj = Aggregate(
        Seq(aid2, bid2), Seq(aid2, bid2),
        Join(largeA, bigRight, LeftOuter, Some(aid2 < bid2), JoinHint.NONE))
      val optLeftSingle =
        PushPartialAggregationThroughJoin(Union(Seq(nonEquiBnlj, Project(Seq(aid, bid2),
          leftSingle))))
      // Both joins can BNLJ-broadcast `bigRight` (nil keys), so `bigRight` stays undeduplicated.
      assert(optLeftSingle.collect { case j: Join => j }
        .forall(!_.right.isInstanceOf[PartialAggregate]))

      // Broadcastable single-column null-aware anti join shares `smallB`'s broadcast key `bid`.
      val naaJoin = Join(
        largeA, smallB, LeftAnti, Some(Or(EqualTo(aid, bid), IsNull(EqualTo(aid, bid)))),
        JoinHint.NONE)
      val bhjAgg = Aggregate(
        Nil, Seq(Alias(sum(av), "s")()),
        Join(largeA, smallB, Inner, Some(aid === bid), JoinHint.NONE))
      val optNaa = PushPartialAggregationThroughJoin(
        Union(Seq(bhjAgg, Project(Seq(aid.as("s")), naaJoin))))
      assert(optNaa.collect { case j: Join => j }.forall(!_.right.isInstanceOf[PartialAggregate]))
    }

    // 5. Group-only inner equi-join with floating-point/non-binary-collation keys:
    //    `tryPushDistinct` returns None because `tryPartialDeduplicate` skips float/collated
    //    outputs, falling through to `tryPushAggThroughJoin`.
    withPushConf(ratio = 1.0) {
      val dblL = AttributeReference("dbl_l", DoubleType)()
      val colR = AttributeReference("col_r", StringType("UTF8_LCASE"))()
      val fltRel = LocalRelation(fk, dblL)
      val colRel = LocalRelation(dk, colR)
      val groupOnly = Aggregate(
        Seq(dblL, colR), Seq(dblL, colR),
        fltRel.join(colRel, Inner, Some(fk === dk)))
      val optGroupOnly = PushPartialAggregationThroughJoin(groupOnly)
      val jGroupOnly = optGroupOnly.collectFirst { case j: Join => j }.get
      assert(jGroupOnly.left.isInstanceOf[PartialAggregate] &&
        jGroupOnly.right.isInstanceOf[PartialAggregate],
        s"expected fallthrough to push both sides of group-only equi-join: $optGroupOnly")
    }
  }
}
