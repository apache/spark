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
import org.apache.spark.sql.types.{BinaryType, BooleanType, DateType, Decimal, DecimalType, DoubleType, IntegerType, LongType}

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
    withPushConf() {
      val renamedAgg = testRelation1.groupBy($"a")($"a", sum($"c").as("sc"))
        .select($"a".as("a2"), $"sc")

      // 1. Renamed Aggregate joined with unique right side: neither side can reduce -> no push.
      val qUniqueRight = renamedAgg.join(testRelationUnique, Inner, Some($"a2" === $"p"))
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

      // 3. Large unaggregated fact joined with distinct/projected dimension (even at ratio 1.0):
      //    fact (left) pushes while already-unique dimension (right) is NOT wrapped.
      withPushConf(ratio = 1.0) {
        val distinctDim = Distinct(testRelation2.select($"x")).select($"x".as("x2"))
        val qFactDistinct = testRelation1.join(distinctDim, Inner, Some($"a" === $"x2"))
          .groupBy($"x2")(sum($"c").as("total")).analyze
        val optFactDistinct = Optimize.execute(qFactDistinct)
        val joinFactDistinct = optFactDistinct.collectFirst { case j: Join => j }.get
        assert(joinFactDistinct.left.isInstanceOf[PartialAggregate])
        assert(!joinFactDistinct.right.isInstanceOf[PartialAggregate])
        assertValidOptimized(qFactDistinct, optFactDistinct)

        // 4. Left distinctKeys = {a, b}, joined on (a, b), outer GROUP BY a:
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

  test("CBO benefit check: Yao occupancy, single-ref alias, Q24a backoff, and 3-way join") {
    withPushConf() {
      // Filtered left shrinks 1000 -> 100 rows; Yao occupancy ~65.1/100 = 0.65 > 0.5 -> skipped.
      val filteredQ = testRelation1.where($"a" === 1)
        .join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"b")(sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(filteredQ)).isEmpty)

      // Single-reference deterministic alias (mirrors CHAR read-side padding): ratio 0.316 <= 0.5.
      val castQ = testRelation1.select($"a", $"c", $"b".cast(LongType).as("b2"))
        .join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"b2")(sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(castQ)).size === 1)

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

      // Non-leaf unpushed aggregate child (`f_v + 1`) is extracted once before MergeBuffer.
      val qNonLeaf = factUnique.join(customerAddress, Inner, q24Cond)
        .groupBy($"f_v", $"ca_state")(sum($"f_v" + 1).as("netpaid")).analyze
      val mb = mergeAggs(Optimize.execute(qNonLeaf)).head.aggregateExpressions.flatMap(_.collect {
        case m: MergeBuffer => m
      }).head
      assert(!mb.exists(_.isInstanceOf[Add]),
        s"Expected non-leaf extracted before MergeBuffer: $mb")

      // 3-way join: `resolveOriginStats` traverses through Join children.
      val threeWay = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
        .join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(sum($"c").as("s")).analyze
      val optThreeWay = Optimize.execute(threeWay)
      assert(partialAggs(optThreeWay).size === 1)
      assertValidOptimized(threeWay, optThreeWay)

      // useHashAggregation = false skips pushdown to avoid SortAggregateExec fallback.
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
    val d38s0Attr = AttributeReference("d38s0", DecimalType(38, 0))()
    val d38s2Attr = AttributeReference("d38s2", DecimalType(38, 2))()
    val d38s38Attr = AttributeReference("d38s38", DecimalType(38, 38))()
    val dblAttr = AttributeReference("dbl", DoubleType)()
    val fact = statsPlan(rowCount, 64,
      (kAttr -> Some(colStat(10))) +:
        Seq(qtyAttr, d7Attr, d10Attr, d20s10Attr, d20s2Attr,
          d20s0Attr, d38s0Attr, d38s2Attr, d38s38Attr, dblAttr).map(_ -> None): _*)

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

    // Config validation rejects non-finite values and values > 1.0.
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
      // Same join, different aggregate functions (SUM vs MAX) above it: pushing each branch
      // independently would make the two occurrences of `fact`/`dim` diverge and break
      // `ReuseExchange` for both, so neither side is pushed in either branch.
      val sumBranch = join.groupBy(dg)(dg, sum(fv).as("s"))
      val maxBranch = join.groupBy(dg)(dg, max(fv).as("m"))
      val unionQ = sumBranch.union(maxBranch).analyze
      assert(partialAggs(Optimize.execute(unionQ)).isEmpty)

      // The exact same branch repeated verbatim is safe: every occurrence of the shared join
      // would be rewritten identically, so pushing it keeps `ReuseExchange` intact.
      val identicalQ = sumBranch.union(sumBranch).analyze
      assert(partialAggs(Optimize.execute(identicalQ)).nonEmpty)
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
    // `dk` alone (NDV 800 of 1000 rows, ratio 0.8) does not meet a 0.5 benefit threshold. An
    // unrelated, selective conjunct (`sel`, NDV 100) must not make `dk` look more reducible than
    // it actually is just because a `DynamicPruningSubquery` on `dk` sits alongside it in the same
    // `Filter`: the pruning predicate should be walked through like `IsNotNull`, not treated as an
    // opaque predicate that stops the walk at this `Filter`'s own linearly-scaled stats.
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
}
