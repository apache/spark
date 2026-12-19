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

package org.apache.spark.sql

import org.apache.spark.SparkArithmeticException
import org.apache.spark.sql.catalyst.expressions.{BloomFilterMightContain, Cast,
  DynamicPruningExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.MergeBuffer
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, LogicalPlan, PartialAggregate}
import org.apache.spark.sql.execution.{FileSourceScanExec, FormattedMode, InSubqueryExec,
  ReusedSubqueryExec, SubqueryBroadcastExec, SubqueryExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper,
  BroadcastQueryStageExec}
import org.apache.spark.sql.execution.aggregate.{HashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeLike, ENSURE_REQUIREMENTS,
  ReusedExchangeExec, ShuffleExchangeLike}
import org.apache.spark.sql.execution.joins.BaseJoinExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class PushPartialAggregationThroughJoinSuite extends QueryTest
  with SharedSparkSession
  with AdaptiveSparkPlanHelper {
  import testImplicits._

  private def countPartialAggregates(plan: LogicalPlan): Int =
    plan.collect { case p: PartialAggregate => p }.size

  private def countMergeAggregates(plan: LogicalPlan): Int =
    plan.collect {
      case a: Aggregate if a.aggregateExpressions.exists(_.exists(_.isInstanceOf[MergeBuffer])) => a
    }.size

  private def withPushConf[T](
      ratio: Double = 1.0,
      ansi: Boolean = true,
      broadcastThreshold: Long = -1L,
      extra: Seq[(String, String)] = Nil)(f: => T): T = {
    withSQLConf(
      (Seq(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.PLAN_CHANGE_VALIDATION_NULLABILITY.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> s"$broadcastThreshold",
        SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> s"$ratio",
        SQLConf.ANSI_ENABLED.key -> s"$ansi") ++ extra): _*)(f)
  }

  private def runBaseline(
      query: String,
      ansi: Boolean = true,
      extra: Seq[(String, String)] = Nil): Array[Row] =
    withPushConf(ratio = -1.0, ansi = ansi, extra = extra) { sql(query).collect() }

  override protected def beforeAll(): Unit = {
    super.beforeAll()

    // Multi-partition Parquet tables with M:N duplicate join keys in `item` so PartialAggregate
    // runs across tasks and MergeBuffer merges partial buffers with/without multiplicity.
    sql("CREATE TABLE store_sales(ss_item_sk INT, ss_sales_price DECIMAL(38,4), " +
      "ss_net_paid DECIMAL(7,2), ss_quantity INT) USING parquet")
    sql("CREATE TABLE item(i_item_sk INT, i_brand_id INT) USING parquet")
    sql(
      """
        |INSERT INTO store_sales VALUES
        |  (1, 9999999999999999999999999999999999.6012, 10.50, 2),
        |  (1, 9999999999999999999999999999999999.9234, 20.25, 3),
        |  (1, 9999999999999999999999999999999999.2856, 30.00, 1),
        |  (2, 6874.6012, 12.10, 4), (2, 2828.9223, 15.20, 5),
        |  (2, 6067.6034, 18.30, 6), (2, 6067.6034, 18.30, 6), (2, null, null, null),
        |  (3, 999999999999999999999999999999999.2812, 100.00, 7),
        |  (3, 999999999999999999999999999999999.2823, 200.00, 8)
      """.stripMargin)
    sql(
      """
        |INSERT INTO item VALUES
        |  (1, 7003002), (1, 7003002),
        |  (2, 10002003), (2, 10002003), (2, 10002003),
        |  (3, 10002004), (3, 10002004), (3, 10002004), (3, 10002004)
      """.stripMargin)
    sql("ANALYZE TABLE store_sales COMPUTE STATISTICS FOR ALL COLUMNS")
    sql("ANALYZE TABLE item COMPUTE STATISTICS FOR ALL COLUMNS")
  }

  override protected def afterAll(): Unit = {
    try {
      sql("DROP TABLE IF EXISTS store_sales")
      sql("DROP TABLE IF EXISTS item")
    } finally {
      super.afterAll()
    }
  }

  test("SUM(DECIMAL(38, 4)) overflow and exact results in both ANSI and non-ANSI") {
    val q =
      """
        |SELECT item.i_brand_id, SUM(ss_sales_price)
        |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
        |GROUP BY item.i_brand_id
      """.stripMargin
    for (broadcastThreshold <- Seq(-1L, 1000000000L);
         ratio <- Seq(-1.0, 0.5, 1.0);
         ansi <- Seq(true, false)) {
      withPushConf(ratio = ratio, ansi = ansi, broadcastThreshold = broadcastThreshold) {
        val df = sql(q)
        val expectedPartial = if (ratio <= 0) 0 else if (ratio == 0.5) 1 else 2
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === expectedPartial)
        assert(countMergeAggregates(df.queryExecution.optimizedPlan) === (if (ratio > 0) 1 else 0))

        if (ansi) {
          val error = intercept[SparkArithmeticException] { df.collect() }
          assert(error.getCondition === "ARITHMETIC_OVERFLOW")
        } else {
          checkAnswer(df, Seq(
            Row(10002004, BigDecimal("7999999999999999999999999999999994.2540")),
            Row(10002003, BigDecimal("65516.1909")),
            Row(7003002, null)))
        }
      }
    }
  }

  test("SUM/AVG DECIMAL(7, 2) via DecimalAggregates and global aggregates (non-empty and empty)") {
    val groupedQ =
      """
        |SELECT item.i_brand_id, SUM(ss_net_paid), AVG(ss_net_paid),
        |       SUM(ss_quantity), AVG(ss_quantity), COUNT(ss_quantity), COUNT(*),
        |       MIN(ss_net_paid), MAX(ss_net_paid)
        |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
        |GROUP BY item.i_brand_id
      """.stripMargin
    val globalQ =
      """
        |SELECT COUNT(*), COUNT(ss_quantity), SUM(ss_quantity), AVG(ss_quantity),
        |       SUM(ss_net_paid), SUM(2.5BD), MIN(ss_quantity), MAX(ss_quantity)
        |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
      """.stripMargin

    Seq(true, false).foreach { ansi =>
      val groupedBase = runBaseline(groupedQ, ansi = ansi)
      val globalBase = runBaseline(globalQ, ansi = ansi)
      withPushConf(ansi = ansi) {
        val df = sql(groupedQ)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
        assert(countMergeAggregates(df.queryExecution.optimizedPlan) === 1)
        // COUNT output attributes preserve nullable = false.
        assert(!df.queryExecution.optimizedPlan.schema(5).nullable)
        assert(!df.queryExecution.optimizedPlan.schema(6).nullable)
        checkAnswer(df, groupedBase)

        val dfGlobal = sql(globalQ)
        assert(countPartialAggregates(dfGlobal.queryExecution.optimizedPlan) === 2)
        assert(countMergeAggregates(dfGlobal.queryExecution.optimizedPlan) === 1)
        checkAnswer(dfGlobal, globalBase)

        // Empty global aggregate: COUNT must be 0, SUM/AVG/MIN/MAX must be NULL.
        val dfEmpty = sql(
          """
            |SELECT COUNT(*), COUNT(ss_quantity), SUM(ss_quantity), AVG(ss_quantity),
            |       SUM(ss_net_paid), MIN(ss_quantity), MAX(ss_quantity)
            |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
            |WHERE store_sales.ss_item_sk < 0
          """.stripMargin)
        // Both filtered sides are estimated at 0 rows, so confirm the rule still fires here
        // (rather than this assertion passing vacuously on the un-rewritten base plan) before
        // trusting MergeBuffer's empty-input and COUNT-bug-default results below.
        assert(countPartialAggregates(dfEmpty.queryExecution.optimizedPlan) === 2)
        assert(countMergeAggregates(dfEmpty.queryExecution.optimizedPlan) === 1)
        checkAnswer(dfEmpty, Row(0L, 0L, null, null, null, null, null) :: Nil)
      }
    }
  }

  // Shared fixture for the overflow/TRY_SUM tests below: `t_ovf` has an unmatched overflowing key
  // (999, joined only by `t_dim_match`) and a safe key (1); k = 999 overflows BIGINT and
  // DECIMAL(38, 4), k = 1 stays safe and tests DECIMAL(10, 8).
  private def withOverflowViews(f: => Unit): Unit = {
    withTempView("t_ovf", "t_dim", "t_dim_match") {
      sql(
        s"""
           |SELECT 999 AS k, 1 AS g, ${Long.MaxValue}L AS v,
           |       CAST(9999999999999999999999999999999999.0000 AS DECIMAL(38, 4)) AS d38,
           |       CAST(0.00000001 AS DECIMAL(10, 8)) AS d10
           |UNION ALL SELECT 999, 1, 1L,
           |       CAST(9999999999999999999999999999999999.0000 AS DECIMAL(38, 4)),
           |       CAST(0.00000002 AS DECIMAL(10, 8))
           |UNION ALL SELECT 1, 1, 10L, CAST(12.3400 AS DECIMAL(38, 4)),
           |       CAST(0.00000001 AS DECIMAL(10, 8))
           |UNION ALL SELECT 1, 1, 20L, CAST(56.7800 AS DECIMAL(38, 4)),
           |       CAST(0.00000002 AS DECIMAL(10, 8))
         """.stripMargin).repartition(2).createOrReplaceTempView("t_ovf")
      Seq(1, 1, 1).toDF("k").repartition(2).createOrReplaceTempView("t_dim")
      Seq(1, 999).toDF("k").repartition(2).createOrReplaceTempView("t_dim_match")
      f
    }
  }

  test("Unmatched overflowing key never throws, and scale > 6 is never truncated, in codegen" +
      " or NO_CODEGEN") {
    withOverflowViews {
      val safeQ =
        """
          |SELECT g, SUM(v), SUM(d38), AVG(v), AVG(d38), SUM(d10), AVG(d10)
          |FROM t_ovf JOIN t_dim ON t_ovf.k = t_dim.k
          |GROUP BY g
        """.stripMargin
      val expectedSafe = Row(1, 90L, BigDecimal("207.3600"), 15.0,
        BigDecimal("34.56000000"), BigDecimal("0.00000009"), BigDecimal("0.000000015000"))

      // Unmatched overflowing key (k = 999) never throws in codegen or NO_CODEGEN, and
      // scale > 6 (DECIMAL(10, 8)) is never truncated in ANSI or non-ANSI.
      Seq(true, false).foreach { ansi =>
        withPushConf(ansi = ansi) {
          val df = sql(safeQ)
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
          checkAnswer(df, expectedSafe :: Nil)
        }
      }
      withPushConf(extra = Seq(
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
          SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN")) {
        val df = sql(safeQ)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
        checkAnswer(df, expectedSafe :: Nil)
      }
    }
  }

  test("Matched overflowing key throws identical ANSI ARITHMETIC_OVERFLOW as baseline, in" +
      " codegen and NO_CODEGEN") {
    withOverflowViews {
      // Matched overflowing key (k = 999) throws identical ANSI ARITHMETIC_OVERFLOW as
      // baseline (verified under both codegen and NO_CODEGEN).
      val ovfLongQ = "SELECT g, SUM(v) FROM t_ovf JOIN t_dim_match ON t_ovf.k = t_dim_match.k " +
        "GROUP BY g"
      val ovfDecQ = "SELECT g, SUM(d38) FROM t_ovf JOIN t_dim_match ON t_ovf.k = t_dim_match.k " +
        "GROUP BY g"
      val noCodegen = Seq(
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
        SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN")
      Seq(Nil, noCodegen).foreach { extraConf =>
        val eBase = withPushConf(ratio = -1.0, extra = extraConf) {
          intercept[SparkArithmeticException] { sql(ovfLongQ).collect() }
        }
        withPushConf(extra = extraConf) {
          val dfLong = sql(ovfLongQ)
          assert(countPartialAggregates(dfLong.queryExecution.optimizedPlan) === 2)
          val eLong = intercept[SparkArithmeticException] { dfLong.collect() }
          assert(eLong.getCondition === "ARITHMETIC_OVERFLOW")
          assert(eLong.getCondition === eBase.getCondition)
          assert(eLong.getSqlState === eBase.getSqlState)
          assert(eLong.getMessageParameters === eBase.getMessageParameters)
          // DeferredIntegralSum preserves the original SUM's origin into the deferred overflow
          // expression (baseline's lazy Sum update Add currently carries no QueryContext).
          assert(eLong.getQueryContext.length === 1)
          assert(eLong.getQueryContext.head.fragment() === "SUM(v)")

          val dfDec = sql(ovfDecQ)
          assert(countPartialAggregates(dfDec.queryExecution.optimizedPlan) === 2)
          assert(intercept[SparkArithmeticException](dfDec.collect()).getCondition ===
            "ARITHMETIC_OVERFLOW")
        }
      }
    }
  }

  test("TRY_SUM(bigint) returns NULL and AVG(bigint) stays exact across ANSI and non-ANSI") {
    withOverflowViews {
      val expectedAvg = (Long.MaxValue.toDouble + 1.0 + 10.0 + 20.0) / 4.0
      Seq(true, false).foreach { ansi =>
        withPushConf(ansi = ansi) {
          val df = sql("SELECT g, TRY_SUM(v), AVG(v) FROM t_ovf JOIN t_dim_match " +
            "ON t_ovf.k = t_dim_match.k GROUP BY g")
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
          checkAnswer(df, Row(1, null, expectedAvg) :: Nil)
        }
      }
    }
  }

  test("Empty cross/semi/anti joins and non-binary collation / float -0.0 partial dedup") {
    withTable("empty_l", "empty_r") {
      // Back with Parquet tables so `ConvertToLocalRelation` + `PropagateEmptyRelation` cannot
      // fold `WHERE x = 999` away before `PartialAggregate` rules run.
      sql("CREATE TABLE empty_l(a INT) USING parquet")
      sql("CREATE TABLE empty_r(x INT) USING parquet")
      sql("INSERT INTO empty_l VALUES (1), (1), (2), (3)")
      sql("INSERT INTO empty_r VALUES (10), (20)")

      withTempView("t_col1", "t_col2") {
        sql("SELECT 1 AS k, 'a' COLLATE UTF8_LCASE AS s, -0.0D AS d " +
          "UNION ALL SELECT 1, 'A' COLLATE UTF8_LCASE, 0.0D")
          .repartition(2).createOrReplaceTempView("t_col1")
        Seq(1).toDF("k").repartition(2).createOrReplaceTempView("t_col2")

        withPushConf() {
          // Runtime-empty pruned right side must NOT fabricate rows via 0-key PartialAggregate.
          val crossDf = sql("SELECT DISTINCT empty_l.a FROM empty_l CROSS JOIN " +
            "(SELECT * FROM empty_r WHERE x = 999)")
          val crossJoin = crossDf.queryExecution.optimizedPlan.collectFirst { case j: Join => j }
          assert(crossJoin.exists(j =>
            j.left.isInstanceOf[PartialAggregate] && !j.right.isInstanceOf[PartialAggregate]),
            s"expected surviving Cross join with only left pushed: " +
              s"${crossDf.queryExecution.optimizedPlan}")
          checkAnswer(crossDf, Nil)

          val semiDf = sql("SELECT empty_l.a FROM empty_l LEFT SEMI JOIN " +
            "(SELECT * FROM empty_r WHERE x = 999) ON true")
          val semiJoin = semiDf.queryExecution.optimizedPlan.collectFirst { case j: Join => j }
          assert(semiJoin.exists(j => !j.right.isInstanceOf[PartialAggregate]),
            s"expected surviving LeftSemi join with right unpushed: " +
              s"${semiDf.queryExecution.optimizedPlan}")
          checkAnswer(semiDf, Nil)

          val antiDf = sql("SELECT empty_l.a FROM empty_l LEFT ANTI JOIN " +
            "(SELECT * FROM empty_r WHERE x = 999) ON true")
          val antiJoin = antiDf.queryExecution.optimizedPlan.collectFirst { case j: Join => j }
          assert(antiJoin.exists(j => !j.right.isInstanceOf[PartialAggregate]),
            s"expected surviving LeftAnti join with right unpushed: " +
              s"${antiDf.queryExecution.optimizedPlan}")
          checkAnswer(antiDf, Row(1) :: Row(1) :: Row(2) :: Row(3) :: Nil)

          // Non-binary collation and float -0.0 must not be wrapped by partial dedup.
          val collationDf = sql("SELECT COUNT(DISTINCT ascii(t_col1.s)) FROM t_col1 JOIN t_col2 " +
            "ON t_col1.k = t_col2.k")
          assert(collationDf.queryExecution.optimizedPlan.collectFirst { case j: Join => j }
            .exists(j => !j.left.isInstanceOf[PartialAggregate]))
          checkAnswer(collationDf, Row(2L) :: Nil)

          val floatDf = sql("SELECT DISTINCT CAST(t_col1.d AS STRING) FROM t_col1 JOIN t_col2 " +
            "ON t_col1.k = t_col2.k")
          assert(floatDf.queryExecution.optimizedPlan.collectFirst { case j: Join => j }
            .exists(j => !j.left.isInstanceOf[PartialAggregate]))
          checkAnswer(floatDf, Row("-0.0") :: Row("0.0") :: Nil)
        }
      }
    }
  }

  test("Works with AQE, CombineAdjacentAggregation, MergeSubplans, and Runtime Bloom Filter") {
    val groupByKeyQ =
      """
        |SELECT store_sales.ss_item_sk, SUM(ss_net_paid), COUNT(*)
        |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
        |GROUP BY store_sales.ss_item_sk
      """.stripMargin
    val scalarQ =
      """
        |SELECT
        |  (SELECT SUM(ss_net_paid) FROM store_sales JOIN item
        |     ON store_sales.ss_item_sk = item.i_item_sk),
        |  (SELECT AVG(ss_quantity) FROM store_sales JOIN item
        |     ON store_sales.ss_item_sk = item.i_item_sk)
      """.stripMargin

    val groupByKeyBase = runBaseline(groupByKeyQ,
      extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true"))
    val scalarBase = runBaseline(scalarQ,
      extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true"))
    withPushConf(extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true")) {
      val dfGroupByKey = sql(groupByKeyQ)
      assert(countPartialAggregates(dfGroupByKey.queryExecution.optimizedPlan) === 2)
      checkAnswer(dfGroupByKey, groupByKeyBase)
      checkAnswer(sql(scalarQ), scalarBase)
    }

    // Runtime Bloom Filter sits below PartialAggregate so rows are filtered before hashing.
    withPushConf(extra = Seq(
      SQLConf.RUNTIME_BLOOM_FILTER_ENABLED.key -> "true",
      SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "1")) {
      val dfBf = sql(
        """
          |SELECT item.i_brand_id, SUM(ss_net_paid)
          |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
          |WHERE item.i_brand_id = 10002003
          |GROUP BY item.i_brand_id
        """.stripMargin)
      val pas = dfBf.queryExecution.optimizedPlan.collect { case pa: PartialAggregate => pa }
      assert(pas.nonEmpty && pas.exists(_.child.exists(
        _.expressions.exists(_.exists(_.isInstanceOf[BloomFilterMightContain])))))
      assert(collect(dfBf.queryExecution.executedPlan) {
        case s: SortAggregateExec => s
      }.isEmpty)
      assert(collect(dfBf.queryExecution.executedPlan) {
        case h: HashAggregateExec if h.requiredChildDistributionExpressions.isEmpty => h
      }.nonEmpty)
      checkAnswer(dfBf, Row(10002003, BigDecimal("191.70")) :: Nil)
    }
  }

  test("Subqueries merged by MergeSubplans share a consistently pushed PartialAggregate") {
    // Two sibling non-correlated scalar subqueries computing different aggregates over the same
    // join. `OptimizeSubqueries` eagerly runs this rule on each subquery on its own, long before
    // `MergeSubplans` sees the main plan; this rule skips that early pass (see the `Subquery`
    // check in `apply`) and defers until the main plan's own "Partial Aggregation Optimization"
    // batch, after `MergeSubplans` has already merged both subqueries into one shared computation.
    // Pushing before that merge, independently per subquery, would make the two diverge and
    // leave `MergeSubplans` with nothing left to merge.
    val scalarQ =
      """
        |SELECT
        |  (SELECT SUM(ss_net_paid) FROM store_sales JOIN item
        |     ON store_sales.ss_item_sk = item.i_item_sk),
        |  (SELECT AVG(ss_quantity) FROM store_sales JOIN item
        |     ON store_sales.ss_item_sk = item.i_item_sk)
      """.stripMargin
    val base = runBaseline(scalarQ, extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"))
    withPushConf(extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")) {
      val df = sql(scalarQ)
      val optimized = df.queryExecution.optimizedPlan
      val subqueryPlans = optimized.subqueriesAll
      assert(subqueryPlans.size == 2, s"expected 2 subqueries, found ${subqueryPlans.size}")
      assert(subqueryPlans.exists(_.exists(_.isInstanceOf[PartialAggregate])),
        "MergeSubplans should let the merged subquery share a pushed PartialAggregate")

      val subqueryIds = collectWithSubqueries(df.queryExecution.executedPlan) {
        case s: SubqueryExec => s.id
      }
      val reusedSubqueryIds = collectWithSubqueries(df.queryExecution.executedPlan) {
        case rs: ReusedSubqueryExec => rs.child.id
      }
      assert(subqueryIds.size == 1, "MergeSubplans should merge both subqueries into one")
      assert(reusedSubqueryIds.size == 1, "the merged subquery should be reused, not re-executed")
      checkAnswer(df, base)
    }
  }

  test("A standalone (unmerged) scalar subquery is still pushed by the main plan's pass") {
    // With nothing to merge it with, `MergeSubplans` leaves this lone subquery alone; it must
    // still get pushed by the explicit subquery traversal in the main plan's own batch (see the
    // `Subquery` check in `apply`), not only as a side effect of surviving `MergeSubplans`.
    val scalarQ =
      """
        |SELECT (SELECT SUM(ss_net_paid) FROM store_sales JOIN item
        |   ON store_sales.ss_item_sk = item.i_item_sk)
      """.stripMargin
    val base = runBaseline(scalarQ)
    withPushConf() {
      val df = sql(scalarQ)
      val optimized = df.queryExecution.optimizedPlan
      val subqueryPlans = optimized.subqueriesAll
      assert(subqueryPlans.size == 1, s"expected exactly 1 (unmerged) subquery: $optimized")
      assert(subqueryPlans.head.exists(_.isInstanceOf[PartialAggregate]),
        s"expected the lone subquery to still be pushed: $optimized")
      checkAnswer(df, base)
    }
  }

  test("Edge cases: float -0.0/0.0/NaN, collated keys, null-safe join, First/Last, dup group") {
    withTempView("fp_fact", "fp_dim", "col_fact", "col_dim", "ns_fact", "ns_dim") {
      Seq((-0.0d, -0.0d, 10L), (0.0d, 0.0d, 20L), (Double.NaN, 1.0d, 30L), (1.0d, -0.0d, 40L))
        .toDF("k", "g", "v").repartition(3).createOrReplaceTempView("fp_fact")
      Seq((0.0d, "z"), (Double.NaN, "n"), (1.0d, "o"))
        .toDF("k", "label").repartition(2).createOrReplaceTempView("fp_dim")
      sql("SELECT 'a' COLLATE UTF8_LCASE AS k, 10L AS v " +
        "UNION ALL SELECT 'A' COLLATE UTF8_LCASE AS k, 20L AS v " +
        "UNION ALL SELECT 'b' COLLATE UTF8_LCASE AS k, 5L AS v")
        .repartition(2).createOrReplaceTempView("col_fact")
      sql("SELECT 'A' COLLATE UTF8_LCASE AS k, 1 AS d " +
        "UNION ALL SELECT 'B' COLLATE UTF8_LCASE AS k, 2 AS d")
        .repartition(2).createOrReplaceTempView("col_dim")
      Seq((None: Option[Int], None: Option[Int]), (None, Some(5)), (Some(1), Some(7)),
        (Some(1), Some(7))).toDF("k", "v").repartition(2).createOrReplaceTempView("ns_fact")
      Seq((None: Option[Int], "null_key"), (Some(1), "one"))
        .toDF("k", "label").repartition(2).createOrReplaceTempView("ns_dim")

      val fpQ =
        """
          |SELECT fp_fact.g, CAST(fp_fact.g AS STRING), fp_dim.label, SUM(fp_fact.v)
          |FROM fp_fact JOIN fp_dim ON fp_fact.k = fp_dim.k
          |GROUP BY fp_fact.g, fp_fact.g, fp_dim.label
        """.stripMargin
      val fpBase = runBaseline(fpQ)
      withPushConf() {
        val dfFp = sql(fpQ)
        assert(countPartialAggregates(dfFp.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfFp, fpBase)

        val dfCol = sql("SELECT col_dim.d, SUM(col_fact.v), COUNT(*) FROM col_fact JOIN col_dim " +
          "ON col_fact.k = col_dim.k GROUP BY col_dim.d")
        assert(countPartialAggregates(dfCol.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfCol, Seq(Row(1, 30L, 2L), Row(2, 5L, 1L)))

        val dfNs = sql(
          """
            |SELECT ns_dim.label,
            |       FIRST(ns_fact.v, true), LAST(ns_fact.v, true),
            |       FIRST(ns_fact.v, false), LAST(ns_fact.v, false), COUNT(*)
            |FROM ns_fact JOIN ns_dim ON ns_fact.k <=> ns_dim.k
            |GROUP BY ns_dim.label
          """.stripMargin)
        assert(countPartialAggregates(dfNs.queryExecution.optimizedPlan) === 2)
        val rows = dfNs.collect().map(r => r.getString(0) -> r).toMap
        assert(rows("null_key").getInt(1) === 5 && rows("null_key").getInt(2) === 5)
        assert(rows("null_key").isNullAt(3) || rows("null_key").getInt(3) === 5)
        assert(rows("null_key").isNullAt(4) || rows("null_key").getInt(4) === 5)
        assert(rows("null_key").getLong(5) === 2L)
        assert(rows("one") === Row("one", 7, 7, 7, 7, 2L))
      }
    }
  }

  test("Opposite non-agg side pushdown (Q24a/b pattern) with multiplicity scaling and overflow") {
    withTable("q24_fact", "q24_addr") {
      sql("CREATE TABLE q24_fact(id INT, zip STRING, country STRING, net_paid DECIMAL(7, 2), " +
        "big_dec DECIMAL(38, 4), fine_dec DECIMAL(10, 8), qty BIGINT) USING parquet")
      sql("CREATE TABLE q24_addr(ca_zip STRING, ca_country STRING, ca_state STRING) USING parquet")
      sql(
        """
          |INSERT INTO q24_fact VALUES
          |  (1, '10001', 'US', 10.25, 100.1234, 0.00000003, 5),
          |  (2, '10001', 'US', null,  null,     null,       null),
          |  (3, '20002', 'CA', 20.50, 200.5000, 0.00000007, 10),
          |  (4, '99999', 'ZZ', 1.00,  9999999999999999999999999999999999.0000, 1.00000000,
          |    9223372036854775807)
        """.stripMargin)
      val addrRows = Seq.fill(10)("('10001', 'us', 'NY')") ++ Seq.fill(6)("('20002', 'ca', 'ON')")
      sql(s"INSERT INTO q24_addr VALUES ${addrRows.mkString(", ")}")
      sql("ANALYZE TABLE q24_fact COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE q24_addr COMPUTE STATISTICS FOR ALL COLUMNS")

      val query =
        """
          |SELECT f.id, a.ca_state,
          |       SUM(f.net_paid), AVG(f.net_paid), SUM(f.big_dec), AVG(f.big_dec),
          |       SUM(f.fine_dec),
          |       SUM(f.qty), TRY_SUM(f.qty), AVG(f.qty), COUNT(f.qty), COUNT(*),
          |       MIN(f.qty), MAX(f.qty), FIRST(f.qty, true), LAST(f.qty, true)
          |FROM q24_fact f
          |JOIN q24_addr a ON f.zip = a.ca_zip AND f.country = UPPER(a.ca_country)
          |GROUP BY f.id, a.ca_state
        """.stripMargin

      Seq(true, false).foreach { ansi =>
        val base = runBaseline(query, ansi = ansi)
        Seq(true, false).foreach { wholeStage =>
          withPushConf(ratio = 0.5, ansi = ansi,
            extra = Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> s"$wholeStage")) {
            val df = sql(query)
            val joinNode = df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
            assert(!joinNode.left.isInstanceOf[PartialAggregate])
            assert(joinNode.right.isInstanceOf[PartialAggregate])
            checkAnswer(df, base)
          }
        }
      }

      // Match overflowing row (zip = '99999') with 4 duplicates: sum * 4 throws ANSI overflow.
      sql("INSERT INTO q24_addr VALUES " + Seq.fill(4)("('99999', 'zz', 'XX')").mkString(", "))
      sql("ANALYZE TABLE q24_addr COMPUTE STATISTICS FOR ALL COLUMNS")
      withPushConf(ratio = 0.5) {
        Seq("SUM(f.qty)", "SUM(f.big_dec)").foreach { agg =>
          val df = sql(s"SELECT f.id, a.ca_state, $agg FROM q24_fact f JOIN q24_addr a " +
            "ON f.zip = a.ca_zip AND f.country = UPPER(a.ca_country) GROUP BY f.id, a.ca_state")
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 1)
          assert(intercept[SparkArithmeticException](df.collect()).getCondition ===
            "ARITHMETIC_OVERFLOW")
        }
        val dfTry = sql("SELECT f.id, a.ca_state, TRY_SUM(f.qty) FROM q24_fact f JOIN q24_addr a " +
          "ON f.zip = a.ca_zip AND f.country = UPPER(a.ca_country) GROUP BY f.id, a.ca_state")
        checkAnswer(dfTry, Seq(
          Row(1, "NY", 50L), Row(2, "NY", null), Row(3, "ON", 60L), Row(4, "XX", null)))
      }
    }
  }

  test("Opposite non-agg side pushdown exercises NOT NULL buffer and DOUBLE scaling branches") {
    // Every opposite-side-only case elsewhere in this suite reads nullable columns (a `CREATE
    // TABLE ... NOT NULL` column constraint is tracked as table metadata, not as the resulting
    // relation's attribute nullability, so it does not actually produce a non-nullable attribute;
    // a literal-derived column does), so each `singleRowBufferExprs` branch above only ever runs
    // its nullable (`IsNull`-guarded) half, and `MergeBuffer.scaleBuffer`'s DOUBLE branch is never
    // run with a multiplicity at all. A high word of 0 instead of a sign extension for a negative
    // NOT NULL BIGINT, a wrong NOT NULL decimal buffer, a wrong NOT NULL COUNT shortcut, or a
    // mis-cast DOUBLE scaling would give wrong results here with no other test failing.
    withTempView("nn_fact", "nn_addr", "nn_big") {
      sql(
        """
          |SELECT 1 AS id, '10001' AS zip, CAST(10.25 AS DECIMAL(7, 2)) AS net_paid,
          |       CAST(10.25 AS DECIMAL(20, 2)) AS wide_dec, 5L AS qty, 8.0D AS amt
          |UNION ALL SELECT 2, '10001', CAST(-20.50 AS DECIMAL(7, 2)),
          |       CAST(-20.50 AS DECIMAL(20, 2)), -3L, 4.0D
          |UNION ALL SELECT 3, '20002', CAST(30.75 AS DECIMAL(7, 2)),
          |       CAST(30.75 AS DECIMAL(20, 2)), 7L, 16.0D
        """.stripMargin).repartition(2).createOrReplaceTempView("nn_fact")
      val addrRows = (Seq.fill(10)("'10001'") ++ Seq.fill(6)("'20002'"))
        .map(z => s"SELECT $z AS ca_zip").mkString(" UNION ALL ")
      sql(addrRows).repartition(2).createOrReplaceTempView("nn_addr")
      assert(spark.table("nn_fact").schema.forall(!_.nullable),
        s"expected every nn_fact column to be non-nullable: ${spark.table("nn_fact").schema}")
      // `ANALYZE TABLE ... FOR COLUMNS` requires a cached temp view.
      spark.catalog.cacheTable("nn_fact")
      spark.catalog.cacheTable("nn_addr")
      sql("ANALYZE TABLE nn_fact COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE nn_addr COMPUTE STATISTICS FOR ALL COLUMNS")

      // `wide_dec` (DECIMAL(20, 2)) stays a Decimal Sum/Average (not rewritten to BIGINT/DOUBLE
      // by `DecimalAggregates` like DECIMAL(7, 2)), exercising the non-nullable Decimal
      // single-row buffer branches in `singleRowBufferExprs`.
      val query =
        """
          |SELECT f.id, SUM(f.net_paid), AVG(f.net_paid), SUM(f.wide_dec), AVG(f.wide_dec),
          |       SUM(f.qty), COUNT(f.qty), SUM(f.amt)
          |FROM nn_fact f JOIN nn_addr a ON f.zip = a.ca_zip
          |GROUP BY f.id
        """.stripMargin
      val base = runBaseline(query)
      withPushConf(ratio = 0.5) {
        val df = sql(query)
        val joinNode = df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        assert(!joinNode.left.isInstanceOf[PartialAggregate])
        assert(joinNode.right.isInstanceOf[PartialAggregate])
        checkAnswer(df, base)
      }

      // Under ANSI mode, the query above already fails if a negative NOT NULL BIGINT's high word
      // is left 0 instead of sign-extended to -1, because group 2's -3 is then read as 2^64 - 3,
      // which scaled by m = 10 does not fit in a BIGINT, so the query raises ARITHMETIC_OVERFLOW
      // instead of returning -30; but its correctly scaled values stay within the BIGINT range.
      // This case adds `+6e18` and `-6e18`, each scaled by the same multiplicity `m` (10, from
      // `nn_addr`'s '10001' rows) to values outside that range and merged back together in the
      // same group, which must cancel to 0L without a false intermediate overflow; a plain
      // (non-deferred) baseline SUM overflows on this pattern's running total, so the expected
      // value is asserted directly instead of against `runBaseline`.
      //
      // Filler rows with distinct zips (unmatched by `nn_addr`, so they do not affect the result)
      // keep `zip`'s own NDV high, so `nn_big` itself does not also qualify for pushdown -- this
      // sub-test is specifically about the opposite (`nn_addr`) side's multiplicity scaling.
      val fillerRows = (1 to 8).map(i => s"SELECT 1 AS gid, 'filler$i' AS zip, 1L AS qty")
      sql((Seq(
        "SELECT 1 AS gid, '10001' AS zip, 6000000000000000000L AS qty",
        "SELECT 1, '10001', -6000000000000000000L") ++ fillerRows).mkString(" UNION ALL "))
        .repartition(2).createOrReplaceTempView("nn_big")
      assert(spark.table("nn_big").schema.forall(!_.nullable),
        s"expected every nn_big column to be non-nullable: ${spark.table("nn_big").schema}")
      spark.catalog.cacheTable("nn_big")
      sql("ANALYZE TABLE nn_big COMPUTE STATISTICS FOR ALL COLUMNS")

      withPushConf(ratio = 0.5) {
        val dfBig = sql("SELECT f.gid, SUM(f.qty), TRY_SUM(f.qty) FROM nn_big f " +
          "JOIN nn_addr a ON f.zip = a.ca_zip GROUP BY f.gid")
        val joinNode = dfBig.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        assert(!joinNode.left.isInstanceOf[PartialAggregate])
        assert(joinNode.right.isInstanceOf[PartialAggregate])
        checkAnswer(dfBig, Row(1, 0L, 0L) :: Nil)
      }
    }
  }

  test("Dual-sided pushdown with two-sided aggregates and ReuseExchange canonicalization") {
    withTempView("ds_left", "ds_right") {
      spark.range(0, 300, 1, 6).selectExpr("(id % 10) as k", "(id % 4) as gl",
        "CASE WHEN id % 9 = 0 THEN NULL ELSE cast(id as bigint) END as vl",
        "cast((id % 50) / 100.0 as decimal(7, 2)) as dl").createOrReplaceTempView("ds_left")
      spark.range(0, 200, 1, 4).selectExpr("(id % 10) as k", "(id % 3) as gr",
        "CASE WHEN id % 7 = 0 THEN NULL ELSE cast(id as bigint) END as vr",
        "cast((id % 40) / 100.0 as decimal(10, 8)) as dr").createOrReplaceTempView("ds_right")

      val dualQ =
        """
          |SELECT l.gl, r.gr, SUM(l.vl), SUM(r.vr), AVG(l.vl), AVG(r.vr),
          |       SUM(l.dl), SUM(r.dr), COUNT(l.vl), COUNT(r.vr), COUNT(*),
          |       MIN(l.vl), MAX(r.vr)
          |FROM ds_left l JOIN ds_right r ON l.k = r.k
          |GROUP BY l.gl, r.gr
        """.stripMargin
      val base = runBaseline(dualQ)

      for (aqe <- Seq(true, false); bypass <- Seq(true, false); ansi <- Seq(true, false)) {
        withPushConf(ansi = ansi, extra = Seq(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> s"$aqe",
          SQLConf.BYPASS_PARTIAL_AGGREGATION.key -> s"$bypass")) {
          val df = sql(dualQ)
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
          assert(countMergeAggregates(df.queryExecution.optimizedPlan) === 1)
          checkAnswer(df, base)
        }
      }

      // Identical pushed joins in UNION ALL reuse the PartialAggregate shuffle exchange.
      val reuseQ =
        """
          |SELECT r.gr, SUM(l.vl) FROM ds_left l JOIN ds_right r ON l.k = r.k GROUP BY r.gr
          |UNION ALL
          |SELECT r.gr, SUM(l.vl) FROM ds_left l JOIN ds_right r ON l.k = r.k GROUP BY r.gr
        """.stripMargin
      val reuseBase = runBaseline(reuseQ,
        extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"))
      withPushConf(extra = Seq(
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")) {
        val reuseDf = sql(reuseQ)
        assert(countPartialAggregates(reuseDf.queryExecution.optimizedPlan) === 4)
        assert(collect(reuseDf.queryExecution.executedPlan) {
          case r: ReusedExchangeExec => r
        }.nonEmpty)
        checkAnswer(reuseDf, reuseBase)
      }

      // Differently aggregated UNION ALL branches sharing the same join: pushing each branch's
      // PartialAggregate independently would make the two occurrences of `ds_left`/`ds_right`
      // diverge, so neither branch is pushed -- but the (untouched, identical) join itself still
      // reuses its shuffle exchange.
      val mixedQ =
        """
          |SELECT r.gr, SUM(l.vl) FROM ds_left l JOIN ds_right r ON l.k = r.k GROUP BY r.gr
          |UNION ALL
          |SELECT r.gr, MAX(l.vl) FROM ds_left l JOIN ds_right r ON l.k = r.k GROUP BY r.gr
        """.stripMargin
      val mixedBase = runBaseline(mixedQ,
        extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"))
      withPushConf(extra = Seq(
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")) {
        val mixedDf = sql(mixedQ)
        assert(countPartialAggregates(mixedDf.queryExecution.optimizedPlan) === 0)
        assert(collect(mixedDf.queryExecution.executedPlan) {
          case r: ReusedExchangeExec => r
        }.nonEmpty)
        checkAnswer(mixedDf, mixedBase)
      }
    }
  }

  test("Asymmetric self-join is not pushed inconsistently") {
    withTempView("sj") {
      spark.range(0, 500, 1, 5).selectExpr("(id % 20) as k", "cast(id as bigint) as v")
        .createOrReplaceTempView("sj")

      // `sj` joined to itself: both sides are canonically identical copies. `SUM` on the left
      // occurrence and `MAX` on the right must not be pushed independently -- doing so would wrap
      // the SUM copy in only its SUM buffers and the MAX copy in its MAX buffer plus the count(1)
      // multiplicity that scales the SUM, making the two diverge and breaking `ReuseExchange`.
      val selfJoinQ =
        "SELECT a.k, SUM(a.v), MAX(b.v) FROM sj a JOIN sj b ON a.k = b.k GROUP BY a.k"
      val base = runBaseline(selfJoinQ,
        extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"))
      withPushConf(extra = Seq(
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")) {
        val df = sql(selfJoinQ)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 0)
        assert(collect(df.queryExecution.executedPlan) {
          case r: ReusedExchangeExec => r
        }.nonEmpty)
        checkAnswer(df, base)
      }
    }
  }

  test("128-bit DeferredIntegralSum prevents false intermediate overflow on cancelling sums") {
    withTempView("c128_fact", "c128_dim") {
      Seq(
        (1, 1, Long.MaxValue), (1, 1, 1L), (2, 1, -1L),
        (3, 2, Long.MinValue), (3, 2, -1L), (4, 2, 1L),
        (5, 3, Long.MaxValue), (6, 3, Long.MinValue)
      ).toDF("k", "g", "v").repartition(2).createOrReplaceTempView("c128_fact")
      Seq((1, 1), (2, 1), (3, 1), (4, 1), (5, 1), (5, 1), (6, 1), (6, 1))
        .toDF("k", "d").repartition(2).createOrReplaceTempView("c128_dim")

      Seq(true, false).foreach { wholeStage =>
        withPushConf(extra = Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> s"$wholeStage")) {
          val df = sql("SELECT f.g, SUM(f.v), TRY_SUM(f.v) FROM c128_fact f JOIN c128_dim d " +
            "ON f.k = d.k GROUP BY f.g")
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
          assert(collect(df.queryExecution.executedPlan) {
            case s: SortAggregateExec => s
          }.isEmpty)
          checkAnswer(df, Seq(
            Row(1, Long.MaxValue, Long.MaxValue),
            Row(2, Long.MinValue, Long.MinValue),
            Row(3, -2L, -2L)))
        }
      }

      // Opposite-side-only pushdown (m = 4): (+6e18) * 4 + (-6e18) * 4 cancels cleanly to 0L.
      withTable("opp_c128_fact", "opp_c128_dim") {
        sql("CREATE TABLE opp_c128_fact(k INT, g INT, v BIGINT) USING parquet")
        sql("CREATE TABLE opp_c128_dim(k INT, label STRING) USING parquet")
        sql("INSERT INTO opp_c128_fact VALUES (1, 1, 6000000000000000000), " +
          "(2, 1, -6000000000000000000)")
        sql("INSERT INTO opp_c128_dim VALUES " +
          (Seq.fill(4)("(1, 'a')") ++ Seq.fill(4)("(2, 'a')")).mkString(", "))
        sql("ANALYZE TABLE opp_c128_fact COMPUTE STATISTICS FOR ALL COLUMNS")
        sql("ANALYZE TABLE opp_c128_dim COMPUTE STATISTICS FOR ALL COLUMNS")

        Seq(true, false).foreach { wholeStage =>
          withPushConf(ratio = 0.5,
            extra = Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> s"$wholeStage")) {
            val df = sql("SELECT f.g, d.label, SUM(f.v), TRY_SUM(f.v) FROM opp_c128_fact f " +
              "JOIN opp_c128_dim d ON f.k = d.k GROUP BY f.g, d.label")
            val joinNode = df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
            assert(!joinNode.left.isInstanceOf[PartialAggregate])
            assert(joinNode.right.isInstanceOf[PartialAggregate])
            checkAnswer(df, Row(1, "a", 0L, 0L) :: Nil)
          }
        }
      }

      // Genuine negative overflow (Long.MinValue - 1) still overflows in ANSI & TRY_SUM.
      withPushConf() {
        val dfNegOvf = sql(s"SELECT d.k, SUM(f.v) FROM VALUES (1, ${Long.MinValue}), (1, -1L) " +
          "AS f(k, v) JOIN VALUES (1), (1) AS d(k) ON f.k = d.k GROUP BY d.k")
        assert(countPartialAggregates(dfNegOvf.queryExecution.optimizedPlan) === 2)
        assert(intercept[SparkArithmeticException](dfNegOvf.collect()).getCondition ===
          "ARITHMETIC_OVERFLOW")

        val dfNegTry = sql(s"SELECT d.k, TRY_SUM(f.v) FROM VALUES (1, ${Long.MinValue}), " +
          "(1, -1L) AS f(k, v) JOIN VALUES (1), (1) AS d(k) ON f.k = d.k GROUP BY d.k")
        checkAnswer(dfNegTry, Row(1, null) :: Nil)
      }
    }
  }

  test("Correlated scalar subquery COUNT and CTE self-join") {
    withTempView("sq_outer", "sq_a", "sq_b") {
      Seq(1, 999).toDF("k").repartition(2).createOrReplaceTempView("sq_outer")
      Seq((1, 1, 10L), (1, 1, 20L)).toDF("k", "g", "v").repartition(2)
        .createOrReplaceTempView("sq_a")
      Seq((1, 100), (1, 100)).toDF("k", "d").repartition(2).createOrReplaceTempView("sq_b")

      // 1. Correlated scalar subquery COUNT bug: unmatched outer row (999) must yield 0, not NULL.
      // Disable nullability validation here because pre-existing RewriteCorrelatedScalarSubquery
      // does not widen aggValRef nullability across its LeftOuter join.
      Seq("false", "true").foreach { preventFolding =>
        withPushConf(extra = Seq(
          SQLConf.PLAN_CHANGE_VALIDATION_NULLABILITY.key -> "false",
          SQLConf.DECORRELATE_SUBQUERY_PREVENT_CONSTANT_FOLDING_FOR_COUNT_BUG.key ->
            preventFolding)) {
          val df = sql("SELECT o.k, (SELECT COUNT(*) FROM sq_a JOIN sq_b ON sq_a.k = sq_b.k " +
            "WHERE sq_a.g = o.k) AS cnt FROM sq_outer o")
          // Confirm the rule actually fires (rather than this assertion passing vacuously on the
          // un-rewritten base plan) before trusting the COUNT-bug-default (0, not NULL) result.
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
          assert(countMergeAggregates(df.queryExecution.optimizedPlan) === 1)
          checkAnswer(df, Seq(Row(1, 4L), Row(999, 0L)))
        }
      }

      // 2. This CTE is deterministic and not MATERIALIZED, so the early Inline CTE batch inlines
      //    it before this rule creates any PartialAggregate: each inlined copy is independently
      //    pushed and gets fresh buffer IDs on its own, never reaching DeduplicateRelations's
      //    PartialAggregate case (see case 3 below for that).
      withPushConf() {
        val dfCte = sql(
          """
            |WITH c AS (
            |  SELECT sq_a.g, SUM(sq_a.v) AS s, COUNT(*) AS cnt
            |  FROM sq_a JOIN sq_b ON sq_a.k = sq_b.k GROUP BY sq_a.g
            |)
            |SELECT c1.g, c1.s, c2.s, c1.cnt + c2.cnt FROM c c1 JOIN c c2 ON c1.g = c2.g
          """.stripMargin)
        assert(countPartialAggregates(dfCte.queryExecution.optimizedPlan) >= 2)
        checkAnswer(dfCte, Row(1, 60L, 60L, 8L) :: Nil)
      }

      // 3. A MATERIALIZED CTE is never inlined: ReplaceCTERefWithRepartition resolves its second
      //    reference via DeduplicateRelations.deduplicateRight, which copies the (already pushed)
      //    CTE body verbatim -- exercising the PartialAggregate case that renews bufferAttributes
      //    exprIds so the two copies of the same PartialAggregate do not collide.
      withPushConf() {
        val dfCteMat = sql(
          """
            |WITH c AS MATERIALIZED (
            |  SELECT sq_a.g, SUM(sq_a.v) AS s, COUNT(*) AS cnt
            |  FROM sq_a JOIN sq_b ON sq_a.k = sq_b.k GROUP BY sq_a.g
            |)
            |SELECT c1.g, c1.s, c2.s, c1.cnt + c2.cnt FROM c c1 JOIN c c2 ON c1.g = c2.g
          """.stripMargin)
        val partialAggs = dfCteMat.queryExecution.optimizedPlan.collect {
          case pa: PartialAggregate => pa
        }
        assert(partialAggs.size === 4, s"expected 4 PartialAggregates, found $partialAggs")
        val bufferIdSets = partialAggs.map(_.bufferAttributes.map(_.exprId).toSet)
        assert(bufferIdSets.distinct.size == bufferIdSets.size,
          s"MATERIALIZED CTE copies must not share PartialAggregate buffer attribute IDs:" +
            s" $bufferIdSets")
        checkAnswer(dfCteMat, Row(1, 60L, 60L, 8L) :: Nil)
      }
    }
  }

  test("AVG(DECIMAL) overflow, non-ANSI BIGINT wrap, COUNT(a,b), SortAgg, wide 25 SUMs, semi") {
    withTempView("ex_fact", "ex_dim") {
      sql(
        s"""
           |SELECT 1 AS k, 1 AS g, 'z' AS s, 1 AS a, CAST(NULL AS INT) AS b,
           |       ${Long.MaxValue}L AS v,
           |       CAST(6000000000000000000000000000000000.0000 AS DECIMAL(38, 4)) AS d38
           |UNION ALL SELECT 1, 1, 'a', 2, 3, 5L,
           |       CAST(6000000000000000000000000000000000.0000 AS DECIMAL(38, 4))
           |UNION ALL SELECT 2, 2, 'm', 4, 5, 10L, CAST(100.2500 AS DECIMAL(38, 4))
         """.stripMargin).repartition(2).createOrReplaceTempView("ex_fact")
      Seq((1, 10), (1, 10), (2, 20), (2, 20))
        .toDF("k", "d").repartition(2).createOrReplaceTempView("ex_dim")

      // 1. AVG(DECIMAL(38, 4)) overflow with multiplicity m = 2: ANSI throws, non-ANSI & TRY null.
      val avgDecQ = "SELECT d.d, AVG(f.d38), TRY_AVG(f.d38) FROM ex_fact f JOIN ex_dim d " +
        "ON f.k = d.k GROUP BY d.d"
      withPushConf() {
        val dfAnsi = sql(avgDecQ)
        assert(countPartialAggregates(dfAnsi.queryExecution.optimizedPlan) === 2)
        assert(intercept[SparkArithmeticException](dfAnsi.collect()).getCondition ===
          "ARITHMETIC_OVERFLOW")

        val dfTryAnsi = sql("SELECT d.d, TRY_AVG(f.d38) FROM ex_fact f JOIN ex_dim d " +
          "ON f.k = d.k GROUP BY d.d")
        assert(countPartialAggregates(dfTryAnsi.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfTryAnsi, Seq(Row(10, null), Row(20, BigDecimal("100.25000000"))))
      }
      withPushConf(ansi = false) {
        checkAnswer(sql(avgDecQ), Seq(
          Row(10, null, null), Row(20, BigDecimal("100.25000000"), BigDecimal("100.25000000"))))
      }

      // 2. Non-ANSI BIGINT wrap + multi-col COUNT(a, b) + MIN(string) forcing SortAgg on merge
      //    while avoiding SortAggregateExec fallback below the join on the left side.
      val mixedQ = "SELECT d.d, SUM(f.v), COUNT(f.a, f.b), MIN(f.s) FROM ex_fact f JOIN ex_dim d " +
        "ON f.k = d.k GROUP BY d.d"
      val mixedBase = runBaseline(mixedQ, ansi = false)
      withPushConf(ansi = false) {
        val dfMixed = sql(mixedQ)
        val joinNode = dfMixed.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        assert(!joinNode.left.isInstanceOf[PartialAggregate])
        assert(joinNode.right.isInstanceOf[PartialAggregate])
        checkAnswer(dfMixed, mixedBase)
        assert(collect(dfMixed.queryExecution.executedPlan) {
          case s: SortAggregateExec => s
        }.nonEmpty)
        assert(collect(dfMixed.queryExecution.executedPlan) {
          case j: BaseJoinExec => collect(j) { case s: SortAggregateExec => s }
        }.flatten.isEmpty)
      }

      // 3. Wide 25-SUM WSCG stress test with multiplicity (scale128 + add128).
      val sumCols = (1 to 25).map(i => s"SUM(CASE WHEN f.a >= $i THEN f.v ELSE 0L END) AS s$i")
      val wideQ = s"SELECT d.d, ${sumCols.mkString(", ")} FROM ex_fact f JOIN ex_dim d " +
        "ON f.k = d.k WHERE f.k = 2 GROUP BY d.d"
      val wideBase = runBaseline(wideQ)
      withPushConf(extra = Seq(
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY")) {
        val dfWide = sql(wideQ)
        assert(countPartialAggregates(dfWide.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfWide, wideBase)
      }

      // 4. End-to-end DeduplicateRightSideOfLeftSemiAntiJoin (with NULLs and CBO gating).
      withTable("semi_l", "semi_r") {
        sql("CREATE TABLE semi_l(k INT, v INT) USING parquet")
        sql("CREATE TABLE semi_r(k INT) USING parquet")
        sql("INSERT INTO semi_l VALUES (1, 10), (2, 20), (3, 30), (null, 40)")
        sql("INSERT INTO semi_r VALUES (1), (1), (1), (1), (2), (2), (2), (2), (null), (null)")
        sql("ANALYZE TABLE semi_l COMPUTE STATISTICS FOR ALL COLUMNS")
        sql("ANALYZE TABLE semi_r COMPUTE STATISTICS FOR ALL COLUMNS")
        withPushConf(ratio = 0.5) {
          val semiDf = sql("SELECT l.k, l.v FROM semi_l l LEFT SEMI JOIN semi_r r ON l.k = r.k")
          assert(countPartialAggregates(semiDf.queryExecution.optimizedPlan) === 1)
          checkAnswer(semiDf, Seq(Row(1, 10), Row(2, 20)))

          val antiDf = sql("SELECT l.k, l.v FROM semi_l l LEFT ANTI JOIN semi_r r ON l.k = r.k")
          assert(countPartialAggregates(antiDf.queryExecution.optimizedPlan) === 1)
          checkAnswer(antiDf, Seq(Row(3, 30), Row(null, 40)))
        }
      }
    }
  }

  test("ANSI overflow-free arithmetic pushdown (Q23/Q11/Q4) and unsafe expression rejection") {
    withTable("arith_fact", "arith_dim") {
      sql("CREATE TABLE arith_fact(k INT, qty INT, price DECIMAL(7, 2), cost DECIMAL(7, 2), " +
        "disc DECIMAL(7, 2), dbl DOUBLE, big38 DECIMAL(38, 0), big20 DECIMAL(20, 0), " +
        "s STRING) USING parquet")
      sql("CREATE TABLE arith_dim(k INT) USING parquet")
      sql(
        s"""
           |INSERT INTO arith_fact VALUES
           |  (1, 3, 10.50, 4.00, 1.25, 8.0, 100, 100, 'b'),
           |  (1, 5, 20.00, 7.50, 2.50, 4.0, 200, 200, 'a'),
           |  (1, NULL, 15.00, 5.00, 1.00, NULL, 50, 50, NULL),
           |  -- Unmatched key k = 999 has values that overflow ANSI +, *, / and INT * INT.
           |  (999, ${Int.MaxValue}, 99999.99, 99999.99, 99999.99, 1.0,
           |   99999999999999999999999999999999999999, 99999999999999999999, 'z')
         """.stripMargin)
      sql("INSERT INTO arith_dim VALUES (1), (2), (3), (4)")
      sql("ANALYZE TABLE arith_fact COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE arith_dim COMPUTE STATISTICS FOR ALL COLUMNS")

      val safeQ =
        """
          |SELECT d.k, SUM(f.qty * f.price), SUM(f.price - f.disc),
          |       SUM(f.price + f.cost + f.disc),
          |       SUM((((f.price - f.cost) - f.disc) + f.price) / 2), SUM(f.dbl / 2.0)
          |FROM arith_fact f JOIN arith_dim d ON f.k = d.k
          |GROUP BY d.k
        """.stripMargin
      Seq(true, false).foreach { ansi =>
        val base = runBaseline(safeQ, ansi = ansi)
        withPushConf(ratio = 0.5, ansi = ansi) {
          val df = sql(safeQ)
          val joinNode = df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
          assert(joinNode.left.isInstanceOf[PartialAggregate])
          assert(!joinNode.right.isInstanceOf[PartialAggregate])
          checkAnswer(df, base)
        }
      }

      // Standalone MIN(string) on Parquet tables with CBO stats must not push down: its buffer
      // (StringType) is not hash-aggregatable, so supportsHashForSide rejects the push to avoid
      // a SortAggregateExec fallback below the join (arith_fact shrinks at ratio = 0.5 as above).
      withPushConf(ratio = 0.5) {
        val dfMinStr = sql("SELECT d.k, MIN(f.s) FROM arith_fact f JOIN arith_dim d " +
          "ON f.k = d.k GROUP BY d.k")
        assert(countPartialAggregates(dfMinStr.queryExecution.optimizedPlan) === 0)
        checkAnswer(dfMinStr, Row(1, "a") :: Nil)
      }

      // Unsafe expressions on unmatched key (k = 999) must NOT push left side under ANSI mode.
      val unsafeExprs = Seq(
        "SUM(f.big38 + f.big38)",
        "SUM(f.big20 * f.big20)",
        "SUM(CASE WHEN f.k = 999 THEN 1 / 0 ELSE f.dbl END)",
        "SUM(CASE WHEN f.k = 999 THEN f.dbl / -0.0 ELSE f.dbl END)",
        "SUM(CASE WHEN f.k = 999 THEN raise_error('boom') ELSE f.dbl END)")
      withPushConf(ratio = 0.5) {
        unsafeExprs.foreach { aggExpr =>
          val q = s"SELECT d.k, $aggExpr FROM arith_fact f JOIN arith_dim d ON f.k = d.k " +
            "GROUP BY d.k"
          val base = runBaseline(q)
          val df = sql(q)
          val joinNode = df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
          assert(!joinNode.left.isInstanceOf[PartialAggregate], s"Unexpected push for $aggExpr")
          checkAnswer(df, base)
        }
      }

      // Unconditional throwing / zero-ref throwing expressions on empty inner join must not push
      // even at ratio = 1.0 (both sides non-empty before join so a wrong push would throw).
      withPushConf(ratio = 1.0) {
        val dfDiv0 = sql("SELECT d.k, SUM(f.price / 0) FROM arith_fact f " +
          "JOIN VALUES (2), (3) AS d(k) ON f.k = d.k GROUP BY d.k")
        assert(dfDiv0.queryExecution.optimizedPlan.collectFirst { case j: Join => j }
          .exists(j => !j.left.isInstanceOf[PartialAggregate]))
        checkAnswer(dfDiv0, Nil)

        Seq("COUNT(raise_error('boom'))", "COUNT(assert_true(false))").foreach { aggExpr =>
          val df = sql(s"SELECT d.k, $aggExpr FROM arith_fact f " +
            "JOIN VALUES (2), (3) AS d(k) ON f.k = d.k GROUP BY d.k")
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 0)
          checkAnswer(df, Nil)
        }
      }
    }
  }

  test("GROUP BY expression of the pushed side returns correct results end-to-end") {
    // `PullOutGroupingExpressions` aliases `CAST(item.i_brand_id AS STRING)` in a `Project`
    // between the `Join` and the `Aggregate`; `item` (one of the pushed sides here) must still
    // evaluate that CAST below its `PartialAggregate` and group by it there for the end-to-end
    // result to match the baseline, not just for the catalyst-level plan shape to look right.
    val q =
      """
        |SELECT CAST(item.i_brand_id AS STRING), SUM(ss_net_paid)
        |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
        |GROUP BY CAST(item.i_brand_id AS STRING)
      """.stripMargin
    val base = runBaseline(q)
    withPushConf() {
      val df = sql(q)
      assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
      assert(df.queryExecution.optimizedPlan.collect { case pa: PartialAggregate => pa }
        .exists(_.exists(_.expressions.exists(_.exists(_.isInstanceOf[Cast])))),
        s"expected CAST(i_brand_id AS STRING) evaluated below a PartialAggregate:" +
          s" ${df.queryExecution.optimizedPlan}")
      checkAnswer(df, base)
    }
  }

  private def assertReusedDppBroadcast(df: DataFrame, aqe: Boolean): Unit = {
    // Under AQE, the executed plan only reaches its final shape -- with the DPP subquery
    // resolved to a reused broadcast rather than left as `SubqueryAdaptiveBroadcast` -- once
    // the query has actually run.
    df.collect()
    val plan = df.queryExecution.executedPlan
    val dpExprs = collect(plan) {
      case s: FileSourceScanExec => s.partitionFilters.collect {
        case d: DynamicPruningExpression => d.child
      }
    }.flatten
    val broadcastSubqueries = dpExprs.collect {
      case InSubqueryExec(_, b: SubqueryBroadcastExec, _, _, _, _) => b
    }
    assert(broadcastSubqueries.nonEmpty,
      s"expected a DPP filter reusing a broadcast exchange (aqe=$aqe):\n$plan")
    broadcastSubqueries.foreach { s =>
      val reused = s.child match {
        case _: ReusedExchangeExec => true
        case BroadcastQueryStageExec(_, _: ReusedExchangeExec, _) => true
        case b: BroadcastExchangeLike =>
          plan.exists {
            case ReusedExchangeExec(_, e) => e eq b
            case _ => false
          }
        case a: AdaptiveSparkPlanExec =>
          collectFirst(a) { case bqs: BroadcastQueryStageExec => bqs }.exists { bqs =>
            find(plan) {
              case ReusedExchangeExec(_, e) => e eq bqs.broadcast
              case b: BroadcastExchangeLike => b eq bqs.broadcast
              case _ => false
            }.isDefined
          }
        case _ => false
      }
      assert(reused,
        s"expected the DPP filter's broadcast exchange to be reused (aqe=$aqe):\n$s\nin\n$plan")
    }
  }

  test("Dynamic partition pruning's broadcast reuse survives end-to-end, under AQE on and off") {
    withTable("dpp_fact", "dpp_dim", "dpp_r", "dpp_q") {
      // `dpp_fact` (500 rows, 10 partitions on `store_id`) joins `dpp_dim`, which duplicates each
      // `store_id` 15x (150 rows total; 30 rows after filtering to `region = 'r0'` across 2 of 10
      // partitions). CBO estimates `500 * 30 / 10 = 1500 > max(500, 30) * 2 = 1000`, so the
      // broadcast join expands past 2x and passes `isSupportedJoin`. Asserting `joinNode.left` IS
      // pushed proves the rule fired on this join, while `!joinNode.right` + `SubqueryBroadcast`
      // proves DPP protection kept the broadcast build side unwrapped and reusable end-to-end.
      val pad = "x" * 200
      val dimPad = "y" * 500
      val factRows = (0 until 10).flatMap(s =>
        (0 until 50).map(i => (s * 50 + i, s, (i + 1).toLong, s"$pad$i")))
      factRows.toDF("id", "store_id", "v", "comment")
        .write.partitionBy("store_id").format("parquet").saveAsTable("dpp_fact")
      val dimRows = (0 until 10).flatMap(s => Seq.fill(15)((s, s"r${s / 2}", s / 2, dimPad)))
      dimRows.toDF("store_id", "region", "region_id", "dim_pad")
        .write.format("parquet").saveAsTable("dpp_dim")
      (0 until 40).map(i => (i % 5, (i % 3) - 1)).toDF("k", "v")
        .write.format("parquet").saveAsTable("dpp_r")
      (0 until 20).map(i => (i % 5)).toDF("k")
        .write.format("parquet").saveAsTable("dpp_q")
      Seq("dpp_fact", "dpp_dim", "dpp_r", "dpp_q").foreach { t =>
        sql(s"ANALYZE TABLE $t COMPUTE STATISTICS FOR ALL COLUMNS")
      }

      val query =
        """
          |SELECT dim.region, SUM(fact.v)
          |FROM dpp_fact fact JOIN dpp_dim dim ON fact.store_id = dim.store_id
          |WHERE dim.region = 'r0'
          |GROUP BY dim.region
        """.stripMargin
      val base = runBaseline(query)

      // Subquery inside a DPP-protected broadcast build side must not be rewritten.
      val subInBuildQ =
        """
          |SELECT fact.v
          |FROM dpp_fact fact JOIN dpp_dim dim ON fact.store_id = dim.store_id
          |WHERE dim.region_id = (
          |  SELECT MAX(r.v) FROM dpp_r r JOIN dpp_q q ON r.k = q.k
          |)
        """.stripMargin
      val subInBuildBase = runBaseline(subInBuildQ)

      // Unpushed DPP-protected build side under COUNT(non_nullable, nullable) where the
      // non-nullable column (`nn_id`) is referenced nowhere else must NOT be pruned by
      // post-rewrite cleanup, or DPP broadcast reuse would be dropped.
      val dppCountQ =
        """
          |SELECT d.region, SUM(fact.v), COUNT(d.nn_id, d.region_id)
          |FROM dpp_fact fact
          |JOIN (SELECT store_id, region, COALESCE(region_id, 0) AS nn_id, region_id
          |      FROM dpp_dim WHERE region = 'r0') d
          |  ON fact.store_id = d.store_id
          |GROUP BY d.region
        """.stripMargin
      val dppCountBase = runBaseline(dppCountQ)

      Seq(true, false).foreach { aqe =>
        withPushConf(broadcastThreshold = 10L * 1024 * 1024,
            extra = Seq(
              SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
              SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> s"$aqe")) {
          val df = sql(query)
          val joinNode = df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
          assert(joinNode.left.isInstanceOf[PartialAggregate],
            s"expected rule to fire on expanding broadcast join (aqe=$aqe):" +
              s" ${df.queryExecution.optimizedPlan}")
          assert(!joinNode.right.isInstanceOf[PartialAggregate],
            s"DPP-protected broadcast build side must not be wrapped (aqe=$aqe):" +
              s" ${df.queryExecution.optimizedPlan}")
          assertReusedDppBroadcast(df, aqe)
          checkAnswer(df, base)

          val dfSubBuild = sql(subInBuildQ)
          assert(dfSubBuild.queryExecution.optimizedPlan.subqueriesAll
            .forall(p => countPartialAggregates(p) === 0),
            s"subquery inside DPP build side must stay unpushed (aqe=$aqe):" +
              s" ${dfSubBuild.queryExecution.optimizedPlan}")
          assertReusedDppBroadcast(dfSubBuild, aqe)
          checkAnswer(dfSubBuild, subInBuildBase)

          val dfDppCount = sql(dppCountQ)
          val countJoin =
            dfDppCount.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
          assert(countJoin.left.isInstanceOf[PartialAggregate])
          assert(!countJoin.right.isInstanceOf[PartialAggregate])
          assertReusedDppBroadcast(dfDppCount, aqe)
          checkAnswer(dfDppCount, dppCountBase)
        }
      }

      // Build-side flip protection: `dpp_fact` carries a 200-byte `comment` column (~110 KB >
      // 30 KB threshold), while filtered `dpp_dim` keeping `dim_pad` is ~16 KB (< 30 KB). Pushing
      // `COUNT(comment)` narrows `dpp_fact` to ~10 KB (< 16 KB), which would flip BHJ build side
      // from `dpp_dim` to `dpp_fact` and drop DPP. Verify the rewrite is rejected, `dpp_dim` stays
      // the broadcast build side, and DPP broadcast reuse survives under both AQE on and off.
      val wideFlipQ =
        """
          |SELECT dim.region, dim.dim_pad, COUNT(fact.comment)
          |FROM dpp_fact fact JOIN dpp_dim dim ON fact.store_id = dim.store_id
          |WHERE dim.region = 'r0'
          |GROUP BY dim.region, dim.dim_pad
        """.stripMargin
      val wideFlipBase = runBaseline(wideFlipQ)
      Seq(true, false).foreach { aqe =>
        withPushConf(broadcastThreshold = 30L * 1024,
            extra = Seq(
              SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
              SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> s"$aqe")) {
          val dfFlip = sql(wideFlipQ)
          assert(countPartialAggregates(dfFlip.queryExecution.optimizedPlan) === 0,
            s"expected push flipping DPP build side to be rejected (aqe=$aqe):" +
              s" ${dfFlip.queryExecution.optimizedPlan}")
          assertReusedDppBroadcast(dfFlip, aqe)
          checkAnswer(dfFlip, wideFlipBase)
        }
      }
    }
  }

  test("Exchange reuse with nested CTE, Window, bypassed agg, residual predicate & all-DISTINCT") {
    withTempView("ex_f", "ex_d", "ex_e") {
      // Use non-nullable join keys (`coalesce(...)`) so `InferFiltersFromConstraints` does not
      // add `isnotnull(k)` only to the join copy and break baseline exchange reuse with Window /
      // bypassed Aggregate.
      spark.range(0, 200, 1, 4)
        .selectExpr("coalesce(cast(id % 10 as int), 0) as k", "cast(id % 5 as int) as g",
          "coalesce(cast(id % 4 as int), 0) as h", "cast(id as bigint) as v")
        .createOrReplaceTempView("ex_f")
      spark.range(0, 40, 1, 2)
        .selectExpr("coalesce(cast(id % 10 as int), 0) as k", "cast(id % 5 as int) as g")
        .createOrReplaceTempView("ex_d")
      spark.range(0, 20, 1, 2)
        .selectExpr("coalesce(cast(id % 4 as int), 0) as h", "cast(id % 2 as int) as x")
        .createOrReplaceTempView("ex_e")

      // 1. Nested repeated CTE with HAVING under SUM vs MAX in UNION ALL: neither the CTE body
      //    nor its inner join is pushed, preserving ReusedExchangeExec above the CTE.
      val nestedCteQ =
        """
          |WITH c AS (
          |  SELECT f.g, f.h, SUM(f.v) AS s
          |  FROM ex_f f JOIN ex_d d ON f.k = d.k
          |  GROUP BY f.g, f.h HAVING SUM(f.v) > 0
          |)
          |SELECT e.x, SUM(c.s) FROM c JOIN ex_e e ON c.h = e.h GROUP BY e.x
          |UNION ALL
          |SELECT e.x, MAX(c.s) FROM c JOIN ex_e e ON c.h = e.h GROUP BY e.x
        """.stripMargin
      val nestedBase = runBaseline(nestedCteQ,
        extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"))
      withPushConf(extra = Seq(
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")) {
        val df = sql(nestedCteQ)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 0)
        assert(collect(df.queryExecution.executedPlan) {
          case r: ReusedExchangeExec => r
        }.nonEmpty)
        checkAnswer(df, nestedBase)
      }

      // 2. Join input shared with a Window partitioned by the same join key preserves reuse.
      val winQ =
        """
          |SELECT d.g, SUM(f.v) FROM ex_f f JOIN ex_d d ON f.k = d.k GROUP BY d.g
          |UNION ALL
          |SELECT f.k, SUM(f.v) OVER (PARTITION BY f.k) FROM ex_f f
        """.stripMargin
      val winBase = runBaseline(winQ,
        extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"))
      withPushConf(extra = Seq(
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")) {
        val df = sql(winQ)
        val joinNode = df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        assert(!joinNode.left.isInstanceOf[PartialAggregate])
        assert(collect(df.queryExecution.executedPlan) {
          case r: ReusedExchangeExec => r
        }.nonEmpty)
        checkAnswer(df, winBase)
      }

      // 3. Join input shared with a bypassed grouped Aggregate on the same key preserves reuse.
      val bypassQ =
        """
          |SELECT d.g, SUM(f.v) FROM ex_f f JOIN ex_d d ON f.k = d.k GROUP BY d.g
          |UNION ALL
          |SELECT f.k, SUM(f.v) FROM ex_f f GROUP BY f.k
        """.stripMargin
      val bypassExtra = Seq(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.BYPASS_PARTIAL_AGGREGATION.key -> "true")
      val bypassBase = runBaseline(bypassQ, extra = bypassExtra)
      withPushConf(extra = Seq(SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") ++ bypassExtra) {
        val df = sql(bypassQ)
        val joinNode = df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        assert(!joinNode.left.isInstanceOf[PartialAggregate])
        assert(collect(df.queryExecution.executedPlan) {
          case r: ReusedExchangeExec => r
        }.nonEmpty)
        checkAnswer(df, bypassBase)
      }

      // 4. Residual cross-side predicate is left unpushed and matches baseline; all-DISTINCT
      //    COUNT(DISTINCT) deduplicates eligible join children and matches baseline.
      val residualQ =
        "SELECT d.g, SUM(f.v) FROM ex_f f JOIN ex_d d ON f.k = d.k AND f.g > d.g GROUP BY d.g"
      val residualBase = runBaseline(residualQ)
      val distinctQ =
        "SELECT d.g, COUNT(DISTINCT f.h) FROM ex_f f JOIN ex_d d ON f.k = d.k GROUP BY d.g"
      val distinctBase = runBaseline(distinctQ)
      withPushConf() {
        val dfRes = sql(residualQ)
        assert(countPartialAggregates(dfRes.queryExecution.optimizedPlan) === 0)
        checkAnswer(dfRes, residualBase)

        val dfDist = sql(distinctQ)
        assert(countPartialAggregates(dfDist.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfDist, distinctBase)
      }
    }
  }

  test("ANSI side-projection no-throw guard, unpushed COUNT overflow, subquery semi & NOT IN") {
    // 1. ANSI GROUP BY of a throwing cast on the pushed side must not fail on unmatched rows,
    //    while a non-throwing TRY_CAST over the exact same column `(d.k, d.s)` still pushes
    //    (proving `grp_dim`'s CBO ratio clears the 0.5 threshold and the no-throw guard is what
    //    blocked the throwing cast).
    withTable("grp_fact", "grp_dim") {
      sql("CREATE TABLE grp_fact(k INT, v INT) USING parquet")
      sql("CREATE TABLE grp_dim(k INT, s STRING) USING parquet")
      sql("INSERT INTO grp_fact VALUES (1, 10), (1, 20), (2, 30)")
      sql(
        """
          |INSERT INTO grp_dim VALUES
          |  (1, '100'), (1, '100'), (1, '100'), (1, '100'), (1, '100'), (1, '100'),
          |  (2, '200'), (2, '200'), (2, '200'), (2, '200'), (2, '200'), (2, '200'),
          |  (999, 'not_a_number'), (999, 'not_a_number')
        """.stripMargin)
      sql("ANALYZE TABLE grp_fact COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE grp_dim COMPUTE STATISTICS FOR ALL COLUMNS")

      val unsafeGroupQ =
        """
          |SELECT CAST(d.s AS INT), SUM(f.v)
          |FROM grp_fact f JOIN grp_dim d ON f.k = d.k
          |GROUP BY CAST(d.s AS INT)
        """.stripMargin
      val safeGroupQ =
        """
          |SELECT TRY_CAST(d.s AS INT), SUM(f.v)
          |FROM grp_fact f JOIN grp_dim d ON f.k = d.k
          |GROUP BY TRY_CAST(d.s AS INT)
        """.stripMargin
      val unsafeBase = runBaseline(unsafeGroupQ)
      val safeBase = runBaseline(safeGroupQ)
      withPushConf(ratio = 0.5) {
        val dfUnsafe = sql(unsafeGroupQ)
        val unsafeJoin =
          dfUnsafe.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        assert(!unsafeJoin.right.isInstanceOf[PartialAggregate])
        checkAnswer(dfUnsafe, unsafeBase)

        val dfSafe = sql(safeGroupQ)
        val safeJoin = dfSafe.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        assert(safeJoin.right.isInstanceOf[PartialAggregate])
        checkAnswer(dfSafe, safeBase)
      }
    }

    // 2. Unpushed side COUNT with nullable, non-nullable, mixed, and overflowing non-nullable
    //    ANSI addition: baseline Count skips non-nullable arguments without evaluating them, so
    //    the rewritten query must match baseline with no error.
    withTempView("cnt_unpushed", "cnt_pushed") {
      sql(
        s"""
           |SELECT 1 AS k, 10 AS g, 1 AS nn, CAST(NULL AS INT) AS nb,
           |       ${Long.MaxValue}L AS x, 1L AS y
           |UNION ALL SELECT 2, 10, 2, 20, 5L, 6L
           |UNION ALL SELECT 3, 20, 3, 30, ${Long.MaxValue}L, 1L
           |UNION ALL SELECT 4, 20, 4, CAST(NULL AS INT), 7L, 8L
         """.stripMargin).repartition(2).createOrReplaceTempView("cnt_unpushed")
      val pushedRows = (Seq.fill(6)(1) ++ Seq.fill(6)(2) ++ Seq.fill(6)(3) ++ Seq.fill(6)(4))
        .map(k => s"SELECT $k AS k").mkString(" UNION ALL ")
      sql(pushedRows).repartition(2).createOrReplaceTempView("cnt_pushed")
      spark.catalog.cacheTable("cnt_unpushed")
      spark.catalog.cacheTable("cnt_pushed")
      sql("ANALYZE TABLE cnt_unpushed COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE cnt_pushed COMPUTE STATISTICS FOR ALL COLUMNS")

      val cntQ =
        """
          |SELECT u.g, COUNT(u.nn), COUNT(u.nb), COUNT(u.nn, u.nb), COUNT(u.nb, u.x + u.y)
          |FROM cnt_unpushed u JOIN cnt_pushed p ON u.k = p.k
          |GROUP BY u.g
        """.stripMargin
      val cntBase = runBaseline(cntQ)
      withPushConf(ratio = 0.5) {
        val dfCnt = sql(cntQ)
        val j = dfCnt.queryExecution.optimizedPlan.collectFirst { case join: Join => join }.get
        assert(!j.left.isInstanceOf[PartialAggregate])
        assert(j.right.isInstanceOf[PartialAggregate])
        checkAnswer(dfCnt, cntBase)
      }
    }

    // 3. LeftSemi join inside a scalar subquery is deduplicated by the main plan's pass under
    //    the full optimizer, and NOT IN null-aware anti-joins (single-column and multi-column)
    //    preserve exact NULL and empty-subquery semantics when deduplicated.
    withTable("ni_l", "ni_r_null", "ni_r_empty", "ni_r_nonnull") {
      sql("CREATE TABLE ni_l(k1 INT, k2 INT, v INT) USING parquet")
      sql("CREATE TABLE ni_r_null(k1 INT, k2 INT) USING parquet")
      sql("CREATE TABLE ni_r_empty(k1 INT, k2 INT) USING parquet")
      sql("CREATE TABLE ni_r_nonnull(k1 INT, k2 INT) USING parquet")
      sql("INSERT INTO ni_l VALUES " +
        "(1, 10, 100), (2, 20, 200), (3, 30, 300), (4, 99, 500), (null, 40, 400)")
      sql(
        """
          |INSERT INTO ni_r_null VALUES
          |  (1, 10), (1, 10), (1, 10), (1, 10),
          |  (2, 20), (2, 20), (2, 20), (2, 20),
          |  (null, 30), (null, 30)
        """.stripMargin)
      sql(
        """
          |INSERT INTO ni_r_nonnull VALUES
          |  (1, 10), (1, 10), (1, 10), (1, 10),
          |  (2, 20), (2, 20), (2, 20), (2, 20)
        """.stripMargin)
      Seq("ni_l", "ni_r_null", "ni_r_empty", "ni_r_nonnull").foreach { t =>
        sql(s"ANALYZE TABLE $t COMPUTE STATISTICS FOR ALL COLUMNS")
      }

      // Semi-join inside a scalar subquery.
      val semiSubQ =
        "SELECT (SELECT COUNT(*) FROM ni_l l LEFT SEMI JOIN ni_r_nonnull r ON l.k1 = r.k1)"
      val semiSubBase = runBaseline(semiSubQ)
      withPushConf(ratio = 0.5) {
        val dfSemiSub = sql(semiSubQ)
        assert(dfSemiSub.queryExecution.optimizedPlan.subqueriesAll
          .exists(p => countPartialAggregates(p) === 1),
          s"expected LeftSemi inside scalar subquery to be deduplicated:" +
            s" ${dfSemiSub.queryExecution.optimizedPlan}")
        checkAnswer(dfSemiSub, semiSubBase)
      }

      // Single-column NOT IN (with null-aware broadcast disabled so NAAJ is not a BHJ) and
      // multi-column NOT IN across all three right-side shapes: duplicates+NULL, empty,
      // and duplicates-without-NULL.
      val naaExtra = Seq(
        SQLConf.NULL_AWARE_ANTI_JOIN_BROADCAST_THRESHOLD.key -> "0")
      Seq("ni_r_null", "ni_r_empty", "ni_r_nonnull").foreach { rightTbl =>
        val singleNotInQ =
          s"SELECT k1, v FROM ni_l WHERE k1 NOT IN (SELECT k1 FROM $rightTbl)"
        val multiNotInQ =
          s"SELECT k1, k2, v FROM ni_l WHERE (k1, k2) NOT IN (SELECT k1, k2 FROM $rightTbl)"
        val singleBase = runBaseline(singleNotInQ, extra = naaExtra)
        val multiBase = runBaseline(multiNotInQ, extra = naaExtra)
        withPushConf(ratio = 1.0, extra = naaExtra) {
          val dfSingle = sql(singleNotInQ)
          assert(countPartialAggregates(dfSingle.queryExecution.optimizedPlan) === 1,
            s"expected single-col NOT IN right side ($rightTbl) to be deduplicated:" +
              s" ${dfSingle.queryExecution.optimizedPlan}")
          checkAnswer(dfSingle, singleBase)

          val dfMulti = sql(multiNotInQ)
          assert(countPartialAggregates(dfMulti.queryExecution.optimizedPlan) === 1,
            s"expected multi-col NOT IN right side ($rightTbl) to be deduplicated:" +
              s" ${dfMulti.queryExecution.optimizedPlan}")
          checkAnswer(dfMulti, multiBase)
        }
      }
    }
  }

  test("Throwable complex join key, NullType <=>, outer/cross distinct, CHAR, narrow numerics") {
    // 1. Throwable complex equi-join key (ANSI CAST) with runtime-empty right side must not throw
    //    under SHUFFLE_REPLICATE_NL (CartesianProduct) or expanding BroadcastHashJoin.
    withTable("tk_l", "tk_r") {
      sql("CREATE TABLE tk_l(s STRING, v INT) USING parquet")
      sql("CREATE TABLE tk_r(id INT, flag INT) USING parquet")
      sql("INSERT INTO tk_l VALUES ('1', 10), ('1', 20), ('1', 30), ('not_an_int', 40)")
      sql("INSERT INTO tk_r VALUES (1, 1), (1, 1), (1, 1), (1, 1), (1, 1), (1, 1), (1, 1), (1, 1)")
      sql("ANALYZE TABLE tk_l COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE tk_r COMPUTE STATISTICS FOR ALL COLUMNS")

      val nlQ =
        """
          |SELECT /*+ SHUFFLE_REPLICATE_NL(tk_l) */ SUM(tk_l.v)
          |FROM tk_l JOIN tk_r ON CAST(tk_l.s AS INT) = tk_r.id
          |WHERE tk_r.flag = 999
        """.stripMargin
      val bhjEmptyQ =
        """
          |SELECT /*+ BROADCAST(tk_r) */ SUM(tk_l.v)
          |FROM tk_l JOIN tk_r ON CAST(tk_l.s AS INT) = tk_r.id
          |WHERE tk_r.flag % 5 = 4
        """.stripMargin
      withPushConf(ratio = 1.0) {
        val dfNl = sql(nlQ)
        assert(!dfNl.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
          .left.isInstanceOf[PartialAggregate])
        checkAnswer(dfNl, Row(null) :: Nil)
      }
      val bhjBase = withPushConf(ratio = -1.0, broadcastThreshold = 10L * 1024 * 1024) {
        sql(bhjEmptyQ).collect()
      }
      withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
        val dfBhj = sql(bhjEmptyQ)
        assert(!dfBhj.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
          .left.isInstanceOf[PartialAggregate])
        checkAnswer(dfBhj, bhjBase)
        checkAnswer(dfBhj, Row(null) :: Nil)
      }
    }

    // 2. NullType EqualNullSafe (<=>) under SHUFFLE_REPLICATE_NL must stay untouched and match
    //    baseline (60L), not silently turn into EqualTo(null, null) -> NULL.
    withTempView("nt_l", "nt_r") {
      sql("SELECT CAST(NULL AS VOID) AS k, 10 AS v UNION ALL SELECT CAST(NULL AS VOID), 20")
        .repartition(2).createOrReplaceTempView("nt_l")
      sql("SELECT CAST(NULL AS VOID) AS k UNION ALL SELECT CAST(NULL AS VOID)")
        .repartition(2).createOrReplaceTempView("nt_r")
      val nullSafeQ =
        "SELECT /*+ SHUFFLE_REPLICATE_NL(nt_l) */ SUM(nt_l.v) " +
          "FROM nt_l JOIN nt_r ON nt_l.k <=> nt_r.k"
      val nullSafeBase = runBaseline(nullSafeQ)
      withPushConf(ratio = 1.0) {
        val dfNs = sql(nullSafeQ)
        assert(countPartialAggregates(dfNs.queryExecution.optimizedPlan) === 0)
        checkAnswer(dfNs, nullSafeBase)
        checkAnswer(dfNs, Row(60L) :: Nil)
      }
    }

    // 3. tryPushDistinct end-to-end across LEFT/RIGHT/FULL OUTER and non-empty CROSS joins.
    withTable("od_l", "od_r") {
      sql("CREATE TABLE od_l(k INT, a INT) USING parquet")
      sql("CREATE TABLE od_r(k INT, b INT) USING parquet")
      sql("INSERT INTO od_l VALUES (1, 10), (1, 10), (2, 20), (null, 30)")
      sql("INSERT INTO od_r VALUES (1, 100), (1, 100), (3, 300), (null, 400)")
      Seq(
        "SELECT DISTINCT l.a, r.b FROM od_l l LEFT OUTER JOIN od_r r ON l.k = r.k",
        "SELECT DISTINCT l.a, r.b FROM od_l l RIGHT OUTER JOIN od_r r ON l.k = r.k",
        "SELECT DISTINCT l.a, r.b FROM od_l l FULL OUTER JOIN od_r r ON l.k = r.k",
        "SELECT DISTINCT l.a, r.b FROM od_l l CROSS JOIN od_r r",
        "SELECT COUNT(DISTINCT l.a, r.b) " +
          "FROM od_l l FULL OUTER JOIN od_r r ON l.k = r.k"
      ).foreach { q =>
        val base = runBaseline(q)
        withPushConf(ratio = 1.0) {
          val df = sql(q)
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2,
            s"expected both join sides deduplicated for [$q]: ${df.queryExecution.optimizedPlan}")
          checkAnswer(df, base)
        }
      }
    }

    // 4. CHAR(4) read-side padding, TINYINT/SMALLINT/FLOAT, nullable SUM(DOUBLE) with multiplicity
    //    (including all-NULL group), and interval SUM/AVG rejection.
    withTable("num_f", "num_d") {
      sql("CREATE TABLE num_f(ck CHAR(4), b TINYINT, s SMALLINT, fl FLOAT, d DOUBLE) USING parquet")
      sql("CREATE TABLE num_d(ck CHAR(4), g INT) USING parquet")
      sql(
        """
          |INSERT INTO num_f VALUES
          |  ('a',  -5Y,  -300S,  1.5F,  2.5D),
          |  ('a',   3Y,   100S, -0.5F,  NULL),
          |  ('b',  -1Y,    -1S,  NULL,  NULL),
          |  ('b',  NULL,  NULL,  NULL,  NULL)
        """.stripMargin)
      sql("INSERT INTO num_d VALUES ('a', 1), ('a', 1), ('a', 1), ('b', 2), ('b', 2)")
      sql("ANALYZE TABLE num_f COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE num_d COMPUTE STATISTICS FOR ALL COLUMNS")

      val numQ =
        """
          |SELECT d.g, f.ck, SUM(f.b), AVG(f.b), SUM(f.s), AVG(f.s),
          |       SUM(f.fl), AVG(f.fl), SUM(f.d), AVG(f.d)
          |FROM num_f f JOIN num_d d ON f.ck = d.ck
          |GROUP BY d.g, f.ck
        """.stripMargin
      Seq(true, false).foreach { ansi =>
        val numBase = runBaseline(numQ, ansi = ansi)
        withPushConf(ratio = 1.0, ansi = ansi) {
          val dfNum = sql(numQ)
          assert(countPartialAggregates(dfNum.queryExecution.optimizedPlan) === 2)
          checkAnswer(dfNum, numBase)
        }
      }

      // ANSI Interval SUM/AVG must not be pushed (non-NumericType).
      val intervalQ =
        """
          |SELECT d.g, SUM(MAKE_DT_INTERVAL(f.b)), AVG(MAKE_DT_INTERVAL(f.b))
          |FROM num_f f JOIN num_d d ON f.ck = d.ck
          |GROUP BY d.g
        """.stripMargin
      val intervalBase = runBaseline(intervalQ)
      withPushConf(ratio = 1.0) {
        val dfInt = sql(intervalQ)
        assert(countPartialAggregates(dfInt.queryExecution.optimizedPlan) === 0)
        checkAnswer(dfInt, intervalBase)
      }

      // 5. EXPLAIN observability: integral TRY_SUM preserves "try_sum" alias in PartialAggregate
      //    and MergeBuffer.toString preserves "; mult=" in EXPLAIN FORMATTED.
      withPushConf(ratio = 1.0, ansi = true) {
        val tryDf = sql(
          """
            |SELECT d.g, TRY_SUM(f.b)
            |FROM num_f f JOIN num_d d ON f.ck = d.ck
            |GROUP BY d.g
          """.stripMargin)
        val explained = tryDf.queryExecution.explainString(FormattedMode)
        assert(explained.contains("partial_try_sum"), explained)
        assert(explained.contains("merge_try_sum(") && explained.contains("; mult="), explained)
      }

      // 6. Group-only inner equi-join with DoubleType on both sides falls through from
      //    tryPushDistinct to tryPushAggThroughJoin (pushing direct float keys while keeping
      //    CAST(d AS STRING) above the join and preserving "-0.0"/"0.0").
      withTempView("flt_l", "flt_r") {
        Seq((1, -0.0D), (1, 0.0D), (1, -0.0D)).toDF("k", "d")
          .repartition(2).createOrReplaceTempView("flt_l")
        Seq((1, -0.0D), (1, 0.0D)).toDF("k", "d")
          .repartition(2).createOrReplaceTempView("flt_r")
        val directFltQ = "SELECT DISTINCT l.d, r.d FROM flt_l l JOIN flt_r r ON l.k = r.k"
        val directFltBase = runBaseline(directFltQ)
        val castFltQ =
          "SELECT DISTINCT CAST(l.d AS STRING), r.d FROM flt_l l JOIN flt_r r ON l.k = r.k"
        val castFltBase = runBaseline(castFltQ)
        withPushConf(ratio = 1.0) {
          val directFltDf = sql(directFltQ)
          assert(countPartialAggregates(directFltDf.queryExecution.optimizedPlan) === 2)
          checkAnswer(directFltDf, directFltBase)

          val castFltDf = sql(castFltQ)
          assert(countPartialAggregates(castFltDf.queryExecution.optimizedPlan) === 1)
          checkAnswer(castFltDf, castFltBase)
          checkAnswer(castFltDf, Row("-0.0", 0.0D) :: Row("0.0", 0.0D) :: Nil)
        }
      }

      // 7. Complex equi-join keys must not introduce extra ShuffleExchanges when the key matches
      //    a grouping expression (Tier 1) or depends only on exact grouping columns (Tier 2),
      //    while non-binary-collated columns still pull out representation-sensitive keys.
      withTempView("pk_f", "pk_d", "pk_t3", "pk_col_f", "pk_col_d") {
        Seq(("a", 1, 10L), ("A", 1, 20L), ("b", 2, 30L), ("B", 2, 40L))
          .toDF("s", "k", "v").repartition(2).createOrReplaceTempView("pk_f")
        Seq(("A", 1L, 100), ("A", 1L, 200), ("B", 2L, 300))
          .toDF("s", "k", "w").repartition(2).createOrReplaceTempView("pk_d")
        Seq((1L, 7), (2L, 8))
          .toDF("k", "w").repartition(2).createOrReplaceTempView("pk_t3")

        def countEnsureReqShuffles(df: DataFrame): Int =
          collect(df.queryExecution.executedPlan) {
            case s: ShuffleExchangeLike if s.shuffleOrigin == ENSURE_REQUIREMENTS => s
          }.size

        // Tier 1: GROUP BY UPPER(f.s) over ON UPPER(f.s) = d.s -- 0 shuffle after the SMJ.
        val tier1Q =
          """
            |SELECT UPPER(f.s), SUM(f.v)
            |FROM pk_f f JOIN pk_d d ON UPPER(f.s) = d.s
            |GROUP BY UPPER(f.s)
          """.stripMargin
        val (tier1BaseAns, tier1BaseShuffles) = withPushConf(ratio = -1.0) {
          val baseDf = sql(tier1Q)
          (baseDf.collect(), countEnsureReqShuffles(baseDf))
        }
        assert(tier1BaseShuffles === 2)
        withPushConf(ratio = 1.0) {
          val df1 = sql(tier1Q)
          assert(countPartialAggregates(df1.queryExecution.optimizedPlan) === 2)
          checkAnswer(df1, tier1BaseAns)
          assert(countEnsureReqShuffles(df1) === tier1BaseShuffles,
            s"pullOutJoinKeys must not add an extra ShuffleExchange:\n" +
              s"${df1.queryExecution.executedPlan}")
        }

        // Tier 2: CAST(f.k AS BIGINT) = d.k with GROUP BY f.k, d.k followed by a second join on
        // CAST(q.k AS BIGINT) = t3.k -- keeping CAST(f.k AS BIGINT) on the first SMJ preserves
        // HashPartitioning(CAST(k AS BIGINT)) through Aggregate, avoiding an extra shuffle on q.
        val tier2Q =
          """
            |WITH q AS (
            |  SELECT f.k, d.k AS dk, SUM(f.v) AS sv
            |  FROM pk_f f JOIN pk_d d ON CAST(f.k AS BIGINT) = d.k
            |  GROUP BY f.k, d.k
            |)
            |SELECT q.k, q.sv, t3.w
            |FROM q JOIN pk_t3 t3 ON CAST(q.k AS BIGINT) = t3.k
          """.stripMargin
        val (tier2BaseAns, tier2BaseShuffles) = withPushConf(ratio = -1.0) {
          val baseDf = sql(tier2Q)
          (baseDf.collect(), countEnsureReqShuffles(baseDf))
        }
        assert(tier2BaseShuffles === 3)
        withPushConf(ratio = 1.0) {
          val df2 = sql(tier2Q)
          assert(countPartialAggregates(df2.queryExecution.optimizedPlan) === 2)
          checkAnswer(df2, tier2BaseAns)
          assert(countEnsureReqShuffles(df2) === tier2BaseShuffles,
            s"keeping exact-column join key must preserve downstream partitioning:\n" +
              s"${df2.queryExecution.executedPlan}")
        }

        // Non-binary collation safety: UTF8_LCASE equates U+212A (3 UTF-8 bytes) and 'k' (1 byte),
        // so OCTET_LENGTH(s) must still be pulled out and both join matches preserved.
        sql("SELECT CAST(X'E284AA' AS STRING) COLLATE UTF8_LCASE AS s, 10L AS v " +
          "UNION ALL SELECT 'k' COLLATE UTF8_LCASE, 20L")
          .repartition(2).createOrReplaceTempView("pk_col_f")
        Seq(1, 3).toDF("len").repartition(2).createOrReplaceTempView("pk_col_d")
        val colLenQ =
          """
            |SELECT COUNT(*), SUM(f.v)
            |FROM pk_col_f f JOIN pk_col_d d ON OCTET_LENGTH(f.s) = d.len
            |GROUP BY f.s
          """.stripMargin
        val colLenBase = runBaseline(colLenQ)
        withPushConf(ratio = 1.0) {
          val dfColLen = sql(colLenQ)
          assert(countPartialAggregates(dfColLen.queryExecution.optimizedPlan) === 2)
          checkAnswer(dfColLen, colLenBase)
          checkAnswer(dfColLen, Row(2L, 30L) :: Nil)
        }
      }
    }
  }
}
