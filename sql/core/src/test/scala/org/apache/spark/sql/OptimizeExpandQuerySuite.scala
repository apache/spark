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

import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Expand}
import org.apache.spark.sql.execution.ExpandExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class OptimizeExpandQuerySuite extends SharedSparkSession with AdaptiveSparkPlanHelper {

  private def hasPreAggBeforeExpand(df: DataFrame): Boolean = {
    df.queryExecution.optimizedPlan.collect {
      case e: Expand => e.child.isInstanceOf[Aggregate]
    }.exists(identity)
  }

  private def checkOptimizationCorrectness(
      sqlText: String,
      expectPreAgg: Boolean = false): Unit = {
    withTempView("t") {
      // Use duplicate-rich integer columns and nullable predicates to
      // exercise deduplication and filters.
      spark.range(10000)
        .selectExpr(
          "id % 100 as key",
          "cast(id % 11 as int) as col1",
          "cast(id % 7 as int) as col2",
          "cast(id % 19 as int) - 12 as col3",
          "cast(id % 13 as int) as col4",
          "cast(id % 17 as int) as col5",
          "cast(id as double) as value",
          "cast(id as int) as id_val",
          "if(id % 23 = 0, null, cast(id % 29 as int) - 27) as nullable_col")
        .createOrReplaceTempView("t")

      // Collect the baseline with optimization disabled, keeping lazy
      // planning inside this configuration scope.
      val expected = withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
        spark.sql(sqlText).collect()
      }

      // Re-plan with optimization enabled and optionally assert that
      // pre-aggregation was inserted.
      withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
        val df = spark.sql(sqlText)
        if (expectPreAgg) {
          assert(hasPreAggBeforeExpand(df),
            "Expected pre-aggregation before Expand")
        }
        checkAnswer(df, expected.toSeq)
      }
    }
  }

  test("correctness: pure count distinct with group by") {
    checkOptimizationCorrectness(
      """SELECT key,
        |  count(distinct col1),
        |  count(distinct col2),
        |  count(distinct col3),
        |  count(distinct col4),
        |  count(distinct col5)
        |FROM t GROUP BY key""".stripMargin)
  }

  test("correctness: pure count distinct without group by") {
    checkOptimizationCorrectness(
      """SELECT
        |  count(distinct col1),
        |  count(distinct col2),
        |  count(distinct col3),
        |  count(distinct col4),
        |  count(distinct col5)
        |FROM t""".stripMargin,
      expectPreAgg = true)
  }

  test("correctness: with null values") {
    withTempView("t") {
      spark.range(10000)
        .selectExpr(
          "id % 100 as key",
          "IF(id % 7 = 0, null, id % 50) as col1",
          "IF(id % 11 = 0, null, id % 30) as col2",
          "IF(id % 13 = 0, null, id % 20) as col3")
        .createOrReplaceTempView("t")

      val sqlText =
        """SELECT key,
          |  count(distinct col1),
          |  count(distinct col2),
          |  count(distinct col3)
          |FROM t GROUP BY key""".stripMargin

      val expected = withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
        spark.sql(sqlText).collect()
      }
      withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
        checkAnswer(spark.sql(sqlText), expected.toSeq)
      }
    }
  }

  test("correctness: with filter on count distinct") {
    checkOptimizationCorrectness(
      """SELECT key,
        |  count(distinct col1) FILTER (WHERE nullable_col > 0),
        |  count(distinct col2) FILTER (WHERE col3 > 5),
        |  count(distinct col3)
        |FROM t GROUP BY key""".stripMargin,
      expectPreAgg = true)
  }

  test("correctness: conditional normalization with pre-aggregation") {
    withSQLConf(
      SQLConf.REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED.key -> "true") {
      checkOptimizationCorrectness(
        """SELECT key,
          |  count(distinct if(col4 = 1, col1, null)),
          |  count(distinct if(col5 = 2, col1, null)),
          |  count(distinct col2),
          |  count(distinct col3)
          |FROM t GROUP BY key""".stripMargin,
        expectPreAgg = true)
    }
  }

  test("correctness: non-distinct count remains multiplicity-sensitive") {
    checkOptimizationCorrectness(
      """SELECT key,
        |  count(distinct col1),
        |  count(distinct col2),
        |  count(*)
        |FROM t GROUP BY key""".stripMargin)
  }

  test("correctness: signed-zero predicate inputs") {
    withTempView("t") {
      // The rows differ only by signed zero, which the string-cast
      // predicate must distinguish.
      spark.createDataFrame(Seq((1, 1, 1, -0.0), (1, 1, 1, 0.0)))
        .toDF("k", "a", "b", "d")
        .createOrReplaceTempView("t")
      val sqlText =
        """SELECT k,
          |  count(distinct a) FILTER (WHERE cast(d as string) = '-0.0'),
          |  count(distinct b)
          |FROM t GROUP BY k""".stripMargin

      // Collect the original result before enabling pre-aggregation.
      val expected = withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
        spark.sql(sqlText).collect()
      }
      withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
        val df = spark.sql(sqlText)
        // The filter evaluates into a Boolean before pre-aggregation, so d is
        // never normalized as a pre-aggregate grouping key.
        assert(hasPreAggBeforeExpand(df))
        checkAnswer(df, expected.toSeq)
      }
    }
  }

  test("correctness: selective filters collapse non-matching rows before Expand") {
    withTempView("t") {
      // 10k rows across 10 groups: only 1% match st = 1 (all in k = 0), 1% have
      // st IS NULL (all in k = 1), and 98% have st = 0 across k = 0..9. Groups
      // with no matching rows (k = 1..9) must still be emitted with 0 counts,
      // and non-matching rows must collapse before Expand instead of shuffling
      // every unique (k, a, b, st).
      spark.range(0, 10000, 1, 2)
        .selectExpr(
          "CAST(id % 10 AS INT) AS k",
          "IF(id % 100 = 0, 1, IF(id % 100 = 1, CAST(NULL AS INT), 0)) AS st",
          "id AS a",
          "id * 2 AS b")
        .createOrReplaceTempView("t")
      val sqlText =
        """SELECT k,
          |  count(distinct a) FILTER (WHERE st = 1),
          |  count(distinct b) FILTER (WHERE st = 1)
          |FROM t GROUP BY k""".stripMargin
      val expected = Row(0, 100L, 100L) +: (1 to 9).map(k => Row(k, 0L, 0L))

      withSQLConf(
        SQLConf.REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "3") {
        withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
          checkAnswer(spark.sql(sqlText), expected)
        }
        withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
          val df = spark.sql(sqlText)
          assert(hasPreAggBeforeExpand(df))
          checkAnswer(df, expected)
          val expandExec = collectFirst(df.queryExecution.executedPlan) {
            case e: ExpandExec => e
          }.get
          // Final pre-aggregate emits 100 matching + 10 false + 1 null = 111
          // rows, so the 2x Expand emits 222 rows rather than 20,000.
          assert(expandExec.metrics("numOutputRows").value === 222L)
        }
      }
    }
  }

  test("skips pre-aggregation when grouping key itself is a session window") {
    val sqlText =
      """SELECT
        |  session_window,
        |  count(distinct col1) FILTER (WHERE col1 > 0),
        |  count(distinct col2) FILTER (WHERE col2 > 0)
        |FROM (
        |  SELECT
        |    session_window(ts, '5 minutes') AS session_window,
        |    col1,
        |    col2
        |  FROM VALUES
        |    (TIMESTAMP '2024-01-01 00:00:00', 1, 2),
        |    (TIMESTAMP '2024-01-01 00:01:00', 1, 3)
        |  AS t(ts, col1, col2)
        |) s
        |GROUP BY session_window""".stripMargin

    val expected = withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
      spark.sql(sqlText).collect()
    }
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val df = spark.sql(sqlText)
      checkAnswer(df, expected.toSeq)
      assert(!hasPreAggBeforeExpand(df))
    }
  }

  test("correctness: session window predicate inputs") {
    // Overlapping windows must retain their original endpoints until the
    // filters run; evaluating the filter before pre-aggregation avoids
    // grouping on the marked session window.
    val sqlText =
      """SELECT
        |  count(distinct col1) FILTER (
        |    WHERE session_window.end =
        |      session_window.start + INTERVAL 5 MINUTES),
        |  count(distinct col2) FILTER (WHERE col2 > 0)
        |FROM (
        |  SELECT
        |    session_window(ts, '5 minutes') AS session_window,
        |    col1,
        |    col2
        |  FROM VALUES
        |    (TIMESTAMP '2024-01-01 00:00:00', 1, 2),
        |    (TIMESTAMP '2024-01-01 00:01:00', 1, 2)
        |  AS t(ts, col1, col2)
        |) s""".stripMargin

    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
      checkAnswer(spark.sql(sqlText), Seq(Row(1L, 1L)))
    }
    withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
      val df = spark.sql(sqlText)
      checkAnswer(df, Seq(Row(1L, 1L)))
      assert(hasPreAggBeforeExpand(df))
    }
  }

  test("inserts pre-aggregate when distinct agg has filter clause") {
    withTempView("t") {
      spark.range(1000)
        .selectExpr(
          "id % 10 as key",
          "cast(id % 50 as int) as col1",
          "cast(id % 30 as int) as col2",
          "cast(id % 20 as int) as col3",
          "cast(id as int) as id_val")
        .createOrReplaceTempView("t")

      val sqlText =
        """SELECT key,
          |  count(distinct col1) FILTER (WHERE id_val > 100),
          |  count(distinct col2),
          |  count(distinct col3)
          |FROM t GROUP BY key""".stripMargin

      val hasPreAgg = withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
        hasPreAggBeforeExpand(spark.sql(sqlText))
      }
      assert(hasPreAgg,
        "Should insert pre-aggregation for filtered distinct")
    }
  }

  test("correctness: sum distinct") {
    checkOptimizationCorrectness(
      """SELECT key,
        |  sum(distinct col1),
        |  sum(distinct col2),
        |  count(distinct col3)
        |FROM t GROUP BY key""".stripMargin)
  }

  test("correctness: sum distinct with actual duplicates") {
    withTempView("t") {
      spark.range(10000)
        .selectExpr(
          "id % 10 as key",
          "cast(id % 7 as int) as col1",
          "cast(id % 13 as int) as col2",
          "cast(id % 11 as int) as col3")
        .createOrReplaceTempView("t")

      val sqlText =
        """SELECT key,
          |  sum(distinct col1),
          |  sum(distinct col2),
          |  count(distinct col3)
          |FROM t GROUP BY key""".stripMargin

      val expected = withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
        spark.sql(sqlText).collect()
      }
      withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
        checkAnswer(spark.sql(sqlText), expected.toSeq)
      }
    }
  }

  test("inserts pre-aggregate for expression-based distinct (col1 + col2)") {
    withTempView("t") {
      spark.range(10000)
        .selectExpr(
          "id % 100 as key",
          "cast(id % 7 as int) as col1",
          "cast(id % 11 as int) as col2",
          "cast(id % 13 as int) as col3")
        .createOrReplaceTempView("t")

      val sqlText =
        """SELECT key,
          |  count(distinct col1 + col2),
          |  count(distinct col3)
          |FROM t GROUP BY key""".stripMargin

      val expected = withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
        spark.sql(sqlText).collect()
      }
      withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
        val df = spark.sql(sqlText)
        assert(hasPreAggBeforeExpand(df),
          "Should insert pre-aggregate for expression-based distinct")
        val preAgg = df.queryExecution.optimizedPlan.collectFirst {
          case Expand(_, _, agg: Aggregate) => agg
        }.get
        assert(preAgg.groupingExpressions.size == 3)
        checkAnswer(df, expected.toSeq)
      }

      val filteredSql =
        """SELECT key,
          |  count(distinct col1 + col2) FILTER (WHERE col3 > 5),
          |  count(distinct col3)
          |FROM t GROUP BY key""".stripMargin

      val expectedFiltered = withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
        spark.sql(filteredSql).collect()
      }
      withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
        val df = spark.sql(filteredSql)
        assert(hasPreAggBeforeExpand(df),
          "Should insert pre-aggregate for filtered expression-based distinct")
        checkAnswer(df, expectedFiltered.toSeq)
      }
    }
  }

  test("skips foldable projection with non-empty references") {
    withTempView("serving_log") {
      spark.range(0, 2, 1, 1)
        .selectExpr(
          "CAST(id AS INT) AS flag",
          "CAST(id AS INT) AS tier",
          "CAST(id AS INT) AS user_id",
          "CAST(id AS INT) AS model")
        .filter("flag > 100")
        .createOrReplaceTempView("serving_log")

      val sqlText =
        """SELECT
          |  COUNT(DISTINCT IF(CAST(typeof(tier) AS INT) > 0, user_id, NULL)),
          |  COUNT(DISTINCT IF(flag = 1, user_id, NULL)),
          |  COUNT(DISTINCT model)
          |FROM serving_log""".stripMargin

      // Pin ANSI mode and conditional distinct normalization so ConstantFolding
      // leaves CAST(typeof(tier) AS INT) > 0 unfolded in Expand's filter flag.
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED.key -> "true",
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
        val df = spark.sql(sqlText)
        assert(!hasPreAggBeforeExpand(df))
        assert(df.queryExecution.optimizedPlan.collectFirst {
          case e: Expand => e.missingInput
        }.get.isEmpty)
      }

      // Pin NO_CODEGEN + AQE=false so ExpandExec runs BindReferences without
      // hitting TypeOf's pre-existing codegen issue or AQE empty-stage skipping.
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
        SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN") {
        withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
          checkAnswer(spark.sql(sqlText), Seq(Row(0L, 0L, 0L)))
        }
        withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
          checkAnswer(spark.sql(sqlText), Seq(Row(0L, 0L, 0L)))
        }
      }
    }
  }
}
