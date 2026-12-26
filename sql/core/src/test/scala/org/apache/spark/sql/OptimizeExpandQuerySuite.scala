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
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class OptimizeExpandQuerySuite extends SharedSparkSession {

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
          "cast(id % 50 as int) as col1",
          "cast(id % 30 as int) as col2",
          "cast(id % 20 as int) as col3",
          "cast(id % 10 as int) as col4",
          "cast(id % 5 as int) as col5",
          "cast(id as double) as value",
          "cast(id as int) as id_val",
          "if(id % 7 = 0, null, id % 10) as nullable_col")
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
        // The pre-aggregate would normalize d before the string-cast
        // predicate evaluates it.
        assert(!hasPreAggBeforeExpand(df))
        checkAnswer(df, expected.toSeq)
      }
    }
  }

  test("correctness: signed-zero distinct expression inputs") {
    withTempView("t") {
      // The string-cast distinct expressions must distinguish the rows
      // before grouping merges them.
      spark.createDataFrame(Seq((-0.0, 1, 7), (0.0, 1, 7)))
        .toDF("d", "flag", "b")
        .createOrReplaceTempView("t")
      val sqlText =
        """SELECT
          |  count(distinct cast(d as string)) FILTER (WHERE flag > 0),
          |  count(distinct cast(d as string)) FILTER (WHERE flag < 2),
          |  count(distinct b)
          |FROM t""".stripMargin

      // Collect the original result before enabling pre-aggregation.
      val expected = withSQLConf(
        SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
        spark.sql(sqlText).collect()
      }
      withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
        val df = spark.sql(sqlText)
        // Pre-aggregation must not normalize d before the distinct
        // expressions evaluate it.
        checkAnswer(df, expected.toSeq)
        assert(!hasPreAggBeforeExpand(df))
      }
    }
  }

  test("correctness: non-binary collation predicate inputs") {
    withTempView("t") {
      val sqlText =
        """SELECT k,
          |  count(distinct a) FILTER (WHERE CAST(s AS BINARY) = X'41'),
          |  count(distinct b) FILTER (WHERE CAST(s AS BINARY) = X'61')
          |FROM t GROUP BY k""".stripMargin
      val expected = Seq(Row(1, 1L, 1L))

      // UTF8_BINARY is the positive control: only a non-binary collation can
      // coalesce spellings that the binary-cast filters need to distinguish.
      Seq(("UTF8_BINARY", true), ("UTF8_LCASE", false)).foreach {
        case (collation, expectPreAgg) =>
          spark.sql(
            s"""SELECT k, a, b, CAST(s AS STRING COLLATE $collation) AS s
               |FROM VALUES
               |  (1, 1, 2, 'A'), (1, 1, 2, 'a') AS t(k, a, b, s)
               |""".stripMargin).createOrReplaceTempView("t")

          withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
            checkAnswer(spark.sql(sqlText), expected)
          }
          withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
            val df = spark.sql(sqlText)
            checkAnswer(df, expected)
            assert(hasPreAggBeforeExpand(df) == expectPreAgg,
              s"Unexpected pre-aggregation decision for $collation")
          }
      }
    }
  }

  test("correctness: variant predicate inputs") {
    withTempView("t") {
      // Keep the Variant values in separate rows so canonicalization by the
      // pre-aggregate can change the schema observed by the filter.
      spark.range(0, 2, 1, 1)
        .selectExpr(
          "parse_json(IF(id = 0, '1', '1.0')) AS v",
          "1 AS a",
          "2 AS b")
        .createOrReplaceTempView("t")
      val sqlText =
        """SELECT
          |  count(distinct a) FILTER (
          |    WHERE schema_of_variant(v) = 'DECIMAL(1,0)'),
          |  count(distinct b)
          |FROM t""".stripMargin

      withSQLConf(SQLConf.INSERT_VARIANT_CANONICALIZATION_ENABLED.key -> "true") {
        withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
          checkAnswer(spark.sql(sqlText), Seq(Row(1L, 1L)))
        }
        withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
          val df = spark.sql(sqlText)
          checkAnswer(df, Seq(Row(1L, 1L)))
          assert(!hasPreAggBeforeExpand(df))
        }
      }
    }
  }

  test("correctness: geospatial predicate inputs with multiple partitions") {
    withTempView("t") {
      // Multiple partitions force shuffle hashing of the pre-aggregate keys.
      spark.range(0, 3, 1, 3)
        .selectExpr(
          """ST_GeomFromWKB(
            |  IF(id = 0,
            |    X'0101000000000000000000F03F0000000000000040',
            |    X'010100000000000000000008400000000000001040')) AS g""".stripMargin,
          "1 AS a",
          "2 AS b")
        .createOrReplaceTempView("t")
      val sqlText =
        """SELECT
          |  count(distinct a) FILTER (WHERE ST_Srid(g) = 0),
          |  count(distinct b)
          |FROM t""".stripMargin

      withSQLConf(
        SQLConf.GEOSPATIAL_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "3") {
        withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "-1") {
          checkAnswer(spark.sql(sqlText), Seq(Row(1L, 1L)))
        }
        withSQLConf(SQLConf.OPTIMIZE_EXPAND_RATIO.key -> "2") {
          val df = spark.sql(sqlText)
          checkAnswer(df, Seq(Row(1L, 1L)))
          assert(!hasPreAggBeforeExpand(df))
        }
      }
    }
  }

  test("correctness: session window predicate inputs") {
    // Overlapping windows must retain their original endpoints until the
    // filters run; grouping by the marked window would merge them instead.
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
      assert(!hasPreAggBeforeExpand(df))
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

  test("skips optimization for expression-based distinct (col1 + col2)") {
    withTempView("t") {
      spark.range(10000)
        .selectExpr(
          "id % 100 as key",
          "cast(id % 7 as int) as col1",
          "cast(id % 11 as int) as col2",
          "cast(id % 20 as int) as col3")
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
        // Verify optimization is skipped
        val hasPreAgg = df.queryExecution.optimizedPlan.collect {
          case e: Expand => e.child.isInstanceOf[Aggregate]
        }.exists(identity)
        assert(!hasPreAgg,
          "Should skip optimization for expression-based distinct")
        // Verify correctness
        checkAnswer(df, expected.toSeq)
      }
    }
  }
}
