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

package org.apache.spark.sql.analysis.resolver

import org.apache.spark.{SparkException, SparkThrowable}
import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.analysis.{
  UnresolvedAlias,
  UnresolvedAttribute,
  UnresolvedDataFrameStar,
  UnresolvedFunction
}
import org.apache.spark.sql.catalyst.analysis.resolver.ResolverRunner
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Ascending,
  Expression,
  GreaterThan,
  Literal,
  NamedExpression,
  SortOrder
}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LogicalPlan, Project, Sort}
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.internal.SQLConf

/**
 * Parity tests between the single-pass resolver and the fixed-point Analyzer. In dual run, a query
 * that both analyzers resolve must produce the same plan. Queries that should go through the
 * single-pass resolver are checked with [[checkSinglePassAnswer]], which proves that it ran.
 */
class SinglePassResolverDualRunSuite extends HybridAnalyzerSuiteBase {

  private def parsePlan(sqlText: String): LogicalPlan =
    spark.sessionState.sqlParser.parsePlan(sqlText)

  private def parseExpression(sqlText: String): Expression =
    spark.sessionState.sqlParser.parseExpression(sqlText)

  /**
   * Returns the analyzed plan of `df` with the single-pass result (dual run otherwise returns the
   * fixed-point one) and checks whether the single-pass analysis marker is present.
   */
  private def assertSinglePassMarker(df: => DataFrame, expectMarker: Boolean = true): DataFrame = {
    withSQLConf(SQLConf.ANALYZER_DUAL_RUN_RETURN_SINGLE_PASS_RESULT.key -> "true") {
      val dataFrame = df
      val marker = dataFrame.queryExecution.analyzed
        .getTagValue(ResolverRunner.SINGLE_PASS_ANALYSIS_MARKER)
      assert(
        marker.contains(true) == expectMarker,
        s"Single-pass marker is $marker, expected present: $expectMarker"
      )
      dataFrame
    }
  }

  /** Checks that `df` is resolved by the single-pass resolver and returns `expected`. */
  private def checkSinglePassAnswer(df: => DataFrame, expected: Seq[Row]): Unit = {
    withSQLConf(SQLConf.ANALYZER_DUAL_RUN_RETURN_SINGLE_PASS_RESULT.key -> "true") {
      checkAnswer(assertSinglePassMarker(df), expected)
    }
  }

  private def checkSinglePassAnswer(df: => DataFrame, expected: Row): Unit =
    checkSinglePassAnswer(df, Seq(expected))

  /**
   * Analyzes `query` in dual run and checks that it fails with the fixed-point Analyzer error,
   * which means that the single-pass resolver failed too.
   */
  private def checkFixedPointError(query: => DataFrame, conditionPrefix: String): Unit = {
    val exception = intercept[AnalysisException] {
      query.queryExecution.assertAnalyzed()
    }
    assert(exception.getCondition.startsWith(conditionPrefix), exception.getMessage)
  }

  testDualRun("Correlated subquery in HAVING references a grouping column") {
    checkSinglePassAnswer(
      sql(
        """
          |SELECT col1
          |FROM VALUES (1), (2) AS t(col1)
          |GROUP BY col1
          |HAVING EXISTS (SELECT 1 FROM VALUES (1) AS s(c) WHERE s.c = col1)
          |""".stripMargin
      ),
      Row(1)
    )
  }

  testDualRun("Correlated subquery in HAVING binds the grouping column, not a same-named alias") {
    // `a` in the subquery is the grouping column `t.a`, like in HAVING itself, so both rows
    // qualify. Binding it to the SELECT alias `a + 10` would return no rows.
    checkSinglePassAnswer(
      sql(
        """
          |SELECT a + 10 AS a
          |FROM VALUES (1, 2), (3, 4) AS t(a, b)
          |GROUP BY a
          |HAVING EXISTS (SELECT 1 FROM VALUES (2), (4) AS s(k) WHERE s.k - 1 = a)
          |""".stripMargin
      ),
      Seq(Row(11), Row(13))
    )
  }

  testDualRun("HAVING and ORDER BY over grouping analytics") {
    checkSinglePassAnswer(
      sql(
        """
          |SELECT a, sum(b) AS s
          |FROM VALUES (1, 10), (2, 20) AS t(a, b)
          |GROUP BY ROLLUP(a)
          |HAVING sum(b) > 10
          |ORDER BY a
          |""".stripMargin
      ),
      Seq(Row(null, 30), Row(2, 20))
    )
  }

  testDualRun("Positional parameters with legacy parameter substitution") {
    withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "true") {
      checkSinglePassAnswer(spark.sql("SELECT 1", Array(1)), Row(1))
      val explainOutput =
        assertSinglePassMarker(spark.sql("EXPLAIN SELECT ?", Array(1))).collect()
      assert(explainOutput.head.getString(0).contains("Project [1 AS"))

      // The guard is skipped here, so only analyze: collecting adds operators that the
      // single-pass resolver does not support.
      withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
        spark.sql("SELECT 1", Array(1)).queryExecution.assertAnalyzed()
        spark.sql("EXPLAIN SELECT ?", Array(1)).queryExecution.assertAnalyzed()
      }
    }
  }

  testDualRun("Recursive CTE self-reference whose case differs from the CTE name recurses") {
    val recursiveQuery =
      """
        |WITH RECURSIVE R(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5)
        |SELECT count(*), max(n) FROM R
        |""".stripMargin
    checkSinglePassAnswer(sql(recursiveQuery), Row(5, 5))

    // The self-reference recurses instead of binding a same-named outer CTE.
    checkSinglePassAnswer(
      sql(
        """
          |WITH r AS (SELECT 100 AS n)
          |SELECT count(*), max(n) FROM (
          |  WITH RECURSIVE R(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5)
          |  SELECT * FROM R
          |) q
          |""".stripMargin
      ),
      Row(5, 5)
    )

    // The self-reference recurses from a nested WITH inside the recursive step.
    checkSinglePassAnswer(
      sql(
        """
          |WITH RECURSIVE R(n) AS (
          |  SELECT 1
          |  UNION ALL (
          |    WITH s AS (SELECT n + 1 AS n FROM r WHERE n < 5)
          |    SELECT * FROM s
          |  )
          |)
          |SELECT count(*), max(n) FROM R
          |""".stripMargin
      ),
      Row(5, 5)
    )

    // The self-reference recurses instead of reading a same-named table.
    withTable("r") {
      sql("CREATE TABLE r (n INT) USING PARQUET")
      sql("INSERT INTO r VALUES (100)")
      checkSinglePassAnswer(sql(recursiveQuery), Row(5, 5))
    }
  }

  testDualRun("LIMIT ALL does not lift the recursion row limit inside subquery expressions") {
    withSQLConf(SQLConf.CTE_RECURSION_ROW_LIMIT.key -> "50") {
      val recursiveCte =
        """
          |WITH RECURSIVE t MAX RECURSION LEVEL 100 AS (
          |  SELECT 1 AS n UNION ALL SELECT n + 1 FROM t WHERE n < 60
          |)
          |""".stripMargin

      // An outer LIMIT ALL does not apply to a reference in a scalar subquery.
      assertRecursionRowLimitExceeded(
        recursiveCte + "SELECT (SELECT count(*) FROM t) AS c LIMIT ALL"
      )

      // An outer LIMIT ALL does not apply to a reference in an IN subquery.
      assertRecursionRowLimitExceeded(
        recursiveCte + "SELECT * FROM VALUES (1) AS v(c) WHERE c IN (SELECT n FROM t) LIMIT ALL"
      )

      // A LIMIT ALL inside the subquery applies to its own reference.
      checkSinglePassAnswer(
        sql(recursiveCte + "SELECT (SELECT count(*) FROM t LIMIT ALL) AS c"),
        Row(60)
      )
    }
  }

  testDualRun("Filter above HAVING does not prefer hidden output") {
    // An unresolved plan, as sent by Spark Connect for `df.filter(...)` over a HAVING query. `a`
    // in the Filter is the SELECT alias `a + 10`, not the grouping column.
    checkSinglePassAnswer(
      Dataset.ofRows(
        spark,
        Filter(
          GreaterThan(UnresolvedAttribute("a"), Literal(15)),
          parsePlan(
            "SELECT a + 10 AS a FROM VALUES (1), (6), (9) t(a) GROUP BY a HAVING a > 0"
          )
        )
      ),
      Seq(Row(16), Row(19))
    )
  }

  testDualRun("RepartitionByExpression above HAVING does not prefer hidden output") {
    checkSinglePassAnswer(
      sql(
        """
          |SELECT b AS a, a AS b
          |FROM VALUES (1, 2) t(a, b)
          |GROUP BY a, b
          |HAVING count(*) > 0
          |DISTRIBUTE BY a
          |""".stripMargin
      ),
      Row(2, 1)
    )
  }

  testDualRun("ORDER BY above a DataFrame select over an aggregate") {
    // Unresolved plans, as sent by Spark Connect for
    // `df.groupBy("a").agg(...).select("a").orderBy(...)`.
    def sortOverSelectOverAggregate(
        aggregateExpression: NamedExpression,
        sortKey: Expression): DataFrame = {
      Dataset.ofRows(
        spark,
        Sort(
          Seq(SortOrder(sortKey, Ascending)),
          global = true,
          Project(
            Seq(UnresolvedAttribute("a")),
            Aggregate(
              Seq(UnresolvedAttribute("a")),
              Seq(UnresolvedAttribute("a"), aggregateExpression),
              parsePlan("SELECT * FROM VALUES (1, 2, 3) AS t(a, b, c)")
            )
          )
        )
      )
    }

    checkFixedPointError(
      sortOverSelectOverAggregate(
        aggregateExpression = UnresolvedAlias(parseExpression("max(c)")),
        sortKey = parseExpression("sum(b)")
      ),
      conditionPrefix = "UNRESOLVED_COLUMN"
    )
    checkSinglePassAnswer(
      sortOverSelectOverAggregate(
        aggregateExpression = Alias(parseExpression("sum(b)"), "s")(),
        sortKey = UnresolvedAttribute("s")
      ),
      Row(1)
    )
  }

  testDualRun("ORDER BY and HAVING at the top of a derived table") {
    checkSinglePassAnswer(
      sql(
        """
          |SELECT *
          |FROM (SELECT col1 AS a, a + 1 AS b FROM VALUES (1) GROUP BY col1 ORDER BY col1) sq
          |""".stripMargin
      ),
      Row(1, 2)
    )
    checkSinglePassAnswer(
      sql(
        """
          |SELECT *
          |FROM (
          |  SELECT col1 AS alias FROM VALUES ('a') GROUP BY col1 HAVING (SELECT col1 = 'a')
          |) sq
          |""".stripMargin
      ),
      Row("a")
    )
  }

  testDualRun("count(df(\"*\")) resolves the DataFrame star by plan id") {
    withSQLConf(SQLConf.STRICT_DATAFRAME_COLUMN_RESOLUTION.key -> "false") {
      def countStar(planId: Long): DataFrame = {
        val relation = parsePlan("SELECT * FROM VALUES (1), (2) AS t(a)")
        relation.setTagValue(LogicalPlan.PLAN_ID_TAG, 7L)
        Dataset.ofRows(
          spark,
          Aggregate(
            Seq.empty,
            Seq(
              UnresolvedAlias(
                UnresolvedFunction(
                  Seq("count"),
                  Seq(UnresolvedDataFrameStar(planId)),
                  isDistinct = false
                )
              )
            ),
            relation
          )
        )
      }

      checkSinglePassAnswer(countStar(planId = 7L), Row(2))
      checkFixedPointError(countStar(planId = 8L), "CANNOT_RESOLVE_DATAFRAME_COLUMN")
    }
  }

  testDualRun("Pipe SET replacement subquery does not see enclosing CTEs") {
    withTable("t", "t2") {
      sql("CREATE TABLE t2 (c INT) USING PARQUET")
      sql("INSERT INTO t2 VALUES (0)")
      val query = "WITH t AS (SELECT 2 AS x) TABLE t2 |> SET c = (SELECT max(x) FROM t)"

      // Without a table `t`, the name does not resolve, as in the fixed-point Analyzer.
      val error = intercept[AnalysisException](sql(query))
      assert(error.getCondition == "TABLE_OR_VIEW_NOT_FOUND")

      // With a table `t`, the replacement subquery reads the table, not the CTE.
      sql("CREATE TABLE t (x INT) USING PARQUET")
      sql("INSERT INTO t VALUES (1)")
      // The enclosing CTE makes the plan fall back to the fixed-point Analyzer.
      checkAnswer(assertSinglePassMarker(sql(query), expectMarker = false), Row(1))

      // A CTE defined inside the replacement subquery is visible there.
      checkSinglePassAnswer(
        sql("TABLE t2 |> SET c = (WITH u AS (SELECT 3 AS x) SELECT max(x) FROM u)"),
        Row(3)
      )
    }
  }

  testDualRun("SET VARIABLE assigns the DEFAULT of each target when the statement runs") {
    withSessionVariable("ts1", "ts2", "ts3", "label", "folded", "c1", "c2", "c3") {
      sql("DECLARE VARIABLE ts1 TIMESTAMP DEFAULT current_timestamp()")
      sql("DECLARE VARIABLE ts2 TIMESTAMP DEFAULT current_timestamp()")
      sql("DECLARE VARIABLE ts3 TIMESTAMP")
      sql("DECLARE VARIABLE label STRING DEFAULT 'initial'")

      // Each DEFAULT is the default of the target it assigns, and the statement computes all of
      // them with one current time.
      sql("SET VAR label = 'changed'")
      checkSinglePassAnswer(sql("SET VAR ts1 = DEFAULT, ts2 = DEFAULT, label = DEFAULT"), Nil)
      checkAnswer(sql("SELECT ts1 = ts2, label"), Row(true, "initial"))

      sql("SET VAR label = 'changed'")
      checkSinglePassAnswer(
        sql("SET VAR (ts1, label, ts2) = (VALUES (DEFAULT, DEFAULT, DEFAULT))"),
        Nil
      )
      checkAnswer(sql("SELECT ts1 = ts2, label"), Row(true, "initial"))

      // The current time of a DEFAULT is the one of the statement.
      checkSinglePassAnswer(sql("SET VAR ts1 = DEFAULT, ts3 = current_timestamp()"), Nil)
      checkAnswer(sql("SELECT ts1 = ts3"), Row(true))
      checkSinglePassAnswer(
        sql("SET VAR (ts1, ts3) = (VALUES (DEFAULT, current_timestamp()))"),
        Nil
      )
      checkAnswer(sql("SELECT ts1 = ts3"), Row(true))

      // A DEFAULT after a star takes the default of the target of its expanded position.
      sql("DECLARE VARIABLE c1 INT DEFAULT 10")
      sql("DECLARE VARIABLE c2 INT DEFAULT 20")
      sql("DECLARE VARIABLE c3 INT DEFAULT 30")
      checkSinglePassAnswer(
        sql("SET VAR (c1, c2, c3) = (SELECT *, DEFAULT FROM VALUES (1, 2) AS t(x, y))"),
        Nil
      )
      checkAnswer(sql("SELECT c1, c2, c3"), Row(1, 2, 30))
      checkFixedPointError(
        sql("SET VAR (c1, c2, c3) = (SELECT *, DEFAULT FROM VALUES (1, 2, 3) AS t(x, y, z))"),
        "UNRESOLVED_COLUMN"
      )

      sql("SET VAR label = 'changed'")
      checkSinglePassAnswer(
        sql("SET VAR (label) = (SELECT DEFAULT FROM VALUES (1), (2) AS t(c1) ORDER BY c1 LIMIT 1)"),
        Nil
      )
      checkAnswer(sql("SELECT label"), Row("initial"))

      // A constant default is folded, so a VALUES row can hold it.
      sql("DECLARE VARIABLE folded INT DEFAULT nullif(1, 2)")
      sql("SET VAR folded = 5")
      checkSinglePassAnswer(sql("SET VAR (folded) = (VALUES (DEFAULT))"), Nil)
      checkAnswer(sql("SELECT folded"), Row(1))

      // A column named `default` is not the DEFAULT of the target.
      checkSinglePassAnswer(
        sql("SET VAR (label) = (SELECT DEFAULT FROM VALUES ('column') AS t(default))"),
        Nil
      )
      checkAnswer(sql("SELECT label"), Row("column"))

      checkFixedPointError(sql("SET VAR label = 'x' || DEFAULT"), "DEFAULT_PLACEMENT_INVALID")
      checkFixedPointError(
        sql("SET VAR (label) = (SELECT (SELECT DEFAULT))"),
        "UNRESOLVED_COLUMN"
      )
    }
  }

  /**
   * Runs `query` and checks that it fails with RECURSION_ROW_LIMIT_EXCEEDED. Subquery execution
   * may wrap the error, so the first cause with an error condition is checked.
   */
  private def assertRecursionRowLimitExceeded(query: String): Unit = {
    val df = assertSinglePassMarker(sql(query))
    val exception = intercept[SparkException](df.collect())
    val error = Iterator
      .iterate[Throwable](exception)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case error: SparkThrowable if error.getCondition != null => error }
      .getOrElse(fail(s"No error condition in the causes of $exception"))
    checkError(
      exception = error,
      condition = "RECURSION_ROW_LIMIT_EXCEEDED",
      parameters = Map("rowLimit" -> "50")
    )
  }
}
