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
  AttributeReference,
  CurrentDate,
  Expression,
  GreaterThan,
  Literal,
  NamedExpression,
  SortOrder
}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  LogicalPlan,
  Project,
  RepartitionByExpression,
  Sort
}
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.functions.{col, count}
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

  testDualRun("ORDER BY resolves a column below the SELECT list before a literal function") {
    /** Returns the first sort key of the analyzed plan of `df`. */
    def firstSortKey(df: DataFrame): Expression =
      df.queryExecution.analyzed.collectFirst { case s: Sort => s.order.head.child }.get

    def assertSortsByColumn(df: DataFrame): Unit = firstSortKey(df) match {
      case a: AttributeReference => assert(a.name == "current_date")
      case other => fail(s"Expected the column `current_date`, got $other")
    }

    def assertDistributesByColumn(df: DataFrame): Unit =
      df.queryExecution.analyzed.collectFirst {
        case r: RepartitionByExpression => r.partitionExpressions.head
      }.get match {
        case a: AttributeReference => assert(a.name == "current_date")
        case other => fail(s"Expected the column `current_date`, got $other")
      }

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      // `current_date` is a column of the subquery that the SELECT list does not return. Both
      // analyzers sort by it, not by the function `current_date()`.
      val hiddenColumn = """
        |SELECT a
        |FROM (SELECT a, `current_date` FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`))
        |ORDER BY current_date, a
        |""".stripMargin
      checkSinglePassAnswer(sql(hiddenColumn), Seq(Row(2), Row(1)))
      assertSortsByColumn(sql(hiddenColumn))
      checkAnswer(sql(hiddenColumn), Seq(Row(2), Row(1)))

      // A grouping column of that name wins too.
      val groupingColumn = """
        |SELECT count(*) FROM VALUES (1, 20), (2, 10), (3, 10) AS t(a, `current_date`)
        |GROUP BY current_date
        |ORDER BY current_date
        |""".stripMargin
      checkSinglePassAnswer(sql(groupingColumn), Seq(Row(2), Row(1)))
      assertSortsByColumn(sql(groupingColumn))

      // In an aggregate function, the name is the column of the aggregate input. With the
      // function, the maximum would be the same for both groups.
      val aggregateArgument = """
        |SELECT a FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`)
        |GROUP BY a
        |ORDER BY max(current_date)
        |""".stripMargin
      checkSinglePassAnswer(sql(aggregateArgument), Seq(Row(2), Row(1)))
      checkAnswer(sql(aggregateArgument), Seq(Row(2), Row(1)))

      // SORT BY, and DISTRIBUTE BY and the sort of CLUSTER BY, use the column too. They sort only
      // within each partition, so the rows are compared without their order.
      def checkSinglePassRows(df: => DataFrame, expected: Seq[Int]): Unit =
        assert(assertSinglePassMarker(df).collect().map(_.getInt(0)).sorted.toSeq == expected)
      val sortBy = "SELECT a FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`) " +
        "SORT BY current_date"
      checkSinglePassRows(sql(sortBy), Seq(1, 2))
      assertSortsByColumn(sql(sortBy))
      val clusterBy = "SELECT a FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`) " +
        "CLUSTER BY current_date"
      checkSinglePassRows(sql(clusterBy), Seq(1, 2))
      assertSortsByColumn(sql(clusterBy))
      assertDistributesByColumn(sql(clusterBy))
      // A REPARTITION hint, and DISTRIBUTE BY a grouping column, use the column too.
      val hint = "SELECT /*+ REPARTITION(current_date) */ a " +
        "FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`)"
      checkSinglePassRows(sql(hint), Seq(1, 2))
      assertDistributesByColumn(sql(hint))
      val groupedDistributeBy = """
        |SELECT count(*) FROM VALUES (1, 20), (2, 10), (3, 10) AS t(a, `current_date`)
        |GROUP BY current_date
        |DISTRIBUTE BY current_date
        |""".stripMargin
      checkSinglePassAnswer(sql(groupedDistributeBy), Seq(Row(1), Row(2)))
      assertDistributesByColumn(sql(groupedDistributeBy))

      // A DataFrame sort or repartition by the name of a column below the select uses it too.
      val df = sql("SELECT * FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`)")
      checkSinglePassAnswer(df.select("a").orderBy("current_date"), Seq(Row(2), Row(1)))
      assertSortsByColumn(df.select("a").orderBy("current_date"))
      checkSinglePassAnswer(df.select("a").repartition(col("current_date")), Seq(Row(1), Row(2)))
      assertDistributesByColumn(df.select("a").repartition(col("current_date")))
      // Also through more than one Project. The single-pass resolver does not analyze this
      // DataFrame, so only the fixed-point plan is checked.
      val twoProjects = df.select("a", "current_date").select("a").repartition(col("current_date"))
      checkAnswer(twoProjects, Seq(Row(1), Row(2)))
      assertDistributesByColumn(twoProjects)

      // A DataFrame filter by the name of a column below the select uses it too. The column drops
      // the row where it is NULL, and the function `current_date()` would keep both rows.
      def filterCondition(df: DataFrame): Expression =
        df.queryExecution.analyzed.collectFirst { case f: Filter => f.condition }.get
      val withNull = sql(
        "SELECT * FROM VALUES (1, 20), (2, CAST(NULL AS INT)) AS t(a, `current_date`)")
      checkSinglePassAnswer(withNull.select("a").filter("current_date IS NOT NULL"), Seq(Row(1)))
      checkSinglePassAnswer(withNull.select("a").where(col("current_date").isNotNull), Seq(Row(1)))
      assert(!filterCondition(withNull.select("a").filter("current_date IS NOT NULL"))
        .exists(_.isInstanceOf[CurrentDate]))
      // The single-pass resolver does not resolve a DataFrame filter on top of an aggregate, so
      // only the fixed-point result is checked there. On top of an aggregate, inside an aggregate
      // function the name is the column of the aggregate input. It is NULL for the group a = 2,
      // and the function would keep both groups.
      val filteredAggregateArgument = withNull.groupBy("a").agg(count("*"))
        .filter("max(current_date) IS NOT NULL").select("a")
      checkAnswer(filteredAggregateArgument, Seq(Row(1)))
      assert(!filterCondition(filteredAggregateArgument).exists(_.isInstanceOf[CurrentDate]))
      // On top of an aggregate, a column that is not grouped can not be used, so the name is the
      // function, also where the type of the column does not fit.
      Seq("current_date IS NOT NULL", "current_date < DATE '2100-01-01'").foreach { condition =>
        val aggregated = withNull.groupBy("a").count().filter(condition).select("a")
        checkAnswer(aggregated, Seq(Row(1), Row(2)))
        assert(filterCondition(aggregated).exists(_.isInstanceOf[CurrentDate]), condition)
      }

      // Without such a column, `current_date` is the function. A column that is not grouped can
      // not be used here, so the name is the function as well.
      Seq(
        "SELECT a FROM VALUES (2), (1) AS t(a) ORDER BY current_date, a",
        """
          |SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `current_date`)
          |GROUP BY a
          |ORDER BY current_date, a
          |""".stripMargin
      ).foreach { query =>
        checkSinglePassAnswer(sql(query), Seq(Row(1), Row(2)))
        assert(firstSortKey(sql(query)).isInstanceOf[CurrentDate])
      }

      // A column that is not grouped is not used either where its type does not fit, as for the
      // INT column `current_date` compared with a DATE.
      Seq(
        "current_date < DATE '2030-01-01'",
        "date_add(current_date, 1)"
      ).foreach { key =>
        val query = "SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `current_date`) " +
          s"GROUP BY a ORDER BY $key, a"
        checkSinglePassAnswer(sql(query), Seq(Row(1), Row(2)))
        checkAnswer(sql(query), Seq(Row(1), Row(2)))
        assert(firstSortKey(sql(query)).exists(_.isInstanceOf[CurrentDate]), key)
      }

      // A part of a sort key that is a whole grouping expression keeps its column, and a column
      // that is only inside a grouping expression is not grouped.
      val byGroupingExpression = "SELECT `current_date` + 1 AS x " +
        "FROM VALUES (1, 20), (2, 10) AS t(a, `current_date`) GROUP BY `current_date` + 1 "
      val groupingExpressionKey = sql(byGroupingExpression + "ORDER BY current_date + 1 DESC")
      checkSinglePassAnswer(groupingExpressionKey, Seq(Row(21), Row(11)))
      checkAnswer(groupingExpressionKey, Seq(Row(21), Row(11)))
      assert(!firstSortKey(groupingExpressionKey).exists(_.isInstanceOf[CurrentDate]))
      val insideGroupingExpression =
        sql(byGroupingExpression + "ORDER BY current_date < DATE '2030-01-01', x")
      checkSinglePassAnswer(insideGroupingExpression, Seq(Row(11), Row(21)))
      checkAnswer(insideGroupingExpression, Seq(Row(11), Row(21)))
      assert(firstSortKey(insideGroupingExpression).exists(_.isInstanceOf[CurrentDate]))
    }
  }

  test("the legacy config resolves a literal function before a column below the SELECT list") {
    // The resolver guard rejects the legacy config, so the dual run runs only the fixed-point
    // analyzer, which sorts and distributes by the function `current_date()`.
    withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.CASE_SENSITIVE.key -> "false",
        SQLConf.LEGACY_LITERAL_FUNCTION_BEFORE_MISSING_COLUMN.key -> "true") {
      val query = "SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `current_date`) " +
        "CLUSTER BY current_date"
      val analyzed = sql(query).queryExecution.analyzed
      assert(analyzed.collectFirst { case s: Sort => s.order.head.child }.get
        .isInstanceOf[CurrentDate])
      assert(analyzed.collectFirst {
        case r: RepartitionByExpression => r.partitionExpressions.head
      }.get.isInstanceOf[CurrentDate])
      val orderBy = "SELECT a FROM VALUES (2, 10), (1, 20) AS t(a, `current_date`) " +
        "ORDER BY current_date, a"
      checkAnswer(sql(orderBy), Seq(Row(1), Row(2)))
      // The single-pass resolver did not run.
      assertSinglePassMarker(sql(orderBy), expectMarker = false)
      // A DataFrame filter by the name of a column below the select uses the function too.
      val withNull = sql(
        "SELECT * FROM VALUES (1, 20), (2, CAST(NULL AS INT)) AS t(a, `current_date`)")
      val filtered = withNull.select("a").filter("current_date IS NOT NULL")
      checkAnswer(filtered, Seq(Row(1), Row(2)))
      assert(filtered.queryExecution.analyzed.collectFirst { case f: Filter => f.condition }.get
        .exists(_.isInstanceOf[CurrentDate]))
      // Over an aggregate, the legacy order also uses the function for a grouping column.
      val grouped = "SELECT count(*) FROM VALUES (1, 20), (2, 10), (3, 10) " +
        "AS t(a, `current_date`) GROUP BY current_date ORDER BY current_date"
      assert(sql(grouped).queryExecution.analyzed.collectFirst {
        case s: Sort => s.order.head.child
      }.get.isInstanceOf[CurrentDate])
    }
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
