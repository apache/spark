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
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.analysis.resolver.{
  AnalyzerBridgeState,
  ExplicitlyUnsupportedResolverFeature,
  Resolver,
  ResolverGuard
}
import org.apache.spark.sql.catalyst.expressions.{
  Ascending,
  JsonArray,
  JsonObjectExpr,
  Literal,
  PipeOperator,
  PipeSetInput,
  SortOrder
}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class ResolverGuardSuite extends ResolverGuardSuiteBase {
  test("Select * from an inline table") {
    checkResolverGuard("SELECT * FROM VALUES(1,2,3)")
  }

  test("Select the named parameters from an inline table") {
    checkResolverGuard("SELECT col1,col2,col3 FROM VALUES(1,2,3)")
  }

  test("Inline table as a top level operator") {
    checkResolverGuard("VALUES(1,2,3)")
  }

  test("Select one row") {
    checkResolverGuard("SELECT 'Hello world!'")
  }

  test("Where clause with a literal") {
    checkResolverGuard(
      "SELECT * FROM VALUES(1, 2, false), (3, 4, true) WHERE true"
    )
  }

  test("Limit clause with a literal") {
    checkResolverGuard(
      "SELECT * FROM VALUES(1, 2, false), (3, 4, true) LIMIT 1"
    )
  }

  test("Offset clause with a literal") {
    checkResolverGuard(
      "SELECT * FROM VALUES(1, 2, false), (3, 4, true) OFFSET 1"
    )
  }

  test("Tail clause with a literal") {
    checkResolverGuard(
      Tail(
        Literal(1),
        sql("SELECT * FROM VALUES(1, 2, false), (3, 4, true)").queryExecution.logical
      ),
      None
    )
  }

  test("Where clause with an attribute") {
    checkResolverGuard(
      "SELECT * FROM VALUES(1, 2, false), (3, 4, true) WHERE col3"
    )
  }

  test("Explicit cast with auto-alias") {
    checkResolverGuard(
      "SELECT CAST(1 AS DECIMAL(3,2))"
    )
  }

  test("Multipart attribute name") {
    checkResolverGuard("SELECT table.col1 FROM VALUES(1) AS table")
  }

  test("Predicates") {
    checkResolverGuard("SELECT true and false")
    checkResolverGuard("SELECT true or false")
    checkResolverGuard(
      "SELECT col1 from VALUES(1,2) where true and false or true"
    )
    checkResolverGuard("SELECT 1 = 2")
    checkResolverGuard("SELECT 1 != 2")
    checkResolverGuard("SELECT 1 IN (1,2,3)")
    checkResolverGuard("SELECT 1 NOT IN (1,2,3)")
    checkResolverGuard("SELECT 1 IS NULL")
    checkResolverGuard("SELECT 1 IS NOT NULL")
    checkResolverGuard("SELECT INTERVAL '1' DAY > INTERVAL '1' HOUR")
  }

  test("Star target") {
    checkResolverGuard("SELECT table.* FROM VALUES(1) as table")
  }

  test("SPARK-59146: pipe SET retains qualified source columns") {
    checkResolverGuard(
      "VALUES (1, 10) AS t(a, b) |> SET a = a + 1 |> SELECT a, t.a, t.b")
    checkResolverGuard(
      "VALUES (1, 2, 3) AS t(a, b, c) |> SET b = 20 |> SELECT t.*")
    val repeatedSourceQuery =
      "VALUES (1, 2) AS s(a, b) |> SELECT a, a, b " +
        "|> AS t |> SET b = 3 |> SELECT t.*"
    checkResolverGuard(repeatedSourceQuery)
    val sequentialAssignmentsQuery =
      "VALUES (1, 10) AS t(a, b) " +
        "|> SET a = a + 1, b = b + 1 |> SELECT a, b, t.*"
    checkResolverGuard(sequentialAssignmentsQuery)
    checkResolverGuard(
      "SELECT 1 AS x, NAMED_STRUCT('x', 2) AS col " +
        "|> AS col |> SET x = x + 1 |> SELECT x, col.x")

    withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      // Dataset collection analyzes a DeserializeToObject, which is not supported by the
      // single-pass resolver, so execute the already-resolved physical plan directly.
      val qualifiedColumnRows = sql(
        "VALUES (1, 10) AS t(a, b) |> SET a = a + 1 |> SELECT a, t.a, t.b"
      ).queryExecution.executedPlan.executeCollectPublic()
      assert(qualifiedColumnRows.toSeq === Seq(Row(2, 1, 10)))

      val qualifiedStarRows = sql(
        "VALUES (1, 2, 3) AS t(a, b, c) |> SET b = 20 |> SELECT t.*"
      ).queryExecution.executedPlan.executeCollectPublic()
      assert(qualifiedStarRows.toSeq === Seq(Row(1, 2, 3)))

      val repeatedSource = sql(repeatedSourceQuery)
      assert(repeatedSource.schema.fieldNames === Array("a", "a", "b"))
      val repeatedSourceRows = repeatedSource.queryExecution.executedPlan.executeCollectPublic()
      assert(repeatedSourceRows.toSeq === Seq(Row(1, 1, 2)))

      val sequentialAssignments = sql(sequentialAssignmentsQuery)
      val sequentialAssignmentRows =
        sequentialAssignments.queryExecution.executedPlan.executeCollectPublic()
      assert(sequentialAssignmentRows.toSeq === Seq(Row(2, 11, 1, 10)))
    }

    val aliasQuery = "VALUES (1, 10) AS t(a, b) |> SET a = a + 1 |> AS u"
    checkResolverGuard(aliasQuery)
    withSQLConf(
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      assert(sql(aliasQuery).schema.fieldNames === Array("a", "b"))
    }
  }

  test("SPARK-59146: retained columns follow outer join nullability") {
    val outerJoinQueries = Seq(
      "VALUES (1) AS t(a) |> SET a = a + 1 " +
        "|> RIGHT OUTER JOIN VALUES (3) AS u(c) ON a = c |> SELECT t.a" ->
        Set(Row(null)),
      "VALUES (1) AS t(a) |> SET a = a + 1 " +
        "|> RIGHT OUTER JOIN VALUES (3) AS u(a) USING (a) |> SELECT t.a" ->
        Set(Row(null)),
      "VALUES (1) AS t(a) |> SET a = a + 1 " +
        "|> FULL OUTER JOIN VALUES (3) AS u(c) ON a = c |> SELECT t.a" ->
        Set(Row(1), Row(null)),
      "VALUES (1) AS t(a) |> SET a = a + 1 " +
        "|> FULL OUTER JOIN VALUES (3) AS u(a) USING (a) |> SELECT t.a" ->
        Set(Row(1), Row(null)))
    outerJoinQueries.foreach { case (query, _) => checkResolverGuard(query) }

    Seq(false, true).foreach { singlePassEnabled =>
      withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePassEnabled.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        outerJoinQueries.foreach { case (query, expectedRows) =>
          val result = sql(query)
          assert(result.schema.fieldNames === Array("a"))
          assert(result.schema("a").nullable)
          val rows = result.queryExecution.executedPlan.executeCollectPublic()
          assert(rows.toSet === expectedRows)
        }
      }
    }
  }

  test("SPARK-59146: missing attributes cross pipe SET input in dual-run analysis") {
    // Analyze the Sort together with the parsed SET plan, so that the missing attribute is
    // inserted through the PipeSetInput marker. `sql(...).orderBy(...)` would analyze the SET
    // eagerly, which removes the marker before the Sort is resolved.
    val parsedPlan = spark.sessionState.sqlParser.parsePlan(
      "SELECT x FROM VALUES (1, 2), (3, 0) AS t(x, y) |> SET x = x + 1")
    assert(parsedPlan.exists(_.isInstanceOf[PipeSetInput]))
    val sortedPlan = Sort(
      Seq(SortOrder(UnresolvedAttribute("y"), Ascending)), global = true, parsedPlan)
    checkResolverGuard(sortedPlan, unsupportedReason = None)
    withSQLConf(
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      val dataFrame = org.apache.spark.sql.classic.Dataset.ofRows(spark, sortedPlan)
      assert(dataFrame.collect().map(_.getInt(0)) === Array(4, 2))
    }
  }

  test("SPARK-59146: set operations exclude pipe SET retained columns in single-pass analysis") {
    val setOperationQueries = Seq(
      "VALUES (1, 10) AS t(a, b) |> SET a = a + 1 |> UNION ALL VALUES (2, 20)" ->
        Set(Row(2, 10), Row(2, 20)),
      "VALUES (1, 10) AS t(a, b) |> SET a = a + 1 |> INTERSECT VALUES (2, 10)" ->
        Set(Row(2, 10)),
      "VALUES (1, 10) AS t(a, b) |> SET a = a + 1 |> EXCEPT VALUES (2, 20)" ->
        Set(Row(2, 10)))
    setOperationQueries.foreach { case (query, _) => checkResolverGuard(query) }

    withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      setOperationQueries.foreach { case (query, expectedRows) =>
        withClue(s"Query: $query") {
          val result = sql(query)
          assert(result.schema.fieldNames === Array("a", "b"))
          assert(result.queryExecution.executedPlan.executeCollectPublic().toSet === expectedRows)
        }
      }
    }
  }

  test("SPARK-59146: a struct field takes precedence over a hidden USING join key") {
    // The single-pass resolver picks the hidden join key here, as it did before pipe SET kept
    // its input row, so check the fixed-point analyzer on its own.
    withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      checkAnswer(
        sql("SELECT p.id FROM VALUES (named_struct('id', 7), 1) AS o(p, id) " +
          "JOIN VALUES (1) AS p(id) USING (id)"),
        Row(7))

      // SET, EVAL and DROP above the join do not retain the hidden key as part of their input
      // row, so the struct field keeps its precedence.
      Seq("SET z = 1", "EVAL z = 1", "DROP z").foreach { operator =>
        val query = "VALUES (named_struct('id', 7), 1, 0) AS o(p, id, z) " +
          s"|> INNER JOIN VALUES (1) AS p(id) USING (id) |> $operator |> SELECT p.id"
        withClue(s"Query: $query") {
          checkAnswer(sql(query), Row(7))
        }
      }
    }
  }

  test("SPARK-59146: hidden join keys below pipe SET or DROP are not retained") {
    // A qualified star returns the same columns with and without a SET or DROP above the join,
    // also when a projection re-exposed the hidden key. The single-pass resolver does not support
    // pipe SELECT items that are expressions rather than column references or stars, such as
    // COUNT(t2.*), or pipe AGGREGATE, so pipe-operators.sql covers COUNT with the fixed-point
    // analyzer.
    val joins = Seq(
      "VALUES (1, 10) AS t1(k, v) |> INNER JOIN VALUES (1, 20) AS t2(k, w) USING (k) " +
        "|> SELECT *, t2.k" -> Row(1, 20, 1),
      "VALUES (1, 10) AS t1(k, v) |> NATURAL JOIN VALUES (1, 20) AS t2(k, w)" -> Row(1, 20))
    // A SET with several assignments carries the hidden keys through the projection of each
    // assignment, as chained SET operators do.
    val operators =
      Seq("", "|> SET v = 0", "|> DROP v", "|> SET v = 0, w = 1", "|> SET v = 0 |> SET w = 1")
    def qualifiedStarQuery(join: String, operator: String): String =
      s"$join $operator |> SELECT t2.*"
    for ((join, _) <- joins; operator <- operators) {
      val query = qualifiedStarQuery(join, operator)
      withClue(s"Query: $query") {
        checkResolverGuard(query)
      }
    }

    Seq(false, true).foreach { singlePassEnabled =>
      withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePassEnabled.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        joins.foreach { case (join, expectedRow) =>
          val rowsByOperator = operators.map { operator =>
            val query = qualifiedStarQuery(join, operator)
            operator -> sql(query).queryExecution.executedPlan.executeCollectPublic().toSeq
          }
          withClue(s"Single-pass: $singlePassEnabled, join: $join") {
            assert(rowsByOperator.map(_._2).distinct === Seq(rowsByOperator.head._2),
              rowsByOperator)
            if (!singlePassEnabled) {
              assert(rowsByOperator.head._2 === Seq(expectedRow))
            }
          }
        }
      }
    }
  }

  test("SPARK-59146: pipe SET and EVAL with several assignments match chained operators") {
    def queries(operator: String): (String, String) = {
      val select = "|> SELECT a, b, t.a, t.b, t.*"
      s"VALUES (1, 10) AS t(a, b) |> $operator a = a + 1, b = t.a + b $select" ->
        s"VALUES (1, 10) AS t(a, b) |> $operator a = a + 1 |> $operator b = t.a + b $select"
    }
    // The single-pass resolver supports pipe SET, but not pipe EVAL.
    val (severalSetAssignments, chainedSets) = queries("SET")
    checkResolverGuard(severalSetAssignments)
    checkResolverGuard(chainedSets)

    Seq(false, true).foreach { singlePassEnabled =>
      withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePassEnabled.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        def rows(query: String): Seq[Row] =
          sql(query).queryExecution.executedPlan.executeCollectPublic().toSeq
        val operators = if (singlePassEnabled) Seq("SET") else Seq("SET", "EVAL")
        operators.foreach { operator =>
          val (severalAssignments, chained) = queries(operator)
          withClue(s"Single-pass: $singlePassEnabled, query: $severalAssignments") {
            assert(rows(severalAssignments) === Seq(Row(2, 11, 1, 10, 1, 10)))
            assert(rows(chained) === Seq(Row(2, 11, 1, 10, 1, 10)))
          }
        }
      }
    }
  }

  test("SPARK-59146: a hidden USING join key below pipe SET survives analysis") {
    // A later USING join copies the hidden key into its hidden output, which a DataFrame
    // operation on the analyzed result still reaches, as without the SET.
    def selectHiddenKey(operator: String): Either[String, Seq[Row]] = {
      val query = "FROM VALUES (1, 10) AS o(id, x) JOIN VALUES (1, 20) AS p(id, y) USING (id) " +
        s"$operator |> JOIN VALUES (1, 30) AS q(id, z) USING (id)"
      try {
        Right(sql(query).select("p.id").queryExecution.executedPlan.executeCollectPublic().toSeq)
      } catch {
        case e: SparkThrowable => Left(e.getCondition)
      }
    }
    Seq(false, true).foreach { singlePassEnabled =>
      withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePassEnabled.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        withClue(s"Single-pass: $singlePassEnabled") {
          val withoutSet = selectHiddenKey("")
          assert(selectHiddenKey("|> SET x = 0") === withoutSet)
          if (!singlePassEnabled) {
            assert(withoutSet === Right(Seq(Row(1))))
          }
        }
      }
    }
  }

  test("SPARK-59146: subquery expressions over pipe SET or DROP return their visible output") {
    val queries = Seq(
      "SELECT (VALUES (1, 10) AS t(a, b) |> DROP a) AS x" -> Row(10),
      "SELECT (VALUES (1) AS t(a) |> SET a = a + 1) AS x" -> Row(2),
      "SELECT 10 IN (VALUES (1, 10) AS t(a, b) |> DROP a) AS x" -> Row(true),
      "SELECT EXISTS (VALUES (1) AS t(a) |> SET a = a + 1) AS x" -> Row(true))
    queries.foreach { case (query, _) =>
      withClue(s"Query: $query") {
        checkResolverGuard(query)
      }
    }

    Seq(false, true).foreach { singlePassEnabled =>
      withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePassEnabled.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        queries.foreach { case (query, expectedRow) =>
          withClue(s"Single-pass: $singlePassEnabled, query: $query") {
            val rows = sql(query).queryExecution.executedPlan.executeCollectPublic()
            assert(rows.toSeq === Seq(expectedRow))
          }
        }
      }
    }
  }

  test("SPARK-59146: retained columns do not change terminal operator output") {
    val terminalFilterQuery =
      "VALUES (1, 10) AS t(a, b) |> SET a = a + 1 |> WHERE t.a = 1"
    val terminalFilter = sql(terminalFilterQuery)
    assert(terminalFilter.schema.fieldNames === Array("a", "b"))
    assert(terminalFilter.collect().toSeq === Seq(Row(2, 10)))

    // Pipe WHERE is unsupported in single-pass, so isolate its supported Filter subtree.
    val parsedFilter = spark.sessionState.sqlParser.parsePlan(terminalFilterQuery)
      .asInstanceOf[Filter]
    val filterWithoutPipeBoundary = parsedFilter.copy(
      child = parsedFilter.child.asInstanceOf[PipeOperator].child)
    val resolver = new Resolver(
      catalogManager = spark.sessionState.catalogManager,
      extensions = spark.sessionState.analyzer.singlePassResolverExtensions,
      metadataResolverExtensions =
        spark.sessionState.analyzer.singlePassMetadataResolverExtensions)
    val resolvedFilter = resolver.lookupMetadataAndResolve(filterWithoutPipeBoundary)
    assert(resolvedFilter.schema.fieldNames === Array("a", "b"))
    val resolvedFilterRows =
      spark.sessionState.executePlan(resolvedFilter).executedPlan.executeCollectPublic()
    assert(resolvedFilterRows.toSeq === Seq(Row(2, 10)))

    val terminalOrderByQuery =
      "VALUES (2, 20), (1, 10) AS t(a, b) |> SET a = -a ORDER BY t.a"
    val terminalSortByQuery =
      "VALUES (2, 20), (1, 10) AS t(a, b) |> SET a = -a SORT BY t.a"
    Seq(terminalOrderByQuery, terminalSortByQuery).foreach(query => checkResolverGuard(query))
    val terminalJoinQuery =
      "VALUES (1, 10) AS t(a, b) |> SET a = a + 1 " +
        "|> INNER JOIN VALUES (1, 20) AS u(c, d) ON t.a = u.c"
    val terminalSemiJoinQuery =
      "VALUES (1, 10) AS t(a, b) |> SET a = a + 1 " +
        "|> LEFT SEMI JOIN VALUES (2) AS u(c) ON a = u.c"
    val terminalBoundaryCases = Seq(
      (terminalJoinQuery, Array("a", "b", "c", "d"), Seq(Row(2, 10, 1, 20))),
      (s"$terminalJoinQuery |> AS v", Array("a", "b", "c", "d"), Seq(Row(2, 10, 1, 20))),
      (s"$terminalJoinQuery LIMIT 1", Array("a", "b", "c", "d"), Seq(Row(2, 10, 1, 20))),
      (s"$terminalJoinQuery OFFSET 0", Array("a", "b", "c", "d"), Seq(Row(2, 10, 1, 20))),
      (s"$terminalJoinQuery ORDER BY a", Array("a", "b", "c", "d"), Seq(Row(2, 10, 1, 20))),
      (
        s"$terminalJoinQuery |> TABLESAMPLE (100 PERCENT)",
        Array("a", "b", "c", "d"),
        Seq(Row(2, 10, 1, 20))
      ),
      (
        s"WITH x AS (SELECT 1) $terminalJoinQuery",
        Array("a", "b", "c", "d"),
        Seq(Row(2, 10, 1, 20))
      ),
      (
        s"WITH x AS ($terminalJoinQuery) SELECT * FROM x",
        Array("a", "b", "c", "d"),
        Seq(Row(2, 10, 1, 20))
      ),
      (
        "WITH x AS (VALUES (1, 10) AS t(a, b) |> SET a = a + 1) SELECT * FROM x",
        Array("a", "b"),
        Seq(Row(2, 10))
      ),
      (
        s"SELECT * FROM ($terminalJoinQuery LIMIT 1) AS v",
        Array("a", "b", "c", "d"),
        Seq(Row(2, 10, 1, 20))
      ),
      (s"$terminalSemiJoinQuery ORDER BY t.a", Array("a", "b"), Seq(Row(2, 10))),
      (
        s"$terminalJoinQuery |> SELECT a, t.a, c",
        Array("a", "a", "c"),
        Seq(Row(2, 1, 1))
      )
    )
    terminalBoundaryCases.foreach { case (query, _, _) =>
      withClue(s"Query: $query") {
        checkResolverGuard(query)
      }
    }
    val limitSelectQuery =
      s"$terminalJoinQuery |> LIMIT 1 |> SELECT a, t.a, c"
    def limitSelectPlan: LogicalPlan = {
      spark.sessionState.sqlParser.parsePlan(limitSelectQuery).transformDown {
        case pipeOperator: PipeOperator => pipeOperator.child
      }
    }
    checkResolverGuard(limitSelectPlan, unsupportedReason = None)
    withSQLConf(
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      terminalBoundaryCases.foreach { case (query, _, _) =>
        withClue(s"Query: $query") {
          assert(sql(query).queryExecution.analyzed.resolved)
        }
      }
      val limitSelectResult = org.apache.spark.sql.classic.Dataset.ofRows(spark, limitSelectPlan)
      assert(limitSelectResult.queryExecution.analyzed.resolved)
    }
    val aggregateOrderByQuery =
      "SELECT a, 1, sum(b) FROM VALUES (1, 2) AS v(a, b) GROUP BY 1, 2 ORDER BY 1"
    withSQLConf(
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      assert(sql(aggregateOrderByQuery).collect().toSeq === Seq(Row(1, 1, 2)))
    }
    Seq(false, true).foreach { singlePassEnabled =>
      withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePassEnabled.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        val orderedResult = sql(terminalOrderByQuery)
        assert(orderedResult.schema.fieldNames === Array("a", "b"))
        val orderedRows = orderedResult.queryExecution.executedPlan.executeCollectPublic()
        assert(orderedRows.toSeq === Seq(Row(-1, 10), Row(-2, 20)))

        val sortedResult = sql(terminalSortByQuery)
        assert(sortedResult.schema.fieldNames === Array("a", "b"))
        val sortedRows = sortedResult.queryExecution.executedPlan.executeCollectPublic()
        assert(sortedRows.toSet === Set(Row(-1, 10), Row(-2, 20)))

        terminalBoundaryCases.foreach { case (query, expectedFields, expectedRows) =>
          val joinResult = sql(query)
          assert(joinResult.schema.fieldNames === expectedFields)
          val joinRows = joinResult.queryExecution.executedPlan.executeCollectPublic()
          assert(joinRows.toSeq === expectedRows)
        }

        val limitSelectResult = org.apache.spark.sql.classic.Dataset.ofRows(spark, limitSelectPlan)
        assert(limitSelectResult.schema.fieldNames === Array("a", "a", "c"))
        assert(limitSelectResult.collect().toSeq === Seq(Row(2, 1, 1)))
      }
    }
  }

  test("SPARK-59146: pipe SET metadata does not cross Dataset boundaries") {
    Seq(false, true).foreach { singlePassEnabled =>
      withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePassEnabled.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        val dataFrame = sql("VALUES (1, 10) AS t(a, b) |> SET a = a + 1")
        assert(!dataFrame.queryExecution.analyzed.exists(_.isInstanceOf[PipeSetInput]))

        val error = intercept[SparkThrowable] {
          dataFrame("t.a")
        }
        assert(error.getCondition === "UNRESOLVED_COLUMN.WITH_SUGGESTION")

        val joinedDataFrame = sql(
          "VALUES (1, 10) AS t(a, b) |> SET a = a + 1 " +
            "|> INNER JOIN VALUES (2, 20) AS u(a, c) USING (a)")
        val analyzedJoin = joinedDataFrame.queryExecution.analyzed
        assert(!analyzedJoin.exists(_.isInstanceOf[PipeSetInput]))
        assert(!analyzedJoin.exists {
          case project: Project =>
            project.getTagValue(Project.hiddenOutputTag).exists(_.exists(_.pipeSetRetained))
          case _ => false
        })

        val joinError = intercept[SparkThrowable] {
          joinedDataFrame.select("t.a").queryExecution.analyzed
        }
        assert(joinError.getCondition === "UNRESOLVED_COLUMN.WITH_SUGGESTION")
        assert(analyzedJoin.metadataOutput.exists { attribute =>
          attribute.name == "a" && attribute.qualifier == Seq("u") && !attribute.pipeSetRetained
        })
      }
    }
  }

  test("SPARK-59146: clean pipe SET input before finalizing analysis-only commands") {
    val parsedPlan = spark.sessionState.sqlParser.parsePlan(
      "CREATE TEMPORARY VIEW pipe_set_view AS " +
        "VALUES (1, 10) AS t(a, b) |> SET a = a + 1 " +
        "|> INNER JOIN VALUES (2, 20) AS u(a, c) USING (a)")
    val analyzedCommand = spark.sessionState.analyzer.execute(parsedPlan)

    assert(analyzedCommand.children.isEmpty)
    assert(analyzedCommand.innerChildren.length === 1)
    val analyzedViewPlan = analyzedCommand.innerChildren.head.asInstanceOf[LogicalPlan]
    assert(!analyzedViewPlan.exists(_.isInstanceOf[PipeSetInput]))
    assert(!analyzedViewPlan.exists {
      case project: Project =>
        project.getTagValue(Project.hiddenOutputTag).exists(_.exists(_.pipeSetRetained))
      case _ => false
    })
  }

  test("SPARK-59146: dropDuplicates over a pipe SET result sees only the result's columns") {
    // `sql` analyzes the query eagerly, and that analysis removes the retained row before
    // dropDuplicates runs, so this checks the Dataset boundary. The analyzer test
    // "SPARK-59146: distinct-like operators discard pipe SET retained metadata" covers the
    // Deduplicate override.
    val dataFrame = sql("VALUES (1), (2) AS t(a) |> SET a = 0")
    val error = intercept[SparkThrowable] {
      dataFrame.dropDuplicates().select("t.a").queryExecution.analyzed
    }
    assert(error.getCondition === "UNRESOLVED_COLUMN.WITH_SUGGESTION")

    val selectedSource = sql(
      "VALUES (1), (2) AS t(a) |> SET a = 0 |> SELECT a, t.a AS source_a")
    assert(selectedSource.dropDuplicates().select("source_a").collect().map(_.getInt(0)).sorted ===
      Array(1, 2))
  }

  test("SPARK-59146: a qualified star after pipe SET over a view with lazily built output") {
    // A Dataset that selects a LazyList of columns has a lazily evaluated output, and so has the
    // input row that a pipe SET over it retains. The single-pass resolver does not resolve such a
    // Dataset's projection, so this runs with the fixed-point analyzer.
    withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      withTempView("lazy_output_view") {
        spark.range(1).select(LazyList(lit(1).as("a"), lit(2).as("b")): _*)
          .createOrReplaceTempView("lazy_output_view")
        val result = sql("TABLE lazy_output_view |> SET a = a + 1 |> SELECT lazy_output_view.*")
        assert(result.columns.toSeq === Seq("a", "b"))
        checkAnswer(result, Row(1, 2))
      }
    }
  }

  test("Binary arithmetic") {
    checkResolverGuard("SELECT col1+col2 FROM VALUES(1,2)")
    checkResolverGuard("SELECT 1 + 2.3 / 2 - 3 DIV 2 + 3.0 * 10.0")
    checkResolverGuard(
      "SELECT TIMESTAMP'2011-11-11 11:11:11' - TIMESTAMP'2011-11-11 11:11:10'"
    )
    checkResolverGuard(
      "SELECT DATE'2020-01-01' - TIMESTAMP'2019-10-06 10:11:12.345678'"
    )
    checkResolverGuard("SELECT DATE'2012-01-01' - INTERVAL 3 HOURS")
    checkResolverGuard(
      "SELECT DATE'2012-01-01' + INTERVAL '12:12:12' HOUR TO SECOND"
    )
    checkResolverGuard("SELECT DATE'2012-01-01' + 1")
    checkResolverGuard("SELECT 2 * INTERVAL 2 YEAR")
  }

  test("Supported recursive types") {
    Seq("ARRAY", "MAP", "STRUCT").foreach { typeName =>
      checkResolverGuard(
        s"SELECT col1 FROM VALUES($typeName(1,2),3)"
      )
    }
  }

  test("Recursive types related functions") {
    checkResolverGuard("SELECT NAMED_STRUCT('a', 1)")
    checkResolverGuard("SELECT MAP_CONTAINS_KEY(MAP(1, 'a', 2, 'b'), 2)")
    checkResolverGuard("SELECT ARRAY_CONTAINS(ARRAY(1, 2, 3), 2);")
  }

  test("SQL JSON constructor and path functions") {
    checkResolverGuard("""SELECT JSON_ARRAY(1, 'x', true)""")
    checkResolverGuard("""SELECT JSON_ARRAY('[1]' FORMAT JSON)""")
    // Nested clause-free JSON_ARRAY routes as UnresolvedRoutedJsonArray before resolution; the
    // guard gives it the flat call's owner check and admits the unshadowed built-in.
    checkResolverGuard("""SELECT JSON_ARRAY(JSON_ARRAY(1))""")
    checkResolverGuard("""SELECT JSON_VALUE('{"a":1}', '$.a')""")
    checkResolverGuard("""SELECT JSON_VALUE('{"a":1}', '$.a' RETURNING INT)""")
    checkResolverGuard("""SELECT JSON_QUERY('{"a":[1]}', '$.a')""")
    checkResolverGuard("""SELECT JSON_QUERY('{"a":[1]}', '$.a' WITH ARRAY WRAPPER)""")
    checkResolverGuard("""SELECT JSON_EXISTS('{"a":1}', '$.a')""")
    checkResolverGuard("""SELECT JSON_EXISTS('{"a":1}', '$.a' TRUE ON ERROR)""")
    // Clause-bearing and explicit FORMAT JSON forms parse to a stock-owned UnresolvedJsonObject;
    // assert the guard admits it.
    checkResolverGuard("""SELECT JSON_OBJECT('a' VALUE 1 RETURNING STRING)""")
    checkResolverGuard("""SELECT JSON_OBJECT('a' VALUE '[1]' FORMAT JSON)""")
    // Both levels of a value-nested JSON_OBJECT parse to UnresolvedRoutedJsonObject; the guard
    // checks them like the flat call before admitting the built-in.
    checkResolverGuard("""SELECT JSON_OBJECT('a' VALUE JSON_OBJECT('b' VALUE 1))""")
    // A plan built on an analyzed query holds the resolved constructors; assert the guard admits
    // them. They are time-zone aware, so the TimeZoneAwareExpression arm already covers them.
    Seq(
      "SELECT JSON_ARRAY(1 NULL ON NULL) AS j" -> classOf[JsonArray],
      "SELECT JSON_OBJECT('a' VALUE 1 NULL ON NULL) AS j" -> classOf[JsonObjectExpr]
    ).foreach { case (query, cls) =>
      val analyzed = sql(query).queryExecution.analyzed
      assert(analyzed.expressions.exists(_.exists(cls.isInstance)), query)
      checkResolverGuard(Project(analyzed.output, analyzed), unsupportedReason = None)
    }
  }

  test("Conditional expressions") {
    checkResolverGuard("SELECT COALESCE(NULL, 1)")
    checkResolverGuard("SELECT col1, IF(col1 > 1, 1, 0) FROM VALUES(1,2),(2,3)")
    checkResolverGuard(
      "SELECT col1, CASE WHEN col1 > 1 THEN 1 ELSE 0 END FROM VALUES(1,2),(2,3)"
    )
  }

  test("User specified alias") {
    checkResolverGuard("SELECT 1 AS alias")
  }

  test("Select from table") {
    withTable("test_table") {
      sql("CREATE TABLE test_table (col1 INT, col2 INT)")
      checkResolverGuard("SELECT * FROM test_table")
    }
  }

  test("Single-layer subquery") {
    checkResolverGuard("SELECT * FROM (SELECT * FROM VALUES(1))")
  }

  test("Multi-layer subquery") {
    checkResolverGuard("SELECT * FROM (SELECT * FROM (SELECT * FROM VALUES(1)))")
  }

  for (setOperation <- Seq("UNION", "INTERSECT", "EXCEPT")) {
    test(s"$setOperation ALL") {
      checkResolverGuard(
        s"SELECT * FROM VALUES(1) $setOperation ALL SELECT * FROM VALUES(2)"
      )
    }

    test(s"$setOperation DISTINCT") {
      checkResolverGuard(
        s"SELECT * FROM VALUES (1) $setOperation DISTINCT SELECT * FROM VALUES (2)"
      )
    }

    test(s"CTE with $setOperation") {
      checkResolverGuard(
        s"""
            WITH cte1 AS (
              SELECT * FROM VALUES (1)
            ),
            cte2 AS (
              SELECT * FROM VALUES (2)
            )
            SELECT * FROM cte1
            $setOperation ALL
            SELECT * FROM cte2
      """
      )
    }
  }

  test("Subquery column aliases") {
    checkResolverGuard(
      "SELECT t.a, t.b FROM VALUES (1, 2) t (a, b)"
    )
  }

  test("Function") {
    checkResolverGuard("SELECT assert_true(true)")
  }

  test("Supported literal functions") {
    checkResolverGuard("SELECT current_date")
    checkResolverGuard("SELECT current_timestamp")
  }

  test("Group by") {
    checkResolverGuard("SELECT col1, count(col1) FROM VALUES(1) GROUP BY ALL")
    checkResolverGuard("SELECT * FROM VALUES(1,2,3) GROUP BY ALL")
    checkResolverGuard("SELECT col1 FROM VALUES(1) GROUP BY 1")
    checkResolverGuard("SELECT col1, col1 + 1 FROM VALUES(1) GROUP BY 1, col1")
  }

  test("Order by") {
    checkResolverGuard("SELECT col1 FROM VALUES(1) ORDER BY ALL")
    checkResolverGuard("SELECT col1 FROM VALUES(1) ORDER BY 1")
    checkResolverGuard("SELECT col1, col1 + 1 FROM VALUES(1) ORDER BY 1, col1")
  }

  test("Scalar subquery") {
    checkResolverGuard(
      "SELECT (SELECT col1 FROM VALUES (1)) + (SELECT col1 FROM VALUES (2))"
    )
  }

  test("IN subquery") {
    checkResolverGuard(
      "SELECT * FROM VALUES (1, 2) WHERE col1 IN (SELECT col1 FROM VALUES (3))"
    )
  }

  test("EXISTS subquery") {
    checkResolverGuard(
      """
      SELECT * FROM
        VALUES (1, 2) AS t1
      WHERE
        EXISTS (
          SELECT * FROM VALUES (1, 3) AS t2 WHERE t1.col1 = t2.col1
        )
      """
    )
  }

  test("EXPLAIN") {
    checkResolverGuard("EXPLAIN EXTENDED SELECT * FROM VALUES (1)")
    checkResolverGuard("EXPLAIN EXPLAIN SELECT * FROM VALUES (1)")
  }

  test("DESCRIBE") {
    checkResolverGuard("DESCRIBE QUERY SELECT * FROM VALUES (1)")
  }

  test("HAVING") {
    checkResolverGuard(
      "SELECT col1 FROM VALUES(1) GROUP BY col1 HAVING col1 > 1"
    )
  }


  test("TABLESAMPLE") {
    checkResolverGuard(
      "SELECT * FROM (VALUES (1), (2), (3)) TABLESAMPLE (40 PERCENT)"
    )
  }

  test("Semi-structured extract") {
    checkResolverGuard("SELECT PARSE_JSON('{\"a\":1}'):a")
  }

  test("Named parameters") {
    checkResolverGuard(
      plan = spark.sql("SELECT :first", Map("first" -> 1)).queryExecution.logical,
      unsupportedReason = None
    )
    checkResolverGuard(
      plan = spark.sql("EXPLAIN SELECT :first", Map("first" -> 1)).queryExecution.logical,
      unsupportedReason = None
    )
  }

  test("Unsupported literal functions") {
    checkResolverGuard(
      "SELECT current_user",
      unsupportedReason = Some("unsupported attribute name 'current_user'")
    )
    checkResolverGuard(
      "SELECT session_user",
      unsupportedReason = Some("unsupported attribute name 'session_user'")
    )
    checkResolverGuard("SELECT user", unsupportedReason = Some("unsupported attribute name 'user'"))
  }

  test("Case sensitive analysis") {
    withSQLConf("spark.sql.caseSensitive" -> "true") {
      checkResolverGuard(
        "SELECT 1",
        unsupportedReason = Some("configuration: caseSensitiveAnalysis")
      )
    }
  }

  test("UDF") {
    withSqlFunction("supermario") {
      sql("CREATE FUNCTION supermario(x INT) RETURNS INT RETURN x + 3")

      checkResolverGuard("SELECT supermario(2)", unsupportedReason = Some("non-builtin function"))
    }
  }

  test("UDF in a database with the same name as a built-in function") {
    withDatabase("upper") {
      sql("CREATE DATABASE IF NOT EXISTS upper")

      withSqlFunction("supermario") {
        sql("USE DATABASE upper")

        sql("CREATE FUNCTION supermario(x INT) RETURNS INT RETURN x + 3")

        checkResolverGuard(
          "SELECT upper.supermario(2)",
          unsupportedReason = Some("multi-part function name")
        )
      }
    }
  }

  test("Multi-part persistent function name is still rejected") {
    checkResolverGuard(
      "SELECT spark_catalog.default.some_func(1)",
      unsupportedReason = Some("multi-part function name"))
  }

  test("PLAN_ID_TAG") {
    val plan = spark.sessionState.sqlParser.parsePlan("SELECT col1 FROM VALUES (1)")

    val planId: Long = 0
    plan.asInstanceOf[Project].projectList.head.setTagValue(LogicalPlan.PLAN_ID_TAG, planId)

    checkResolverGuard(plan, unsupportedReason = Some("PLAN_ID_TAG"))
  }

  test("Star outside of Project list") {
    checkResolverGuard("SELECT * FROM VALUES (1, 2) WHERE 3 IN (*)")
  }

  test("Catch ExplicitlyUnsupportedResolverFeature exceptions") {

    class ThrowsExplicitlyUnsupportedFeatureResolver
        extends Resolver(spark.sessionState.catalogManager) {
      override def lookupMetadataAndResolve(
          plan: LogicalPlan,
          analyzerBridgeState: Option[AnalyzerBridgeState] = None): LogicalPlan =
        throw new ExplicitlyUnsupportedResolverFeature("ResolverGuardSuite dummy exception")
    }

    val dummyPlan = Project(Seq.empty, new OneRowRelation)

    checkError(
      exception = intercept[SparkException](
        checkResolverGuard(
          plan = dummyPlan,
          unsupportedReason = None,
          mockResolver = Some(new ThrowsExplicitlyUnsupportedFeatureResolver)
        )
      ),
      condition = "INTERNAL_ERROR",
      parameters = Map(
        "message" -> "Resolver failed to resolve a feature supported in resolver guard."
      )
    )
  }


  test("Star target with columns renames") {
    val df = sql("SELECT * FROM VALUES(1,2)")
    val newDf = df.withColumnsRenamed(Seq("col2"), Seq("newCol2"))
    checkResolverGuard(plan = newDf.queryExecution.logical, None)
  }


  test("Regex query with column reference pattern") {
    withSQLConf("spark.sql.parser.quotedRegexColumnNames" -> "true") {
      checkResolverGuard(
        """SELECT `[a-z].{3}(1|3)` FROM VALUES('a', 'b', 'c')"""
      )
    }
  }

  test("Session-qualified function is rejected") {
    checkResolverGuard(
      "SELECT session.some_func(1)",
      unsupportedReason = Some("session-qualified user-defined function")
    )
  }

  test("Generator functions are unsupported") {
    Seq(
      "explode(array(1, 2, 3))",
      "posexplode(array(1, 2, 3))",
      "inline(array(struct(1, 'a')))"
    ).foreach { call =>
      val name = call.takeWhile(_ != '(')
      checkResolverGuard(s"SELECT $call", unsupportedReason = Some(s"unsupported function $name"))
    }
  }

  test("Higher-order functions are unsupported") {
    checkResolverGuard(
      "SELECT transform(array(1, 2), x -> x + 1)",
      unsupportedReason = Some("unsupported function transform")
    )
    checkResolverGuard(
      "SELECT filter(array(1, 2), x -> x > 1)",
      unsupportedReason = Some("unsupported function filter")
    )
    checkResolverGuard(
      "SELECT aggregate(array(1, 2), 0, (acc, x) -> acc + x)",
      unsupportedReason = Some("unsupported function aggregate")
    )
  }

  test("Star target with unsupported metadata attribute name") {
    withTable("t") {
      sql("CREATE TABLE t (col INT) USING parquet")
      checkResolverGuard(
        "SELECT _metadata.* FROM t",
        unsupportedReason = Some("unsupported attribute name '_metadata'")
      )
    }
  }

  test("prioritizeOrdinalResolutionInSort disabled is unsupported") {
    withSQLConf("spark.sql.prioritizeOrdinalResolutionInSort.enabled" -> "false") {
      checkResolverGuard(
        "SELECT 1",
        unsupportedReason = Some("configuration: prioritizeOrdinalResolutionInSortDisabled")
      )
    }
  }

  gridTest("persistentCatalogFirst does not make the plan unsupported")(Seq(true, false)) {
    persistentCatalogFirst =>
      withSQLConf("spark.sql.legacy.persistentCatalogFirst" -> persistentCatalogFirst.toString) {
        checkResolverGuard(
          "SELECT 1",
          unsupportedReason = None
        )
      }
  }

  gridTest("ASOF JOIN")(Seq(true, false)) { enabled =>
    val asOfJoinQuery =
      "SELECT t.symbol, q.bid_price FROM " +
      "VALUES (TIMESTAMP '2026-06-29 10:00:05', 'AAPL') AS t(trade_time, symbol) " +
      "ASOF JOIN VALUES (TIMESTAMP '2026-06-29 10:00:00', 'AAPL', 180.10) " +
      "AS q(quote_time, symbol, bid_price) " +
      "MATCH_CONDITION (t.trade_time >= q.quote_time) ON t.symbol = q.symbol"
    val expectedReason = if (enabled) {
      None
    } else {
      Some("class org.apache.spark.sql.catalyst.plans.logical.AsOfJoin operator resolution")
    }
    withSQLConf(
      SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_ASOF_JOIN_RESOLUTION.key ->
      enabled.toString
    ) {
      checkResolverGuard(asOfJoinQuery, expectedReason)
    }
  }

  gridTest("Optional references")(Seq(true, false)) { enabled =>
    val expectedReason = if (enabled) None else Some("optional reference")
    withSQLConf(
      SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_OPTIONAL_REFERENCE_RESOLUTION.key ->
      enabled.toString
    ) {
      checkResolverGuard("SELECT col1?, col2? FROM VALUES (1)", expectedReason)
      checkResolverGuard(
        "SELECT col1.a?, col1.b? FROM VALUES (named_struct('a', 1))",
        expectedReason
      )
    }
  }

  test("Optional field extractions are unsupported") {
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      checkResolverGuard(
        "SELECT named_struct('a', 1).b?",
        unsupportedReason = Some("optional field extraction")
      )
      checkResolverGuard(
        "SELECT col1 FROM VALUES (array(named_struct('a', 1))) ORDER BY col1[0].b?",
        unsupportedReason = Some("optional field extraction")
      )
    }
  }

  test("Optional named parameters are unsupported") {
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      checkResolverGuard("SELECT :param?", unsupportedReason = Some("optional named parameter"))
    }
  }

}

trait ResolverGuardSuiteBase extends SharedSparkSession {
  protected def checkResolverGuard(
      query: String,
      unsupportedReason: Option[String] = None): Unit = {
    checkResolverGuard(
      spark.sessionState.sqlParser.parsePlan(query),
      unsupportedReason,
      mockResolver = None
    )
  }

  protected def checkResolverGuard(plan: LogicalPlan, unsupportedReason: Option[String]): Unit = {
    checkResolverGuard(plan, unsupportedReason, mockResolver = None)
  }

  protected def checkResolverGuard(
      plan: LogicalPlan,
      unsupportedReason: Option[String],
      mockResolver: Option[Resolver]): Unit = {
    val resolverGuard = new ResolverGuard(
      catalogManager = spark.sessionState.catalogManager
    )

    val result = resolverGuard.apply(plan)
    assert(result.planUnsupportedReason == unsupportedReason)

    if (unsupportedReason.isEmpty) {
      checkSuccessfulResolution(plan, mockResolver)
    }
  }

  private def checkSuccessfulResolution(
      plan: LogicalPlan,
      mockResolver: Option[Resolver] = None) = {
    val resolver = mockResolver match {
      case None =>
        new Resolver(
          catalogManager = spark.sessionState.catalogManager,
          extensions = spark.sessionState.analyzer.singlePassResolverExtensions,
          metadataResolverExtensions =
            spark.sessionState.analyzer.singlePassMetadataResolverExtensions
        )
      case Some(mock) => mock
    }

    try {
      resolver.lookupMetadataAndResolve(plan)
    } catch {
      case throwable: Throwable =>
        throw SparkException.internalError(
          msg = s"Resolver failed to resolve a feature supported in resolver guard.",
          cause = throwable
        )
    }
  }

  protected def withSqlFunction[R](name: String)(body: => R): R = {
    try {
      body
    } finally {
      spark.sql(s"DROP FUNCTION IF EXISTS $name")
    }
  }
}
