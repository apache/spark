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

import java.sql.Timestamp

import org.apache.spark.sql.catalyst.expressions.EqualTo
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.AsOfJoin
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DateType, IntegerType, LongType}

/**
 * SQL ASOF JOIN surface tests (parser, analysis, and feature gating).
 * Execution semantics and complex MATCH_CONDITION types are covered by
 * `AsOfJoinSortMergeSQLSuite`.
 */
class AsOfJoinSQLSuite extends QueryTest with SharedSparkSession {

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.conf.set(SQLConf.SQL_ASOF_JOIN_ENABLED.key, "true")
  }

  override def afterAll(): Unit = {
    spark.conf.unset(SQLConf.SQL_ASOF_JOIN_ENABLED.key)
    super.afterAll()
  }

  private def setupTradeQuoteViews(): Unit = {
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW trades(trade_time, symbol) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:05', 'AAPL')
        |""".stripMargin)
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW quotes(quote_time, symbol, bid_price) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:00', 'AAPL', 180.10)
        |""".stripMargin)
  }

  test("equality operator is rejected in MATCH_CONDITION") {
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW trades(trade_time, symbol) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:00', 'AAPL')
        |""".stripMargin)
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW quotes(quote_time, symbol) AS
        |VALUES (TIMESTAMP '2026-06-29 09:00:00', 'AAPL')
        |""".stripMargin)
    val sqlText =
      """
        |SELECT * FROM trades t
        |ASOF JOIN quotes q
        |  MATCH_CONDITION (t.trade_time = q.quote_time)
        |  ON t.symbol = q.symbol
        |""".stripMargin
    checkError(
      exception = intercept[ParseException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_INVALID_OPERATOR",
      sqlState = Some("42K0E"),
      parameters = Map("operator" -> "="),
      queryContext = Array(
        ExpectedContext(
          fragment = """ASOF JOIN quotes q
                       |  MATCH_CONDITION (t.trade_time = q.quote_time)
                       |  ON t.symbol = q.symbol""".stripMargin,
          start = 24,
          stop = 114)))
  }

  test("valid TIMESTAMP MATCH_CONDITION passes analysis") {
    setupTradeQuoteViews()
    val sqlText =
      """
        |SELECT t.trade_time, q.quote_time
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (t.trade_time >= q.quote_time)
        |  ON t.symbol = q.symbol
        |""".stripMargin
    val asOfJoin = sql(sqlText).queryExecution.analyzed.collectFirst {
      case j: AsOfJoin => j
    }.get
    assert(asOfJoin.asOfCondition.resolved)
    assert(asOfJoin.leftSortExprs.nonEmpty)
    assert(asOfJoin.rightSortExprs.nonEmpty)
    assert(asOfJoin.matchLeftOperand.isEmpty)
  }

  test("INNER ASOF JOIN keeps NOT NULL right columns; LEFT ASOF JOIN makes them nullable") {
    def rightValueNullable(joinType: String): Boolean =
      sql(
        s"""
           |SELECT l.k, r.v
           |FROM VALUES (2) AS l(k) $joinType ASOF JOIN VALUES (1, 'a') AS r(k, v)
           |  MATCH_CONDITION (l.k >= r.k)
           |""".stripMargin).schema("v").nullable
    assert(!rightValueNullable(""))
    assert(rightValueNullable("LEFT"))
  }

  test("SQL ASOF JOIN uses sort-merge without DataFrame sort-merge conf") {
    setupTradeQuoteViews()
    val sqlText =
      """
        |SELECT t.trade_time, q.quote_time
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (t.trade_time >= q.quote_time)
        |  ON t.symbol = q.symbol
        |""".stripMargin
    withSQLConf(SQLConf.SORT_MERGE_AS_OF_JOIN_ENABLED.key -> "false") {
      checkAnswer(sql(sqlText), Row(Timestamp.valueOf("2026-06-29 10:00:05"),
        Timestamp.valueOf("2026-06-29 10:00:00")))
    }
  }

  test("MATCH_CONDITION rejects cross-side operand references") {
    setupTradeQuoteViews()
    val sqlText =
      """
        |SELECT count(*)
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (t.trade_time + q.quote_time >= q.quote_time)
        |  ON t.symbol = q.symbol
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE",
      sqlState = Some("42K0E"),
      parameters = Map(
        "refs1" -> "\"(trade_time + quote_time)\"",
        "refs2" -> "\"quote_time\""),
      queryContext = Array(
        ExpectedContext(
          fragment = """ASOF JOIN quotes q
                       |  MATCH_CONDITION (t.trade_time + q.quote_time >= q.quote_time)
                       |  ON t.symbol = q.symbol""".stripMargin,
          start = 31,
          stop = 137)))
  }

  // The following tests run both analyzers and compare their plans, so checkAnswer also
  // covers the single-pass analyzer. LEFT JOIN leaves d.k NULL on some rows, so a match on the
  // visible k column gives a different answer.
  test("MATCH_CONDITION accepts a hidden USING column of the right input") {
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
      SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0") {
      checkAnswer(
        sql(
          """
            |SELECT l.lts, r.rts
            |FROM (VALUES (1, 10), (2, 20)) AS l(k, lts)
            |ASOF JOIN (
            |  (VALUES (1, 5), (8, 15)) AS r(k, rts) LEFT JOIN (VALUES (1)) AS d(k) USING (k))
            |  MATCH_CONDITION (l.lts >= d.k)
            |""".stripMargin),
        Seq(Row(10, 5), Row(20, 5)))
    }
  }

  test("MATCH_CONDITION accepts a hidden USING column of the left input") {
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
      SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0") {
      checkAnswer(
        sql(
          """
            |SELECT l.lts, r.rts
            |FROM ((VALUES (1, 10), (2, 20), (8, 30)) AS l(k, lts)
            |  LEFT JOIN (VALUES (1), (2)) AS d(k) USING (k))
            |ASOF JOIN (VALUES (5), (15)) AS r(rts)
            |  MATCH_CONDITION (d.k <= r.rts)
            |""".stripMargin),
        Seq(Row(10, 5), Row(20, 5)))
    }
  }

  test("ON condition accepts a hidden USING column") {
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
      SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0") {
      checkAnswer(
        sql(
          """
            |SELECT l.lts, r.rts
            |FROM (VALUES (1, 10), (1, 20), (2, 30)) AS l(k, lts)
            |ASOF JOIN (
            |  (VALUES (1, 5), (1, 15), (2, 25)) AS r(k, rts)
            |  LEFT JOIN (VALUES (1)) AS d(k) USING (k))
            |  MATCH_CONDITION (l.lts >= r.rts)
            |  ON l.k = d.k
            |""".stripMargin),
        Seq(Row(10, 5), Row(20, 15)))
    }
  }

  test("MATCH_CONDITION rejects a hidden USING column on the same side as the other operand") {
    val sqlText =
      """
        |SELECT l.lts, r.rts
        |FROM ((VALUES (1, 10), (2, 20)) AS l(k, lts) JOIN (VALUES (1), (2)) AS d(k) USING (k))
        |ASOF JOIN (VALUES (5), (15)) AS r(rts)
        |  MATCH_CONDITION (l.lts >= d.k)
        |""".stripMargin
    Seq("false", "true").foreach { singlePass =>
      withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        checkError(
          exception = intercept[AnalysisException](sql(sqlText)),
          condition = "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE",
          sqlState = Some("42K0E"),
          parameters = Map("refs1" -> "\"lts\"", "refs2" -> "\"k\""))
      }
    }
  }

  test("MATCH_CONDITION rejects invalid table references") {
    setupTradeQuoteViews()
    val sqlText =
      """
        |SELECT count(*)
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (t.symbol >= t.symbol)
        |  ON t.symbol = q.symbol
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE",
      sqlState = Some("42K0E"),
      parameters = Map(
        "refs1" -> "\"symbol\"",
        "refs2" -> "\"symbol\""))
  }

  test("MATCH_CONDITION rejects a literal even when a same-side column is present") {
    setupTradeQuoteViews()
    // `'AAPL'` references no join input, so no operand binds to the left side and it is rejected.
    val sqlText =
      """
        |SELECT count(*)
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (q.symbol >= 'AAPL')
        |  ON t.symbol = q.symbol
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE",
      sqlState = Some("42K0E"),
      parameters = Map("refs1" -> "\"symbol\"", "refs2" -> "\"AAPL\""))
  }

  test("MATCH_CONDITION rejects non-deterministic expressions") {
    setupTradeQuoteViews()
    val sqlText =
      """
        |SELECT t.trade_time
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (rand() >= q.quote_time)
        |  ON t.symbol = q.symbol
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_INVALID_EXPRESSION",
      sqlState = Some("42903"),
      parameters = Map("expr" -> "\"rand()\""),
      queryContext = Array(
        ExpectedContext(
          fragment = """ASOF JOIN quotes q
                       |  MATCH_CONDITION (rand() >= q.quote_time)
                       |  ON t.symbol = q.symbol""".stripMargin,
          start = 35,
          stop = 120)))
  }

  // A numeric MATCH_CONDITION must sort by value, not lexicographically (the string case is the
  // only one that shows it). ANSI widens INT vs STRING to LONG, the default mode to INT.
  Seq(true -> LongType, false -> IntegerType).foreach { case (ansi, sortType) =>
    test(s"MATCH_CONDITION coerces INT vs STRING to a numeric sort key (ansi=$ansi)") {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
        val sqlText =
          """
            |SELECT t.k, r.s
            |FROM VALUES (20) AS t(k) ASOF JOIN
            |     VALUES ('9'), ('10'), ('20') AS r(s)
            |  MATCH_CONDITION (t.k >= r.s)
            |""".stripMargin
        val asOfJoin = sql(sqlText).queryExecution.analyzed.collectFirst {
          case j: AsOfJoin => j
        }.get
        assert(asOfJoin.leftSortExprs.forall(_.dataType == sortType))
        assert(asOfJoin.rightSortExprs.forall(_.dataType == sortType))
        // A lexicographic STRING sort key would order '9' last and wrongly match it for k = 20.
        checkAnswer(sql(sqlText), Row(20, "20"))
      }
    }
  }

  test("MATCH_CONDITION rejects incompatible operand types") {
    setupTradeQuoteViews()
    val sqlText =
      """
        |SELECT t.trade_time
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (t.trade_time >= q.bid_price)
        |  ON t.symbol = q.symbol
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE",
      sqlState = Some("42K09"),
      parameters = Map(
        "type1" -> "\"TIMESTAMP\"",
        "type2" -> "\"DECIMAL(5,2)\""),
      queryContext = Array(
        ExpectedContext(
          fragment = """ASOF JOIN quotes q
                       |  MATCH_CONDITION (t.trade_time >= q.bid_price)
                       |  ON t.symbol = q.symbol""".stripMargin,
          start = 35,
          stop = 125)))
  }

  // SPARK-59527 reproduces with ANSI on and off, so both are checked.
  Seq(true, false).foreach { ansi =>
    test(s"MATCH_CONDITION coerces DATE vs STRING like the comparison operator (ansi=$ansi)") {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
        // Coerced to DATE like `>=`; before SPARK-59527 this failed with INVALID_TYPE.
        val sqlText =
          """
            |SELECT l.d, r.s
            |FROM VALUES (DATE '2024-01-03') AS l(d) ASOF JOIN
            |     VALUES ('2024-01-01') AS r(s)
            |  MATCH_CONDITION (l.d >= r.s)
            |""".stripMargin
        val asOfJoin = sql(sqlText).queryExecution.analyzed.collectFirst {
          case j: AsOfJoin => j
        }.get
        assert(asOfJoin.asOfCondition.resolved)
        // Both sort keys are DATE, so the sort order matches the coerced comparison.
        assert(asOfJoin.leftSortExprs.nonEmpty && asOfJoin.rightSortExprs.nonEmpty)
        assert(asOfJoin.leftSortExprs.forall(_.dataType == DateType))
        assert(asOfJoin.rightSortExprs.forall(_.dataType == DateType))
        checkAnswer(sql(sqlText), Row(java.sql.Date.valueOf("2024-01-03"), "2024-01-01"))
      }
    }
  }

  test("MATCH_CONDITION rejects a query-foldable constant operand (no join input reference)") {
    setupTradeQuoteViews()
    val sqlText =
      """
        |SELECT count(*)
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (current_timestamp() >= q.quote_time)
        |  ON t.symbol = q.symbol
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE",
      sqlState = Some("42K0E"),
      parameters = Map(
        "refs1" -> "\"current_timestamp()\"",
        "refs2" -> "\"quote_time\""))
  }

  test("MATCH_CONDITION rejects a literal constant operand (no join input reference)") {
    setupTradeQuoteViews()
    val sqlText =
      """
        |SELECT count(*)
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (t.trade_time >= TIMESTAMP '2026-06-29 10:00:00')
        |  ON t.symbol = q.symbol
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE",
      sqlState = Some("42K0E"),
      parameters = Map(
        "refs1" -> "\"trade_time\"",
        "refs2" -> "\"TIMESTAMP '2026-06-29 10:00:00'\""))
  }

  test("MATCH_CONDITION rejects two literal operands (neither references a join input)") {
    setupTradeQuoteViews()
    // Both operands are literals that reference no join input, so neither binds to a side.
    val sqlText =
      """
        |SELECT count(*)
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (TIMESTAMP '2026-06-29 10:00:00' >= TIMESTAMP '2026-06-29 09:00:00')
        |  ON t.symbol = q.symbol
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE",
      sqlState = Some("42K0E"),
      parameters = Map(
        "refs1" -> "\"TIMESTAMP '2026-06-29 10:00:00'\"",
        "refs2" -> "\"TIMESTAMP '2026-06-29 09:00:00'\""))
  }

  test("MATCH_CONDITION rejects a constant operand under the single-pass analyzer") {
    setupTradeQuoteViews()
    val sqlText =
      """
        |SELECT count(*)
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (t.trade_time >= TIMESTAMP '2026-06-29 10:00:00')
        |  ON t.symbol = q.symbol
        |""".stripMargin
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
      checkError(
        exception = intercept[AnalysisException](sql(sqlText)),
        condition = "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE",
        sqlState = Some("42K0E"),
        parameters = Map(
          "refs1" -> "\"trade_time\"",
          "refs2" -> "\"TIMESTAMP '2026-06-29 10:00:00'\""))
    }
  }

  test("MATCH_CONDITION rejects scalar subquery operand") {
    setupTradeQuoteViews()
    val sqlText =
      """
        |SELECT * FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (t.trade_time >= (SELECT max(trade_time) FROM trades))
        |  ON t.symbol = q.symbol
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_INVALID_EXPRESSION",
      sqlState = Some("42903"),
      parameters = Map("expr" -> "\"scalarsubquery()\""),
      queryContext = Array(
        ExpectedContext(
          fragment = """ASOF JOIN quotes q
                       |  MATCH_CONDITION (t.trade_time >= (SELECT max(trade_time) FROM trades))
                       |  ON t.symbol = q.symbol""".stripMargin,
          start = 24,
          stop = 139)))
  }

  test("uncorrelated scalar subquery in ON clause is allowed") {
    setupTradeQuoteViews()
    checkAnswer(
      sql(
        """
          |SELECT t.symbol
          |FROM trades t ASOF JOIN quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol
          | AND t.trade_time >= (SELECT max(trade_time) FROM trades)
          |""".stripMargin),
      Row("AAPL"))
  }

  test("correlated scalar subquery in ON clause is rejected like regular JOIN") {
    setupTradeQuoteViews()
    val sqlText =
      """
        |SELECT t.symbol, q.bid_price
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (t.trade_time >= q.quote_time)
        |  ON t.symbol = q.symbol
        | AND q.bid_price > (
        |   SELECT avg(bid_price) FROM quotes qq WHERE qq.symbol = q.symbol)
        |""".stripMargin
    val e = intercept[AnalysisException](sql(sqlText))
    assert(
      e.getCondition ===
        "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_CORRELATED_SCALAR_SUBQUERY")
  }

  test("MATCH_CONDITION accepts STRUCT tuple operands") {
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW deploys(deploy_ts, seq, service, version) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:00', 1, 'api', 'v1.0')
        |""".stripMargin)
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW requests(req_ts, seq, service) AS
        |VALUES (TIMESTAMP '2026-06-29 10:03:00', 1, 'api')
        |""".stripMargin)
    val sqlText =
      """
        |SELECT r.req_ts, d.version
        |FROM requests r ASOF JOIN deploys d
        |  MATCH_CONDITION ((r.req_ts, r.seq) >= (d.deploy_ts, d.seq))
        |  ON r.service = d.service
        |""".stripMargin
    val asOfJoin = sql(sqlText).queryExecution.analyzed.collectFirst {
      case j: AsOfJoin => j
    }.get
    assert(asOfJoin.asOfCondition.resolved)
    assert(asOfJoin.leftSortExprs.nonEmpty)
    assert(asOfJoin.rightSortExprs.nonEmpty)
  }

  test("MATCH_CONDITION accepts ARRAY operands") {
    val sqlText =
      """
        |SELECT t.a
        |FROM VALUES (ARRAY(1, 3)) AS t(a) ASOF JOIN VALUES (ARRAY(1, 2)) AS r(a)
        |  MATCH_CONDITION (t.a >= r.a)
        |""".stripMargin
    val asOfJoin = sql(sqlText).queryExecution.analyzed.collectFirst {
      case j: AsOfJoin => j
    }.get
    assert(asOfJoin.asOfCondition.resolved)
    assert(asOfJoin.leftSortExprs.nonEmpty)
    assert(asOfJoin.rightSortExprs.nonEmpty)
  }

  test("MATCH_CONDITION accepts ARRAY operands with coercible element types") {
    val sqlText =
      """
        |SELECT t.a
        |FROM VALUES (ARRAY(1, 3)) AS t(a)
        |ASOF JOIN VALUES (ARRAY(CAST(1 AS BIGINT), CAST(2 AS BIGINT))) AS r(a)
        |  MATCH_CONDITION (t.a >= r.a)
        |""".stripMargin
    val analyzed = sql(sqlText).queryExecution.analyzed
    assert(analyzed.resolved)
    val asOfJoin = analyzed.collectFirst { case j: AsOfJoin => j }.get
    assert(asOfJoin.asOfCondition.resolved)
  }

  test("ARRAY<STRUCT> MATCH_CONDITION with mismatched element names and types is rejected") {
    // SPARK-59528: array element structs coerce only when field names match, like the `>=` the
    // join builds; different names have no common type, so this is now rejected up front instead
    // of failing later with BINARY_OP_DIFF_TYPES.
    val sqlText =
      """
        |SELECT r.a
        |FROM VALUES (ARRAY(named_struct('x', CAST(5 AS INT)))) AS t(a)
        |ASOF JOIN (
        |  SELECT * FROM VALUES (ARRAY(named_struct('y', CAST(5 AS BIGINT)))) AS r(a)
        |) r
        |  MATCH_CONDITION (t.a >= r.a)
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE",
      sqlState = Some("42K09"),
      parameters = Map(
        "type1" -> "\"ARRAY<STRUCT<x: INT NOT NULL>>\"",
        "type2" -> "\"ARRAY<STRUCT<y: BIGINT NOT NULL>>\""),
      queryContext = Array(
        ExpectedContext(
          fragment = """ASOF JOIN (
                     |  SELECT * FROM VALUES (ARRAY(named_struct('y', CAST(5 AS BIGINT)))) AS r(a)
                     |) r
                     |  MATCH_CONDITION (t.a >= r.a)""".stripMargin,
          start = 75,
          stop = 197)))
  }

  test("MATCH_CONDITION accepts nested STRUCT column operands") {
    val sqlText =
      """
        |SELECT r.k.tag
        |FROM VALUES (named_struct(
        |  'inner_ts', TIMESTAMP '2026-06-29 10:00:00',
        |  'inner_seq', 2,
        |  'tag', 'a')) AS t(k)
        |ASOF JOIN VALUES (named_struct(
        |  'inner_ts', TIMESTAMP '2026-06-29 09:00:00',
        |  'inner_seq', 1,
        |  'tag', 'a')) AS r(k)
        |  MATCH_CONDITION (t.k >= r.k)
        |""".stripMargin
    val asOfJoin = sql(sqlText).queryExecution.analyzed.collectFirst {
      case j: AsOfJoin => j
    }.get
    assert(asOfJoin.asOfCondition.resolved)
  }

  test("MATCH_CONDITION rejects an empty STRUCT paired with a non-empty STRUCT") {
    val sqlText =
      """
        |SELECT *
        |FROM VALUES (named_struct()) AS t(s) ASOF JOIN VALUES (named_struct('a', 1)) AS r(s)
        |  MATCH_CONDITION (t.s >= r.s)
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE",
      sqlState = Some("42K09"),
      parameters = Map(
        "type1" -> "\"STRUCT<>\"",
        "type2" -> "\"STRUCT<a: INT NOT NULL>\""),
      queryContext = Array(
        ExpectedContext(
          fragment = """ASOF JOIN VALUES (named_struct('a', 1)) AS r(s)
                       |  MATCH_CONDITION (t.s >= r.s)""".stripMargin,
          start = 47,
          stop = 124)))
  }

  private def withAsOfJoinAnalyzer(singlePass: Boolean)(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_ASOF_JOIN_RESOLUTION.key -> "true") {
      f
    }
  }

  // The single-pass analyzer does not support the deserializer that checkToRDD uses.
  private def checkRows(sqlText: String, expected: Seq[Row]): Unit =
    QueryTest.checkAnswer(df = sql(sqlText), expectedAnswer = expected, checkToRDD = false)

  // Both references to one CTE start with the same column IDs. The right one gets new IDs only
  // on a later pass of the fixed-point analyzer.
  private val selfJoinCte =
    "WITH t AS (SELECT * FROM VALUES ('A', 10), ('A', 20), ('B', 15) AS v(sym, ts)) "

  gridTest("ASOF JOIN USING of a CTE with itself matches an earlier row of the same key")(
    Seq(false, true)) { singlePass =>
    withAsOfJoinAnalyzer(singlePass) {
      checkRows(
        selfJoinCte + """SELECT cur.sym, cur.ts, prev.ts
          |FROM t cur ASOF JOIN t prev MATCH_CONDITION (cur.ts > prev.ts) USING (sym)
          |""".stripMargin,
        Seq(Row("A", 20, 10)))
      checkRows(
        selfJoinCte + """SELECT *
          |FROM t cur LEFT ASOF JOIN t prev MATCH_CONDITION (cur.ts > prev.ts) USING (sym)
          |""".stripMargin,
        Seq(Row("A", 10, null), Row("A", 20, 10), Row("B", 15, null)))
    }
  }

  gridTest("ASOF JOIN USING of a CTE with itself compares every USING column")(
    Seq(false, true)) { singlePass =>
    withAsOfJoinAnalyzer(singlePass) {
      // ('A', 'Y', 12) has an earlier row of its sym, but not of its venue.
      checkRows(
        """WITH t AS (SELECT * FROM VALUES ('A', 'X', 10), ('A', 'Y', 12), ('A', 'X', 20),
          |  ('B', 'X', 15) AS v(sym, venue, ts))
          |SELECT cur.sym, cur.venue, cur.ts, prev.ts
          |FROM t cur LEFT ASOF JOIN t prev MATCH_CONDITION (cur.ts > prev.ts) USING (sym, venue)
          |""".stripMargin,
        Seq(Row("A", "X", 10, null), Row("A", "Y", 12, null), Row("A", "X", 20, 10),
          Row("B", "X", 15, null)))
    }
  }

  gridTest("ASOF JOIN USING of a CTE with itself works for each MATCH_CONDITION direction")(
    Seq(false, true)) { singlePass =>
    // A gap of 5 keeps a row from matching itself when exact matches are allowed.
    Seq(
      "cur.ts < prev.ts" -> Seq(Row("A", 10, 20), Row("A", 20, null), Row("B", 15, null)),
      "prev.ts < cur.ts" -> Seq(Row("A", 10, null), Row("A", 20, 10), Row("B", 15, null)),
      "cur.ts >= prev.ts + 5" -> Seq(Row("A", 10, null), Row("A", 20, 10), Row("B", 15, null)),
      "cur.ts <= prev.ts - 5" -> Seq(Row("A", 10, 20), Row("A", 20, null), Row("B", 15, null))
    ).foreach { case (matchCondition, expected) =>
      withClue(s"MATCH_CONDITION ($matchCondition): ") {
        withAsOfJoinAnalyzer(singlePass) {
          checkRows(
            selfJoinCte + s"""SELECT cur.sym, cur.ts, prev.ts
              |FROM t cur LEFT ASOF JOIN t prev MATCH_CONDITION ($matchCondition) USING (sym)
              |""".stripMargin,
            expected)
        }
      }
    }
  }

  gridTest("ASOF JOIN USING of a CTE with a CTE that reads it matches the right rows")(
    Seq(false, true)) { singlePass =>
    // `u` gets its column IDs from `t`, so a side that reads `u` gets new IDs one pass later.
    val ctes = selfJoinCte + ", u AS (SELECT * FROM t) "
    withAsOfJoinAnalyzer(singlePass) {
      Seq("t" -> "u", "u" -> "t", "u" -> "u").foreach { case (left, right) =>
        withClue(s"$left ASOF JOIN $right: ") {
          checkRows(
            ctes + s"""SELECT cur.sym, cur.ts, prev.ts
              |FROM $left cur LEFT ASOF JOIN $right prev
              |  MATCH_CONDITION (cur.ts > prev.ts) USING (sym)
              |""".stripMargin,
            Seq(Row("A", 10, null), Row("A", 20, 10), Row("B", 15, null)))
        }
      }
    }
  }

  gridTest("ASOF JOIN USING of a CTE with a CTE that reads it matches when the keys need a cast")(
    Seq(false, true)) { singlePass =>
    // The INT and BIGINT USING keys and the TIMESTAMP and DATE MATCH_CONDITION operands get a cast
    // one pass after USING is expanded.
    val ctes =
      """WITH t AS (SELECT * FROM VALUES ('A', 1, TIMESTAMP '2024-01-01 10:00:00'),
        |  ('A', 1, TIMESTAMP '2024-01-03 10:00:00'), ('B', 2, TIMESTAMP '2024-01-02 10:00:00')
        |  AS v(sym, k, ts)),
        |u AS (SELECT sym, CAST(k AS BIGINT) AS k, ts, CAST(ts AS DATE) AS d FROM t)
        |""".stripMargin
    def ts(day: Int): Timestamp = Timestamp.valueOf(s"2024-01-0$day 10:00:00")
    def date(day: Int): java.sql.Date = java.sql.Date.valueOf(s"2024-01-0$day")
    withAsOfJoinAnalyzer(singlePass) {
      Seq(
        "SELECT cur.k, cur.ts, prev.ts FROM t cur LEFT ASOF JOIN u prev " +
          "MATCH_CONDITION (cur.ts > prev.ts) USING (k)" ->
          Seq(Row(1, ts(1), null), Row(1, ts(3), ts(1)), Row(2, ts(2), null)),
        "SELECT cur.k, cur.ts, prev.ts FROM u cur LEFT ASOF JOIN t prev " +
          "MATCH_CONDITION (cur.ts > prev.ts) USING (k)" ->
          Seq(Row(1L, ts(1), null), Row(1L, ts(3), ts(1)), Row(2L, ts(2), null)),
        "SELECT cur.sym, cur.ts, prev.d FROM t cur LEFT ASOF JOIN u prev " +
          "MATCH_CONDITION (cur.ts >= prev.d + 1) USING (sym)" ->
          Seq(Row("A", ts(1), null), Row("A", ts(3), date(1)), Row("B", ts(2), null)),
        "SELECT cur.sym, cur.d, prev.ts FROM u cur LEFT ASOF JOIN t prev " +
          "MATCH_CONDITION (cur.d > prev.ts) USING (sym)" ->
          Seq(Row("A", date(1), null), Row("A", date(3), ts(1)), Row("B", date(2), null))
      ).foreach { case (query, expected) =>
        withClue(s"$query: ") {
          checkRows(ctes + query, expected)
        }
      }
    }
  }

  gridTest("ASOF JOIN USING chained over three references to one CTE matches an earlier row")(
    Seq(false, true)) { singlePass =>
    // Each of the two joins has sides that start with the same column IDs.
    withAsOfJoinAnalyzer(singlePass) {
      checkRows(
        """WITH t AS (SELECT * FROM VALUES ('A', 10), ('A', 20), ('A', 30), ('B', 15) AS v(sym, ts))
          |SELECT a.sym, a.ts, b.ts, c.ts
          |FROM t a LEFT ASOF JOIN t b MATCH_CONDITION (a.ts > b.ts) USING (sym)
          |  LEFT ASOF JOIN t c MATCH_CONDITION (b.ts > c.ts) USING (sym)
          |""".stripMargin,
        Seq(Row("A", 10, null, null), Row("A", 20, 10, null), Row("A", 30, 20, 10),
          Row("B", 15, null, null)))
    }
  }

  test("ASOF JOIN USING of a CTE with itself matches an earlier row in a LATERAL body") {
    // The single-pass analyzer does not support LATERAL yet.
    withAsOfJoinAnalyzer(singlePass = false) {
      checkRows(
        selfJoinCte + """SELECT o.x, s.sym, s.ts, s.pts
          |FROM VALUES (1) AS o(x), LATERAL (
          |  SELECT cur.sym, cur.ts, prev.ts AS pts
          |  FROM t cur LEFT ASOF JOIN t prev MATCH_CONDITION (cur.ts > prev.ts) USING (sym)) s
          |""".stripMargin,
        Seq(Row(1, "A", 10, null), Row(1, "A", 20, 10), Row(1, "B", 15, null)))
      checkRows(
        selfJoinCte + """SELECT o.x, s.sym, s.ts, s.pts
          |FROM VALUES (12), (17) AS o(x), LATERAL (
          |  SELECT cur.sym, cur.ts, prev.ts AS pts
          |  FROM t cur LEFT ASOF JOIN t prev MATCH_CONDITION (cur.ts > prev.ts) USING (sym)
          |  WHERE cur.ts > o.x) s
          |""".stripMargin,
        Seq(Row(12, "A", 20, 10), Row(12, "B", 15, null), Row(17, "A", 20, 10)))
    }
  }

  gridTest("ASOF JOIN USING of a CTE with itself matches an earlier row in a correlated subquery")(
    Seq(false, true)) { singlePass =>
    withAsOfJoinAnalyzer(singlePass) {
      checkRows(
        selfJoinCte + """SELECT o.s, (
          |  SELECT max(prev.ts)
          |  FROM t cur ASOF JOIN t prev MATCH_CONDITION (cur.ts > prev.ts) USING (sym)
          |  WHERE cur.sym = o.s) AS m
          |FROM VALUES ('A'), ('B') AS o(s)
          |""".stripMargin,
        Seq(Row("A", 10), Row("B", null)))
    }
  }

  gridTest("ASOF JOIN USING of a CTE with itself fails on an unknown USING column")(
    Seq(false, true)) { singlePass =>
    // The wait must still end in the user error, not in an internal error.
    val sqlText = selfJoinCte + """SELECT *
      |FROM t cur ASOF JOIN t prev MATCH_CONDITION (cur.ts > prev.ts) USING (nosuch)
      |""".stripMargin
    withAsOfJoinAnalyzer(singlePass) {
      checkError(
        exception = intercept[AnalysisException](sql(sqlText)),
        condition = "UNRESOLVED_USING_COLUMN_FOR_JOIN",
        sqlState = Some("42703"),
        parameters = Map(
          "colName" -> "`nosuch`",
          "side" -> "left",
          "suggestion" -> "`sym`, `ts`"))
    }
  }

  gridTest("ASOF JOIN of a CTE with itself on ON, and of two CTEs on USING, gives the same rows")(
    Seq(false, true)) { singlePass =>
    withAsOfJoinAnalyzer(singlePass) {
      checkRows(
        selfJoinCte + """SELECT cur.sym, cur.ts, prev.ts
          |FROM t cur LEFT ASOF JOIN t prev MATCH_CONDITION (cur.ts > prev.ts)
          |  ON cur.sym = prev.sym
          |""".stripMargin,
        Seq(Row("A", 10, null), Row("A", 20, 10), Row("B", 15, null)))
      checkRows(
        selfJoinCte + """, u AS (SELECT * FROM VALUES ('A', 10), ('A', 20), ('B', 15) AS v(sym, ts))
          |SELECT cur.sym, cur.ts, prev.ts
          |FROM t cur LEFT ASOF JOIN u prev MATCH_CONDITION (cur.ts > prev.ts) USING (sym)
          |""".stripMargin,
        Seq(Row("A", 10, null), Row("A", 20, 10), Row("B", 15, null)))
    }
  }

  gridTest("ASOF JOIN USING of a CTE with itself binds the key and columns of each side")(
    Seq(false, true)) { singlePass =>
    withAsOfJoinAnalyzer(singlePass) {
      val analyzed = sql(
        selfJoinCte + """SELECT cur.sym, cur.ts, prev.ts
          |FROM t cur ASOF JOIN t prev MATCH_CONDITION (cur.ts > prev.ts) USING (sym)
          |""".stripMargin).queryExecution.analyzed
      val join = analyzed.collectFirst { case j: AsOfJoin => j }.get
      val Seq(leftSym, leftTs) = join.left.output
      val Seq(rightSym, rightTs) = join.right.output
      assert(join.condition.exists(_.semanticEquals(EqualTo(leftSym, rightSym))),
        s"Expected the condition $leftSym = $rightSym in:\n$analyzed")
      assert(analyzed.output.map(_.exprId) === Seq(leftSym, leftTs, rightTs).map(_.exprId),
        s"Expected prev.ts to read the right side in:\n$analyzed")
    }
  }

  // Both INSERTs of a multi-insert read one parsed FROM, so one copy gets new column IDs a pass
  // later. Checks that each target table gets the rows of the plain query.
  private def checkMultiInsertRows(
      from: String,
      select: String,
      targetSchema: String,
      expected: Seq[Row]): Unit = {
    withTable("o1", "o2") {
      sql(s"CREATE TABLE o1 ($targetSchema) USING parquet")
      sql(s"CREATE TABLE o2 ($targetSchema) USING parquet")
      checkRows(s"SELECT $select FROM $from", expected)
      sql(s"FROM $from INSERT INTO o1 SELECT $select INSERT INTO o2 SELECT $select")
      checkAnswer(spark.table("o1"), expected)
      checkAnswer(spark.table("o2"), expected)
    }
  }

  private def timestampAt(day: Int, hour: Int): Timestamp =
    Timestamp.valueOf(s"2024-01-0$day $hour:00:00")

  private def createMultiInsertSource(): Unit = {
    sql("CREATE TABLE src (k INT, ts TIMESTAMP) USING parquet")
    sql(
      """INSERT INTO src VALUES (1, TIMESTAMP '2024-01-01 10:00:00'),
        |  (1, TIMESTAMP '2024-01-03 10:00:00'), (2, TIMESTAMP '2024-01-02 10:00:00'),
        |  (NULL, TIMESTAMP '2024-01-03 10:00:00')
        |""".stripMargin)
  }

  test("ASOF JOIN USING in a multi-insert writes the query rows when the USING keys need a cast") {
    // The single-pass analyzer does not support INSERT INTO yet.
    withAsOfJoinAnalyzer(singlePass = false) {
      withTable("src", "s_big") {
        createMultiInsertSource()
        sql("CREATE TABLE s_big (k BIGINT, ts TIMESTAMP) USING parquet")
        sql(
          """INSERT INTO s_big VALUES (1, TIMESTAMP '2024-01-02 09:00:00'),
            |  (2, TIMESTAMP '2024-01-03 09:00:00')
            |""".stripMargin)
        val expected = Seq(Row(1, timestampAt(1, 10), null),
          Row(1, timestampAt(3, 10), timestampAt(2, 9)), Row(2, timestampAt(2, 10), null),
          Row(null, timestampAt(3, 10), null))
        checkMultiInsertRows(
          from = "src a LEFT ASOF JOIN (SELECT k, ts AS ts2 FROM s_big) b " +
            "MATCH_CONDITION (a.ts > b.ts2) USING (k)",
          select = "k, a.ts, b.ts2",
          targetSchema = "k INT, ts TIMESTAMP, ts2 TIMESTAMP",
          expected = expected)
        // An aliased key gets new IDs a pass later, so the kept USING condition must follow it.
        checkMultiInsertRows(
          from = "src a LEFT ASOF JOIN (SELECT CAST(k AS BIGINT) AS k, ts AS ts2 FROM s_big) b " +
            "MATCH_CONDITION (a.ts > b.ts2) USING (k)",
          select = "k, a.ts, b.ts2",
          targetSchema = "k INT, ts TIMESTAMP, ts2 TIMESTAMP",
          expected = expected)
        checkMultiInsertRows(
          from = "(SELECT k + 0 AS k, ts FROM src) a LEFT ASOF JOIN s_big b " +
            "MATCH_CONDITION (a.ts > b.ts) USING (k)",
          select = "k, a.ts, b.ts",
          targetSchema = "k INT, ts TIMESTAMP, ts2 TIMESTAMP",
          expected = expected)
      }
    }
  }

  test("ASOF JOIN USING in a multi-insert writes the query rows when an operand needs a cast") {
    // The single-pass analyzer does not support INSERT INTO yet.
    withAsOfJoinAnalyzer(singlePass = false) {
      withTable("src", "s_date") {
        createMultiInsertSource()
        sql("CREATE TABLE s_date (k INT, ts DATE) USING parquet")
        sql("INSERT INTO s_date VALUES (1, DATE '2024-01-02'), (2, DATE '2024-01-03')")
        checkMultiInsertRows(
          from = "src a LEFT ASOF JOIN (SELECT k, ts AS ts2 FROM s_date) b " +
            "MATCH_CONDITION (a.ts > b.ts2) USING (k)",
          select = "k, a.ts, b.ts2",
          targetSchema = "k INT, ts TIMESTAMP, ts2 DATE",
          expected = Seq(Row(1, timestampAt(1, 10), null),
            Row(1, timestampAt(3, 10), java.sql.Date.valueOf("2024-01-02")),
            Row(2, timestampAt(2, 10), null), Row(null, timestampAt(3, 10), null)))
        // The aliased column is on the left side, so the left side gets new IDs a pass later.
        checkMultiInsertRows(
          from = "(SELECT k, CAST(ts AS DATE) AS d FROM src) a LEFT ASOF JOIN src b " +
            "MATCH_CONDITION (a.d > b.ts) USING (k)",
          select = "k, a.d, b.ts",
          targetSchema = "k INT, d DATE, ts TIMESTAMP",
          expected = Seq(Row(1, java.sql.Date.valueOf("2024-01-01"), null),
            Row(1, java.sql.Date.valueOf("2024-01-03"), timestampAt(1, 10)),
            Row(2, java.sql.Date.valueOf("2024-01-02"), null),
            Row(null, java.sql.Date.valueOf("2024-01-03"), null)))
      }
    }
  }

  gridTest("ASOF JOIN USING fails with a type mismatch when the USING keys cannot be cast")(
    Seq(false, true)) { singlePass =>
    // The rule keeps the USING list on a join that cannot resolve. The error must stay the same.
    Seq("ASOF JOIN", "LEFT ASOF JOIN").foreach { joinType =>
      val join = s"$joinType VALUES (array(1), TIMESTAMP '2024-01-01 09:00:00') AS r(k, ts) " +
        "MATCH_CONDITION (l.ts > r.ts) USING (k)"
      val sqlText = s"SELECT * FROM VALUES (1, TIMESTAMP '2024-01-01 10:00:00') AS l(k, ts) $join"
      withClue(s"$joinType: ") {
        withAsOfJoinAnalyzer(singlePass) {
          checkError(
            exception = intercept[AnalysisException](sql(sqlText)),
            condition = "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
            sqlState = Some("42K09"),
            parameters = Map(
              "left" -> "\"INT\"",
              "right" -> "\"ARRAY<INT>\"",
              "sqlExpr" -> "\"(k = k)\""),
            queryContext = Array(ExpectedContext(
              fragment = join,
              start = sqlText.indexOf(join),
              stop = sqlText.indexOf(join) + join.length - 1)))
        }
      }
    }
  }
}
