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

import java.sql.{Date, Timestamp}

import scala.util.Random

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.expressions.{Attribute, Cast, CodegenObjectFactoryMode,
  EqualTo, Expression, IsNotNull, Literal}
import org.apache.spark.sql.catalyst.optimizer.InferFiltersFromConstraints
import org.apache.spark.sql.catalyst.plans.{AsOfJoinDirection, Backward, Forward, Nearest}
import org.apache.spark.sql.catalyst.plans.logical.{AsOfJoin, LogicalPlan}
import org.apache.spark.sql.execution.{FileSourceScanExec, InputAdapter, SparkPlan,
  WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.joins.{BaseJoinExec, SortMergeAsOfJoinExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{BinaryType, DecimalType, IntegerType, LongType, StringType,
  StructType}

/**
 * SQL ASOF JOIN tests that exercise the sort-merge physical operator.
 * SQL ASOF JOIN uses sort-merge implicitly; only `spark.sql.join.asofJoin.enabled`
 * needs to be set (unlike the DataFrame API, which still requires
 * `spark.sql.join.sortMergeAsOfJoin.enabled`).
 *
 * Parser and analysis negative paths live in `AsOfJoinSQLSuite`.
 */
class AsOfJoinSortMergeSQLSuite extends QueryTest
  with SharedSparkSession
  with AdaptiveSparkPlanHelper {

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.conf.set(SQLConf.SQL_ASOF_JOIN_ENABLED.key, "true")
  }

  override def afterAll(): Unit = {
    spark.conf.unset(SQLConf.SQL_ASOF_JOIN_ENABLED.key)
    super.afterAll()
  }

  private def assertUsesSortMergeAsOfJoin(query: DataFrame): Unit = {
    val plan = query.queryExecution.executedPlan
    assert(collectWithSubqueries(plan) {
      case _: SortMergeAsOfJoinExec => true
    }.nonEmpty, s"Expected SortMergeAsOfJoinExec in plan:\n$plan")
  }

  private def assertPlannedDirection(query: DataFrame, direction: AsOfJoinDirection): Unit = {
    val plan = query.queryExecution.executedPlan
    val directions = collectWithSubqueries(plan) { case j: SortMergeAsOfJoinExec => j.direction }
    assert(directions === Seq(direction),
      s"Expected one $direction SortMergeAsOfJoinExec in plan:\n$plan")
  }

  private def checkSortMergeAsOf(query: => DataFrame, expected: Seq[Row]): Unit = {
    checkWithAsOfJoinCodegenOffAndOn(query) { df =>
      assertUsesSortMergeAsOfJoin(df)
      checkAnswer(df, expected)
    }
  }

  /**
   * Runs `check` on `query` with the ASOF join codegen off, then on, and asserts which ASOF
   * joins ran generated. A DataFrame keeps the plan it got first, so the run with the codegen
   * off checks a new DataFrame for the same query. The run with it on, the default, checks
   * `query` itself, which the test may check again afterwards.
   */
  private def checkWithAsOfJoinCodegenOffAndOn(query: => DataFrame)(
      check: DataFrame => Unit): Unit = {
    withClue("ASOF join codegen off: ") {
      withSQLConf(SQLConf.ENABLE_SORT_MERGE_AS_OF_JOIN_CODEGEN.key -> "false") {
        val df = classic.Dataset.ofRows(spark, query.queryExecution.logical)
        check(df)
        assertAsOfJoinCodegen(df, codegen = false)
      }
    }
    withClue("ASOF join codegen on: ") {
      val df = query
      check(df)
      assertAsOfJoinCodegen(df, codegen = true)
    }
  }

  /**
   * Like `QueryTest.checkAnswer` with `checkToRDD = false`, which single-pass analysis needs, with
   * the ASOF join codegen off and on.
   */
  private def checkAnswerWithoutRDD(query: => DataFrame, expected: Seq[Row]): Unit =
    checkWithAsOfJoinCodegenOffAndOn(query) { df =>
      QueryTest.checkAnswer(df = df, expectedAnswer = expected, checkToRDD = false)
    }

  /**
   * Asserts which ASOF joins of `df`, read after `df` ran, are in a codegen stage: with the
   * codegen on, all but the nearest ones, and with it off, none. Spark builds no codegen stage
   * when whole-stage codegen is off or the codegen factory mode is NO_CODEGEN.
   */
  private def assertAsOfJoinCodegen(df: DataFrame, codegen: Boolean): Unit = {
    val sqlConf = spark.sessionState.conf
    val stagesOn = sqlConf.wholeStageEnabled &&
      sqlConf.codegenFactoryMode != CodegenObjectFactoryMode.NO_CODEGEN
    def stageJoins(plan: SparkPlan): Seq[SortMergeAsOfJoinExec] = plan match {
      case _: InputAdapter => Nil
      case j: SortMergeAsOfJoinExec => j +: j.children.flatMap(stageJoins)
      case other => other.children.flatMap(stageJoins)
    }
    val plan = df.queryExecution.executedPlan
    val generated = collect(plan) { case stage: WholeStageCodegenExec => stage }
      .flatMap(stage => stageJoins(stage.child))
    val joins = collect(plan) { case j: SortMergeAsOfJoinExec => j }
    val expected = if (codegen && stagesOn) joins.filter(_.direction != Nearest) else Nil
    // The sizes too: two equal joins make one set element, so one of them could hide.
    assert(generated.size == expected.size && generated.toSet == expected.toSet,
      s"Unexpected ASOF join codegen in plan:\n$plan")
  }

  private def setupTradeQuoteViews(): Unit = {
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW trades(trade_time, symbol, quantity) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:05', 'AAPL', 100),
        |       (TIMESTAMP '2026-06-29 10:00:11', 'AAPL', 200),
        |       (TIMESTAMP '2026-06-29 10:00:12', 'MSFT',  50),
        |       (TIMESTAMP '2026-06-29 09:59:59', 'GOOG',  30)
        |""".stripMargin)
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW quotes(quote_time, symbol, bid_price) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:00', 'AAPL', 180.10),
        |       (TIMESTAMP '2026-06-29 10:00:07', 'AAPL', 180.15),
        |       (TIMESTAMP '2026-06-29 10:00:10', 'AAPL', 180.20),
        |       (TIMESTAMP '2026-06-29 10:00:08', 'MSFT', 420.50)
        |""".stripMargin)
  }

  /** Copies the trade and quote views into parquet tables, so a pushed filter reaches a scan. */
  private def withTradeQuoteTables(f: => Unit): Unit = {
    setupTradeQuoteViews()
    withTable("trades_t", "quotes_t") {
      sql("CREATE TABLE trades_t USING parquet AS SELECT * FROM trades")
      sql("CREATE TABLE quotes_t USING parquet AS SELECT * FROM quotes")
      f
    }
  }

  /** The data filters that the scan of `table` runs. */
  private def scanDataFilters(df: DataFrame, table: String): Seq[Expression] = {
    val plan = df.queryExecution.executedPlan
    val scans = collect(plan) {
      case scan: FileSourceScanExec if scan.tableIdentifier.exists(_.table == table) => scan
    }
    assert(scans.length == 1, s"Expected one scan of $table in plan:\n$plan")
    scans.head.dataFilters
  }

  /** Names of the columns that the scan of `table` filters on. */
  private def scanFilterColumns(df: DataFrame, table: String): Set[String] =
    scanDataFilters(df, table).flatMap(_.references.map(_.name)).toSet

  /** The joins below the left input and below the right input of the as-of join of `df`. */
  private def joinsBelowAsOfInputs(df: DataFrame): (Seq[BaseJoinExec], Seq[BaseJoinExec]) = {
    val plan = df.queryExecution.executedPlan
    val asOfJoins = collect(plan) { case j: SortMergeAsOfJoinExec => j }
    assert(asOfJoins.length == 1, s"Expected one SortMergeAsOfJoinExec in plan:\n$plan")
    def joinsBelow(input: SparkPlan): Seq[BaseJoinExec] =
      collect(input) { case j: BaseJoinExec => j }
    (joinsBelow(asOfJoins.head.left), joinsBelow(asOfJoins.head.right))
  }

  /**
   * Checks the rows of `query` with InferFiltersFromConstraints excluded and with it on. With it
   * on, asserts one join below the as-of input with the subquery and none below the other input.
   * Returns the query with the rule on.
   */
  private def checkOneSubqueryJoin(
      query: String, onLeftInput: Boolean, expected: Seq[Row]): DataFrame = {
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> InferFiltersFromConstraints.ruleName) {
      checkSortMergeAsOf(sql(query), expected)
    }
    val df = sql(query)
    checkSortMergeAsOf(df, expected)
    val (leftJoins, rightJoins) = joinsBelowAsOfInputs(df)
    val (subqueryJoins, otherJoins) =
      if (onLeftInput) (leftJoins, rightJoins) else (rightJoins, leftJoins)
    assert(subqueryJoins.size == 1 && otherJoins.isEmpty,
      s"Expected one join below only the input with the subquery in plan:\n" +
        df.queryExecution.executedPlan)
    df
  }

  /** Whether the scan of `table` keeps only the rows where string `column` equals `value`. */
  private def scanFiltersOnEquality(
      df: DataFrame, table: String, column: String, value: String): Boolean =
    scanDataFilters(df, table).exists {
      case EqualTo(a: Attribute, Literal(v, _: StringType)) =>
        a.name == column && v.toString == value
      case _ => false
    }

  /** Asserts that every input row of the as-of join of `df` reaches the join. */
  private def assertEveryInputRowReachesAsOfJoin(df: DataFrame): Unit = {
    val qe = df.queryExecution
    def inputs(plan: LogicalPlan): Seq[LogicalPlan] =
      plan.collectFirst { case j: AsOfJoin => j.children }.get
    def numRows(plan: LogicalPlan): Long = classic.Dataset.ofRows(spark, plan).count()
    inputs(qe.analyzed).zip(inputs(qe.optimizedPlan)).foreach { case (input, joinInput) =>
      assert(numRows(joinInput) == numRows(input),
        s"Expected every input row to reach the as-of join in:\n${qe.optimizedPlan}")
    }
  }

  /**
   * Checks `query` with checkCursorScan, without InferFiltersFromConstraints. It would drop the
   * rows with a NULL ON key before the join, so also asserts that every input row reaches it.
   */
  private def checkCursorScanWithNullOnKeys(query: => DataFrame, expected: Seq[Row]): Unit =
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> InferFiltersFromConstraints.ruleName) {
      assertEveryInputRowReachesAsOfJoin(query)
      checkCursorScan(query, expected)
    }

  /** Runs `f` with temp view `r` over `rows`, kept in input order so ties keep that order. */
  private def withOrderedRightView(rows: String, columns: String)(f: => Unit): Unit = {
    withTempView("r") {
      sql(s"SELECT * FROM VALUES $rows AS r($columns)").coalesce(1).createOrReplaceTempView("r")
      f
    }
  }

  /**
   * Runs `f` in ANSI mode, so a division by zero or a bad cast throws. Runs it with compiled
   * and with interpreted conditions, each with subexpression elimination on and off.
   */
  private def withGuardedConditionConfs(f: => Unit): Unit = {
    val factoryModes =
      Seq(CodegenObjectFactoryMode.CODEGEN_ONLY, CodegenObjectFactoryMode.NO_CODEGEN)
    for (factoryMode <- factoryModes; subexprElimination <- Seq("true", "false")) {
      withClue(s"factoryMode=$factoryMode, subexprElimination=$subexprElimination: ") {
        withSQLConf(
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode.toString,
            SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> subexprElimination) {
          f
        }
      }
    }
  }

  /** The value of `metric` in the one SortMergeAsOfJoinExec of `df`, read after `df` ran. */
  private def asOfJoinMetric(df: DataFrame, metric: String): Long = {
    val plan = df.queryExecution.executedPlan
    val joins = collect(plan) { case j: SortMergeAsOfJoinExec => j }
    assert(joins.length == 1, s"Expected one SortMergeAsOfJoinExec in plan:\n$plan")
    joins.head.metrics(metric).value
  }

  /**
   * Checks `query` with the cursor scan off and on, each with the codegen off and on. A right
   * group spills from its second row, so a cursor scan that buffered rows would show a spill.
   * One partition puts every equi-key in one task, so the cursor scan also has to move between
   * groups.
   */
  private def checkCursorScan(query: => DataFrame, expected: Seq[Row]): Unit = {
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.SORT_MERGE_JOIN_EXEC_BUFFER_IN_MEMORY_THRESHOLD.key -> "1",
        SQLConf.SORT_MERGE_JOIN_EXEC_BUFFER_SPILL_THRESHOLD.key -> "1") {
      withSQLConf(SQLConf.SORT_MERGE_AS_OF_JOIN_CURSOR_SCAN_ENABLED.key -> "false") {
        checkWithAsOfJoinCodegenOffAndOn(query) { buffered =>
          checkAnswer(buffered, expected)
          assert(asOfJoinMetric(buffered, "numAsOfCursorTasks") == 0)
        }
      }
      checkWithAsOfJoinCodegenOffAndOn(query) { cursor =>
        checkAnswer(cursor, expected)
        assert(asOfJoinMetric(cursor, "numAsOfCursorTasks") > 0, "Expected the cursor scan")
        assert(asOfJoinMetric(cursor, "spillSize") == 0, "The cursor scan buffered right rows")
      }
    }
  }

  /** Checks `query`, and that it keeps the buffered scan with the cursor scan on. */
  private def checkBufferedScan(query: => DataFrame, expected: Seq[Row]): Unit = {
    checkWithAsOfJoinCodegenOffAndOn(query) { df =>
      checkAnswer(df, expected)
      assert(asOfJoinMetric(df, "numAsOfCursorTasks") == 0, "Expected the buffered scan")
    }
  }

  test("INNER ASOF JOIN with TIMESTAMP MATCH_CONDITION") {
    setupTradeQuoteViews()
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.trade_time, t.symbol, t.quantity, q.bid_price
          |FROM trades t
          |ASOF JOIN quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol
          |""".stripMargin),
      Seq(
        Row(Timestamp.valueOf("2026-06-29 10:00:05"), "AAPL", 100, 180.10),
        Row(Timestamp.valueOf("2026-06-29 10:00:11"), "AAPL", 200, 180.20),
        Row(Timestamp.valueOf("2026-06-29 10:00:12"), "MSFT", 50, 420.50)))
  }

  gridTest("SQL ASOF JOIN uses sort-merge for mixed timestamp keys")(
    for {
      singlePass <- Seq(false, true)
      sortMergeEnabled <- Seq(false, true)
      timeZone <- Seq("UTC", "+05:30")
    } yield (singlePass, sortMergeEnabled, timeZone)
  ) { case (singlePass, sortMergeEnabled, timeZone) =>
    withSQLConf(
        SQLConf.SORT_MERGE_AS_OF_JOIN_ENABLED.key -> sortMergeEnabled.toString,
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> timeZone,
        SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_ASOF_JOIN_RESOLUTION.key -> "true"
    ) {
      val query = sql(
        """
          |SELECT r.id
          |FROM VALUES (TIMESTAMP '2026-06-29 10:00:05') AS l(ts)
          |ASOF JOIN VALUES
          |  (TIMESTAMP_NTZ '2026-06-29 10:00:00', 1),
          |  (TIMESTAMP_NTZ '2026-06-29 10:00:04', 2),
          |  (TIMESTAMP_NTZ '2026-06-29 10:00:06', 3) AS r(ts, id)
          |  MATCH_CONDITION (l.ts >= r.ts)
          |""".stripMargin
      )
      assertUsesSortMergeAsOfJoin(query)
      val join = query.queryExecution.analyzed.collectFirst { case j: AsOfJoin => j }.get
      assert(join.leftSortExprs == Seq(join.left.output.head))
      assert(join.rightSortExprs == Seq(join.right.output.head))
      // Single-pass analysis does not support the deserializer used by checkToRDD.
      checkAnswerWithoutRDD(query, Seq(Row(2)))
    }
  }

  gridTest("SQL ASOF JOIN sorts mixed timestamp keys across DST gaps")(
    Seq(false, true)
  ) { singlePass =>
    withSQLConf(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
        SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_ASOF_JOIN_RESOLUTION.key -> "true"
    ) {
      val ltzRows =
        """(TIMESTAMP_LTZ '2024-03-10 10:05:00Z', 1),
          |(TIMESTAMP_LTZ '2024-03-10 10:55:00Z', 2)""".stripMargin
      // 02:50 becomes 10:50Z, after both 03:00 (10:00Z) and 03:15 (10:15Z).
      val ntzRows =
        """(TIMESTAMP_NTZ '2024-03-10 02:50:00', 1),
          |(TIMESTAMP_NTZ '2024-03-10 03:00:00', 2),
          |(TIMESTAMP_NTZ '2024-03-10 03:15:00', 3)""".stripMargin
      val keyExpressions = Seq(
        "scalar" -> "ts",
        "tuple" -> "ts",
        "struct" -> "named_struct('ts', ts, 'n', 0)",
        "array" -> "array(ts)",
        "nested" -> "named_struct('items', array(named_struct('ts', ts)))")
      for {
        (shape, key) <- keyExpressions
        // Top-level ARRAY operands require lambda resolution in the fixed-point analyzer.
        if !singlePass || shape != "array"
        ltzOnLeft <- Seq(false, true)
        op <- Seq(">=", "<=")
      } {
        withClue(s"shape=$shape, ltzOnLeft=$ltzOnLeft, op=$op: ") {
          val (leftRows, rightRows) = if (ltzOnLeft) (ltzRows, ntzRows) else (ntzRows, ltzRows)
          val leftKey = if (shape == "tuple") "(l.k, 0)" else "l.k"
          val rightKey = if (shape == "tuple") "(r.k, 0)" else "r.k"
          val query = sql(
            s"""SELECT l.id, r.id
               |FROM (SELECT $key AS k, id FROM VALUES $leftRows AS v(ts, id)) l
               |LEFT ASOF JOIN
               |  (SELECT $key AS k, id FROM VALUES $rightRows AS v(ts, id)) r
               |MATCH_CONDITION ($leftKey $op $rightKey)
               |""".stripMargin
          )
          val expected = (ltzOnLeft, op == ">=") match {
            case (true, true) => Seq(Row(1, 2), Row(2, 1))
            case (true, false) => Seq(Row(1, 3), Row(2, null))
            case (false, true) => Seq(Row(1, 1), Row(2, null), Row(3, 1))
            case (false, false) => Seq(Row(1, 2), Row(2, 1), Row(3, 2))
          }
          assertUsesSortMergeAsOfJoin(query)
          checkAnswerWithoutRDD(query, expected)
        }
      }

      for (op <- Seq(">=", "<=")) {
        for ((ltzType, ntzType, leftFraction, beforeFraction, afterFraction) <- Seq(
            ("TIMESTAMP_LTZ(9)", "TIMESTAMP_NTZ(7)", "000000150", "0000001", "0000002"),
            ("TIMESTAMP_LTZ", "TIMESTAMP_NTZ(7)", "000001", "0000009", "0000011"),
            ("TIMESTAMP_LTZ(9)", "TIMESTAMP_NTZ", "000000150", "000000", "000001"))) withClue(
            s"ltzType=$ltzType, ntzType=$ntzType, op=$op: ") {
          val query = sql(
            s"""SELECT r.id
               |FROM VALUES (CAST('2024-03-10 10:15:00.${leftFraction}Z' AS $ltzType)) l(ts)
               |LEFT ASOF JOIN VALUES
               |  (CAST('2024-03-10 02:50:00.$beforeFraction' AS $ntzType), 1),
               |  (CAST('2024-03-10 03:15:00.$beforeFraction' AS $ntzType), 2),
               |  (CAST('2024-03-10 03:15:00.$afterFraction' AS $ntzType), 3) r(ts, id)
               |MATCH_CONDITION (l.ts $op r.ts)
               |""".stripMargin
          )
          assertUsesSortMergeAsOfJoin(query)
          checkAnswerWithoutRDD(query, Seq(Row(if (op == ">=") 2 else 3)))
        }

        val structKey = "named_struct('ts', ts, 'n', n)"
        val compositeKeys = Seq(
          "struct" -> structKey,
          "array" -> s"array($structKey)",
          "nested" -> s"named_struct('items', array($structKey))")
        for {
          (shape, key) <- compositeKeys
          if !singlePass || shape != "array"
        } withClue(s"mixed timestamp and integral fields, shape=$shape, op=$op: ") {
          val query = sql(
            s"""SELECT r.id
               |FROM (SELECT $key AS k
               |  FROM VALUES (TIMESTAMP_LTZ '2024-03-10 10:15:00Z', 2L) v(ts, n)) l
               |LEFT ASOF JOIN (SELECT $key AS k, id FROM VALUES
               |  (TIMESTAMP_NTZ '2024-03-10 02:50:00', 1, 1),
               |  (TIMESTAMP_NTZ '2024-03-10 03:15:00', 1, 2),
               |  (TIMESTAMP_NTZ '2024-03-10 03:15:00', 3, 3) v(ts, n, id)) r
               |MATCH_CONDITION (l.k $op r.k)
               |""".stripMargin
          )
          assertUsesSortMergeAsOfJoin(query)
          val join = query.queryExecution.analyzed.collectFirst { case j: AsOfJoin => j }.get
          val casts = join.asOfCondition.collect { case c: Cast => c }
          assert(casts.size == 1, join.asOfCondition.treeString)
          checkAnswerWithoutRDD(query, Seq(Row(if (op == ">=") 2 else 3)))
        }
      }

      def nullStructRows(timestampType: String): Seq[String] = Seq(
        s"(CAST(NULL AS STRUCT<ts: $timestampType>), 1)",
        s"(named_struct('ts', CAST(NULL AS $timestampType)), 2)")

      for {
        (leftType, rightType) <- Seq(
          ("TIMESTAMP_LTZ", "TIMESTAMP_NTZ"), ("TIMESTAMP_NTZ", "TIMESTAMP_LTZ"))
        op <- Seq(">=", "<=")
        reverseRightRows <- Seq(false, true)
      } {
        withClue(s"leftType=$leftType, op=$op, reverseRightRows=$reverseRightRows: ") {
          val leftRows = nullStructRows(leftType).mkString(", ")
          val rightRows = nullStructRows(rightType)
          val orderedRightRows = if (reverseRightRows) rightRows.reverse else rightRows
          val query = sql(
            s"""SELECT l.id, r.id
               |FROM VALUES $leftRows AS l(k, id)
               |LEFT ASOF JOIN VALUES ${orderedRightRows.mkString(", ")} AS r(k, id)
               |MATCH_CONDITION (l.k $op r.k)
               |""".stripMargin
          )
          assertUsesSortMergeAsOfJoin(query)
          checkAnswerWithoutRDD(query, Seq(Row(1, null), Row(2, 2)))
        }
      }
    }
  }

  test("LEFT ASOF JOIN preserves unmatched left rows") {
    setupTradeQuoteViews()
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.trade_time, t.symbol, q.bid_price
          |FROM trades t
          |LEFT ASOF JOIN quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol
          |ORDER BY t.trade_time
          |""".stripMargin),
      Seq(
        Row(Timestamp.valueOf("2026-06-29 09:59:59"), "GOOG", null),
        Row(Timestamp.valueOf("2026-06-29 10:00:05"), "AAPL", 180.10),
        Row(Timestamp.valueOf("2026-06-29 10:00:11"), "AAPL", 180.20),
        Row(Timestamp.valueOf("2026-06-29 10:00:12"), "MSFT", 420.50)))
  }

  test("USING is equivalent to ON symbol equality") {
    setupTradeQuoteViews()
    checkSortMergeAsOf(
      sql(
        """
          |SELECT trade_time, symbol, bid_price
          |FROM trades
          |ASOF JOIN quotes
          |  MATCH_CONDITION (trades.trade_time >= quotes.quote_time)
          |  USING (symbol)
          |ORDER BY trade_time
          |""".stripMargin),
      Seq(
        Row(Timestamp.valueOf("2026-06-29 10:00:05"), "AAPL", 180.10),
        Row(Timestamp.valueOf("2026-06-29 10:00:11"), "AAPL", 180.20),
        Row(Timestamp.valueOf("2026-06-29 10:00:12"), "MSFT", 420.50)))
  }

  test("forward match with <=") {
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW alerts(alert_time, host) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:00', 'db-01')
        |""".stripMargin)
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW maintenance(window_start, host) AS
        |VALUES (TIMESTAMP '2026-06-29 08:00:00', 'db-01'),
        |       (TIMESTAMP '2026-06-29 12:00:00', 'db-01')
        |""".stripMargin)
    checkSortMergeAsOf(
      sql(
        """
          |SELECT a.alert_time, a.host, m.window_start
          |FROM alerts a
          |ASOF JOIN maintenance m
          |  MATCH_CONDITION (a.alert_time <= m.window_start)
          |  ON a.host = m.host
          |""".stripMargin),
      Row(
        Timestamp.valueOf("2026-06-29 10:00:00"),
        "db-01",
        Timestamp.valueOf("2026-06-29 12:00:00")) :: Nil)
  }

  test("MATCH_CONDITION with the right operand written first (<=) is a backward match") {
    setupTradeQuoteViews()
    // q.quote_time <= t.trade_time normalizes to t.trade_time >= q.quote_time.
    val query = sql(
      """
        |SELECT t.trade_time, t.symbol, q.bid_price
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (q.quote_time <= t.trade_time)
        |  ON t.symbol = q.symbol
        |""".stripMargin)
    checkSortMergeAsOf(
      query,
      Seq(
        Row(Timestamp.valueOf("2026-06-29 10:00:05"), "AAPL", 180.10),
        Row(Timestamp.valueOf("2026-06-29 10:00:11"), "AAPL", 180.20),
        Row(Timestamp.valueOf("2026-06-29 10:00:12"), "MSFT", 420.50)))
    assertPlannedDirection(query, Backward)
  }

  test("MATCH_CONDITION with the right operand written first (>=) is a forward match") {
    setupTradeQuoteViews()
    // q.quote_time >= t.trade_time normalizes to t.trade_time <= q.quote_time.
    val query = sql(
      """
        |SELECT t.trade_time, t.symbol, q.bid_price
        |FROM trades t ASOF JOIN quotes q
        |  MATCH_CONDITION (q.quote_time >= t.trade_time)
        |  ON t.symbol = q.symbol
        |""".stripMargin)
    checkSortMergeAsOf(
      query,
      Row(Timestamp.valueOf("2026-06-29 10:00:05"), "AAPL", 180.15) :: Nil)
    assertPlannedDirection(query, Forward)
  }

  test("MATCH_CONDITION right operand first (>=) forward match is inclusive at the boundary") {
    setupTradeQuoteViews()
    checkSortMergeAsOf(
      sql(
        """
          |SELECT q.bid_price
          |FROM VALUES (TIMESTAMP '2026-06-29 10:00:07', 'AAPL') AS t(trade_time, symbol)
          |ASOF JOIN quotes q
          |  MATCH_CONDITION (q.quote_time >= t.trade_time)
          |  ON t.symbol = q.symbol
          |""".stripMargin),
      Row(180.15) :: Nil)
  }

  test("TIMESTAMP MATCH_CONDITION with legacy intervals") {
    // The distance is then a CalendarInterval, which has no ordering. Only Nearest reads it.
    withSQLConf(SQLConf.LEGACY_INTERVAL_ENABLED.key -> "true") {
      for ((op, tag) <- Seq(">=" -> "r10", ">" -> "r9", "<=" -> "r10", "<" -> "r11")) {
        checkSortMergeAsOf(
          sql(
            s"""
               |SELECT r.tag
               |FROM VALUES (TIMESTAMP '2026-06-29 10:00:00') AS t(ts)
               |ASOF JOIN VALUES
               |  (TIMESTAMP '2026-06-29 08:00:00', 'r8'),
               |  (TIMESTAMP '2026-06-29 09:00:00', 'r9'),
               |  (TIMESTAMP '2026-06-29 10:00:00', 'r10'),
               |  (TIMESTAMP '2026-06-29 11:00:00', 'r11'),
               |  (TIMESTAMP '2026-06-29 12:00:00', 'r12') AS r(ts, tag)
               |  MATCH_CONDITION (t.ts $op r.ts)
               |""".stripMargin),
          Row(tag) :: Nil)
      }
    }
  }

  test("DATE scalar MATCH_CONDITION") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.d, r.d AS matched_d
          |FROM VALUES (DATE '2026-06-29') AS t(d) ASOF JOIN
          |     VALUES (DATE '2026-06-28'), (DATE '2026-06-29') AS r(d)
          |  MATCH_CONDITION (t.d >= r.d)
          |""".stripMargin),
      Row(Date.valueOf("2026-06-29"), Date.valueOf("2026-06-29")) :: Nil)
  }

  test("INT scalar MATCH_CONDITION") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.k, r.k AS matched_k
          |FROM VALUES (10) AS t(k) ASOF JOIN VALUES (5), (7) AS r(k)
          |  MATCH_CONDITION (t.k >= r.k)
          |""".stripMargin),
      Row(10, 7) :: Nil)
  }

  test("STRING scalar MATCH_CONDITION") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.k, r.k AS matched_k
          |FROM VALUES ('c') AS t(k) ASOF JOIN VALUES ('a'), ('b') AS r(k)
          |  MATCH_CONDITION (t.k >= r.k)
          |""".stripMargin),
      Row("c", "b") :: Nil)
  }

  test("STRING scalar forward MATCH_CONDITION with <=") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.k, r.k AS matched_k
          |FROM VALUES ('b') AS t(k) ASOF JOIN VALUES ('c'), ('d'), ('z') AS r(k)
          |  MATCH_CONDITION (t.k <= r.k)
          |""".stripMargin),
      Row("b", "c") :: Nil)
  }

  test("DECIMAL scalar MATCH_CONDITION") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.k, r.k AS matched_k
          |FROM VALUES (CAST(10.50 AS DECIMAL(10, 2))) AS t(k) ASOF JOIN
          |     VALUES (CAST(5.00 AS DECIMAL(10, 2))),
          |            (CAST(7.25 AS DECIMAL(10, 2))),
          |            (CAST(9.99 AS DECIMAL(10, 2))) AS r(k)
          |  MATCH_CONDITION (t.k >= r.k)
          |""".stripMargin),
      Row(
        new java.math.BigDecimal("10.50"),
        new java.math.BigDecimal("9.99")) :: Nil)
  }

  test("DECIMAL scalar forward MATCH_CONDITION with <=") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.k, r.k AS matched_k
          |FROM VALUES (CAST(10.50 AS DECIMAL(10, 2))) AS t(k) ASOF JOIN
          |     VALUES (CAST(11.00 AS DECIMAL(10, 2))),
          |            (CAST(12.50 AS DECIMAL(10, 2))),
          |            (CAST(15.00 AS DECIMAL(10, 2))) AS r(k)
          |  MATCH_CONDITION (t.k <= r.k)
          |""".stripMargin),
      Row(
        new java.math.BigDecimal("10.50"),
        new java.math.BigDecimal("11.00")) :: Nil)
  }

  test("DOUBLE scalar MATCH_CONDITION") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.k, r.k AS matched_k
          |FROM VALUES (CAST(10.5 AS DOUBLE)) AS t(k) ASOF JOIN
          |     VALUES (CAST(5.0 AS DOUBLE)),
          |            (CAST(7.25 AS DOUBLE)),
          |            (CAST(9.99 AS DOUBLE)) AS r(k)
          |  MATCH_CONDITION (t.k >= r.k)
          |""".stripMargin),
      Row(10.5, 9.99) :: Nil)
  }

  test("DOUBLE scalar forward MATCH_CONDITION with <=") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.k, r.k AS matched_k
          |FROM VALUES (CAST(10.5 AS DOUBLE)) AS t(k) ASOF JOIN
          |     VALUES (CAST(11.0 AS DOUBLE)),
          |            (CAST(12.5 AS DOUBLE)),
          |            (CAST(15.0 AS DOUBLE)) AS r(k)
          |  MATCH_CONDITION (t.k <= r.k)
          |""".stripMargin),
      Row(10.5, 11.0) :: Nil)
  }

  test("STRUCT tuple MATCH_CONDITION") {
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW requests(req_ts, seq, service) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:00', 5, 'api'),
        |       (TIMESTAMP '2026-06-29 10:03:00', 1, 'api')
        |""".stripMargin)
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW deploys(deploy_ts, seq, service, version) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:00', 1, 'api', 'v1.0'),
        |       (TIMESTAMP '2026-06-29 10:00:00', 3, 'api', 'v1.1')
        |""".stripMargin)
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.req_ts, r.seq, d.version
          |FROM requests r ASOF JOIN deploys d
          |  MATCH_CONDITION ((r.req_ts, r.seq) >= (d.deploy_ts, d.seq))
          |  ON r.service = d.service
          |ORDER BY r.req_ts, r.seq
          |""".stripMargin),
      Seq(
        Row(Timestamp.valueOf("2026-06-29 10:00:00"), 5, "v1.1"),
        Row(Timestamp.valueOf("2026-06-29 10:03:00"), 1, "v1.1")))
  }

  test("scalar leaf STRUCT tuple MATCH_CONDITION") {
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW left_nested(inner_ts, inner_seq, tag) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:00', 2, 'a')
        |""".stripMargin)
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW right_nested(inner_ts, inner_seq, tag) AS
        |VALUES (TIMESTAMP '2026-06-29 09:00:00', 1, 'a'),
        |       (TIMESTAMP '2026-06-29 10:00:00', 1, 'a')
        |""".stripMargin)
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.tag, r.inner_seq
          |FROM left_nested t
          |ASOF JOIN right_nested r
          |  MATCH_CONDITION ((t.inner_ts, t.inner_seq, t.tag) >= (r.inner_ts, r.inner_seq, r.tag))
          |""".stripMargin),
      Row("a", 1) :: Nil)
  }

  test("whole STRUCT column MATCH_CONDITION") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.k.tag, r.k.inner_seq
          |FROM VALUES (named_struct(
          |  'inner_ts', TIMESTAMP '2026-06-29 10:00:00',
          |  'inner_seq', 2,
          |  'tag', 'a')) AS t(k)
          |ASOF JOIN (
          |  SELECT * FROM VALUES
          |    (named_struct(
          |      'inner_ts', TIMESTAMP '2026-06-29 09:00:00',
          |      'inner_seq', 1,
          |      'tag', 'a')),
          |    (named_struct(
          |      'inner_ts', TIMESTAMP '2026-06-29 10:00:00',
          |      'inner_seq', 1,
          |      'tag', 'a')) AS r(k)
          |) r
          |  MATCH_CONDITION (t.k >= r.k)
          |""".stripMargin),
      Row("a", 1) :: Nil)
  }

  test("nested whole STRUCT column MATCH_CONDITION") {
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW requests(req_ts, seq, service) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:00', 5, 'api'),
        |       (TIMESTAMP '2026-06-29 10:03:00', 1, 'api')
        |""".stripMargin)
    sql(
      """
        |CREATE OR REPLACE TEMP VIEW deploys(deploy_ts, seq, service, version) AS
        |VALUES (TIMESTAMP '2026-06-29 10:00:00', 1, 'api', 'v1.0'),
        |       (TIMESTAMP '2026-06-29 10:00:00', 3, 'api', 'v1.1')
        |""".stripMargin)
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.req_ts, r.seq, d.version
          |FROM (
          |  SELECT named_struct('ts', req_ts, 'seq', seq) AS k, service, req_ts, seq
          |  FROM requests
          |) r
          |ASOF JOIN (
          |  SELECT named_struct('ts', deploy_ts, 'seq', seq) AS k, service, version, deploy_ts, seq
          |  FROM deploys
          |) d
          |  MATCH_CONDITION (r.k >= d.k)
          |  ON r.service = d.service
          |ORDER BY r.req_ts, r.seq
          |""".stripMargin),
      Seq(
        Row(Timestamp.valueOf("2026-06-29 10:00:00"), 5, "v1.1"),
        Row(Timestamp.valueOf("2026-06-29 10:03:00"), 1, "v1.1")))
  }

  gridTest("NULL whole STRUCT column MATCH_CONDITION never matches")(Seq(
      ("CAST(NULL AS STRUCT<a: INT>)", "named_struct('a', 1)", "named_struct('a', 5)"),
      ("CAST(NULL AS STRUCT<a: INT, b: INT>)",
        "named_struct('a', 1, 'b', 1)", "named_struct('a', 5, 'b', 5)"),
      ("CAST(NULL AS STRUCT<e: STRUCT<a: INT>>)",
        "named_struct('e', named_struct('a', 1))", "named_struct('e', named_struct('a', 5))"),
      // Non-NULL values of this type are all equal.
      ("CAST(NULL AS STRUCT<e: STRUCT<>>)",
        "named_struct('e', named_struct())", "named_struct('e', named_struct())"))) {
    case (nullStruct, one, five) =>
      // A NULL struct must never match, the same as a NULL scalar operand.
      Seq(true, false).foreach { ansiEnabled =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
          def asOfTags(joinType: String, left: String, op: String, rights: String): DataFrame =
            sql(
              s"""
                 |SELECT r.tag
                 |FROM VALUES ($left, 'l') AS t(k, tag)
                 |$joinType ASOF JOIN VALUES $rights AS r(k, tag)
                 |  MATCH_CONDITION (t.k $op r.k)
                 |""".stripMargin)
          checkSortMergeAsOf(
            asOfTags("", nullStruct, ">=", s"($nullStruct, 'rnull'), ($one, 'r1')"), Nil)
          checkSortMergeAsOf(asOfTags("", nullStruct, "<=", s"($one, 'r1')"), Nil)
          checkSortMergeAsOf(asOfTags("", five, ">=", s"($nullStruct, 'rnull')"), Nil)
          // LEFT ASOF JOIN keeps the NULL left row with NULL right columns.
          checkSortMergeAsOf(
            asOfTags("LEFT", nullStruct, ">=", s"($nullStruct, 'rnull'), ($one, 'r1')"),
            Row(null) :: Nil)
        }
      }
  }

  gridTest("whole STRUCT column MATCH_CONDITION matches a struct whose fields are all NULL")(Seq(
      ">=" -> Seq(Row("allnull")), "<=" -> Seq(Row("allnull")), ">" -> Nil, "<" -> Nil)) {
    case (op, expected) =>
      // Two structs of NULL fields are equal, and a NULL struct never matches.
      val allNull = "named_struct('a', CAST(NULL AS INT), 'b', CAST(NULL AS INT))"
      val nullStruct = "CAST(NULL AS STRUCT<a: INT, b: INT>)"
      Seq(true, false).foreach { ansiEnabled =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
          checkSortMergeAsOf(
            sql(
              s"""
                 |SELECT r.tag
                 |FROM VALUES ($allNull, 'l') AS t(k, tag)
                 |ASOF JOIN VALUES ($nullStruct, 'rnull'), ($allNull, 'allnull') AS r(k, tag)
                 |  MATCH_CONDITION (t.k $op r.k)
                 |""".stripMargin),
            expected)
        }
      }
  }

  test("nested STRUCT column MATCH_CONDITION keeps a NULL inner struct apart from NULL fields") {
    // {e: NULL} sorts before {e: {a: NULL}}, as in a plain comparison.
    val eNull = "named_struct('e', CAST(NULL AS STRUCT<a: INT>))"
    val aNull = "named_struct('e', named_struct('a', CAST(NULL AS INT)))"
    for {
      (left, op, right) <- Seq((aNull, ">", eNull), (eNull, "<", aNull))
      ansiEnabled <- Seq(true, false)
    } {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        checkSortMergeAsOf(
          sql(
            s"""
               |SELECT r.tag
               |FROM VALUES ($left, 'l') AS t(k, tag)
               |ASOF JOIN VALUES ($right, 'r') AS r(k, tag)
               |  MATCH_CONDITION (t.k $op r.k)
               |""".stripMargin),
          Row("r") :: Nil)
      }
    }
  }

  test("tuple vs nullable STRUCT column MATCH_CONDITION: a NULL struct does not end the scan") {
    // r.s sorts as one value, so NULL comes before {NULL, NULL}. Sorting by its fields would tie
    // them, and in one of these input orders the NULL row would end the scan before r11.
    val allNull = "(named_struct('a', CAST(NULL AS INT), 'b', CAST(NULL AS INT)), 'allnull')"
    val nullStruct = "(CAST(NULL AS STRUCT<a: INT, b: INT>), 'rnull')"
    val r11 = "(named_struct('a', 1, 'b', 1), 'r11')"
    for {
      rights <- Seq(s"$allNull, $nullStruct, $r11", s"$nullStruct, $allNull, $r11")
      ansiEnabled <- Seq(true, false)
    } {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withOrderedRightView(rights, "s, tag") {
          checkSortMergeAsOf(
            sql(
              """
                |SELECT r.tag
                |FROM VALUES (1, 2) AS t(a, b)
                |ASOF JOIN r
                |  MATCH_CONDITION ((t.a, t.b) >= r.s)
                |""".stripMargin),
            Row("r11") :: Nil)
        }
      }
    }
  }

  test("tuple with a nullable inner STRUCT MATCH_CONDITION picks the closest row") {
    // NULL and {a: NULL} have the same field, but the comparison ranks NULL lower. Both input
    // orders must pick the row equal to the left one, in both directions.
    val aNull = "named_struct('a', CAST(NULL AS INT))"
    val nullA = "CAST(NULL AS STRUCT<a: INT>)"
    val rAnull = s"(1, $aNull, 'r_anull')"
    val rNull = s"(1, $nullA, 'r_null')"
    for {
      rights <- Seq(s"$rAnull, $rNull", s"$rNull, $rAnull")
      ansiEnabled <- Seq(true, false)
    } {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withOrderedRightView(rights, "x, s, tag") {
          def asOfTag(left: String, op: String): DataFrame =
            sql(
              s"""
                 |SELECT r.tag
                 |FROM VALUES (1, $left) AS t(x, s)
                 |ASOF JOIN r
                 |  MATCH_CONDITION ((t.x, t.s) $op (r.x, r.s))
                 |""".stripMargin)
          checkSortMergeAsOf(asOfTag(aNull, ">="), Row("r_anull") :: Nil)
          checkSortMergeAsOf(asOfTag(nullA, "<="), Row("r_null") :: Nil)
        }
      }
    }
  }

  test("whole STRUCT column with an ARRAY field MATCH_CONDITION") {
    // The array field is compared as a whole; field 'a' ties, so the array field decides.
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.k
          |FROM VALUES (named_struct('a', 5, 'arr', ARRAY(2, 2))) AS t(k)
          |ASOF JOIN (
          |  SELECT * FROM VALUES
          |    (named_struct('a', 5, 'arr', ARRAY(1, 1))),
          |    (named_struct('a', 5, 'arr', ARRAY(9, 9))) AS r(k)
          |) r
          |  MATCH_CONDITION (t.k >= r.k)
          |""".stripMargin),
      Row(Row(5, Seq(1, 1))) :: Nil)
  }

  test("empty STRUCT column MATCH_CONDITION") {
    // Empty structs are equal, also when nested, so inclusive operators match and strict do not.
    for {
      emptyStruct <- Seq("named_struct()", "named_struct('e', named_struct())")
      (op, tag) <- Seq(">=" -> "hit", "<=" -> "hit", ">" -> null, "<" -> null)
    } {
      checkSortMergeAsOf(
        sql(
          s"""
             |SELECT r.tag
             |FROM VALUES ($emptyStruct) AS t(s)
             |LEFT ASOF JOIN VALUES ($emptyStruct, 'hit') AS r(s, tag)
             |  MATCH_CONDITION (t.s $op r.s)
             |""".stripMargin),
        Row(tag) :: Nil)
    }
  }

  test("NULL empty STRUCT operand never matches") {
    // A NULL operand fails every comparison, though any two non-NULL empty structs are equal.
    for {
      (leftValue, rightValue) <- Seq(
        "CAST(NULL AS STRUCT<>)" -> "named_struct()",
        "named_struct()" -> "CAST(NULL AS STRUCT<>)")
      op <- Seq(">=", ">", "<=", "<")
    } {
      checkSortMergeAsOf(
        sql(
          s"""
             |SELECT r.tag
             |FROM VALUES ($leftValue) AS t(s)
             |LEFT ASOF JOIN VALUES ($rightValue, 'hit') AS r(s, tag)
             |  MATCH_CONDITION (t.s $op r.s)
             |""".stripMargin),
        Row(null) :: Nil)
    }
  }

  test("STRUCT with an empty STRUCT field MATCH_CONDITION") {
    // The empty field always ties, so field 'seq' alone picks the nearest match to 5.
    for {
      (left, right) <- Seq("t.k" -> "r.k", "(t.k.e, t.k.seq)" -> "(r.k.e, r.k.seq)")
      (op, seq) <- Seq(">=" -> 5, ">" -> 4, "<=" -> 5, "<" -> 6)
    } {
      checkSortMergeAsOf(
        sql(
          s"""
             |SELECT r.k.seq
             |FROM VALUES (named_struct('e', named_struct(), 'seq', 5)) AS t(k)
             |ASOF JOIN VALUES
             |  (named_struct('e', named_struct(), 'seq', 3)),
             |  (named_struct('e', named_struct(), 'seq', 4)),
             |  (named_struct('e', named_struct(), 'seq', 5)),
             |  (named_struct('e', named_struct(), 'seq', 6)),
             |  (named_struct('e', named_struct(), 'seq', 7)) AS r(k)
             |  MATCH_CONDITION ($left $op $right)
             |""".stripMargin),
        Row(seq) :: Nil)
    }
  }

  test("ARRAY<INT> MATCH_CONDITION") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.a
          |FROM VALUES (ARRAY(1, 3)) AS t(a)
          |ASOF JOIN VALUES (ARRAY(1, 2)), (ARRAY(1, 4)) AS r(a)
          |MATCH_CONDITION (t.a >= r.a)
          |""".stripMargin),
      Row(Seq(1, 2)) :: Nil)
  }

  test("ARRAY<INT> vs ARRAY<BIGINT> coercible MATCH_CONDITION") {
    // SPARK-59528: elements coerce to BIGINT; closest match is [1, 2]. ANSI on and off.
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        checkSortMergeAsOf(
          sql(
            """
              |SELECT r.a
              |FROM VALUES (ARRAY(1, 3)) AS t(a)
              |ASOF JOIN VALUES (ARRAY(CAST(1 AS BIGINT), CAST(2 AS BIGINT))),
              |                 (ARRAY(CAST(1 AS BIGINT), CAST(4 AS BIGINT))) AS r(a)
              |MATCH_CONDITION (t.a >= r.a)
              |""".stripMargin),
          Row(Seq(1L, 2L)) :: Nil)
      }
    }
  }

  test("ARRAY<INT> vs ARRAY<FLOAT> coercible MATCH_CONDITION") {
    // SPARK-59528: INT vs FLOAT coercion under both ANSI modes (FLOAT non-ANSI, DOUBLE ANSI).
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        checkSortMergeAsOf(
          sql(
            """
              |SELECT r.a
              |FROM VALUES (ARRAY(1, 3)) AS t(a)
              |ASOF JOIN VALUES (ARRAY(CAST(1 AS FLOAT), CAST(2 AS FLOAT))),
              |                 (ARRAY(CAST(1 AS FLOAT), CAST(4 AS FLOAT))) AS r(a)
              |MATCH_CONDITION (t.a >= r.a)
              |""".stripMargin),
          Row(Seq(1.0f, 2.0f)) :: Nil)
      }
    }
  }

  test("nested ARRAY<ARRAY<INT>> vs ARRAY<ARRAY<BIGINT>> coercible MATCH_CONDITION") {
    // SPARK-59528: array elements coerce element-wise; closest match is [[1, 2]].
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.a
          |FROM VALUES (ARRAY(ARRAY(1, 3))) AS t(a)
          |ASOF JOIN VALUES (ARRAY(ARRAY(CAST(1 AS BIGINT), CAST(2 AS BIGINT)))),
          |                 (ARRAY(ARRAY(CAST(1 AS BIGINT), CAST(4 AS BIGINT)))) AS r(a)
          |MATCH_CONDITION (t.a >= r.a)
          |""".stripMargin),
      Row(Seq(Seq(1L, 2L))) :: Nil)
  }

  test("ARRAY<INT> operands of different lengths MATCH_CONDITION") {
    // All elements equal, so length alone orders the arrays: the nearest right array <= [5, 5, 5]
    // is [5, 5], not the longer [5, 5, 5, 5].
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.a
          |FROM VALUES (ARRAY(5, 5, 5)) AS t(a)
          |ASOF JOIN VALUES (ARRAY(5)), (ARRAY(5, 5)), (ARRAY(5, 5, 5, 5)) AS r(a)
          |  MATCH_CONDITION (t.a >= r.a)
          |""".stripMargin),
      Row(Seq(5, 5)) :: Nil)
  }

  test("ARRAY<STRUCT> whole column MATCH_CONDITION") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.a
          |FROM VALUES (ARRAY(named_struct('seq', 1, 'val', 3))) AS t(a)
          |ASOF JOIN (
          |  SELECT * FROM VALUES
          |    (ARRAY(named_struct('seq', 1, 'val', 2))),
          |    (ARRAY(named_struct('seq', 1, 'val', 4))) AS r(a)
          |) r
          |  MATCH_CONDITION (t.a >= r.a)
          |""".stripMargin),
      Row(Seq(Row(1, 2))) :: Nil)
  }

  test("ARRAY<STRUCT> MATCH_CONDITION with compatible but not identical element types") {
    // Left element fields are BIGINT, right element fields are INT. Per-field coercion lets the
    // element-wise comparison type-check; the backward match returns the nearest qualifying row.
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.a
          |FROM VALUES
          |  (ARRAY(named_struct('seq', CAST(1 AS BIGINT), 'val', CAST(5 AS BIGINT)))) AS t(a)
          |ASOF JOIN (
          |  SELECT * FROM VALUES
          |    (ARRAY(named_struct('seq', 1, 'val', 2))),
          |    (ARRAY(named_struct('seq', 1, 'val', 4))),
          |    (ARRAY(named_struct('seq', 1, 'val', 7))) AS r(a)
          |) r
          |  MATCH_CONDITION (t.a >= r.a)
          |""".stripMargin),
      Row(Seq(Row(1, 4))) :: Nil)
  }

  test("ARRAY of empty STRUCT MATCH_CONDITION") {
    // Empty struct elements always tie, so the arrays order by length alone.
    Seq(">=" -> 2, ">" -> 1, "<=" -> 2, "<" -> 3).foreach { case (op, size) =>
      checkSortMergeAsOf(
        sql(
          s"""
             |SELECT size(r.a)
             |FROM VALUES (ARRAY(named_struct(), named_struct())) AS t(a)
             |ASOF JOIN VALUES
             |  (ARRAY(named_struct())),
             |  (ARRAY(named_struct(), named_struct())),
             |  (ARRAY(named_struct(), named_struct(), named_struct())) AS r(a)
             |  MATCH_CONDITION (t.a $op r.a)
             |""".stripMargin),
        Row(size) :: Nil)
    }
  }

  test("STRUCT tuple from scalar columns MATCH_CONDITION") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.c1, r.c2
          |FROM VALUES (1, 2) AS t(c1, c2)
          |ASOF JOIN VALUES (1, 1) AS r(c1, c2)
          |MATCH_CONDITION ((t.c1, t.c2) >= (r.c1, r.c2))
          |""".stripMargin),
      Row(1, 1) :: Nil)
  }

  test("MATCH_CONDITION operand arithmetic with ON") {
    setupTradeQuoteViews()
    checkSortMergeAsOf(
      sql(
        """
          |SELECT count(*) AS cnt
          |FROM trades t ASOF JOIN quotes q
          |  MATCH_CONDITION (t.trade_time >= date_trunc('hour', q.quote_time))
          |  ON t.symbol = q.symbol
          |""".stripMargin),
      Row(3L) :: Nil)
  }

  test("non-equi ON filters right rows before closest match") {
    setupTradeQuoteViews()
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.symbol, q.bid_price
          |FROM trades t ASOF JOIN quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol AND q.bid_price > 200
          |ORDER BY t.symbol
          |""".stripMargin),
      Row("MSFT", 420.50) :: Nil)
  }

  test("non-equi range predicate in ON") {
    setupTradeQuoteViews()
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.symbol, q.bid_price
          |FROM trades t ASOF JOIN quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON abs(unix_timestamp(t.trade_time) - unix_timestamp(q.quote_time)) < 30
          |ORDER BY t.symbol, t.trade_time
          |""".stripMargin),
      Seq(
        Row("AAPL", 180.10),
        Row("AAPL", 180.20),
        Row("MSFT", 180.20)))
  }

  test("disjunction in ON") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT count(*) AS cnt
          |FROM VALUES
          |  (CAST(NULL AS STRING), TIMESTAMP '2026-06-29 10:00:00') AS t(symbol, trade_time)
          |ASOF JOIN VALUES
          |  (CAST(NULL AS STRING), TIMESTAMP '2026-06-29 09:00:00') AS q(symbol, quote_time)
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol OR (t.symbol IS NULL AND q.symbol IS NULL)
          |""".stripMargin),
      Row(1L) :: Nil)
  }

  test("ON predicate with expression over both tables") {
    setupTradeQuoteViews()
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.symbol, q.bid_price
          |FROM trades t ASOF JOIN quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON substr(t.symbol, 1, 1) = substr(q.symbol, 1, 1)
          |ORDER BY t.symbol, t.trade_time
          |""".stripMargin),
      Seq(
        Row("AAPL", 180.10),
        Row("AAPL", 180.20),
        Row("MSFT", 420.50)))
  }

  test("ON TRUE matches whole right side") {
    setupTradeQuoteViews()
    checkSortMergeAsOf(
      sql(
        """
          |SELECT count(*) AS cnt
          |FROM trades t ASOF JOIN quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON TRUE
          |""".stripMargin),
      Row(3L) :: Nil)
  }

  test("ON FALSE empties right search space") {
    setupTradeQuoteViews()
    checkSortMergeAsOf(
      sql(
        """
          |SELECT count(*) AS inner_cnt
          |FROM trades t ASOF JOIN quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON FALSE
          |""".stripMargin),
      Row(0L) :: Nil)
    checkSortMergeAsOf(
      sql(
        """
          |SELECT count(*) AS left_cnt
          |FROM trades t LEFT ASOF JOIN quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON FALSE
          |""".stripMargin),
      Row(4L) :: Nil)
  }

  test("WHERE on the left input is pushed into the left scan") {
    withTradeQuoteTables {
      val query = sql(
        """
          |SELECT t.trade_time, t.symbol, q.bid_price
          |FROM trades_t t LEFT ASOF JOIN quotes_t q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol
          |WHERE t.quantity > 100
          |""".stripMargin)
      checkSortMergeAsOf(
        query,
        Row(Timestamp.valueOf("2026-06-29 10:00:11"), "AAPL", 180.20) :: Nil)
      assert(scanFilterColumns(query, "trades_t").contains("quantity"))
    }
  }

  test("SPARK-62137: WHERE on the left input that can fail is not pushed below an inner as-of " +
    "join ahead of its throwable ON condition") {
    // The CASE WHEN is false on the only pair, since 5 > 9 is false, so the join drops the only
    // left row, the one where the division is by zero.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("asof_guard_l", "asof_guard_r") {
        sql("CREATE TABLE asof_guard_l USING parquet AS " +
          "SELECT * FROM VALUES (1, 10, 9, 5) AS l(k, t, v, f)")
        sql("CREATE TABLE asof_guard_r USING parquet AS " +
          "SELECT * FROM VALUES (1, 5, 9) AS r(k, t, g)")
        checkSortMergeAsOf(
          sql(
            """
              |SELECT a.k
              |FROM asof_guard_l a ASOF JOIN asof_guard_r b
              |  MATCH_CONDITION (a.t >= b.t)
              |  ON a.k = b.k AND CASE WHEN a.f < 0 THEN raise_error('neg') ELSE a.f > b.g END
              |WHERE 10 / (a.v - 9) < 100
              |""".stripMargin),
          Nil)
      }
    }
  }

  test("SPARK-62137: a condition that can fail is not pushed below an as-of join ahead of its " +
    "throwable MATCH_CONDITION") {
    // The MATCH_CONDITION is false on the only pair, since 10 < 5 is false, and the join
    // evaluates its ON condition only on the pairs that it matches. So the inner join drops the
    // only left row, the one where the divisions over the left side are by zero, and the left
    // outer join keeps it without a match, never dividing by the right side's zero.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("asof_guard_l", "asof_guard_r") {
        sql("CREATE TABLE asof_guard_l USING parquet AS " +
          "SELECT * FROM VALUES (1, 10, 9) AS l(k, t, v)")
        sql("CREATE TABLE asof_guard_r USING parquet AS " +
          "SELECT * FROM VALUES (1, 5, 9) AS r(k, t, g)")
        def query(joinType: String, rest: String): String =
          s"SELECT a.k FROM asof_guard_l a $joinType JOIN asof_guard_r b " +
            "MATCH_CONDITION (a.t < CASE WHEN b.t < 0 THEN raise_error('neg') ELSE b.t END) " +
            rest
        checkSortMergeAsOf(sql(query("ASOF", "ON a.k = b.k WHERE 10 / (a.v - 9) < 100")), Nil)
        checkSortMergeAsOf(sql(query("ASOF", "ON a.k = b.k AND 10 / (a.v - 9) < 100")), Nil)
        checkSortMergeAsOf(
          sql(query("LEFT ASOF", "ON a.k = b.k AND 10 / (b.g - 9) < 100")), Seq(Row(1)))
      }
    }
  }

  test("WHERE on the right input runs after the closest match, unlike the same ON predicate") {
    withTradeQuoteTables {
      // The 10:00:11 trade's closest quote is 180.20. WHERE drops the trade, while ON skips
      // that quote and matches the older 180.15 one.
      val whereQuery = sql(
        """
          |SELECT t.trade_time, q.bid_price
          |FROM trades_t t ASOF JOIN quotes_t q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol
          |WHERE q.bid_price < 180.18
          |""".stripMargin)
      checkSortMergeAsOf(
        whereQuery,
        Row(Timestamp.valueOf("2026-06-29 10:00:05"), 180.10) :: Nil)
      assert(!scanFilterColumns(whereQuery, "quotes_t").contains("bid_price"))

      val onQuery = sql(
        """
          |SELECT t.trade_time, q.bid_price
          |FROM trades_t t ASOF JOIN quotes_t q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol AND q.bid_price < 180.18
          |""".stripMargin)
      checkSortMergeAsOf(
        onQuery,
        Seq(
          Row(Timestamp.valueOf("2026-06-29 10:00:05"), 180.10),
          Row(Timestamp.valueOf("2026-06-29 10:00:11"), 180.15)))
      assert(scanFilterColumns(onQuery, "quotes_t").contains("bid_price"))
    }
  }

  test("ON predicate on the left input keeps every row of a LEFT ASOF JOIN") {
    setupTradeQuoteViews()
    checkSortMergeAsOf(
      sql(
        """
          |SELECT t.trade_time, q.bid_price
          |FROM trades t LEFT ASOF JOIN quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol AND t.quantity > 100
          |""".stripMargin),
      Seq(
        Row(Timestamp.valueOf("2026-06-29 09:59:59"), null),
        Row(Timestamp.valueOf("2026-06-29 10:00:05"), null),
        Row(Timestamp.valueOf("2026-06-29 10:00:11"), 180.20),
        Row(Timestamp.valueOf("2026-06-29 10:00:12"), null)))
  }

  test("WHERE on the left ON key also filters the right scan") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
      withTradeQuoteTables {
        Seq("LEFT ASOF JOIN", "ASOF JOIN").foreach { join =>
          val text =
            s"""
               |SELECT t.trade_time, q.bid_price
               |FROM trades_t t $join quotes_t q
               |  MATCH_CONDITION (t.trade_time >= q.quote_time)
               |  ON t.symbol = q.symbol
               |WHERE t.symbol = 'MSFT'
               |""".stripMargin
          val expected = Row(Timestamp.valueOf("2026-06-29 10:00:12"), 420.50) :: Nil
          withClue(s"$join: ") {
            val query = sql(text)
            checkSortMergeAsOf(query, expected)
            assert(scanFiltersOnEquality(query, "quotes_t", "symbol", "MSFT"))
          }
          withClue(s"$join, inference across as-of joins off: ") {
            withSQLConf(SQLConf.INFER_FILTERS_ACROSS_AS_OF_JOIN_ENABLED.key -> "false") {
              val query = sql(text)
              checkSortMergeAsOf(query, expected)
              assert(scanFilterColumns(query, "quotes_t").isEmpty)
            }
          }
        }
      }
    }
  }

  test("SPARK-62969: with inferFailableFiltersFromConstraints on, the right scan gets no " +
    "filter on the ON key") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      withTradeQuoteTables {
        Seq("LEFT ASOF JOIN", "ASOF JOIN").foreach { join =>
          withClue(s"$join: ") {
            val query = sql(
              s"""
                 |SELECT t.trade_time, q.bid_price
                 |FROM trades_t t $join quotes_t q
                 |  MATCH_CONDITION (t.trade_time >= q.quote_time)
                 |  ON t.symbol = q.symbol
                 |WHERE t.symbol = 'MSFT'
                 |""".stripMargin)
            checkSortMergeAsOf(query, Row(Timestamp.valueOf("2026-06-29 10:00:12"), 420.50) :: Nil)
            // With the flag, an input of the as-of join gets no filter on the ON key from the
            // other input, only IS NOT NULL from the ON condition.
            val filters = scanDataFilters(query, "quotes_t")
            assert(filters.nonEmpty && filters.forall {
              case IsNotNull(a: Attribute) => a.name == "symbol"
              case _ => false
            }, filters)
          }
        }
      }
    }
  }

  test("a right input filter on the ON key filters the left scan only for an inner join") {
    withTradeQuoteTables {
      // A left outer join keeps every trade, so only the inner join may skip the other symbols,
      // also with inferFailableFiltersFromConstraints on (the default).
      Seq("false", "true").foreach { flag =>
        withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> flag) {
          val leftOuterQuery = sql(
            """
              |SELECT t.trade_time, q.bid_price
              |FROM trades_t t LEFT ASOF JOIN (SELECT * FROM quotes_t WHERE symbol = 'MSFT') q
              |  MATCH_CONDITION (t.trade_time >= q.quote_time)
              |  ON t.symbol = q.symbol
              |""".stripMargin)
          checkSortMergeAsOf(
            leftOuterQuery,
            Seq(
              Row(Timestamp.valueOf("2026-06-29 09:59:59"), null),
              Row(Timestamp.valueOf("2026-06-29 10:00:05"), null),
              Row(Timestamp.valueOf("2026-06-29 10:00:11"), null),
              Row(Timestamp.valueOf("2026-06-29 10:00:12"), 420.50)))
          assert(scanFilterColumns(leftOuterQuery, "trades_t").isEmpty, flag)
        }
      }

      def innerQuery: DataFrame = sql(
        """
          |SELECT t.trade_time, q.bid_price
          |FROM trades_t t ASOF JOIN (SELECT * FROM quotes_t WHERE symbol = 'MSFT') q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol
          |""".stripMargin)
      withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
        val query = innerQuery
        checkSortMergeAsOf(query, Row(Timestamp.valueOf("2026-06-29 10:00:12"), 420.50) :: Nil)
        assert(scanFiltersOnEquality(query, "trades_t", "symbol", "MSFT"))
      }
      // With inferFailableFiltersFromConstraints on (the default), the left scan gets only
      // IS NOT NULL across the join.
      withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
        val query = innerQuery
        checkSortMergeAsOf(query, Row(Timestamp.valueOf("2026-06-29 10:00:12"), 420.50) :: Nil)
        val filters = scanDataFilters(query, "trades_t")
        assert(filters.nonEmpty && filters.forall(_.isInstanceOf[IsNotNull]), filters)
      }
    }
  }

  test("filter inference keeps a left row with a NULL ON key in a LEFT ASOF JOIN") {
    // The NULL key never matches, but a left outer join must still return the row.
    withTable("null_key_t") {
      sql(
        """
          |CREATE TABLE null_key_t USING parquet AS
          |SELECT * FROM VALUES (1, 'A', 5), (2, NULL, 5) AS t(id, k, ts)
          |""".stripMargin)
      checkSortMergeAsOf(
        sql(
          """
            |SELECT t.id, r.tag
            |FROM null_key_t t
            |LEFT ASOF JOIN VALUES ('A', 1, 'a1'), (NULL, 1, 'n1') AS r(k, ts, tag)
            |  MATCH_CONDITION (t.ts >= r.ts)
            |  ON t.k = r.k
            |""".stripMargin),
        Seq(Row(1, "a1"), Row(2, null)))
    }
  }

  test("an inferred right filter does not make a right input expression fail") {
    // The join reads the right input lazily and one row past each key group. A right filter
    // would skip 'B', so (ask - bid) / bid would run on 'C', which divides by zero.
    withTable("asof_tr", "asof_qu", "asof_tr2", "asof_qu2", "asof_bids") {
      sql("CREATE TABLE asof_tr USING parquet AS SELECT * FROM VALUES ('A', 5) AS t(sym, ts)")
      sql(
        """
          |CREATE TABLE asof_qu USING parquet AS
          |SELECT * FROM VALUES ('A', 1, 10, 9), ('B', 1, 10, 9), ('C', 1, 10, 0)
          |  AS q(sym, ts, ask, bid)
          |""".stripMargin)
      sql(
        """
          |CREATE TABLE asof_tr2 USING parquet AS
          |SELECT * FROM VALUES ('A', 1, 5) AS t(sym, x, ts)
          |""".stripMargin)
      sql(
        """
          |CREATE TABLE asof_qu2 USING parquet AS
          |SELECT * FROM VALUES ('A', 1, 1, 10, 9), ('B', NULL, 1, 10, 9), ('B', 1, 1, 10, 0)
          |  AS q(sym, x, ts, ask, bid)
          |""".stripMargin)
      sql(
        """
          |CREATE TABLE asof_bids USING parquet AS
          |SELECT * FROM VALUES ('A', 0, 9), ('B', 0, 9), ('C', 0, 0) AS b(sym, ts, bid)
          |""".stripMargin)
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        // The window keeps the order the join needs, so the join reads its output directly.
        checkCursorScan(
          sql(
            """
              |SELECT t.sym, q.spread, q.prev
              |FROM asof_tr t ASOF JOIN (
              |  SELECT sym, ts, (ask - bid) / bid AS spread, prev
              |  FROM (SELECT *, lag(bid) OVER (PARTITION BY sym ORDER BY ts) AS prev
              |    FROM asof_qu)) q
              |  MATCH_CONDITION (t.ts >= q.ts)
              |  ON t.sym = q.sym
              |WHERE t.sym <> 'B'
              |""".stripMargin),
          Row("A", 1.0 / 9, null) :: Nil)
        // IS NOT NULL on the second ON key would skip ('B', NULL).
        checkCursorScan(
          sql(
            """
              |SELECT t.sym, q.spread, q.prev
              |FROM asof_tr2 t ASOF JOIN (
              |  SELECT sym, x, ts, (ask - bid) / bid AS spread, prev
              |  FROM (SELECT *, lag(bid) OVER (PARTITION BY sym, x ORDER BY ts) AS prev
              |    FROM asof_qu2)) q
              |  MATCH_CONDITION (t.ts >= q.ts)
              |  ON t.sym = q.sym AND t.x = q.x
              |""".stripMargin),
          Row("A", 1.0 / 9, null) :: Nil)
        // The right input is an as-of join, which keeps the order of its left input.
        for (cursorScan <- Seq("false", "true")) {
          withSQLConf(
              SQLConf.SHUFFLE_PARTITIONS.key -> "1",
              SQLConf.SORT_MERGE_AS_OF_JOIN_CURSOR_SCAN_ENABLED.key -> cursorScan) {
            checkSortMergeAsOf(
              sql(
                """
                  |SELECT t.sym, q.spread
                  |FROM asof_tr t ASOF JOIN (
                  |  SELECT a.sym, a.ts, (a.ask - a.bid) / b.bid AS spread
                  |  FROM asof_qu a ASOF JOIN asof_bids b
                  |    MATCH_CONDITION (a.ts >= b.ts)
                  |    ON a.sym = b.sym) q
                  |  MATCH_CONDITION (t.ts >= q.ts)
                  |  ON t.sym = q.sym
                  |WHERE t.sym <> 'B'
                  |""".stripMargin),
              Row("A", 1.0 / 9) :: Nil)
          }
        }
      }
    }
  }

  /** Runs `f` with tables for as-of joins inside correlated subqueries and LATERAL joins. */
  private def withSubqueryAsOfTables(f: => Unit): Unit = {
    withTable("asof_o", "asof_l", "asof_r", "asof_l3", "asof_s") {
      sql("CREATE TABLE asof_o USING parquet AS SELECT * FROM VALUES (1), (2) AS o(id)")
      sql(
        """
          |CREATE TABLE asof_l USING parquet AS
          |SELECT * FROM VALUES (1, 0, 5, 10, 'x'), (2, 3, 3, 10, 'y') AS l(id, k, a, ts, extra)
          |""".stripMargin)
      sql(
        """
          |CREATE TABLE asof_r USING parquet AS
          |SELECT * FROM VALUES (0, 1, 100), (3, 1, 30), (7, 1, 70) AS r(k, ts, v)
          |""".stripMargin)
      sql(
        """
          |CREATE TABLE asof_l3 USING parquet AS
          |SELECT * FROM VALUES (1, 'text', 'abc', 7, 10), (2, 'num', '7', 7, 10)
          |  AS l(id, kind, s, y, ts)
          |""".stripMargin)
      sql("CREATE TABLE asof_s USING parquet AS SELECT * FROM VALUES (7) AS s(x)")
      f
    }
  }

  test("an as-of join in a subquery or lateral body gets no filter that can fail") {
    // The body goes through filter inference on its own and again after the main plan inlines
    // it. A filter the as-of case added must not lead the second run to one that can fail, such
    // as 10 / k > 0 from k = a and 10 / a > 0 on the row with k = 0 and a = 5.
    withSubqueryAsOfTables {
      val cases = Seq(
        """
          |SELECT o.id, (SELECT max(r.v)
          |  FROM (SELECT id, k, a, ts FROM asof_l WHERE 10 / a > 0) l
          |  ASOF JOIN asof_r r
          |    MATCH_CONDITION (l.ts >= r.ts)
          |    ON l.k = r.k AND r.k = l.a
          |  WHERE l.id = o.id) AS v
          |FROM asof_o o
          |""".stripMargin -> Seq(Row(1, null), Row(2, 30)),
        """
          |SELECT o.id, lat.v
          |FROM asof_o o, LATERAL (
          |  SELECT l.k, l.a, r.v
          |  FROM asof_l l ASOF JOIN asof_r r
          |    MATCH_CONDITION (l.ts >= r.ts)
          |    ON l.k = r.k AND r.k = l.a
          |  WHERE l.id = o.id) lat
          |WHERE 10 / lat.a > 0
          |""".stripMargin -> Seq(Row(2, 30)),
        // An uncorrelated lateral body runs the as-of case twice. Only IS NOT NULL, not k = a,
        // may come out of the first run, under inferFailableFiltersFromConstraints.
        """
          |SELECT o.id, lat.v
          |FROM asof_o o, LATERAL (
          |  SELECT l.id, l.k, l.a, r.v
          |  FROM asof_l l ASOF JOIN asof_r r
          |    MATCH_CONDITION (l.ts >= r.ts)
          |    ON l.k = r.k AND r.k = l.a) lat
          |WHERE lat.id = o.id AND 10 / lat.a > 0
          |""".stripMargin -> Seq(Row(2, 30)),
        // r.k > 5 and l.y = r.k must not lead to CAST(s AS INT) > 5, which casts 'abc'.
        """
          |SELECT o.id, (SELECT max(r.v)
          |  FROM (SELECT * FROM asof_l3 WHERE kind = 'num' AND CAST(s AS INT) = y) l
          |  ASOF JOIN (SELECT * FROM asof_r WHERE k > 5) r
          |    MATCH_CONDITION (l.ts >= r.ts)
          |    ON l.y = r.k
          |  WHERE l.id = o.id) AS v
          |FROM asof_o o
          |""".stripMargin -> Seq(Row(1, null), Row(2, 70)))
      // Parquet would skip the file of the 'text' row by its statistics.
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true",
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false") {
        for ((query, expected) <- cases) {
          withClue(query) {
            withSQLConf(
                SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> InferFiltersFromConstraints.ruleName) {
              checkSortMergeAsOf(sql(query), expected)
            }
            checkSortMergeAsOf(sql(query), expected)
          }
        }
      }
    }
  }

  test("an outer NOT IN pushed into a lateral as-of join runs once") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
      // The main plan's run adds l.k = l.a to the inlined lateral body. It must not also rewrite
      // the pushed-in l.a NOT IN with it into a second anti join.
      withSubqueryAsOfTables {
        val df = checkOneSubqueryJoin(
          """
            |SELECT o.id, lat.v
            |FROM asof_o o, LATERAL (
            |  SELECT l.k, l.a, r.v
            |  FROM asof_l l ASOF JOIN asof_r r
            |    MATCH_CONDITION (l.ts >= r.ts)
            |    ON l.k = r.k AND r.k = l.a
            |  WHERE l.id = o.id) lat
            |WHERE lat.a NOT IN (SELECT x FROM asof_s)
            |""".stripMargin,
          onLeftInput = true,
          Row(2, 30) :: Nil)
        assert(scanDataFilters(df, "asof_l").exists {
          case EqualTo(x: Attribute, y: Attribute) => Set(x.name, y.name) == Set("k", "a")
          case _ => false
        }, s"Expected l.k = l.a on the scan of asof_l in plan:\n${df.queryExecution.executedPlan}")
      }
    }
  }

  test("a filter inferred from the ON condition is not added if it can fail") {
    withTable("guarded_t") {
      sql(
        """
          |CREATE TABLE guarded_t USING parquet AS
          |SELECT * FROM VALUES (1, 6, 'num', 0, 100), (2, 10, 'text', 0, 100)
          |  AS t(id, k, kind, lo, hi)
          |""".stripMargin)
      withGuardedConditionConfs {
        // WHERE t.lo = 0 and ON CAST(r.v AS INT) >= t.lo give CAST(r.v AS INT) >= 0. As a right
        // filter it would cast 'abc', which only the 'text' row could match, and fail.
        // inferFailableFiltersFromConstraints must not add it either, as as-of joins had no
        // inferred filters before.
        val results = Seq(
          "LEFT ASOF JOIN" -> Seq(Row(1, "42"), Row(2, null)),
          "ASOF JOIN" -> Seq(Row(1, "42")))
        for ((join, expected) <- results; failable <- Seq("false", "true")) {
          withClue(s"$join, inferFailableFiltersFromConstraints $failable: ") {
            withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> failable) {
              checkSortMergeAsOf(
                sql(
                  s"""
                     |SELECT t.id, r.v
                     |FROM guarded_t t $join VALUES (5, '42'), (8, 'abc') AS r(k, v)
                     |  MATCH_CONDITION (t.k >= r.k)
                     |  ON t.kind <> 'text' AND CAST(r.v AS INT) >= t.lo
                     |    AND CAST(r.v AS INT) <= t.hi
                     |WHERE t.lo = 0
                     |""".stripMargin),
                expected)
            }
          }
        }
      }
    }
  }

  test("an IN or NOT IN subquery on the ON key adds no join below the other input") {
    // The subqueries run as joins below the as-of join. On the other input, a sort-merge semi
    // join for IN would keep only the key order, so the as-of join would sort that input again.
    // A NOT IN anti join would run over every row of that input.
    withTradeQuoteTables {
      withTable("symbols_t") {
        sql(
          """
            |CREATE TABLE symbols_t USING parquet AS
            |SELECT * FROM VALUES ('MSFT'), ('GOOG') AS s(symbol)
            |""".stripMargin)
        def subqueryOnLeft(join: String, in: String): String =
          s"""
             |SELECT t.trade_time, q.bid_price
             |FROM trades_t t $join quotes_t q
             |  MATCH_CONDITION (t.trade_time >= q.quote_time)
             |  ON t.symbol = q.symbol
             |WHERE t.symbol $in (SELECT symbol FROM symbols_t)
             |""".stripMargin
        def subqueryOnRight(in: String): String =
          s"""
             |SELECT t.trade_time, q.bid_price
             |FROM trades_t t ASOF JOIN
             |  (SELECT * FROM quotes_t WHERE symbol $in (SELECT symbol FROM symbols_t)) q
             |  MATCH_CONDITION (t.trade_time >= q.quote_time)
             |  ON t.symbol = q.symbol
             |""".stripMargin
        val msft = Row(Timestamp.valueOf("2026-06-29 10:00:12"), 420.50)
        val goog = Row(Timestamp.valueOf("2026-06-29 09:59:59"), null)
        val aapl = Seq(
          Row(Timestamp.valueOf("2026-06-29 10:00:05"), 180.10),
          Row(Timestamp.valueOf("2026-06-29 10:00:11"), 180.20))
        // The query, whether its subquery is on the left input, and the expected rows.
        val cases = Seq(
          (subqueryOnLeft("LEFT ASOF JOIN", "IN"), true, Seq(msft, goog)),
          (subqueryOnLeft("LEFT ASOF JOIN", "NOT IN"), true, aapl),
          (subqueryOnLeft("ASOF JOIN", "IN"), true, Seq(msft)),
          (subqueryOnLeft("ASOF JOIN", "NOT IN"), true, aapl),
          (subqueryOnRight("IN"), false, Seq(msft)),
          (subqueryOnRight("NOT IN"), false, aapl))
        // No broadcast, so the IN subquery runs as a sort-merge semi join.
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
          for ((query, onLeftInput, expected) <- cases) {
            withClue(query) {
              checkOneSubqueryJoin(query, onLeftInput, expected)
            }
          }
        }
      }
    }
  }

  test("an input subquery filter next to an inferred ON key filter runs once") {
    withSQLConf(SQLConf.INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
      // The inferred equality or literal must not rewrite the input's own subquery into a second
      // semi or anti join on that input.
      withTable("asof_l", "asof_r", "asof_s", "asof_listed") {
        sql(
          """
            |CREATE TABLE asof_l USING parquet AS
            |SELECT * FROM VALUES (1, 10, 1), (2, 10, 2), (3, 10, 3) AS l(k, ts, a)
            |""".stripMargin)
        sql(
          """
            |CREATE TABLE asof_r USING parquet AS
            |SELECT * FROM VALUES (1, 5, 1, 'X'), (2, 5, 2, 'X'), (3, 5, 3, 'Y')
            |  AS r(k, ts, a, venue)
            |""".stripMargin)
        sql("CREATE TABLE asof_s USING parquet AS SELECT * FROM VALUES (2) AS s(x)")
        sql(
          """
            |CREATE TABLE asof_listed USING parquet AS
            |SELECT * FROM VALUES (1, 'X'), (3, 'X') AS s(k, venue)
            |""".stripMargin)
        val keyEqualsA: Expression => Boolean = {
          case EqualTo(x: Attribute, y: Attribute) => Set(x.name, y.name) == Set("k", "a")
          case _ => false
        }
        val keyIsOne: Expression => Boolean = {
          case EqualTo(x: Attribute, Literal(1, _)) => x.name == "k"
          case EqualTo(Literal(1, _), x: Attribute) => x.name == "k"
          case _ => false
        }
        // The query, whether its subquery is on the left input, the expected rows, and the table
        // and filter that the rule adds to the scan of that input.
        val cases = Seq(
          // ON l.k = r.k AND l.k = r.a adds r.k = r.a next to r.a NOT IN.
          ("""
             |SELECT l.k, r.ts
             |FROM asof_l l LEFT ASOF JOIN
             |  (SELECT * FROM asof_r WHERE a NOT IN (SELECT x FROM asof_s)) r
             |  MATCH_CONDITION (l.ts >= r.ts)
             |  ON l.k = r.k AND l.k = r.a
             |""".stripMargin, false, Seq(Row(1, 5), Row(2, null), Row(3, 5)), "asof_r",
            keyEqualsA),
          // WHERE l.k = 1 adds r.k = 1 next to (r.k, r.venue) IN.
          ("""
             |SELECT l.k, r.venue
             |FROM asof_l l LEFT ASOF JOIN
             |  (SELECT * FROM asof_r WHERE (k, venue) IN (SELECT k, venue FROM asof_listed)) r
             |  MATCH_CONDITION (l.ts >= r.ts)
             |  ON l.k = r.k
             |WHERE l.k = 1
             |""".stripMargin, false, Seq(Row(1, "X")), "asof_r", keyIsOne),
          // For an inner join, ON l.k = r.k AND r.k = l.a adds l.k = l.a next to l.a NOT IN.
          ("""
             |SELECT l.k, r.ts
             |FROM (SELECT * FROM asof_l WHERE a NOT IN (SELECT x FROM asof_s)) l
             |ASOF JOIN asof_r r
             |  MATCH_CONDITION (l.ts >= r.ts)
             |  ON l.k = r.k AND r.k = l.a
             |""".stripMargin, true, Seq(Row(1, 5), Row(3, 5)), "asof_l", keyEqualsA))
        // No broadcast, so the IN subquery runs as a sort-merge semi join.
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
          for ((query, onLeftInput, expected, table, isAddedFilter) <- cases) {
            withClue(query) {
              val df = checkOneSubqueryJoin(query, onLeftInput, expected)
              assert(scanDataFilters(df, table).exists(isAddedFilter),
                s"Expected the added key filter on the scan of $table in plan:\n" +
                  df.queryExecution.executedPlan)
            }
          }
        }
      }
    }
  }

  test("ON condition does not divide when an AND guard before it is FALSE") {
    withGuardedConditionConfs {
      // The closer right row has the same y, so `t.y <> r.y` must stop the division by zero.
      checkSortMergeAsOf(
        sql(
          """
            |SELECT r.tag
            |FROM VALUES (10, 6, 5) AS t(k, x, y)
            |ASOF JOIN VALUES (5, 3, 'differs'), (8, 5, 'same') AS r(k, y, tag)
            |  MATCH_CONDITION (t.k >= r.k)
            |  ON t.y <> r.y AND t.x / (t.y - r.y) > 1 AND t.x / (t.y - r.y) < 10
            |""".stripMargin),
        Row("differs") :: Nil)
    }
  }

  test("ON condition does not divide when an OR guard before it is TRUE") {
    withGuardedConditionConfs {
      // The closer right row has the same y, so `t.y = r.y` must match it without the division.
      checkSortMergeAsOf(
        sql(
          """
            |SELECT r.tag
            |FROM VALUES (10, 6, 5) AS t(k, x, y)
            |ASOF JOIN VALUES (5, 3, 'differs'), (8, 5, 'same') AS r(k, y, tag)
            |  MATCH_CONDITION (t.k >= r.k)
            |  ON t.y = r.y OR (t.x / (t.y - r.y) > 1 AND t.x / (t.y - r.y) < 10)
            |""".stripMargin),
        Row("same") :: Nil)
    }
  }

  test("LEFT ASOF JOIN ON condition does not cast when a left-only guard is FALSE") {
    withGuardedConditionConfs {
      // Left row 2 fails `t.kind <> 'text'`, so its candidate 'abc' must never be cast to INT.
      // The guard is not `t.kind = 'num'`, which the planner would make a join key.
      checkSortMergeAsOf(
        sql(
          """
            |SELECT t.id, r.v
            |FROM VALUES (1, 6, 'num', 0, 100), (2, 10, 'text', 0, 100) AS t(id, k, kind, lo, hi)
            |LEFT ASOF JOIN VALUES (5, '42'), (8, 'abc') AS r(k, v)
            |  MATCH_CONDITION (t.k >= r.k)
            |  ON t.kind <> 'text' AND CAST(r.v AS INT) >= t.lo AND CAST(r.v AS INT) <= t.hi
            |""".stripMargin),
        Seq(Row(1, "42"), Row(2, null)))
    }
  }

  test("MATCH_CONDITION does not divide when an AND guard inside an IF is FALSE") {
    withGuardedConditionConfs {
      // Row 1 has y = 0, so its IF must take t.b without the division. Row 2 takes t.a, which
      // is below every right row.
      checkSortMergeAsOf(
        sql(
          """
            |SELECT t.id, r.v
            |FROM VALUES (1, 1, 6, 0, 10, 20), (2, 1, 6, 2, 10, 20) AS t(id, k, x, y, a, b)
            |ASOF JOIN VALUES (1, 15, 'm') AS r(k, ts, v)
            |  MATCH_CONDITION (IF(t.y <> 0 AND t.x / t.y > 1 AND t.x / t.y < 5, t.a, t.b) >= r.ts)
            |  ON t.k = r.k
            |""".stripMargin),
        Row(1, "m") :: Nil)
    }
  }

  test("LEFT ASOF JOIN null-pads NOT NULL right catalog columns") {
    withTable("right_nn", "left_nn") {
      sql("CREATE TABLE right_nn (k INT NOT NULL, v STRING NOT NULL) USING parquet")
      sql("INSERT INTO right_nn VALUES (3, 'a')")
      sql("CREATE TABLE left_nn (k INT, label STRING) USING parquet")
      sql("INSERT INTO left_nn VALUES (2, 'unmatched')")
      checkSortMergeAsOf(
        sql(
          """
            |SELECT l.k, l.label, r.v
            |FROM left_nn l LEFT ASOF JOIN right_nn r
            |  MATCH_CONDITION (l.k >= r.k)
            |""".stripMargin),
        Row(2, "unmatched", null) :: Nil)
    }
  }

  test("strict > MATCH_CONDITION excludes equal right rows") {
    // Two rows are strictly earlier, so a forward scan would pick 08:00 instead.
    checkSortMergeAsOf(
      sql(
        """
          |SELECT q.quote_time
          |FROM VALUES (TIMESTAMP '2026-06-29 10:00:00', 'X') AS t(trade_time, symbol)
          |ASOF JOIN VALUES
          |  (TIMESTAMP '2026-06-29 10:00:00', 'X'),
          |  (TIMESTAMP '2026-06-29 09:00:00', 'X'),
          |  (TIMESTAMP '2026-06-29 08:00:00', 'X') AS q(quote_time, symbol)
          |  MATCH_CONDITION (t.trade_time > q.quote_time)
          |  ON t.symbol = q.symbol
          |""".stripMargin),
      Row(Timestamp.valueOf("2026-06-29 09:00:00")) :: Nil)
  }

  test("strict < forward MATCH_CONDITION") {
    // Two rows are strictly later, so a backward scan would pick 12:00 instead.
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.ts
          |FROM VALUES (TIMESTAMP '2026-06-29 10:00:00') AS t(ts)
          |ASOF JOIN VALUES
          |  (TIMESTAMP '2026-06-29 10:00:00'),
          |  (TIMESTAMP '2026-06-29 11:00:00'),
          |  (TIMESTAMP '2026-06-29 12:00:00') AS r(ts)
          |  MATCH_CONDITION (t.ts < r.ts)
          |""".stripMargin),
      Row(Timestamp.valueOf("2026-06-29 11:00:00")) :: Nil)
  }

  test("forward ARRAY<INT> <= MATCH_CONDITION") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.a
          |FROM VALUES (ARRAY(1, 5)) AS t(a)
          |ASOF JOIN VALUES (ARRAY(1, 6)), (ARRAY(1, 8)) AS r(a)
          |  MATCH_CONDITION (t.a <= r.a)
          |""".stripMargin),
      Row(Seq(1, 6)) :: Nil)
  }

  test("forward MATCH_CONDITION with NULL array elements picks the smallest right row") {
    // NULL elements sort first: [null] < [null, null] < [5]. [null] equals the left row.
    val nullInt = "CAST(NULL AS INT)"
    Seq("<=" -> "n", "<" -> "nn").foreach { case (op, tag) =>
      checkSortMergeAsOf(
        sql(
          s"""
             |SELECT r.tag
             |FROM VALUES (ARRAY($nullInt)) AS t(a)
             |ASOF JOIN VALUES
             |  (ARRAY($nullInt), 'n'),
             |  (ARRAY($nullInt, $nullInt), 'nn'),
             |  (ARRAY(5), 'five') AS r(a, tag)
             |  MATCH_CONDITION (t.a $op r.a)
             |""".stripMargin),
        Row(tag) :: Nil)
    }
  }

  test("forward MATCH_CONDITION with a NULL struct field picks the smallest right row") {
    // A NULL field sorts first, so {null, 5} < {null, 7} < {0, 1}. {null, 5} equals the left row.
    val nullInt = "CAST(NULL AS INT)"
    for {
      (left, right) <- Seq("t.k" -> "r.k", "(t.k.f, t.k.seq)" -> "(r.k.f, r.k.seq)")
      (op, tag) <- Seq("<=" -> "s5", "<" -> "s7")
    } {
      checkSortMergeAsOf(
        sql(
          s"""
             |SELECT r.tag
             |FROM VALUES (named_struct('f', $nullInt, 'seq', 5)) AS t(k)
             |ASOF JOIN VALUES
             |  (named_struct('f', $nullInt, 'seq', 5), 's5'),
             |  (named_struct('f', $nullInt, 'seq', 7), 's7'),
             |  (named_struct('f', 0, 'seq', 1), 's1') AS r(k, tag)
             |  MATCH_CONDITION ($left $op $right)
             |""".stripMargin),
        Row(tag) :: Nil)
    }
  }

  test("forward MATCH_CONDITION with a leading STRING field picks the smallest right row") {
    // {b, 5} equals the left row. {c, 1} < {d, 0}, but the STRING field distance is 1 for both,
    // so a distance picks {d, 0}.
    for {
      (left, right) <- Seq("t.k" -> "r.k", "(t.k.s, t.k.n)" -> "(r.k.s, r.k.n)")
      (op, tag) <- Seq("<=" -> "b5", "<" -> "c1")
    } {
      checkSortMergeAsOf(
        sql(
          s"""
             |SELECT r.tag
             |FROM VALUES (named_struct('s', 'b', 'n', 5)) AS t(k)
             |ASOF JOIN VALUES
             |  (named_struct('s', 'b', 'n', 5), 'b5'),
             |  (named_struct('s', 'c', 'n', 1), 'c1'),
             |  (named_struct('s', 'd', 'n', 0), 'd0') AS r(k, tag)
             |  MATCH_CONDITION ($left $op $right)
             |""".stripMargin),
        Row(tag) :: Nil)
    }
  }

  test("forward MATCH_CONDITION skips a closer row that fails a non-equi ON predicate") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.k
          |FROM VALUES (10, 5) AS t(k, lim)
          |ASOF JOIN VALUES (12, 9), (15, 1), (20, 0) AS r(k, v)
          |  MATCH_CONDITION (t.k <= r.k)
          |  ON r.v < t.lim
          |""".stripMargin),
      Row(15) :: Nil)
  }

  // (right - left) overflows the type for the far row, and for DECIMAL for both rows. So a
  // distance-based scan throws or gives a wrong answer.
  Seq(
    ("INT", "-100", "-50", "2147483647"),
    ("BIGINT", "-100", "-50", "9223372036854775807"),
    ("DECIMAL(38, 0)", "-99999999999999999999999999999999999999", "1", "2"),
    ("INTERVAL YEAR TO MONTH",
      "INTERVAL '-100' MONTH", "INTERVAL '-50' MONTH", "INTERVAL '178956970-7' YEAR TO MONTH"),
    ("INTERVAL DAY TO SECOND",
      "INTERVAL '-100' DAY", "INTERVAL '-50' DAY", "INTERVAL '106751991' DAY")
  ).foreach { case (dataType, left, near, far) =>
    test(s"forward $dataType MATCH_CONDITION picks the closest row when right - left overflows") {
      Seq(true, false).foreach { ansiEnabled =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
          Seq("<=", "<").foreach { op =>
            checkSortMergeAsOf(
              sql(
                s"""
                   |SELECT r.tag
                   |FROM VALUES (CAST($left AS $dataType)) AS t(k)
                   |ASOF JOIN VALUES
                   |  (CAST($near AS $dataType), 'near'),
                   |  (CAST($far AS $dataType), 'far') AS r(k, tag)
                   |  MATCH_CONDITION (t.k $op r.k)
                   |""".stripMargin),
              Row("near") :: Nil)
          }
        }
      }
    }
  }

  test("ARRAY<STRUCT> MATCH_CONDITION with fields of different types") {
    // Each element has an INT distance and an INTERVAL distance.
    def element(first: String, time: String): String =
      s"ARRAY(named_struct('f', $first, 'ts', TIMESTAMP '2026-06-29 $time'))"
    for {
      first <- Seq("1", "named_struct()")
      (op, tag) <- Seq(">=" -> "r9", ">" -> "r9", "<=" -> "r11", "<" -> "r11")
    } {
      checkSortMergeAsOf(
        sql(
          s"""
             |SELECT r.tag
             |FROM VALUES (${element(first, "10:00:00")}) AS t(a)
             |ASOF JOIN VALUES
             |  (${element(first, "09:00:00")}, 'r9'),
             |  (${element(first, "11:00:00")}, 'r11') AS r(a, tag)
             |  MATCH_CONDITION (t.a $op r.a)
             |""".stripMargin),
        Row(tag) :: Nil)
    }
  }

  test("ARRAY<STRUCT> operands with different field names") {
    checkSortMergeAsOf(
      sql(
        """
          |SELECT r.a
          |FROM VALUES (ARRAY(named_struct('x', 1, 'y', 3))) AS t(a)
          |ASOF JOIN VALUES (ARRAY(named_struct('p', 1, 'q', 2))) AS r(a)
          |  MATCH_CONDITION (t.a >= r.a)
          |""".stripMargin),
      Row(Seq(Row(1, 2))) :: Nil)
  }

  test("cursor scan: backward match moves forward across trades and keys") {
    // B has no quotes, C has quotes but no trades, and NULL keys never match. A best row kept
    // from key A would give B a match.
    checkCursorScanWithNullOnKeys(
      sql(
        """
          |SELECT t.sym, t.ts, q.tag
          |FROM VALUES ('A', 2), ('A', 6), ('A', 7), ('B', 4), ('D', 5), (NULL, 3) AS t(sym, ts)
          |LEFT ASOF JOIN VALUES ('A', 1, 'a1'), ('A', 3, 'a3'), ('A', 5, 'a5'), ('A', 8, 'a8'),
          |  ('C', 1, 'c1'), ('D', 2, 'd2'), ('D', 6, 'd6'), (NULL, 1, 'n1') AS q(sym, ts, tag)
          |  MATCH_CONDITION (t.ts >= q.ts)
          |  ON t.sym = q.sym
          |""".stripMargin),
      Row("A", 2, "a1") :: Row("A", 6, "a5") :: Row("A", 7, "a5") :: Row("B", 4, null) ::
        Row("D", 5, "d2") :: Row(null, 3, null) :: Nil)
  }

  test("cursor scan: two ON keys, with NULL parts, start a new group on either key") {
    // (1, 1) and (1, 2) differ only in the second key. A cursor that compared only the first
    // key would give trade 5 the quote q1n, and trade 1 the later quote q12.
    checkCursorScanWithNullOnKeys(
      sql(
        """
          |SELECT t.id, q.tag
          |FROM VALUES (1, 1, 1, 10), (2, 1, 2, 10), (3, 1, NULL, 10), (4, 2, 1, 10),
          |  (5, 1, 1, 3) AS t(id, a, b, ts)
          |LEFT ASOF JOIN VALUES (1, 1, 5, 'q11'), (1, 2, 6, 'q12'), (1, NULL, 1, 'q1n'),
          |  (2, 2, 1, 'q22') AS q(a, b, ts, tag)
          |  MATCH_CONDITION (t.ts >= q.ts)
          |  ON t.a = q.a AND t.b = q.b
          |""".stripMargin),
      Row(1, "q11") :: Row(2, "q12") :: Row(3, null) :: Row(4, null) :: Row(5, null) :: Nil)
  }

  test("cursor scan: a NULL right ON key ends the group like any later key") {
    // Row 'null key' has k1 = 2, so it ends the group of k1 = 1, and the scan stops there. It
    // must not read on to row 'bad', whose ON key r.a / r.b divides by zero under ANSI. Filter
    // inference must keep 'null key' too, as r.a / r.b can fail.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withOrderedRightView(
          "(1, 10, 2, 1, 'match'), (2, NULL, 1, 1, 'null key'), (3, 1, 0, 1, 'bad')",
          "k1, a, b, ts, tag") {
        val query =
          """
            |SELECT t.k1, r.tag
            |FROM VALUES (1, 5.0D, 10) AS t(k1, k2, ts)
            |ASOF JOIN r
            |  MATCH_CONDITION (t.ts >= r.ts)
            |  ON t.k1 = r.k1 AND t.k2 = r.a / r.b
            |""".stripMargin
        withClue("InferFiltersFromConstraints excluded: ") {
          checkCursorScanWithNullOnKeys(sql(query), Row(1, "match") :: Nil)
        }
        withClue("InferFiltersFromConstraints on: ") {
          checkCursorScan(sql(query), Row(1, "match") :: Nil)
        }
      }
    }
  }

  test("cursor scan: a collated ON key matches by its collation") {
    // Under UTF8_LCASE, 'a' equals 'A'. A binary compare of the keys would find no match.
    checkCursorScan(
      sql(
        """
          |SELECT t.id, q.tag
          |FROM VALUES (1, 'a' COLLATE UTF8_LCASE, 10), (2, 'b' COLLATE UTF8_LCASE, 10)
          |  AS t(id, sym, ts)
          |ASOF JOIN VALUES ('A' COLLATE UTF8_LCASE, 5, 'x'), ('B' COLLATE UTF8_LCASE, 6, 'y'),
          |  ('c' COLLATE UTF8_LCASE, 1, 'z') AS q(sym, ts, tag)
          |  MATCH_CONDITION (t.ts >= q.ts)
          |  ON t.sym = q.sym
          |""".stripMargin),
      Row(1, "x") :: Row(2, "y") :: Nil)
  }

  // Queries with NOT NULL left ON keys against nullable right ON keys that hold a NULL. The NULL
  // right key sorts first, so it must compare below every left key. Read as its empty value, it
  // would match left key 0 and end the group of key -1 before its row, or fail to compare.
  private val notNullLeftKeyQueries: Map[String, (String, Seq[Row])] = Map(
    "INT" -> (
      """
        |SELECT t.k, q.tag
        |FROM VALUES (-1, 10), (0, 10) AS t(k, ts)
        |LEFT ASOF JOIN VALUES (CAST(NULL AS INT), 1, 'null key'), (-1, 2, 'minus one')
        |  AS q(k, ts, tag)
        |  MATCH_CONDITION (t.ts >= q.ts)
        |  ON t.k = q.k
        |""".stripMargin,
      Row(-1, "minus one") :: Row(0, null) :: Nil),
    "STRING" -> (
      """
        |SELECT t.k, q.tag
        |FROM VALUES ('a', 10), ('b', 10) AS t(k, ts)
        |LEFT ASOF JOIN VALUES (CAST(NULL AS STRING), 1, 'null key'), ('a', 2, 'a key')
        |  AS q(k, ts, tag)
        |  MATCH_CONDITION (t.ts >= q.ts)
        |  ON t.k = q.k
        |""".stripMargin,
      Row("a", "a key") :: Row("b", null) :: Nil),
    // Literals, not CASTs: a CAST can return NULL, so it would not make the left key NOT NULL.
    "DECIMAL" -> (
      """
        |SELECT CAST(t.k AS INT), q.tag
        |FROM VALUES (-1.00BD, 10), (0.00BD, 10) AS t(k, ts)
        |LEFT ASOF JOIN VALUES
        |  (CAST(NULL AS DECIMAL(3, 2)), 1, 'null key'), (-1.00BD, 2, 'minus one')
        |  AS q(k, ts, tag)
        |  MATCH_CONDITION (t.ts >= q.ts)
        |  ON t.k = q.k
        |""".stripMargin,
      Row(-1, "minus one") :: Row(0, null) :: Nil),
    // Only the second ON key is NULL on the right. Read as 0, the row 'null b' would join the
    // group of (1, 0), and a forward join would pick it first.
    "second of two ON keys" -> (
      """
        |SELECT t.a, q.tag
        |FROM VALUES (1, 0, 0) AS t(a, b, ts)
        |ASOF JOIN VALUES (1, CAST(NULL AS INT), 1, 'null b'), (1, 0, 2, 'b zero')
        |  AS q(a, b, ts, tag)
        |  MATCH_CONDITION (t.ts <= q.ts)
        |  ON t.a = q.a AND t.b = q.b
        |""".stripMargin,
      Row(1, "b zero") :: Nil))

  gridTest("cursor scan: a NOT NULL left ON key never matches a NULL right ON key")(
    notNullLeftKeyQueries.keys.toSeq.sorted) { keyShape =>
    val (query, expected) = notNullLeftKeyQueries(keyShape)
    checkCursorScanWithNullOnKeys(sql(query), expected)
  }

  test("a LIMIT in the join's codegen stage stops the join early") {
    // All 100 left rows match. The LIMIT is under an aggregate, so it runs in the join's codegen
    // stage. The join must stop after 5 output rows instead of joining the rest of the partition.
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      Seq(
        ("", true),
        // A residual ON condition keeps the buffered scan.
        (" AND t.id + 1 > q.id", false)
      ).foreach { case (residual, cursorScan) =>
        withClue(s"cursor scan $cursorScan: ") {
          checkWithAsOfJoinCodegenOffAndOn(sql(
            s"""
               |SELECT count(*) FROM (
               |  SELECT t.id FROM range(100) t
               |  ASOF JOIN range(100) q
               |    MATCH_CONDITION (t.id >= q.id)
               |    ON t.id % 2 = q.id % 2$residual
               |  LIMIT 5)
               |""".stripMargin)) { df =>
            checkAnswer(df, Row(5) :: Nil)
            assert(asOfJoinMetric(df, "numOutputRows") == 5)
            assert((asOfJoinMetric(df, "numAsOfCursorTasks") > 0) == cursorScan)
          }
        }
      }
    }
  }

  test("cursor scan: a MATCH_CONDITION with the right side first still uses the cursor scan") {
    // The analyzer puts the left side first, so q.ts <= t.ts runs as t.ts >= q.ts.
    Seq(
      "q.ts <= t.ts" -> Seq(Row(2, "q1"), Row(6, "q5")),
      "q.ts >= t.ts" -> Seq(Row(2, "q3"), Row(6, null))
    ).foreach { case (condition, expected) =>
      withClue(s"$condition: ") {
        checkCursorScan(
          sql(
            s"""
               |SELECT t.ts, q.tag
               |FROM VALUES (2), (6) AS t(ts)
               |LEFT ASOF JOIN VALUES (1, 'q1'), (3, 'q3'), (5, 'q5') AS q(ts, tag)
               |  MATCH_CONDITION ($condition)
               |""".stripMargin),
          expected)
      }
    }
  }

  test("cursor scan: forward match is kept while later trades still pass it") {
    // A3 reuses q4, A6 must drop it, and B1 must not reuse q7 from key A.
    checkCursorScan(
      sql(
        """
          |SELECT t.sym, t.ts, q.tag
          |FROM VALUES ('A', 2), ('A', 3), ('A', 6), ('B', 1), ('C', 9) AS t(sym, ts)
          |LEFT ASOF JOIN VALUES ('A', 1, 'q1'), ('A', 4, 'q4'), ('A', 7, 'q7'),
          |  ('B', 0, 'b0'), ('B', 2, 'b2'), ('C', 5, 'c5') AS q(sym, ts, tag)
          |  MATCH_CONDITION (t.ts <= q.ts)
          |  ON t.sym = q.sym
          |""".stripMargin),
      Row("A", 2, "q4") :: Row("A", 3, "q4") :: Row("A", 6, "q7") :: Row("B", 1, "b2") ::
        Row("C", 9, null) :: Nil)
  }

  test("cursor scan: strict and non-strict MATCH_CONDITION ties") {
    // The second of two equal trades must see the same right rows as the first.
    Seq(">=" -> "q5", ">" -> "q3", "<=" -> "q5", "<" -> "q7").foreach { case (op, tag) =>
      withClue(s"$op: ") {
        checkCursorScan(
          sql(
            s"""
               |SELECT t.id, q.tag
               |FROM VALUES (1, 5), (2, 5) AS t(id, ts)
               |ASOF JOIN VALUES (3, 'q3'), (5, 'q5'), (7, 'q7') AS q(ts, tag)
               |  MATCH_CONDITION (t.ts $op q.ts)
               |""".stripMargin),
          Row(1, tag) :: Row(2, tag) :: Nil)
      }
    }
  }

  test("cursor scan: NULL as-of keys never match and do not move the cursor") {
    // The NULL trade sorts first. If it moved a forward cursor, trade 2 would lose q3.
    checkCursorScan(
      sql(
        """
          |SELECT t.id, q.tag
          |FROM VALUES (1, NULL), (2, 2) AS t(id, ts)
          |LEFT ASOF JOIN VALUES (NULL, 'qn'), (3, 'q3') AS q(ts, tag)
          |  MATCH_CONDITION (t.ts <= q.ts)
          |""".stripMargin),
      Row(1, null) :: Row(2, "q3") :: Nil)
    // The NULL quote sorts first. If it stopped a backward cursor, trade 2 would get no match.
    checkCursorScan(
      sql(
        """
          |SELECT t.id, q.tag
          |FROM VALUES (1, NULL), (2, 2) AS t(id, ts)
          |LEFT ASOF JOIN VALUES (NULL, 'qn'), (1, 'q1') AS q(ts, tag)
          |  MATCH_CONDITION (t.ts >= q.ts)
          |""".stripMargin),
      Row(1, null) :: Row(2, "q1") :: Nil)
  }

  test("cursor scan: scalar MATCH_CONDITION types") {
    val numbers = Seq("TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "DECIMAL(38, 18)")
      .map(t => (t, s"CAST(1 AS $t)", s"CAST(2 AS $t)", s"CAST(3 AS $t)"))
    def lcase(value: String): String = s"'$value' COLLATE UTF8_LCASE"
    val others = Seq(
      ("STRING", "'a'", "'b'", "'c'"),
      // Binary order is 'B' < 'a' < 'c', but UTF8_LCASE order is 'a' < 'B' < 'c'.
      ("STRING COLLATE UTF8_LCASE", lcase("a"), lcase("B"), lcase("c")),
      ("BINARY", "X'01'", "X'02'", "X'03'"),
      ("DATE", "DATE'2026-01-01'", "DATE'2026-01-02'", "DATE'2026-01-03'"),
      ("TIMESTAMP", "TIMESTAMP'2026-01-01 00:00:01'", "TIMESTAMP'2026-01-01 00:00:02'",
        "TIMESTAMP'2026-01-01 00:00:03'"),
      ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ'2026-01-01 00:00:01'",
        "TIMESTAMP_NTZ'2026-01-01 00:00:02'", "TIMESTAMP_NTZ'2026-01-01 00:00:03'"),
      ("INTERVAL YEAR TO MONTH", "INTERVAL '1-1' YEAR TO MONTH", "INTERVAL '1-2' YEAR TO MONTH",
        "INTERVAL '1-3' YEAR TO MONTH"),
      ("INTERVAL DAY TO SECOND", "INTERVAL '1 00:00:01' DAY TO SECOND",
        "INTERVAL '1 00:00:02' DAY TO SECOND", "INTERVAL '1 00:00:03' DAY TO SECOND"))
    for {
      (typeName, before, at, after) <- numbers ++ others
      (op, tag) <- Seq(">=" -> "before", "<=" -> "after")
    } {
      withClue(s"$typeName $op: ") {
        checkCursorScan(
          sql(
            s"""
               |SELECT q.tag
               |FROM VALUES ($at) AS t(k)
               |ASOF JOIN VALUES ($before, 'before'), ($after, 'after') AS q(k, tag)
               |  MATCH_CONDITION (t.k $op q.k)
               |""".stripMargin),
          Row(tag) :: Nil)
      }
    }
  }

  test("cursor scan: DOUBLE NaN and negative zero MATCH_CONDITION") {
    // Spark orders -0.0 equal to 0.0, and NaN above every other value.
    Seq(">=", "<=").foreach { op =>
      withClue(s"$op: ") {
        checkCursorScan(
          sql(
            s"""
               |SELECT t.id, q.tag
               |FROM VALUES (1, 0.0D), (2, CAST('NaN' AS DOUBLE)) AS t(id, k)
               |ASOF JOIN VALUES (-0.0D, 'negative zero'), (1.0D, 'one'),
               |  (CAST('NaN' AS DOUBLE), 'nan') AS q(k, tag)
               |  MATCH_CONDITION (t.k $op q.k)
               |""".stripMargin),
          Row(1, "negative zero") :: Row(2, "nan") :: Nil)
      }
    }
  }

  test("cursor scan: a quote equal to the trade under UTF8_LCASE or as -0.0 matches only an " +
      "inclusive MATCH_CONDITION") {
    // Under UTF8_LCASE, 'B' equals 'b', and -0.0 equals 0.0. The UTF8_LCASE case catches a
    // compare that drops the collation of the key values, as a byte compare orders 'B' before
    // 'b'. The DOUBLE case checks that both scans also treat -0.0 and 0.0 as equal.
    def lcase(value: String): String = s"'$value' COLLATE UTF8_LCASE"
    Seq(
      (lcase("b"), Seq(lcase("a") -> "a", lcase("B") -> "B", lcase("c") -> "c")),
      ("0.0D", Seq("-1.0D" -> "minus one", "-0.0D" -> "negative zero", "1.0D" -> "one"))
    ).foreach { case (trade, quotes) =>
      // The tags of the quotes before, equal to and after the trade.
      val tags = quotes.map(_._2)
      val quoteRows = quotes.map { case (k, tag) => s"($k, '$tag')" }.mkString(", ")
      Seq(">=" -> tags(1), ">" -> tags(0), "<=" -> tags(1), "<" -> tags(2)).foreach {
        case (op, tag) =>
          withClue(s"$trade $op: ") {
            checkCursorScan(
              sql(
                s"""
                   |SELECT q.tag
                   |FROM VALUES ($trade) AS t(k)
                   |ASOF JOIN VALUES $quoteRows AS q(k, tag)
                   |  MATCH_CONDITION (t.k $op q.k)
                   |""".stripMargin),
              Row(tag) :: Nil)
          }
      }
    }
  }

  test("cursor scan: later trades of a group that tie with a quote under UTF8_LCASE or as -0.0 " +
      "match it only with an inclusive MATCH_CONDITION") {
    // Trades low, tie and high, and quotes tie2 and top, in one group. The tie trade and the tie2
    // quote are equal, but differ in bytes or bits, one way in the first case of each type and
    // the other way in the second. Forward, the tie and high trades check the quote that the
    // trade before them kept. Backward, they compare the quote the cursor waits at. The
    // UTF8_LCASE cases catch a compare that drops the collation, which gives one of them the
    // wrong quote. The DOUBLE cases check that both scans also treat -0.0 and 0.0 as equal.
    def lcase(value: String): String = s"'$value' COLLATE UTF8_LCASE"
    val cases = Seq(
      // (low, tie, high, tie2, top)
      (lcase("a"), lcase("b"), lcase("c"), lcase("B"), lcase("d")),
      (lcase("a"), lcase("B"), lcase("c"), lcase("b"), lcase("d")),
      ("-1.0D", "0.0D", "0.5D", "-0.0D", "1.0D"),
      ("-1.0D", "-0.0D", "0.5D", "0.0D", "1.0D"))
    // The tags of the quotes that trades low, tie and high match.
    val matches = Seq(
      "<=" -> Seq("tie2", "tie2", "top"),
      "<" -> Seq("tie2", "top", "top"),
      ">=" -> Seq(null, "tie2", "tie2"),
      ">" -> Seq(null, null, "tie2"))
    for {
      (low, tie, high, tie2, top) <- cases
      (op, tags) <- matches
    } {
      withClue(s"trades $low, $tie, $high, quotes $tie2, $top, $op: ") {
        checkCursorScan(
          sql(
            s"""
               |SELECT t.id, q.tag
               |FROM VALUES (1, 1, $low), (1, 2, $tie), (1, 3, $high) AS t(g, id, k)
               |LEFT ASOF JOIN VALUES (1, $tie2, 'tie2'), (1, $top, 'top') AS q(g, k, tag)
               |  MATCH_CONDITION (t.k $op q.k)
               |  ON t.g = q.g
               |""".stripMargin),
          tags.zipWithIndex.map { case (tag, i) => Row(i + 1, tag) })
      }
    }
  }

  test("cursor scan: MATCH_CONDITION sides that are expressions of a column") {
    // Each side sorts on its whole operand, so the cursor walks the operand values in order,
    // even when the operand reverses the column order.
    Seq(
      // (match condition, backward rows, forward rows)
      ("t.k + 10 OP q.k", Seq(Row(1, 8), Row(5, 12)), Seq(Row(1, 12), Row(5, 20))),
      ("-t.k OP q.k", Seq(Row(1, -3), Row(5, -6)), Seq(Row(1, 0), Row(5, -3))),
      ("t.k OP -q.k", Seq(Row(1, 0), Row(5, -3)), Seq(Row(1, -3), Row(5, -6)))
    ).foreach { case (condition, backwardRows, forwardRows) =>
      Seq(">=" -> backwardRows, "<=" -> forwardRows).foreach { case (op, expected) =>
        val matchCondition = condition.replace("OP", op)
        withClue(s"$matchCondition: ") {
          checkCursorScan(
            sql(
              s"""
                 |SELECT t.k, q.k
                 |FROM VALUES (1), (5) AS t(k)
                 |LEFT ASOF JOIN VALUES (-6), (-3), (0), (3), (6), (8), (12), (20) AS q(k)
                 |  MATCH_CONDITION ($matchCondition)
                 |""".stripMargin),
            expected)
        }
      }
    }
  }

  test("cursor scan: STRING against INT MATCH_CONDITION casts the STRING side to the " +
      "comparison type") {
    Seq(true, false).foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
        Seq(">=" -> 3, "<=" -> 7).foreach { case (op, expected) =>
          withClue(s"ansi=$ansi, $op: ") {
            checkCursorScan(
              sql(
                s"""
                   |SELECT q.n
                   |FROM VALUES ('5') AS t(s)
                   |ASOF JOIN VALUES (3), (7) AS q(n)
                   |  MATCH_CONDITION (t.s $op q.n)
                   |""".stripMargin),
              Row(expected) :: Nil)
          }
        }
      }
    }
  }

  test("cursor scan: a left row whose key has no right rows never evaluates its as-of side") {
    // Under ANSI, 'bad' cannot be cast to a number and Long.MaxValue * 1000 overflows. The
    // buffered scan evaluates the as-of condition only on right rows with the same key, so key
    // B never fails the query. The cursor scan must not evaluate the left side of key B either.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      Seq(
        ("('A', '1'), ('B', 'bad'), ('C', '3')",
          "('A', 0, 'a0'), ('A', 2, 'a2'), ('C', 2, 'c2'), ('C', 4, 'c4')", "t.v"),
        ("('A', 1L), ('B', 9223372036854775807L), ('C', 3L)",
          "('A', 0L, 'a0'), ('A', 2000L, 'a2'), ('C', 2000L, 'c2'), ('C', 4000L, 'c4')",
          "t.v * 1000")
      ).foreach { case (leftRows, rightRows, leftSide) =>
        for {
          (op, tagA, tagC) <- Seq((">=", "a0", "c2"), ("<=", "a2", "c4"))
          (joinType, unmatched) <- Seq("LEFT" -> Seq(Row("B", null)), "INNER" -> Nil)
        } {
          withClue(s"$leftSide $op q.v, $joinType: ") {
            checkCursorScan(
              sql(
                s"""
                   |SELECT t.k, q.tag
                   |FROM VALUES $leftRows AS t(k, v)
                   |$joinType ASOF JOIN VALUES $rightRows AS q(k, v, tag)
                   |  MATCH_CONDITION ($leftSide $op q.v) ON t.k = q.k
                   |""".stripMargin),
              Seq(Row("A", tagA), Row("C", tagC)) ++ unmatched)
          }
        }
      }
    }
  }

  test("cursor scan: a failing as-of side fails the query when its key has right rows") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      Seq(
        ("('A', 'bad')", "('A', 1)", "t.v", "CAST_INVALID_INPUT"),
        ("('A', 9223372036854775807L)", "('A', 1L)", "t.v * 1000", "ARITHMETIC_OVERFLOW"),
        // A right row with a NULL as-of key still counts, since the buffered scan evaluates the
        // as-of condition on it.
        ("('A', 'bad')", "('A', CAST(NULL AS INT))", "t.v", "CAST_INVALID_INPUT"),
        ("('A', 9223372036854775807L)", "('A', CAST(NULL AS BIGINT))", "t.v * 1000",
          "ARITHMETIC_OVERFLOW")
      ).foreach { case (leftRows, rightRows, leftSide, errorCondition) =>
        for {
          op <- Seq(">=", "<=")
          cursorScan <- Seq(false, true)
          codegen <- Seq(false, true)
        } {
          withClue(s"$leftSide $op q.v, cursor scan $cursorScan, codegen $codegen: ") {
            withSQLConf(
                SQLConf.SORT_MERGE_AS_OF_JOIN_CURSOR_SCAN_ENABLED.key -> cursorScan.toString,
                SQLConf.ENABLE_SORT_MERGE_AS_OF_JOIN_CODEGEN.key -> codegen.toString) {
              val e = intercept[RuntimeException] {
                sql(
                  s"""
                     |SELECT t.k, q.v
                     |FROM VALUES $leftRows AS t(k, v)
                     |LEFT ASOF JOIN VALUES $rightRows AS q(k, v)
                     |  MATCH_CONDITION ($leftSide $op q.v) ON t.k = q.k
                     |""".stripMargin).collect()
              }
              assert(e.asInstanceOf[SparkThrowable].getCondition == errorCondition, e)
            }
          }
        }
      }
    }
  }

  test("cursor scan: random rows match a plain join with the cursor scan off and on") {
    // Right as-of keys are unique within each ON key, so a plain join with MAX or MIN over
    // (as-of key, tag) finds the one closest right row. Tags of random length, NULL keys, and ON
    // keys that only one side has check that neither scan drops, mixes up or reuses a row.
    val leftSchema = new StructType().add("id", IntegerType).add("k", IntegerType)
      .add("ts", IntegerType)
    val rightSchema = new StructType().add("k", IntegerType).add("ts", IntegerType)
      .add("tag", StringType)
    // Seed 4 marks the left ON key NOT NULL and gives it no NULLs, against the right side's NULL
    // ON key, so a key compare that drops the NULL check for a NOT NULL left key shows up.
    val leftSchemaNotNullKey = new StructType().add("id", IntegerType)
      .add("k", IntegerType, nullable = false).add("ts", IntegerType)
    (1 to 4).foreach { seed =>
      val random = new Random(seed)
      val leftKeyNotNull = seed == 4
      def orNull(value: Int): Any = if (random.nextInt(10) == 0) null else value
      def tag(): String =
        if (random.nextInt(8) == 0) null else random.alphanumeric.take(random.nextInt(40)).mkString
      // Left ON keys are 0 to 7 and right ON keys 2 to 9, so keys 0, 1, 8 and 9 have one side.
      val leftRows = (0 until 200).map { id =>
        val k = random.nextInt(8)
        Row(id, if (leftKeyNotNull) k else orNull(k), orNull(random.nextInt(100)))
      }
      val rightRows = (2 until 10).flatMap { k =>
        random.shuffle((0 until 100).toList).take(30).map(ts => Row(k, ts, tag()))
      } ++ Seq(Row(null, 5, "NULL ON key"), Row(3, null, "NULL as-of key"))
      withTempView("t", "q") {
        spark.createDataFrame(spark.sparkContext.parallelize(leftRows),
          if (leftKeyNotNull) leftSchemaNotNullKey else leftSchema).createOrReplaceTempView("t")
        spark.createDataFrame(spark.sparkContext.parallelize(rightRows), rightSchema)
          .createOrReplaceTempView("q")
        for {
          (op, closest) <- Seq(">=" -> "MAX", ">" -> "MAX", "<=" -> "MIN", "<" -> "MIN")
          joinType <- Seq("LEFT", "INNER")
        } {
          val expected = sql(
            s"""
               |SELECT id, m.ts, m.tag
               |FROM (
               |  SELECT t.id, $closest(named_struct('ts', q.ts, 'tag', q.tag)) AS m
               |  FROM t LEFT JOIN q ON t.k = q.k AND t.ts $op q.ts
               |  GROUP BY t.id)
               |WHERE '$joinType' = 'LEFT' OR m.ts IS NOT NULL
               |""".stripMargin).collect().toSeq
          // The default spill thresholds, unlike checkCursorScan: with a one-row threshold, the
          // buffered scan would open one spill file per right row of the group for every left row.
          for (cursorScan <- Seq(false, true)) {
            withClue(s"seed $seed, $joinType, t.ts $op q.ts, cursor scan $cursorScan: ") {
              // Without InferFiltersFromConstraints, the NULL ON key row reaches the join.
              withSQLConf(
                  SQLConf.SHUFFLE_PARTITIONS.key -> "1",
                  SQLConf.SORT_MERGE_AS_OF_JOIN_CURSOR_SCAN_ENABLED.key -> cursorScan.toString,
                  SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> InferFiltersFromConstraints.ruleName) {
                val query =
                  s"""
                     |SELECT t.id, q.ts, q.tag
                     |FROM t $joinType ASOF JOIN q
                     |  MATCH_CONDITION (t.ts $op q.ts) ON t.k = q.k
                     |""".stripMargin
                assertEveryInputRowReachesAsOfJoin(sql(query))
                checkWithAsOfJoinCodegenOffAndOn(sql(query)) { df =>
                  checkAnswer(df, expected)
                  assert((asOfJoinMetric(df, "numAsOfCursorTasks") > 0) == cursorScan)
                }
              }
            }
          }
        }
      }
    }
  }

  /**
   * Runs `f` with random views t and q. Left groups 0, 1 and 2 have 100 rows each, and right
   * groups 0, 1 and 3 have 300, so group 2 has no right rows. Each right key is unique in its
   * group, and about one left key in 20 is NULL. Strings and binaries have random lengths, so
   * each right row writes other bytes into the buffer that the right row before it used.
   */
  private def withRandomKeyViews(f: => Unit): Unit = {
    val random = new Random(7)
    def word(): String = random.alphanumeric.take(1 + random.nextInt(12)).mkString
    def orNull(value: Any): Any = if (random.nextInt(20) == 0) null else value
    def bytes(value: String): Array[Byte] = value.getBytes(java.nio.charset.StandardCharsets.UTF_8)
    val leftRows = (0 until 300).map { id =>
      val str = word()
      Row(id, id % 3, orNull(str), orNull(bytes(word())),
        orNull(BigDecimal(random.nextInt(100000), 2)), orNull(random.nextInt(1000).toLong))
    }
    val rightRows = Seq(0, 1, 3).flatMap { g =>
      def unique[T](next: => T): Seq[T] = Iterator.continually(next).distinct.take(300).toSeq
      val strings = unique(word().map(_.toUpper))
      val binaries = unique(word()).map(bytes)
      val decimals = random.shuffle((0 until 200000).toList).take(300)
      val longs = random.shuffle((0 until 10000).toList).take(300)
      (0 until 300).map { i =>
        Row(g, strings(i), binaries(i), BigDecimal(decimals(i), 2), longs(i).toLong, s"q$g-$i")
      }
    }
    val leftSchema = new StructType().add("id", IntegerType).add("g", IntegerType)
      .add("s", StringType).add("b", BinaryType).add("d", DecimalType(10, 2)).add("v", LongType)
    val rightSchema = new StructType().add("g", IntegerType).add("s", StringType)
      .add("b", BinaryType).add("d", DecimalType(11, 2)).add("v", LongType).add("tag", StringType)
    withTempView("t", "q") {
      spark.createDataFrame(spark.sparkContext.parallelize(leftRows), leftSchema)
        .createOrReplaceTempView("t")
      spark.createDataFrame(spark.sparkContext.parallelize(rightRows), rightSchema)
        .createOrReplaceTempView("q")
      f
    }
  }

  /**
   * Checks a LEFT ASOF JOIN of views t and q on `t.g = q.g` and `bound` against a plain join that
   * picks the closest right row by `rightKey`: the largest for `>=` and `>`, the smallest for `<=`
   * and `<`. Runs it with the cursor scan off and on, each with the codegen off and on, in one
   * partition, so the cursor moves between the groups.
   */
  private def checkClosestRowLikePlainJoin(
      leftKey: String, op: String, rightKey: String, bound: String = ""): Unit = {
    val closest = if (op.startsWith(">")) "MAX" else "MIN"
    val on = s"t.g = q.g$bound"
    val expected = sql(
      s"""
         |SELECT t.id, $closest(named_struct('k', $rightKey, 'tag', q.tag)).tag
         |FROM t LEFT JOIN q ON $on AND $leftKey $op $rightKey
         |GROUP BY t.id
         |""".stripMargin).collect().toSeq
    for (cursorScan <- Seq(false, true)) {
      withClue(s"$leftKey $op $rightKey ON $on, cursor scan $cursorScan: ") {
        withSQLConf(
            SQLConf.SHUFFLE_PARTITIONS.key -> "1",
            SQLConf.SORT_MERGE_AS_OF_JOIN_CURSOR_SCAN_ENABLED.key -> cursorScan.toString) {
          checkWithAsOfJoinCodegenOffAndOn(sql(
            s"""
               |SELECT t.id, q.tag
               |FROM t LEFT ASOF JOIN q MATCH_CONDITION ($leftKey $op $rightKey) ON $on
               |""".stripMargin)) { df =>
            checkAnswer(df, expected)
            assert((asOfJoinMetric(df, "numAsOfCursorTasks") > 0) == cursorScan)
          }
        }
      }
    }
  }

  private val closestRowOperators = Seq(">=", ">", "<=", "<")

  test("cursor scan: STRING and BINARY column keys match a plain join after the next right row " +
      "reuses the buffer of the one compared") {
    withRandomKeyViews {
      for (key <- Seq("s", "b"); op <- closestRowOperators) {
        checkClosestRowLikePlainJoin(s"t.$key", op, s"q.$key")
      }
    }
  }

  test("cursor scan: computed STRING and DECIMAL left keys match a plain join while the right " +
      "rows go by") {
    withRandomKeyViews {
      for {
        // Each of these returns a new string or DECIMAL(11, 2) for each left row.
        (leftKey, rightKey) <- Seq("upper(t.s)" -> "q.s", "concat(t.s, 'x')" -> "q.s",
          "t.d + t.d" -> "q.d")
        op <- closestRowOperators
      } {
        checkClosestRowLikePlainJoin(leftKey, op, rightKey)
      }
    }
  }

  test("cursor scan: a tolerance bound on a computed BIGINT key matches a plain join while the " +
      "right rows go by") {
    withRandomKeyViews {
      for {
        (op, bound) <- Seq(">=" -> " AND q.v >= t.v * 10 - 25", ">" -> " AND q.v > t.v * 10 - 25",
          "<=" -> " AND q.v <= t.v * 10 + 25", "<" -> " AND q.v < t.v * 10 + 25")
      } {
        checkClosestRowLikePlainJoin("t.v * 10", op, "q.v", bound)
      }
    }
  }

  test("cursor scan: a forward kept quote is checked again from its copy, not from the right " +
      "row after it") {
    // Trades b, c and e keep quote e, while the next quote z has taken the right row buffer.
    // Trade m must drop e and match z, which a check against z would not do. With a tolerance,
    // trade 9 must drop 5 and get no match, as 100 is past 9 + 4.
    Seq(
      "<=" -> Seq("e", "e", "e", "z"),
      "<" -> Seq("e", "e", "z", "z")
    ).foreach { case (op, tags) =>
      withClue(s"STRING $op: ") {
        checkCursorScan(
          sql(
            s"""
               |SELECT t.id, q.tag
               |FROM VALUES (1, 'b'), (2, 'c'), (3, 'e'), (4, 'm') AS t(id, k)
               |LEFT ASOF JOIN VALUES ('e', 'e'), ('zzzzzzzzzzzz', 'z') AS q(k, tag)
               |  MATCH_CONDITION (t.k $op q.k)
               |""".stripMargin),
          tags.zipWithIndex.map { case (tag, i) => Row(i + 1, tag) })
      }
    }
    Seq(
      "<=" -> Seq("5", "5", "5", null),
      "<" -> Seq("5", "5", null, null)
    ).foreach { case (op, tags) =>
      withClue(s"BIGINT $op ON q.v <= t.v + 4: ") {
        checkCursorScan(
          sql(
            s"""
               |SELECT t.id, q.tag
               |FROM VALUES (1, 1L), (2, 2L), (3, 5L), (4, 9L) AS t(id, v)
               |LEFT ASOF JOIN VALUES (5L, '5'), (100L, '100') AS q(v, tag)
               |  MATCH_CONDITION (t.v $op q.v)
               |  ON q.v <= t.v + 4
               |""".stripMargin),
          tags.zipWithIndex.map { case (tag, i) => Row(i + 1, tag) })
      }
    }
  }

  test("cursor scan: a NULL left key or a new group does not reuse the left key of the row " +
      "before") {
    // Trade 3 has a NULL key after trade 2 of group 1. Group 3 has no quotes, so the cursor
    // never reads trade 5's key. Trades 4 and 6 each match another quote than the last key the
    // cursor read before them would: trade 2's 'k' and trade 4's 'd'.
    val trades = "(1, 1, 'c'), (2, 1, 'k'), (3, 2, NULL), (4, 2, 'd'), (5, 3, 'm'), (6, 4, 'p')"
    val quotes = "(1, 'b'), (1, 'j'), (2, 'a'), (2, 'f'), (4, 'c'), (4, 'h'), (4, 'q')"
    Seq(
      ">=" -> Seq("b", "j", null, "a", null, "h"),
      ">" -> Seq("b", "j", null, "a", null, "h"),
      "<=" -> Seq("j", null, null, "f", null, "q"),
      "<" -> Seq("j", null, null, "f", null, "q")
    ).foreach { case (op, tags) =>
      withClue(s"$op: ") {
        checkCursorScan(
          sql(
            s"""
               |SELECT t.id, q.k
               |FROM VALUES $trades AS t(id, g, k)
               |LEFT ASOF JOIN VALUES $quotes AS q(g, k)
               |  MATCH_CONDITION (t.k $op q.k)
               |  ON t.g = q.g
               |""".stripMargin),
          tags.zipWithIndex.map { case (tag, i) => Row(i + 1, tag) })
      }
    }
  }

  test("cursor scan: mixed TIMESTAMP_LTZ and TIMESTAMP_NTZ sides across a DST gap") {
    // On 2024-03-10 Los Angeles skips 02:00 to 03:00, so NTZ 02:50 becomes 10:50Z, after
    // 03:00 (10:00Z) and 03:15 (10:15Z). The NTZ order and the LTZ order differ.
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      val ltzRows = "(TIMESTAMP_LTZ '2024-03-10 10:05:00Z', 1), " +
        "(TIMESTAMP_LTZ '2024-03-10 10:55:00Z', 2)"
      val ntzRows = "(TIMESTAMP_NTZ '2024-03-10 02:50:00', 1), " +
        "(TIMESTAMP_NTZ '2024-03-10 03:00:00', 2), (TIMESTAMP_NTZ '2024-03-10 03:15:00', 3)"
      def query(leftRows: String, rightRows: String, op: String): DataFrame = sql(
        s"""
           |SELECT l.id, r.id
           |FROM VALUES $leftRows AS l(ts, id)
           |LEFT ASOF JOIN VALUES $rightRows AS r(ts, id)
           |  MATCH_CONDITION (l.ts $op r.ts)
           |""".stripMargin)

      // The NTZ quotes sort on their LTZ cast, the same value the condition compares.
      checkCursorScan(query(ltzRows, ntzRows, ">="), Row(1, 2) :: Row(2, 1) :: Nil)
      checkCursorScan(query(ltzRows, ntzRows, "<="), Row(1, 3) :: Row(2, null) :: Nil)

      // The NTZ trades sort on their raw NTZ value, but the condition compares their LTZ cast.
      // A cursor would walk them in the wrong order: it would give trade 2 the quote of trade 1.
      checkBufferedScan(query(ntzRows, ltzRows, ">="),
        Row(1, 1) :: Row(2, null) :: Row(3, 1) :: Nil)
      checkBufferedScan(query(ntzRows, ltzRows, "<="),
        Row(1, 2) :: Row(2, 1) :: Row(3, 2) :: Nil)
    }
  }

  test("cursor scan: a right-only ON predicate is pushed down, so the cursor scan applies") {
    checkCursorScan(
      sql(
        """
          |SELECT t.id, q.tag
          |FROM VALUES (1, 'A', 10) AS t(id, sym, ts)
          |LEFT ASOF JOIN VALUES ('A', 1, 50, 'cheap'), ('A', 5, 500, 'pricey')
          |  AS q(sym, ts, price, tag)
          |  MATCH_CONDITION (t.ts >= q.ts)
          |  ON t.sym = q.sym AND q.price <= 100
          |""".stripMargin),
      Row(1, "cheap") :: Nil)
  }

  test("cursor scan: a residual ON predicate keeps the buffered scan") {
    withSQLConf(
        SQLConf.SORT_MERGE_JOIN_EXEC_BUFFER_IN_MEMORY_THRESHOLD.key -> "1",
        SQLConf.SORT_MERGE_JOIN_EXEC_BUFFER_SPILL_THRESHOLD.key -> "1") {
      // The latest quote within the price limit is the older one. A scan that keeps only the
      // latest quote would miss it.
      val twoSided = sql(
        """
          |SELECT t.id, q.tag
          |FROM VALUES (1, 'A', 10, 100) AS t(id, sym, ts, max_price)
          |LEFT ASOF JOIN VALUES ('A', 1, 50, 'cheap'), ('A', 5, 500, 'pricey')
          |  AS q(sym, ts, price, tag)
          |  MATCH_CONDITION (t.ts >= q.ts)
          |  ON t.sym = q.sym AND q.price <= t.max_price
          |""".stripMargin)
      checkBufferedScan(twoSided, Row(1, "cheap") :: Nil)
      assert(asOfJoinMetric(twoSided, "spillSize") > 0)

      // A LEFT ASOF JOIN keeps a left-only ON predicate in the join.
      checkBufferedScan(
        sql(
          """
            |SELECT t.id, q.tag
            |FROM VALUES (1, 'A', 10, true), (2, 'A', 12, false) AS t(id, sym, ts, active)
            |LEFT ASOF JOIN VALUES ('A', 1, 'q1'), ('A', 5, 'q5') AS q(sym, ts, tag)
            |  MATCH_CONDITION (t.ts >= q.ts)
            |  ON t.sym = q.sym AND t.active
            |""".stripMargin),
        Row(1, "q5") :: Row(2, null) :: Nil)
    }
  }

  test("cursor scan: a tolerance bound in ON returns the closest quote within the bound") {
    // Key 'a' has quotes at 10, 20, 30, 38, 40, 42 and 50, and the tolerance is 3. Each trade of
    // key 'a' is inside, at or past the tolerance from its closest quote, or matches one
    // exactly. Key 'b' has no quotes, 'c' has no trades, and 'd' has only a NULL quote time.
    val trades =
      """VALUES (1, 'a', 8), (2, 'a', 12), (3, 'a', 23), (4, 'a', 27), (5, 'a', 29), (6, 'a', 34),
        |  (7, 'a', 40), (8, 'a', 47), (9, 'a', 53), (10, 'a', NULL), (11, 'b', 5), (12, 'd', 5),
        |  (13, NULL, 10) AS t(id, k, ts)""".stripMargin
    val quotes =
      """VALUES ('a', NULL, 'a_null'), ('a', 10, 'q10'), ('a', 20, 'q20'), ('a', 30, 'q30'),
        |  ('a', 38, 'q38'), ('a', 40, 'q40'), ('a', 42, 'q42'), ('a', 50, 'q50'),
        |  ('c', 1, 'c1'), ('d', NULL, 'd_null'), (NULL, 10, 'null key')
        |  AS q(k, ts, tag)""".stripMargin
    for {
      (direction, inclusiveOp, strictOp, sign) <-
        Seq(("backward", ">=", ">", "-"), ("forward", "<=", "<", "+"))
      exact <- Seq(true, false)
      inclusive <- Seq(true, false)
      joinType <- Seq("INNER", "LEFT")
      ansi <- Seq(true, false)
    } {
      // The matches of trades 1 to 9, by id.
      val (inside, atTolerance, exactMatch) = direction match {
        // 12 is 2 after 10. 23 and 53 are 3 after 20 and 50. 40 is 2 after 38.
        case "backward" => (Map(2 -> "q10"), Map(3 -> "q20", 9 -> "q50"), "q38")
        // 8 and 29 are 2 and 1 before 10 and 30. 27 and 47 are 3 before 30 and 50. 40 is 2
        // before 42. 23 keeps 30 as its closest quote but fails the bound, so 27 checks the
        // kept quote again.
        case _ => (Map(1 -> "q10", 5 -> "q30"), Map(4 -> "q30", 8 -> "q50"), "q42")
      }
      val found = inside ++ (if (inclusive) atTolerance else Map.empty) +
        (7 -> (if (exact) "q40" else exactMatch))
      val expected = (1 to 13).flatMap { id =>
        found.get(id) match {
          case Some(tag) => Some(Row(id, tag))
          case None if joinType == "LEFT" => Some(Row(id, null))
          case None => None
        }
      }
      val matchOp = if (exact) inclusiveOp else strictOp
      // The bound compares the quote time first, so it uses the operator of the direction too.
      val boundOp = if (inclusive) inclusiveOp else strictOp
      withClue(s"t.ts $matchOp q.ts ON q.ts $boundOp t.ts $sign 3, $joinType, ANSI $ansi: ") {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
          checkCursorScanWithNullOnKeys(
            sql(
              s"""
                 |SELECT t.id, q.tag
                 |FROM $trades
                 |$joinType ASOF JOIN $quotes
                 |  MATCH_CONDITION (t.ts $matchOp q.ts)
                 |  ON t.k = q.k AND q.ts $boundOp t.ts $sign 3
                 |""".stripMargin),
            expected)
        }
      }
    }
  }

  test("cursor scan: a tolerance bound in ON on BIGINT, DATE and TIMESTAMP keys returns the " +
      "closest quote within the bound") {
    // The trade keys are 10 and 20 and the quote keys 7, 13, 16 and 24, in the unit of the
    // tolerance 3. So 10 matches 7 backward and 13 forward, both at the tolerance, and 20 is 4
    // from its closest quotes, past the tolerance. There are no ON keys.
    Seq(
      ("CAST(n AS BIGINT)", "3"),
      ("date_add(DATE'2024-01-01', n)", "INTERVAL '3' DAY"),
      // A whole number of days.
      ("date_add(DATE'2024-01-01', n)", "3"),
      ("add_months(DATE'2024-01-01', n)", "INTERVAL '3' MONTH"),
      ("TIMESTAMP'2024-01-01 00:00:00' + make_dt_interval(0, 0, 0, n)", "INTERVAL '3' SECOND"),
      ("TIMESTAMP_NTZ'2024-01-01 00:00:00' + make_dt_interval(0, 0, 0, n)",
        "INTERVAL '3' SECOND"),
      ("TIMESTAMP'2024-01-01 00:00:00' + make_ym_interval(0, n)", "INTERVAL '3' MONTH")
    ).foreach { case (key, tolerance) =>
      Seq(("backward", ">=", "-", 7), ("forward", "<=", "+", 13)).foreach {
        case (direction, op, sign, tag) =>
          withClue(s"$key, $direction: ") {
            checkCursorScan(
              sql(
                s"""
                   |SELECT t.id, q.tag
                   |FROM (SELECT n AS id, $key AS ts FROM VALUES (10), (20) AS v(n)) t
                   |LEFT ASOF JOIN
                   |  (SELECT n AS tag, $key AS ts FROM VALUES (7), (13), (16), (24) AS v(n)) q
                   |  MATCH_CONDITION (t.ts $op q.ts)
                   |  ON q.ts $op t.ts $sign $tolerance
                   |""".stripMargin),
              Row(10, tag) :: Row(20, null) :: Nil)
          }
      }
    }
  }

  test("cursor scan: ON conditions other than one tolerance bound keep the buffered scan") {
    // The trade at 10 has v = 5. Quotes 3, 6 and 8 come before it, and 12 and 17 after it.
    Seq(
      // These bounds keep quotes far enough away. The closest quote fails them, while a farther
      // one passes.
      ("t.ts >= q.ts", "q.ts <= t.ts - 5", "q3"),
      ("t.ts <= q.ts", "q.ts >= t.ts + 5", "q17"),
      // Quote 8 is inside the tolerance but fails the second part. Quote 6 passes both.
      ("t.ts >= q.ts", "q.ts >= t.ts - 5 AND q.v > t.v", "q6"),
      // A bound on a column the join does not sort on. Quote 8 fails it, while quote 6 passes.
      ("t.ts >= q.ts", "q.v >= t.ts - 5", "q6"),
      // A tolerance bound written with the limit first, or as a distance.
      ("t.ts >= q.ts", "t.ts - 5 <= q.ts", "q8"),
      ("t.ts >= q.ts", "t.ts - q.ts <= 5", "q8")
    ).foreach { case (matchCondition, on, tag) =>
      withClue(s"$matchCondition ON $on: ") {
        checkBufferedScan(
          sql(
            s"""
               |SELECT t.id, q.tag
               |FROM VALUES (1, 10, 5) AS t(id, ts, v)
               |LEFT ASOF JOIN VALUES (3, 9, 'q3'), (6, 9, 'q6'), (8, 1, 'q8'), (12, 9, 'q12'),
               |  (17, 9, 'q17') AS q(ts, v, tag)
               |  MATCH_CONDITION ($matchCondition)
               |  ON $on
               |""".stripMargin),
          Row(1, tag) :: Nil)
      }
    }
  }

  test("cursor scan: a DOUBLE ON bound with an infinite or NaN limit returns the closest quote " +
      "within the bound") {
    // Spark orders NaN above +Infinity, in the sort and in the comparisons. So a limit that is
    // NaN, such as +Infinity - Infinity, still passes the quotes at one end of the order.
    val inf = "CAST('Infinity' AS DOUBLE)"
    val negInf = "CAST('-Infinity' AS DOUBLE)"
    val nan = "CAST('NaN' AS DOUBLE)"
    // (operator, sign, tolerance, the tags of trades +Infinity, -Infinity, NaN and 2.0)
    Seq(
      ("<=", "+", inf, Seq("pinf", "ninf", "nan", "pinf")),
      ("<=", "+", negInf, Seq("pinf", "ninf", "nan", null)),
      (">=", "-", inf, Seq(null, "ninf", "nan", "one")),
      (">=", "-", negInf, Seq("pinf", null, "nan", null))
    ).foreach { case (op, sign, tolerance, tags) =>
      withClue(s"t.k $op q.k ON q.k $op t.k $sign $tolerance: ") {
        checkCursorScan(
          sql(
            s"""
               |SELECT t.id, q.tag
               |FROM VALUES (1, $inf), (2, $negInf), (3, $nan), (4, 2.0D) AS t(id, k)
               |LEFT ASOF JOIN VALUES ($negInf, 'ninf'), (1.0D, 'one'), ($inf, 'pinf'),
               |  ($nan, 'nan') AS q(k, tag)
               |  MATCH_CONDITION (t.k $op q.k)
               |  ON q.k $op t.k $sign $tolerance
               |""".stripMargin),
          tags.zipWithIndex.map { case (tag, i) => Row(i + 1, tag) })
      }
    }
  }

  test("cursor scan: an ON tolerance limit that overflows fails both scans under ANSI and " +
      "matches nothing without ANSI") {
    // Forward adds the tolerance to the trade time, and backward subtracts it.
    Seq(
      ("<=", "+", Long.MaxValue - 1, Long.MaxValue, 0L),
      (">=", "-", Long.MinValue + 1, Long.MinValue, Long.MaxValue)
    ).foreach { case (op, sign, tradeTs, quoteTs, farSide) =>
      def query(quotes: String): DataFrame = sql(
        s"""
           |SELECT t.ts, q.ts
           |FROM VALUES (${tradeTs}L) AS t(ts)
           |LEFT ASOF JOIN VALUES $quotes AS q(ts)
           |  MATCH_CONDITION (t.ts $op q.ts)
           |  ON q.ts $op t.ts $sign 10
           |""".stripMargin)
      withClue(s"t.ts $op q.ts: ") {
        // The quote passes the comparison, so both scans evaluate the limit.
        for {
          cursorScan <- Seq(false, true)
          codegen <- Seq(false, true)
        } {
          withClue(s"cursor scan $cursorScan, codegen $codegen: ") {
            withSQLConf(
                SQLConf.ANSI_ENABLED.key -> "true",
                SQLConf.SORT_MERGE_AS_OF_JOIN_CURSOR_SCAN_ENABLED.key -> cursorScan.toString,
                SQLConf.ENABLE_SORT_MERGE_AS_OF_JOIN_CODEGEN.key -> codegen.toString) {
              val e = intercept[RuntimeException](query(s"(${quoteTs}L)").collect())
              assert(e.asInstanceOf[SparkThrowable].getCondition == "ARITHMETIC_OVERFLOW", e)
            }
          }
        }
        // Without ANSI, the limit wraps around, so the quote is past it.
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          checkCursorScan(query(s"(${quoteTs}L)"), Row(tradeTs, null) :: Nil)
        }
        // No quote passes the comparison, so neither scan evaluates the limit.
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          checkCursorScanWithNullOnKeys(
            query(s"(CAST(NULL AS BIGINT)), (${farSide}L)"), Row(tradeTs, null) :: Nil)
        }
      }
    }
  }

  test("cursor scan: tuple, STRUCT and mixed type MATCH_CONDITIONs keep the buffered scan") {
    checkBufferedScan(
      sql(
        """
          |SELECT r.tag
          |FROM VALUES (1, 5) AS t(a, b)
          |ASOF JOIN VALUES (1, 3, 'r13'), (1, 7, 'r17') AS r(a, b, tag)
          |  MATCH_CONDITION ((t.a, t.b) >= (r.a, r.b))
          |""".stripMargin),
      Row("r13") :: Nil)
    checkBufferedScan(
      sql(
        """
          |SELECT r.tag
          |FROM VALUES (named_struct('x', 5)) AS t(s)
          |ASOF JOIN VALUES (named_struct('x', 3), 'r3'), (named_struct('x', 7), 'r7') AS r(s, tag)
          |  MATCH_CONDITION (t.s >= r.s)
          |""".stripMargin),
      Row("r3") :: Nil)
    // The comparison casts the INT side to BIGINT, but that side sorts on the INT column.
    checkBufferedScan(
      sql(
        """
          |SELECT r.tag
          |FROM VALUES (5) AS t(k)
          |ASOF JOIN VALUES (CAST(3 AS BIGINT), 'r3'), (CAST(7 AS BIGINT), 'r7') AS r(k, tag)
          |  MATCH_CONDITION (t.k >= r.k)
          |""".stripMargin),
      Row("r3") :: Nil)
  }
}
