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

import java.time.Duration

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeSet, MetadataAttribute}
import org.apache.spark.sql.catalyst.plans.{AsOfJoinDirection, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical.{AsOfJoin, Filter, Join, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.tags.SlowSQLTest

@SlowSQLTest
class DataFrameAsOfJoinSuite extends SharedSparkSession
  with AdaptiveSparkPlanHelper {

  import testImplicits._

  def prepareForAsOfJoin(): (classic.DataFrame, classic.DataFrame) = {
    val schema1 = StructType(
      StructField("a", IntegerType, false) ::
        StructField("b", StringType, false) ::
        StructField("left_val", StringType, false) :: Nil)
    val rowSeq1: List[Row] = List(Row(1, "x", "a"), Row(5, "y", "b"), Row(10, "z", "c"))
    val df1 = spark.createDataFrame(rowSeq1.asJava, schema1)

    val schema2 = StructType(
      StructField("a", IntegerType) ::
        StructField("b", StringType) ::
        StructField("right_val", IntegerType) :: Nil)
    val rowSeq2: List[Row] = List(Row(1, "v", 1), Row(2, "w", 2), Row(3, "x", 3),
      Row(6, "y", 6), Row(7, "z", 7))
    val df2 = spark.createDataFrame(rowSeq2.asJava, schema2)

    (df1, df2)
  }

  test("as-of join - simple") {
    val (df1, df2) = prepareForAsOfJoin()
    checkAnswer(
      df1.joinAsOf(
        df2, df1.col("a"), df2.col("a"), usingColumns = Seq.empty,
        joinType = "inner", tolerance = null, allowExactMatches = true, direction = "backward"),
      Seq(
        Row(1, "x", "a", 1, "v", 1),
        Row(5, "y", "b", 3, "x", 3),
        Row(10, "z", "c", 7, "z", 7)
      )
    )
  }

  test("as-of join - usingColumns") {
    val (df1, df2) = prepareForAsOfJoin()
    checkAnswer(
      df1.joinAsOf(df2, df1.col("a"), df2.col("a"), usingColumns = Seq("b"),
        joinType = "inner", tolerance = null, allowExactMatches = true, direction = "backward"),
      Seq(
        Row("z", 10, "c", 7, 7)
      )
    )
  }

  test("as-of join - usingColumns, left outer") {
    val (df1, df2) = prepareForAsOfJoin()
    checkAnswer(
      df1.joinAsOf(df2, df1.col("a"), df2.col("a"), usingColumns = Seq("b"),
        joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward"),
      Seq(
        Row("x", 1, "a", null, null),
        Row("y", 5, "b", null, null),
        Row("z", 10, "c", 7, 7)
      )
    )
  }

  test("as-of join - tolerance = 1") {
    val (df1, df2) = prepareForAsOfJoin()
    checkAnswer(
      df1.joinAsOf(df2, df1.col("a"), df2.col("a"), usingColumns = Seq.empty,
        joinType = "inner", tolerance = lit(1), allowExactMatches = true, direction = "backward"),
      Seq(
        Row(1, "x", "a", 1, "v", 1)
      )
    )
  }

  test("as-of join - tolerance should be a constant") {
    val (df1, df2) = prepareForAsOfJoin()
    checkError(
      exception = intercept[AnalysisException] {
        df1.joinAsOf(
          df2, df1.col("a"), df2.col("a"), usingColumns = Seq.empty,
          joinType = "inner", tolerance = df1.col("b"), allowExactMatches = true,
          direction = "backward")
      },
      condition = "AS_OF_JOIN.TOLERANCE_IS_UNFOLDABLE",
      parameters = Map.empty)
  }

  test("as-of join - tolerance should be non-negative") {
    val (df1, df2) = prepareForAsOfJoin()
    checkError(
      exception = intercept[AnalysisException] {
        df1.joinAsOf(df2, df1.col("a"), df2.col("a"), usingColumns = Seq.empty,
          joinType = "inner", tolerance = lit(-1), allowExactMatches = true,
          direction = "backward")
      },
      condition = "AS_OF_JOIN.TOLERANCE_IS_NON_NEGATIVE",
      parameters = Map.empty)
  }

  test("as-of join - unsupported direction") {
    val (df1, df2) = prepareForAsOfJoin()
    val direction = "unknown"
    checkError(
      exception = intercept[AnalysisException] {
        df1.joinAsOf(df2, df1.col("a"), df2.col("a"), usingColumns = Seq.empty,
          joinType = "inner", tolerance = lit(-1), allowExactMatches = true,
          direction = direction)
      },
      condition = "AS_OF_JOIN.UNSUPPORTED_DIRECTION",
      sqlState = "42604",
      parameters = Map(
        "direction" -> direction,
        "supported" -> AsOfJoinDirection.supported.mkString("'", "', '", "'")
      )
    )
  }

  test("as-of join - allowExactMatches = false") {
    val (df1, df2) = prepareForAsOfJoin()
    checkAnswer(
      df1.joinAsOf(df2, df1.col("a"), df2.col("a"), usingColumns = Seq.empty,
        joinType = "inner", tolerance = null, allowExactMatches = false, direction = "backward"),
      Seq(
        Row(5, "y", "b", 3, "x", 3),
        Row(10, "z", "c", 7, "z", 7)
      )
    )
  }

  test("as-of join - direction = \"forward\"") {
    val (df1, df2) = prepareForAsOfJoin()
    checkAnswer(
      df1.joinAsOf(df2, df1.col("a"), df2.col("a"), usingColumns = Seq.empty,
        joinType = "inner", tolerance = null, allowExactMatches = true, direction = "forward"),
      Seq(
        Row(1, "x", "a", 1, "v", 1),
        Row(5, "y", "b", 6, "y", 6)
      )
    )
  }

  test("as-of join - direction = \"nearest\"") {
    val (df1, df2) = prepareForAsOfJoin()
    checkAnswer(
      df1.joinAsOf(df2, df1.col("a"), df2.col("a"), usingColumns = Seq.empty,
        joinType = "inner", tolerance = null, allowExactMatches = true, direction = "nearest"),
      Seq(
        Row(1, "x", "a", 1, "v", 1),
        Row(5, "y", "b", 6, "y", 6),
        Row(10, "z", "c", 7, "z", 7)
      )
    )
  }

  test("as-of join - self") {
    val (df1, _) = prepareForAsOfJoin()
    checkAnswer(
      df1.joinAsOf(
        df1, df1.col("a"), df1.col("a"), usingColumns = Seq.empty,
        joinType = "left", tolerance = null, allowExactMatches = false, direction = "nearest"),
      Seq(
        Row(1, "x", "a", 5, "y", "b"),
        Row(5, "y", "b", 1, "x", "a"),
        Row(10, "z", "c", 5, "y", "b")
      )
    )
  }

  // Left: (ts, sym, ex, qty). Right: (ts, sym, ex, bid). Both sides have `sym` and `ex`.
  private def prepareTradesQuotes(): (classic.DataFrame, classic.DataFrame) = {
    val trades = Seq(
      (1, "A", "X", 10), (5, "A", "X", 20), (5, "A", "Y", 30), (7, "B", "X", 40),
      (9, "C", "X", 50)).toDF("ts", "sym", "ex", "qty").asInstanceOf[classic.DataFrame]
    val quotes = Seq(
      (2, "A", "X", 100), (4, "A", "X", 200), (6, "A", "Y", 300), (3, "B", "X", 400),
      (8, "B", "Z", 500)).toDF("ts", "sym", "ex", "bid").asInstanceOf[classic.DataFrame]
    (trades, quotes)
  }

  private def withAsOfConf(singlePass: Boolean, sortMerge: Boolean, ansi: Boolean)(
      f: => Unit): Unit = {
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_ASOF_JOIN_RESOLUTION.key -> "true",
      SQLConf.SORT_MERGE_AS_OF_JOIN_ENABLED.key -> sortMerge.toString,
      SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true",
      SQLConf.ANSI_ENABLED.key -> ansi.toString) {
      f
    }
  }

  // Analyzer (fixed-point or single-pass), sort-merge flag, ANSI.
  private val asOfConfs = for {
    singlePass <- Seq(false, true)
    sortMerge <- Seq(false, true)
    ansi <- Seq(false, true)
  } yield (singlePass, sortMerge, ansi)

  // The single-pass analyzer does not support the deserializer that checkToRDD uses.
  private def checkRows(df: => DataFrame, expected: Seq[Row]): Unit =
    QueryTest.checkAnswer(df, expected, checkToRDD = false)

  private def usingJoin(
      left: classic.DataFrame,
      right: classic.DataFrame,
      using: Seq[String],
      joinType: String,
      tolerance: Column = null,
      allowExactMatches: Boolean = true,
      direction: String = "backward"): classic.DataFrame = {
    left.joinAsOf(
      right, left.col("ts"), right.col("ts"), usingColumns = using, joinType = joinType,
      tolerance = tolerance, allowExactMatches = allowExactMatches, direction = direction)
  }

  private def sortedRows(df: DataFrame): Seq[String] = df.collect().map(_.toString).sorted.toSeq

  private def sortedRows(rows: Seq[Row]): Seq[String] = rows.map(_.toString).sorted

  // Fails if the DataFrame keeps a key column of each side, or puts the key elsewhere.
  gridTest("usingColumns gives the columns and rows of SQL ASOF JOIN USING")(asOfConfs) {
    case (singlePass, sortMerge, ansi) =>
      withTempView("trades", "quotes") {
        val (trades, quotes) = prepareTradesQuotes()
        trades.createOrReplaceTempView("trades")
        quotes.createOrReplaceTempView("quotes")
        withAsOfConf(singlePass, sortMerge, ansi) {
          val oneKeyInner = Seq(
            Row("A", 5, "X", 20, 4, "X", 200), Row("A", 5, "Y", 30, 4, "X", 200),
            Row("B", 7, "X", 40, 3, "X", 400))
          val oneKeyLeft = oneKeyInner ++ Seq(
            Row("A", 1, "X", 10, null, null, null), Row("C", 9, "X", 50, null, null, null))
          val twoKeysInner = Seq(Row("A", "X", 5, 20, 4, 200), Row("B", "X", 7, 40, 3, 400))
          val twoKeysLeft = twoKeysInner ++ Seq(
            Row("A", "X", 1, 10, null, null), Row("A", "Y", 5, 30, null, null),
            Row("C", "X", 9, 50, null, null))
          val cases = Seq(
            (Seq("sym"), "inner", "INNER", oneKeyInner, 7),
            (Seq("sym"), "left", "LEFT", oneKeyLeft, 7),
            (Seq("sym", "ex"), "inner", "INNER", twoKeysInner, 6),
            (Seq("sym", "ex"), "left", "LEFT", twoKeysLeft, 6))
          for ((using, joinType, sqlJoinType, expected, width) <- cases) {
            withClue(s"using $using, $joinType: ") {
              val df = usingJoin(trades, quotes, using, joinType)
              val sqlDf = sql(
                s"""SELECT * FROM trades $sqlJoinType ASOF JOIN quotes
                   |MATCH_CONDITION (trades.ts >= quotes.ts) USING (${using.mkString(", ")})"""
                  .stripMargin)
              assert(df.columns.length == width)
              assert(df.columns.toSeq == sqlDf.columns.toSeq)
              assert(df.schema == sqlDf.schema)
              assert(sortedRows(df) == sortedRows(sqlDf))
              assert(sortedRows(df) == sortedRows(expected))
            }
          }
        }
      }
  }

  // A SQL ASOF JOIN USING and a DataFrame join on the same column names differ only in the mark
  // of the DataFrame join, so a cache of one serves the other. Without the sort-merge as-of join,
  // the DataFrame join takes another plan. Fails if the mark is part of the canonical form, if a
  // join given both key columns back reads the cache of a join with one key column, or if a
  // join of another type, direction or column names reads it.
  gridTest("usingColumns and SQL ASOF JOIN USING read the cache of each other")(
    asOfConfs.filter { case (_, sortMerge, _) => sortMerge }) {
    case (singlePass, sortMerge, ansi) =>
      withTempView("trades", "quotes") {
        val (trades, quotes) = prepareTradesQuotes()
        trades.createOrReplaceTempView("trades")
        quotes.createOrReplaceTempView("quotes")
        withAsOfConf(singlePass, sortMerge, ansi) {
          def readsCache(df: DataFrame): Boolean =
            df.queryExecution.withCachedData.exists(_.isInstanceOf[InMemoryRelation])
          for ((joinType, sqlJoinType) <- Seq("inner" -> "INNER", "left" -> "LEFT")) {
            def sqlJoin(): DataFrame = sql(
              s"""SELECT * FROM trades $sqlJoinType ASOF JOIN quotes
                 |MATCH_CONDITION (trades.ts >= quotes.ts) USING (sym)""".stripMargin)
            def dfJoin(): DataFrame = usingJoin(trades, quotes, Seq("sym"), joinType)
            val expected = sortedRows(sqlJoin())
            val restored = restore(dfJoin().where("qty > 0").queryExecution.analyzed)
            val apis = Seq(("SQL", () => sqlJoin(), () => dfJoin()),
              ("DataFrame", () => dfJoin(), () => sqlJoin()))
            for ((api, cached, other) <- apis) {
              withClue(s"$joinType, cached through $api: ") {
                val cachedJoin = cached().cache()
                try {
                  assert(readsCache(other()), other().queryExecution.withCachedData)
                  assert(sortedRows(other()) == expected)
                  withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false") {
                    val bothKeys = classic.Dataset.ofRows(spark, restored)
                    assert(!readsCache(bothKeys), bothKeys.queryExecution.withCachedData)
                    assert(sortedRows(bothKeys) == expected)
                  }
                } finally {
                  cachedJoin.unpersist(blocking = true)
                }
              }
            }
          }
          val inner = usingJoin(trades, quotes, Seq("sym"), "inner").cache()
          try {
            assert(readsCache(usingJoin(trades, quotes, Seq("sym"), "inner")))
            Seq(
              usingJoin(trades, quotes, Seq("sym"), "left"),
              usingJoin(trades, quotes, Seq("sym"), "inner", direction = "forward"),
              usingJoin(trades, quotes, Seq("sym", "ex"), "inner")).foreach { other =>
              assert(!readsCache(other), other.queryExecution.withCachedData)
            }
          } finally {
            inner.unpersist(blocking = true)
          }
        }
      }
  }

  // A SQL `>` or `<` match condition keeps allowExactMatches true; only its condition is strict.
  // Fails if the field stays in the canonical form after analysis, so the strict SQL join and the
  // DataFrame join without exact matches do not share a cache, or if a join that keeps exact
  // matches reads the cache of a strict join, or the reverse. The trade and the quote of the
  // same sym at ts 1 and at ts 6 make the strict and the other joins give different rows.
  gridTest("a strict SQL ASOF JOIN and the DataFrame join without exact matches share a cache")(
    asOfConfs.filter { case (_, sortMerge, _) => sortMerge }) {
    case (singlePass, sortMerge, ansi) =>
      withTempView("trades", "quotes") {
        val trades = Seq((1, "A", 10), (4, "A", 20), (6, "B", 30))
          .toDF("ts", "sym", "qty").asInstanceOf[classic.DataFrame]
        val quotes = Seq((1, "A", 100), (3, "A", 200), (6, "B", 300), (8, "B", 400))
          .toDF("ts", "sym", "bid").asInstanceOf[classic.DataFrame]
        trades.createOrReplaceTempView("trades")
        quotes.createOrReplaceTempView("quotes")
        withAsOfConf(singlePass, sortMerge, ansi) {
          def readsCache(df: DataFrame): Boolean =
            df.queryExecution.withCachedData.exists(_.isInstanceOf[InMemoryRelation])
          for {
            using <- Seq(Nil, Seq("sym"))
            (joinType, sqlJoinType) <- Seq("inner" -> "INNER", "left" -> "LEFT")
            (op, direction) <- Seq(">" -> "backward", "<" -> "forward")
          } {
            val usingClause = if (using.isEmpty) "" else s"USING (${using.mkString(", ")})"
            val strictSql = "strict SQL" -> (() => sql(
              s"""SELECT * FROM trades $sqlJoinType ASOF JOIN quotes
                 |MATCH_CONDITION (trades.ts $op quotes.ts) $usingClause""".stripMargin))
            def dfJoin(allowExactMatches: Boolean): () => DataFrame = () => usingJoin(
              trades, quotes, using, joinType, allowExactMatches = allowExactMatches,
              direction = direction)
            val strictDf = "DataFrame without exact matches" -> dfJoin(allowExactMatches = false)
            val exactDf = "DataFrame with exact matches" -> dfJoin(allowExactMatches = true)
            val strictRows = sortedRows(strictSql._2())
            assert(sortedRows(strictDf._2()) == strictRows)
            assert(sortedRows(exactDf._2()) != strictRows)
            val cases = Seq(
              (strictSql, strictDf, true), (strictDf, strictSql, true),
              (strictSql, exactDf, false), (exactDf, strictSql, false))
            for (((cachedName, cached), (otherName, other), shares) <- cases) {
              withClue(s"using $using, $joinType, $op, $otherName with $cachedName cached: ") {
                val expected = sortedRows(other())
                val cachedJoin = cached().cache()
                try {
                  assert(readsCache(other()) == shares, other().queryExecution.withCachedData)
                  assert(sortedRows(other()) == expected)
                } finally {
                  cachedJoin.unpersist(blocking = true)
                }
              }
            }
          }
        }
      }
  }

  // Fails if the legacy flag no longer gives the old output: the key column of both sides.
  gridTest("usingColumns with the legacy flag equals the join on key equality")(asOfConfs) {
    case (singlePass, sortMerge, ansi) =>
      withAsOfConf(singlePass, sortMerge, ansi) {
        withSQLConf(SQLConf.LEGACY_DATAFRAME_AS_OF_JOIN_KEEP_BOTH_USING_COLUMNS.key -> "true") {
          val (trades, quotes) = prepareTradesQuotes()
          for (joinType <- Seq("inner", "left")) {
            withClue(s"$joinType: ") {
              val df = usingJoin(trades, quotes, Seq("sym", "ex"), joinType)
              val equality = trades.joinAsOf(
                quotes, trades.col("ts"), quotes.col("ts"),
                joinExprs = trades.col("sym") === quotes.col("sym") &&
                  trades.col("ex") === quotes.col("ex"),
                joinType = joinType, tolerance = null, allowExactMatches = true,
                direction = "backward")
              assert(df.columns.toSeq ==
                Seq("ts", "sym", "ex", "qty", "ts", "sym", "ex", "bid"))
              assert(df.schema == equality.schema)
              assert(sortedRows(df) == sortedRows(equality))
            }
          }
        }
      }
  }

  // A streaming query that restarts from a checkpoint with both key columns runs
  // AsOfJoin.keepBothUsingColumns on its plan. Fails if a filter above the join does not get the
  // columns of the legacy flag, if the plan output or rows change, if a second run changes the
  // plan, or if it changes a SQL USING join, which returned one column per name before Spark 4.4.
  gridTest("usingColumns, keepBothUsingColumns gives the output of the legacy flag")(asOfConfs) {
    case (singlePass, sortMerge, ansi) =>
      withTempView("trades", "quotes") {
        val (trades, quotes) = prepareTradesQuotes()
        trades.createOrReplaceTempView("trades")
        quotes.createOrReplaceTempView("quotes")
        withAsOfConf(singlePass, sortMerge, ansi) {
          for (using <- Seq(Seq("sym"), Seq("sym", "ex")); joinType <- Seq("inner", "left")) {
            withClue(s"using $using, $joinType: ") {
              val df = usingJoin(trades, quotes, using, joinType).where("qty > 0")
              val plan = df.queryExecution.analyzed
              val restored = restore(plan)
              val legacy = withSQLConf(
                  SQLConf.LEGACY_DATAFRAME_AS_OF_JOIN_KEEP_BOTH_USING_COLUMNS.key -> "true") {
                usingJoin(trades, quotes, using, joinType)
              }
              val filter = restored.collectFirst { case f: Filter => f }.get
              assert(DataTypeUtils.fromAttributes(filter.output) == legacy.schema)
              // The keys of the right side are the columns given back.
              val join = plan.collectFirst { case j: AsOfJoin => j }.get
              val rightKeys = AttributeSet(join.right.output.filter(a => using.contains(a.name)))
              assert(AsOfJoin.keyColumnsGivenBack(plan) == rightKeys)
              assert(rightKeys.subsetOf(filter.outputSet))
              assert(restored.output == plan.output)
              // A plan without a join to restore stays the same instance.
              assert(AsOfJoin.keepBothUsingColumns(restored).exists(_ eq restored))
              assert(AsOfJoin.keyColumnsGivenBack(restored).isEmpty)
              withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false") {
                assert(sortedRows(classic.Dataset.ofRows(spark, restored)) == sortedRows(df))
              }
              val sqlPlan = sql(
                s"""SELECT * FROM trades $joinType ASOF JOIN quotes
                   |MATCH_CONDITION (trades.ts >= quotes.ts) USING (${using.mkString(", ")})"""
                  .stripMargin).queryExecution.analyzed
              assert(AsOfJoin.keepBothUsingColumns(sqlPlan).exists(_ eq sqlPlan))
              assert(AsOfJoin.keyColumnsGivenBack(sqlPlan).isEmpty)
              val noJoin = trades.where("qty > 0").queryExecution.analyzed
              assert(AsOfJoin.keepBothUsingColumns(noJoin).exists(_ eq noJoin))
            }
          }
        }
      }
  }

  // Whether `plan` is a Project with one column per name above a join: it keeps every column of
  // the join but some keys of the right side. A Project that only hides metadata columns can be
  // between the two.
  private def isOneKeyProject(plan: LogicalPlan): Boolean = {
    def isMetadata(a: Attribute): Boolean = MetadataAttribute.isValid(a.metadata)
    plan match {
      case Project(projectList, child) =>
        val join = child match {
          case j: AsOfJoin => Some(j)
          case Project(hiding, j: AsOfJoin)
              if hiding.map(_.exprId) == j.output.filterNot(isMetadata).map(_.exprId) => Some(j)
          case _ => None
        }
        join.exists { j =>
          val rightKeys = j.condition.map(_.references.intersect(j.right.outputSet))
            .getOrElse(AttributeSet.empty)
          val dropped = child.output.filterNot(a => isMetadata(a) || plan.outputSet.contains(a))
          dropped.nonEmpty && dropped.forall(rightKeys.contains)
        }
      case _ => false
    }
  }

  private def restore(plan: LogicalPlan): LogicalPlan =
    AsOfJoin.keepBothUsingColumns(plan).fold(reason => fail(reason), identity)

  // Runs keepBothUsingColumns on the plan of `df`. Checks that the plan keeps its output and
  // rows, that no Project with one column per name is left, and that a second run does not
  // change the plan. Returns the new plan.
  private def checkKeepBothUsingColumns(
      df: DataFrame,
      hasOneKeyProject: Boolean = true): LogicalPlan = {
    val expectedRows = sortedRows(df)
    val plan = df.queryExecution.analyzed
    assert(plan.exists(isOneKeyProject) == hasOneKeyProject, plan)
    val restored = restore(plan)
    assert(restored.output == plan.output)
    assert(!restored.exists(isOneKeyProject), restored)
    assert(AsOfJoin.keepBothUsingColumns(restored) == Right(restored))
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      assert(sortedRows(classic.Dataset.ofRows(spark, restored)) == expectedRows)
    }
    restored
  }

  // Two joins on column names, one on the output of the other. Fails if keepBothUsingColumns
  // gives only one of them both key columns: the filter above then misses a column of the
  // legacy flag output.
  gridTest("usingColumns, keepBothUsingColumns gives two chained joins the legacy output")(
    asOfConfs) { case (singlePass, sortMerge, ansi) =>
    withAsOfConf(singlePass, sortMerge, ansi) {
      val trades = Seq((5, "A", "X", 1), (7, "B", "Y", 2)).toDF("ts", "sym", "ex", "qty")
        .asInstanceOf[classic.DataFrame]
      val quotes = Seq((2, "A", 100), (6, "B", 200)).toDF("ts", "sym", "bid")
        .asInstanceOf[classic.DataFrame]
      val venues = Seq((1, "X", 7), (3, "Y", 8)).toDF("vts", "ex", "fee")
        .asInstanceOf[classic.DataFrame]
      def chain(): classic.DataFrame = {
        val first = usingJoin(trades, quotes, Seq("sym"), "left")
        first.joinAsOf(
          venues, first.col("qty"), venues.col("vts"), usingColumns = Seq("ex"),
          joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward")
      }
      val legacy = withSQLConf(
          SQLConf.LEGACY_DATAFRAME_AS_OF_JOIN_KEEP_BOTH_USING_COLUMNS.key -> "true") {
        chain()
      }
      assert(legacy.columns.toSeq ==
        Seq("ts", "sym", "ex", "qty", "ts", "sym", "bid", "vts", "ex", "fee"))
      val restored = checkKeepBothUsingColumns(chain().where("qty > 0"))
      val filter = restored.collectFirst { case f: Filter => f }.get
      assert(DataTypeUtils.fromAttributes(filter.output) == legacy.schema)
    }
  }

  // Other plans that DataFrame joins on column names build. Fails with the reason that
  // keepBothUsingColumns returns if it does not know the Project above the join, or if one of
  // the checks of checkKeepBothUsingColumns fails.
  gridTest("usingColumns, keepBothUsingColumns handles self joins, aliases and unions")(
    asOfConfs) { case (singlePass, sortMerge, ansi) =>
    withAsOfConf(singlePass, sortMerge, ansi) {
      val (trades, quotes) = prepareTradesQuotes()
      // A self join gets new attributes on the right side.
      checkKeepBothUsingColumns(
        usingJoin(trades, trades, Seq("sym"), "left", allowExactMatches = false)
          .where("sym > 'A'"))
      // Aliased inputs, and an alias above the join.
      val t = trades.as("t")
      val q = quotes.as("q")
      checkKeepBothUsingColumns(
        t.joinAsOf(
          q, t.col("ts"), q.col("ts"), usingColumns = Seq("sym", "ex"), joinType = "left",
          tolerance = null, allowExactMatches = true, direction = "backward")
          .as("j").where("j.qty > 0"))
      // A parent that selects the hidden key of the right side. The analyzer then adds the key to
      // the Project above the join. The analyzer accepts it as for a regular USING join.
      val regularSelect = scala.util.Try {
        trades.join(quotes, Seq("sym")).select(quotes.col("sym"), trades.col("qty")).schema
      }
      // The single-pass analyzer does not accept it yet.
      assert(regularSelect.isSuccess || singlePass)
      if (regularSelect.isSuccess) {
        checkKeepBothUsingColumns(
          usingJoin(trades, quotes, Seq("sym"), "inner")
            .select(quotes.col("sym"), trades.col("qty")),
          hasOneKeyProject = false)
      }
      // A second join whose key is the hidden key of the first join, where the analyzer accepts
      // it as for a regular USING join.
      val left = Seq((5, 1, "X", 10)).toDF("ts", "k", "x", "qty").asInstanceOf[classic.DataFrame]
      val right = Seq((2, 1, 100)).toDF("ts", "k", "bid").asInstanceOf[classic.DataFrame]
      val venues = Seq((0, "X", 7)).toDF("vk", "x", "fee").asInstanceOf[classic.DataFrame]
      val regularHiddenKey = scala.util.Try {
        left.join(right, Seq("k")).join(venues, Seq("x")).where(right.col("k") > 0).schema
      }
      assert(regularHiddenKey.isSuccess || singlePass)
      if (regularHiddenKey.isSuccess) {
        val first = usingJoin(left, right, Seq("k"), "left")
        checkKeepBothUsingColumns(
          first.joinAsOf(
            venues, right.col("k"), venues.col("vk"), usingColumns = Seq("x"),
            joinType = "left", tolerance = null, allowExactMatches = true,
            direction = "backward").where("qty > 0"))
      }
      // A union, INTERSECT, EXCEPT or CTE reference matches columns by position, so the plan
      // stays as it is: new columns there could move values to other columns.
      def unchanged(df: DataFrame): Unit = {
        val plan = df.queryExecution.analyzed
        assert(plan.exists(isOneKeyProject), plan)
        assert(AsOfJoin.keepBothUsingColumns(plan).isLeft, plan)
      }
      val bySym = usingJoin(trades, quotes, Seq("sym"), "inner")
      val byEx = usingJoin(trades, quotes, Seq("ex"), "inner")
      unchanged(bySym.union(usingJoin(trades, quotes, Seq("sym"), "left")))
      unchanged(bySym.union(byEx))
      unchanged(bySym.intersect(byEx))
      unchanged(bySym.except(byEx))
      unchanged(bySym.union(
        Seq(("A", 1, "X", 1, 1, "X", 1)).toDF("a", "b", "c", "d", "e", "f", "g")))
      if (!singlePass) {
        withTempView("asof_using_join") {
          bySym.createOrReplaceTempView("asof_using_join")
          unchanged(sql("WITH c AS (TABLE asof_using_join) SELECT * FROM c"))
        }
      }
    }
  }

  // The key of the left side is a field of the metadata column of a file source. The analyzer
  // then puts a Project that hides the metadata column between the join and the Project with
  // one column per name. Fails if keepBothUsingColumns removes the wrong one of the two: the
  // filter then keeps one key column. The single-pass analyzer does not read files yet, and
  // without the sort-merge join such a key fails with UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.
  gridTest("usingColumns, keepBothUsingColumns handles a metadata column key")(
      Seq(false, true)) { ansi =>
    withTempPath { path =>
      val (trades, quotes) = prepareTradesQuotes()
      trades.write.parquet(path.getCanonicalPath)
      withAsOfConf(false, true, ansi) {
        val files = spark.read.parquet(path.getCanonicalPath).asInstanceOf[classic.DataFrame]
        def join(): classic.DataFrame = files.joinAsOf(
          quotes, files.col("_metadata.file_size"), quotes.col("ts").cast("long"),
          usingColumns = Seq("sym"), joinType = "left", tolerance = null,
          allowExactMatches = true, direction = "backward")
        val legacy = withSQLConf(
            SQLConf.LEGACY_DATAFRAME_AS_OF_JOIN_KEEP_BOTH_USING_COLUMNS.key -> "true") {
          join()
        }
        val restored = checkKeepBothUsingColumns(join().where("qty > 0"))
        val filter = restored.collectFirst { case f: Filter => f }.get
        assert(DataTypeUtils.fromAttributes(filter.output) == legacy.schema)
      }
    }
  }

  // Fails if keepBothUsingColumns changes a plan where a DataFrame join on column names has no
  // Project with one column per name above it, or where that Project drops other columns.
  test("keepBothUsingColumns keeps a join on column names without its Project") {
    val (trades, quotes) = prepareTradesQuotes()
    val plan = usingJoin(trades, quotes, Seq("sym"), "inner").queryExecution.analyzed
    val join = plan.collectFirst { case j: AsOfJoin => j }.get
    assert(join.fromDataFrameUsingColumns)
    Seq(
      join,
      Project(join.output.take(1).map(a => Alias(a, "k")()), join),
      Project(join.output.dropRight(1), join)).foreach { p =>
      assert(AsOfJoin.keepBothUsingColumns(p).isLeft, p)
    }
  }

  // One join under a union keeps the whole plan as it is, also a join that is under no union
  // and that a deduplication reads. Fails if keepBothUsingColumns restores some of the joins, or
  // gives another reason: then the migration guides need a change.
  test("keepBothUsingColumns keeps every join of a plan with one join under a union") {
    val (trades, quotes) = prepareTradesQuotes()
    val bySym = usingJoin(trades, quotes, Seq("sym"), "inner")
    val byEx = usingJoin(trades, quotes, Seq("ex"), "inner")
    val plan = usingJoin(trades, quotes, Seq("sym", "ex"), "left")
      .crossJoin(bySym.union(byEx)).dropDuplicates().queryExecution.analyzed
    assert(plan.collect { case j: AsOfJoin if j.fromDataFrameUsingColumns => j }.length == 3)
    assert(AsOfJoin.keepBothUsingColumns(plan) == scala.util.Left(
      "a join is under a union, INTERSECT, EXCEPT or CTE, which match columns by position"))
    // So does the restore of only the join that the deduplication reads.
    val outerJoin = plan.collectFirst { case j: AsOfJoin if j.joinType == LeftOuter => j }.get
    assert(AsOfJoin.keepBothUsingColumns(plan, rightKeysOf(outerJoin)).isLeft)
  }

  // The keys of the right side of a join on column names.
  private def rightKeysOf(join: AsOfJoin): AttributeSet =
    join.condition.get.references.intersect(join.right.outputSet)

  // The joins on column names of `plan` that still return one column per name.
  private def markedJoins(plan: LogicalPlan): Seq[AsOfJoin] =
    plan.collect { case j: AsOfJoin if j.fromDataFrameUsingColumns => j }

  // The join on column names of `plan` whose key of the right side is `key`.
  private def markedJoinOn(plan: LogicalPlan, key: String): AsOfJoin =
    markedJoins(plan).find(j => rightKeysOf(j).map(_.name).toSet == Set(key)).get

  // The Project that the analyzer put above the filter at the top of `plan` to drop `keys`
  // again. Fails if it does not drop each of them, or if another Project of the plan drops one,
  // since then that Project, not this one, hides the key.
  private def keyHidingProject(plan: LogicalPlan, keys: AttributeSet): Project = {
    def drops(p: Project, k: Attribute): Boolean =
      p.child.outputSet.contains(k) && !p.outputSet.contains(k)
    val hiding = plan match {
      case p @ Project(_, _: Filter) => p
      case other => fail(s"The plan has no Project above its filter:\n${other.treeString}")
    }
    assert(keys.nonEmpty && keys.forall(drops(hiding, _)), plan.treeString)
    assert(plan.collect { case p: Project if keys.exists(drops(p, _)) => p }
      .forall(_ eq hiding), plan.treeString)
    hiding
  }

  // A filter or a join condition above a join on column names that names the hidden key of the
  // right side through its DataFrame, as Spark 4.3 code wrote it, since the name alone was
  // ambiguous there. The analyzer adds the key to the Project with one column per name and
  // puts a Project above the step that drops it again. Fails if keepBothUsingColumns does not
  // give that key back, or if a select of the user that lists the key, or that lies between the
  // join and the step, starts getting it back.
  gridTest("usingColumns, keepBothUsingColumns gives back a right key named through its " +
      "DataFrame")(asOfConfs) { case (singlePass, sortMerge, ansi) =>
    withAsOfConf(singlePass, sortMerge, ansi) {
      val (trades, quotes) = prepareTradesQuotes()
      val join = usingJoin(trades, quotes, Seq("sym"), "left")
      val legacy = withSQLConf(
          SQLConf.LEGACY_DATAFRAME_AS_OF_JOIN_KEEP_BOTH_USING_COLUMNS.key -> "true") {
        usingJoin(trades, quotes, Seq("sym"), "left")
      }
      val filtered = join.where(quotes.col("sym") > "A")
      val plan = filtered.queryExecution.analyzed
      val rightKey = rightKeysOf(markedJoins(plan).head)
      assert(rightKey.map(_.name).toSet == Set("sym"))
      assert(AsOfJoin.keyColumnsGivenBack(plan) == rightKey)
      // The Project with one column per name lists the key, and the Project above the filter
      // drops it.
      val restored = checkKeepBothUsingColumns(filtered, hasOneKeyProject = false)
      val filter = restored.collectFirst { case f: Filter => f }.get
      assert(DataTypeUtils.fromAttributes(filter.output) == legacy.schema)
      // The single-pass analyzer does not accept the other references to the hidden key yet.
      if (!singlePass) {
        // A join condition, as a stream-static join on a condition has it.
        val symbols = Seq("A", "B").toDF("s").asInstanceOf[classic.DataFrame]
        val joined = symbols.join(join, symbols.col("s") === quotes.col("sym"))
        assert(AsOfJoin.keyColumnsGivenBack(joined.queryExecution.analyzed) == rightKey)
        val restoredJoin = checkKeepBothUsingColumns(joined, hasOneKeyProject = false)
        val regularJoin = restoredJoin.collectFirst { case j: Join => j }.get
        assert(DataTypeUtils.fromAttributes(regularJoin.right.output) == legacy.schema)

        // A select of the user that lists the key, or that lies between the join and the
        // step, keeps the key from the operators above, as at Spark 4.3 for the second one.
        Seq(
          join.select(quotes.col("sym"), trades.col("qty")),
          join.select(trades.col("sym"), $"qty", $"bid").where(quotes.col("sym") > "A")
        ).foreach { df =>
          val p = df.queryExecution.analyzed
          assert(markedJoins(p).nonEmpty, p)
          assert(AsOfJoin.keyColumnsGivenBack(p).isEmpty, p)
        }
        // A select above the step keeps its own column list.
        val selectAbove = filtered.select(trades.col("sym"), $"qty", $"bid")
        val selectPlan = selectAbove.queryExecution.analyzed
        assert(restore(selectPlan).output == selectPlan.output)
        assert(restore(selectPlan).collectFirst { case f: Filter => f }.get.output.length ==
          legacy.columns.length)
      }
    }
  }

  // One filter above two joins on column names, side by side, names the hidden key of the
  // right side of each join through its DataFrame. The analyzer then puts one Project above the
  // filter that drops both keys, and keepBothUsingColumns removes it only when both joins are
  // restored. Fails if keepBothUsingColumns with the key of one join leaves the other join, or
  // that Project, in the plan, or if the plan output or rows change.
  gridTest("usingColumns, keepBothUsingColumns restores the joins that share a key-hiding " +
      "Project")(asOfConfs) { case (singlePass, sortMerge, ansi) =>
    withAsOfConf(singlePass, sortMerge, ansi) {
      val trades = Seq((5, "A", 1), (7, "B", 2)).toDF("ts", "sym", "qty")
        .asInstanceOf[classic.DataFrame]
      val quotes = Seq((2, "A", 100), (6, "B", 200)).toDF("ts", "sym", "bid")
        .asInstanceOf[classic.DataFrame]
      val orders = Seq((5, "X", 1), (7, "Y", 2)).toDF("ots", "ex", "n")
        .asInstanceOf[classic.DataFrame]
      val venues = Seq((1, "X", 7), (3, "Y", 8)).toDF("vts", "ex", "fee")
        .asInstanceOf[classic.DataFrame]
      val bySym = usingJoin(trades, quotes, Seq("sym"), "left")
      val byEx = orders.joinAsOf(
        venues, orders.col("ots"), venues.col("vts"), usingColumns = Seq("ex"),
        joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward")
      val shared = scala.util.Try {
        bySym.crossJoin(byEx).where(quotes.col("sym") =!= "Z" && venues.col("ex") =!= "Z")
      }
      // The single-pass analyzer may not accept these references yet.
      assert(shared.isSuccess || singlePass, shared)
      shared.foreach { df =>
        val plan = df.queryExecution.analyzed
        val symJoin = markedJoinOn(plan, "sym")
        val exJoin = markedJoinOn(plan, "ex")
        val keys = rightKeysOf(symJoin) ++ rightKeysOf(exJoin)
        val hiding = keyHidingProject(plan, keys)
        assert(AsOfJoin.keyColumnsGivenBack(plan) == keys)
        val restored = AsOfJoin.keepBothUsingColumns(plan, rightKeysOf(symJoin))
          .fold(reason => fail(reason), identity)
        // Both joins are restored and the Project above the filter is gone: the only Project
        // left above the filter keeps the output of the DataFrame.
        assert(markedJoins(restored).isEmpty, restored.treeString)
        assert(!restored.exists(_ eq hiding), restored.treeString)
        val filter = restored.collectFirst { case f: Filter => f }.get
        assert(keys.subsetOf(filter.outputSet))
        assert(restored.collect { case p: Project if p.exists(_ eq filter) => p }.length == 1,
          restored.treeString)
        assert(restored.output == plan.output)
        withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false") {
          assert(sortedRows(classic.Dataset.ofRows(spark, restored)) == sortedRows(df))
        }
      }
    }
  }

  // A filter above two chained joins on column names names the hidden key of the right side of
  // the lower join through its DataFrame. The analyzer adds the key to the Projects with one
  // column per name and puts a Project above the filter that drops it again, which reaches the
  // lower join through the upper one. Fails if keepBothUsingColumns does not find that key, or
  // does not restore both joins and remove that Project, so that the filter misses a column of
  // the legacy flag output.
  gridTest("usingColumns, keepBothUsingColumns gives back the hidden key of a lower chained " +
      "join")(asOfConfs) { case (singlePass, sortMerge, ansi) =>
    withAsOfConf(singlePass, sortMerge, ansi) {
      val trades = Seq((5, "A", "X", 1), (7, "B", "Y", 2)).toDF("ts", "sym", "ex", "qty")
        .asInstanceOf[classic.DataFrame]
      val quotes = Seq((2, "A", 100), (6, "B", 200)).toDF("ts", "sym", "bid")
        .asInstanceOf[classic.DataFrame]
      val venues = Seq((1, "X", 7), (3, "Y", 8)).toDF("vts", "ex", "fee")
        .asInstanceOf[classic.DataFrame]
      def chain(): classic.DataFrame = {
        val first = usingJoin(trades, quotes, Seq("sym"), "left")
        first.joinAsOf(
          venues, first.col("qty"), venues.col("vts"), usingColumns = Seq("ex"),
          joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward")
      }
      val legacy = withSQLConf(
          SQLConf.LEGACY_DATAFRAME_AS_OF_JOIN_KEEP_BOTH_USING_COLUMNS.key -> "true") {
        chain()
      }
      val filtered = scala.util.Try(chain().where(quotes.col("sym") =!= "Z"))
      // The single-pass analyzer may not accept this reference yet.
      assert(filtered.isSuccess || singlePass, filtered)
      filtered.foreach { df =>
        val plan = df.queryExecution.analyzed
        val lowerKey = rightKeysOf(markedJoinOn(plan, "sym"))
        val hiding = keyHidingProject(plan, lowerKey)
        assert(lowerKey.subsetOf(AsOfJoin.keyColumnsGivenBack(plan)))
        val restored = AsOfJoin.keepBothUsingColumns(plan, lowerKey)
          .fold(reason => fail(reason), identity)
        assert(markedJoins(restored).isEmpty, restored.treeString)
        assert(!restored.exists(_ eq hiding), restored.treeString)
        val filter = restored.collectFirst { case f: Filter => f }.get
        assert(DataTypeUtils.fromAttributes(filter.output) == legacy.schema)
        assert(restored.output == plan.output)
        withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false") {
          assert(sortedRows(classic.Dataset.ofRows(spark, restored)) == sortedRows(df))
        }
      }
    }
  }

  // keepBothUsingColumns with key columns restores only the joins that give one of them back,
  // and the joins above those. Fails if another join loses its Project with one column per name
  // or its mark, so that a cache of it no longer matches, or if a join above a restored one
  // keeps them, so that the key columns given back below it do not reach the operators above.
  test("keepBothUsingColumns with key columns restores only the joins that give them back") {
    val (trades, quotes) = prepareTradesQuotes()
    val venues = Seq((1, "X", 7), (3, "Y", 8)).toDF("vts", "ex", "fee")
      .asInstanceOf[classic.DataFrame]
    def joinOn(plan: LogicalPlan, key: String): AsOfJoin =
      markedJoins(plan).find(j => rightKeysOf(j).map(_.name).toSet == Set(key)).get
    // Two joins side by side.
    val sideBySide = usingJoin(trades, quotes, Seq("sym"), "left")
      .crossJoin(usingJoin(trades, quotes, Seq("ex"), "inner").select("qty", "bid"))
    val plan = sideBySide.queryExecution.analyzed
    val bySym = joinOn(plan, "sym")
    val byEx = joinOn(plan, "ex")
    assert(AsOfJoin.keyColumnsGivenBack(plan) == rightKeysOf(bySym) ++ rightKeysOf(byEx))
    val onlySym = AsOfJoin.keepBothUsingColumns(plan, rightKeysOf(bySym))
      .fold(reason => fail(reason), identity)
    assert(markedJoins(onlySym) == Seq(byEx))
    assert(onlySym.exists(_ eq byEx))
    assert(onlySym.exists(isOneKeyProject))
    assert(onlySym.output == plan.output)
    assert(sortedRows(classic.Dataset.ofRows(spark, onlySym)) == sortedRows(sideBySide))
    // No key column restores no join.
    assert(AsOfJoin.keepBothUsingColumns(plan, AttributeSet.empty).exists(_ eq plan))
    // Two chained joins. The upper one lists the output of the lower one with one key column.
    val first = usingJoin(trades, quotes, Seq("sym"), "left")
    val chain = first.joinAsOf(
      venues, first.col("qty"), venues.col("vts"), usingColumns = Seq("ex"),
      joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward")
    val chainPlan = chain.queryExecution.analyzed
    val lower = joinOn(chainPlan, "sym")
    val upper = joinOn(chainPlan, "ex")
    val lowerRestored = AsOfJoin.keepBothUsingColumns(chainPlan, rightKeysOf(lower))
      .fold(reason => fail(reason), identity)
    assert(markedJoins(lowerRestored).isEmpty)
    assert(lowerRestored.output == chainPlan.output)
    assert(lowerRestored.collectFirst { case j: AsOfJoin => j }.get.outputSet
      .contains(rightKeysOf(lower).head))
    val upperRestored = AsOfJoin.keepBothUsingColumns(chainPlan, rightKeysOf(upper))
      .fold(reason => fail(reason), identity)
    assert(markedJoins(upperRestored) == Seq(lower))
    assert(sortedRows(classic.Dataset.ofRows(spark, upperRestored)) == sortedRows(chain))
  }

  // A positional rename written for the old output lists both key columns, so it does not fit
  // the new output. Fails if the error changes, or if the legacy flag no longer makes it fit.
  gridTest("usingColumns, a positional toDF rename for the old output needs the legacy flag")(
    asOfConfs) { case (singlePass, sortMerge, ansi) =>
    withAsOfConf(singlePass, sortMerge, ansi) {
      val trades = Seq((5, "A", 1)).toDF("ts", "sym", "qty").asInstanceOf[classic.DataFrame]
      val quotes = Seq((2, "A", 100)).toDF("ts", "sym", "bid").asInstanceOf[classic.DataFrame]
      def renamed(): DataFrame = usingJoin(trades, quotes, Seq("sym"), "left")
        .toDF("ts", "sym", "qty", "ts2", "sym2", "bid")
      checkError(
        exception = intercept[AnalysisException] {
          renamed()
        },
        condition = "ASSIGNMENT_ARITY_MISMATCH",
        sqlState = "42802",
        parameters = Map("numTarget" -> "5", "numExpr" -> "6"))
      val legacy = withSQLConf(
          SQLConf.LEGACY_DATAFRAME_AS_OF_JOIN_KEEP_BOTH_USING_COLUMNS.key -> "true") {
        renamed()
      }
      checkRows(legacy, Seq(Row(5, "A", 1, 2, "A", 100)))
      // A rename of the new output works without the flag.
      checkRows(
        usingJoin(trades, quotes, Seq("sym"), "left").toDF("sym", "ts", "qty", "ts2", "bid"),
        Seq(Row("A", 5, 1, 2, 100)))
    }
  }

  // Fails with AMBIGUOUS_REFERENCE if the output keeps the key of both sides.
  gridTest("usingColumns, a parent selects, filters and groups by the key")(asOfConfs) {
    case (singlePass, sortMerge, ansi) =>
      withAsOfConf(singlePass, sortMerge, ansi) {
        val (trades, quotes) = prepareTradesQuotes()
        val df = usingJoin(trades, quotes, Seq("sym"), "left")
        checkRows(
          df.select("sym", "qty", "bid").where("sym = 'A'"),
          Seq(Row("A", 20, 200), Row("A", 30, 200), Row("A", 10, null)))
        checkRows(
          df.groupBy("sym").count().orderBy("sym"),
          Seq(Row("A", 3), Row("B", 1), Row("C", 1)))
        // Code that selects a key by its Dataset must keep working.
        checkRows(
          df.select(trades.col("sym")).orderBy("sym"),
          Seq(Row("A"), Row("A"), Row("A"), Row("B"), Row("C")))
      }
  }

  // Fails if the key comes from the right side: the unmatched row with key B then has a NULL key.
  gridTest("usingColumns, a LEFT row without a match keeps its key, also NULL")(asOfConfs) {
    case (singlePass, sortMerge, ansi) =>
      withAsOfConf(singlePass, sortMerge, ansi) {
        val trades = Seq((5, Some("A"), 1), (5, None, 2), (5, Some("B"), 3))
          .toDF("ts", "sym", "qty")
          .asInstanceOf[classic.DataFrame]
        val quotes = Seq((4, Some("A"), 10), (4, None, 20)).toDF("ts", "sym", "bid")
          .asInstanceOf[classic.DataFrame]
        checkRows(
          usingJoin(trades, quotes, Seq("sym"), "left"),
          Seq(Row("A", 5, 1, 4, 10), Row(null, 5, 2, null, null), Row("B", 5, 3, null, null)))
      }
  }

  gridTest("usingColumns, a self join gives one key column")(asOfConfs) {
    case (singlePass, sortMerge, ansi) =>
      withTempView("trades") {
        val (trades, _) = prepareTradesQuotes()
        trades.createOrReplaceTempView("trades")
        withAsOfConf(singlePass, sortMerge, ansi) {
          val df = usingJoin(
            trades, trades, Seq("sym"), "left", allowExactMatches = false, direction = "backward")
          val sqlDf = sql(
            """SELECT * FROM trades t1 LEFT ASOF JOIN trades t2
              |MATCH_CONDITION (t1.ts > t2.ts) USING (sym)""".stripMargin)
          assert(df.columns.toSeq == Seq("sym", "ts", "ex", "qty", "ts", "ex", "qty"))
          assert(df.columns.toSeq == sqlDf.columns.toSeq)
          assert(sortedRows(df) == sortedRows(sqlDf))
          checkRows(
            df,
            Seq(
              Row("A", 1, "X", 10, null, null, null), Row("A", 5, "X", 20, 1, "X", 10),
              Row("A", 5, "Y", 30, 1, "X", 10), Row("B", 7, "X", 40, null, null, null),
              Row("C", 9, "X", 50, null, null, null)))
        }
      }
  }

  gridTest("usingColumns, a name missing on one side fails as in SQL USING")(asOfConfs) {
    case (singlePass, sortMerge, ansi) =>
      withTempView("only_left_trades", "quotes") {
        val (trades, quotes) = prepareTradesQuotes()
        val onlyLeft = trades.withColumn("only_left", lit(1)).asInstanceOf[classic.DataFrame]
        onlyLeft.createOrReplaceTempView("only_left_trades")
        quotes.createOrReplaceTempView("quotes")
        withAsOfConf(singlePass, sortMerge, ansi) {
          val sqlError = intercept[AnalysisException] {
            sql("""SELECT * FROM only_left_trades ASOF JOIN quotes
                  |MATCH_CONDITION (only_left_trades.ts >= quotes.ts) USING (only_left)"""
              .stripMargin)
          }
          assert(sqlError.getCondition == "UNRESOLVED_USING_COLUMN_FOR_JOIN")
          Seq(onlyLeft -> quotes, quotes -> onlyLeft).foreach { case (l, r) =>
            val e = intercept[AnalysisException] {
              usingJoin(l, r, Seq("only_left"), "inner")
            }
            assert(e.getCondition == sqlError.getCondition)
            assert(e.getMessageParameters.get("colName") == "`only_left`")
          }
        }
      }
  }

  // The new output has the rows of the Column-condition join, minus the key of the right side.
  gridTest("usingColumns, tolerance and direction keep the rows of a Column join")(asOfConfs) {
    case (singlePass, sortMerge, ansi) =>
      withAsOfConf(singlePass, sortMerge, ansi) {
        val (trades, quotes) = prepareTradesQuotes()
        for {
          direction <- Seq("backward", "forward", "nearest")
          joinType <- Seq("inner", "left")
          tolerance <- Seq(false, true)
          exact <- Seq(false, true)
        } withClue(s"$direction, $joinType, tolerance $tolerance, exact matches $exact: ") {
          def join(): classic.DataFrame = usingJoin(
            trades, quotes, Seq("sym", "ex"), joinType,
            if (tolerance) lit(1) else null, exact, direction)
          // The Column condition path keeps the key of both sides.
          val columnJoin = trades.joinAsOf(
            quotes, trades.col("ts"), quotes.col("ts"),
            trades("sym") === quotes("sym") && trades("ex") === quotes("ex"),
            joinType, if (tolerance) lit(1) else null, exact, direction)
          // Column-condition join columns: ts, sym, ex, qty, ts, sym, ex, bid.
          assert(columnJoin.columns.length == 8)
          val expected =
            columnJoin.collect().map(r => Row(r(1), r(2), r(0), r(3), r(4), r(7))).toSeq
          val df = join()
          assert(df.columns.toSeq == Seq("sym", "ex", "ts", "qty", "ts", "bid"))
          assert(sortedRows(df) == sortedRows(expected))
        }
      }
  }

  // The right key is hidden but stays reachable by its Dataset. Fails if a select or filter on it
  // stops working, or if an unmatched LEFT row gets a key it does not have: its right key is NULL.
  // The regular USING join is the baseline for what the single-pass analyzer accepts.
  gridTest("usingColumns, qualified access to the right key works as in a regular USING join")(
    asOfConfs) { case (singlePass, sortMerge, ansi) =>
    withAsOfConf(singlePass, sortMerge, ansi) {
      val (trades, quotes) = prepareTradesQuotes()
      def attempt(f: => DataFrame): Either[String, Seq[Row]] =
        scala.util.Try(f.collect().toSeq).toEither.left.map {
          case e: AnalysisException => e.getCondition
          case e => e.getClass.getName
        }
      for ((joinType, expected) <- Seq(
          "inner" -> Seq("A", "A", "B"), "left" -> Seq("A", "A", "B", null, null))) {
        withClue(s"$joinType: ") {
          val asOf = usingJoin(trades, quotes, Seq("sym"), joinType)
          val regular = trades.join(quotes, Seq("sym"), joinType)
          val asOfSelect = attempt(asOf.select(quotes.col("sym")))
          val regularSelect = attempt(regular.select(quotes.col("sym")))
          assert(asOfSelect.isRight == regularSelect.isRight, s"$asOfSelect vs $regularSelect")
          if (asOfSelect.isLeft) {
            assert(asOfSelect == regularSelect)
          } else {
            assert(asOfSelect.toOption.get.map(_.get(0)).sortBy(String.valueOf) ==
              expected.sortBy(String.valueOf))
            checkRows(
              asOf.where(quotes.col("sym") === "A").select(trades.col("sym")),
              Seq(Row("A"), Row("A")))
          }
        }
      }
    }
  }

  // The key keeps the type of the left side. ANSI changes how a STRING key is compared with an
  // INT key, so the result is compared with SQL for both settings.
  gridTest("usingColumns, keys of different types give the result of SQL USING")(asOfConfs) {
    case (singlePass, sortMerge, ansi) =>
      withTempView("lt", "rt_long", "rt_string") {
        val left = Seq((1, 1, "a"), (5, 2, "b"), (9, 3, "c")).toDF("ts", "k", "lv")
          .asInstanceOf[classic.DataFrame]
        val rightLong = Seq((0, 1L, "x"), (4, 2L, "y"), (6, 3L, "z")).toDF("ts", "k", "rv")
          .asInstanceOf[classic.DataFrame]
        val rightString = Seq((0, "1", "x"), (4, "2", "y"), (6, "3", "z")).toDF("ts", "k", "rv")
          .asInstanceOf[classic.DataFrame]
        left.createOrReplaceTempView("lt")
        rightLong.createOrReplaceTempView("rt_long")
        rightString.createOrReplaceTempView("rt_string")
        withAsOfConf(singlePass, sortMerge, ansi) {
          for ((right, view) <- Seq(rightLong -> "rt_long", rightString -> "rt_string");
              (joinType, sqlJoin) <- Seq("inner" -> "INNER", "left" -> "LEFT")) {
            withClue(s"$view, $joinType: ") {
              def run(f: => DataFrame): Either[String, (StructType, Seq[String])] =
                scala.util.Try { val df = f; (df.schema, sortedRows(df)) }.toEither.left.map {
                  case e: AnalysisException => e.getCondition
                  case e => e.getClass.getName
                }
              val asOf = run(usingJoin(left, right, Seq("k"), joinType))
              val sqlResult = run(sql(
                s"""SELECT * FROM lt $sqlJoin ASOF JOIN $view
                   |MATCH_CONDITION (lt.ts >= $view.ts) USING (k)""".stripMargin))
              assert(asOf == sqlResult)
              if (view == "rt_long") {
                assert(asOf.isRight)
                assert(asOf.toOption.get._1.fields.head.dataType == IntegerType)
              }
            }
          }
        }
      }
  }

  // The analyzer matches the names with spark.sql.caseSensitive.
  gridTest("usingColumns, the key name follows spark.sql.caseSensitive")(asOfConfs) {
    case (singlePass, sortMerge, ansi) =>
      withAsOfConf(singlePass, sortMerge, ansi) {
        val (trades, quotes) = prepareTradesQuotes()
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
          val df = usingJoin(trades, quotes, Seq("SYM"), "inner")
          assert(df.columns.toSeq == Seq("sym", "ts", "ex", "qty", "ts", "ex", "bid"))
          assert(df.count() == 3)
        }
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          val e = intercept[AnalysisException] {
            usingJoin(trades, quotes, Seq("SYM"), "inner")
          }
          assert(e.getCondition == "UNRESOLVED_USING_COLUMN_FOR_JOIN")
        }
      }
  }

  // A nested field is not a top-level column name, so it cannot be a using column.
  test("usingColumns, a nested field name fails as in a regular USING join") {
    val left = sql("SELECT 1 AS ts, named_struct('x', 1) AS s")
      .asInstanceOf[classic.DataFrame]
    val right = sql("SELECT 0 AS ts, named_struct('x', 1) AS s")
      .asInstanceOf[classic.DataFrame]
    val regular = intercept[AnalysisException] { left.join(right, Seq("s.x")) }
    val asOf = intercept[AnalysisException] {
      usingJoin(left, right, Seq("s.x"), "inner")
    }
    assert(asOf.getCondition == regular.getCondition)
  }

  // The key stays usable by later steps. Each step must behave as it does after a regular
  // USING join: a second as-of join on the same name, drop of the right key, and aliases.
  gridTest("usingColumns, later steps use the key as after a regular USING join")(asOfConfs) {
    case (singlePass, sortMerge, ansi) =>
      withAsOfConf(singlePass, sortMerge, ansi) {
        val (trades, quotes) = prepareTradesQuotes()
        val first = usingJoin(trades, quotes, Seq("sym"), "left")
        val second = first.joinAsOf(
          quotes.withColumnRenamed("ts", "qts").select("qts", "sym", "bid")
            .withColumnRenamed("bid", "bid2"),
          first.col("qty"), col("qts"), usingColumns = Seq("sym"),
          joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward")
        assert(second.columns.toSeq ==
          Seq("sym", "ts", "ex", "qty", "ts", "ex", "bid", "qts", "bid2"))
        assert(second.count() == 5)
        val t = trades.as("t")
        val q = quotes.as("q")
        val aliased = t.joinAsOf(
          q, t.col("ts"), q.col("ts"), usingColumns = Seq("sym"), joinType = "inner",
          tolerance = null, allowExactMatches = true, direction = "backward")
        val regular = t.join(q, Seq("sym"), "inner")
        def attempt(f: => DataFrame): Either[String, Int] =
          scala.util.Try(f.collect().length).toEither.left.map {
            case e: AnalysisException => e.getCondition
            case e => e.getClass.getName
          }
        val selectQ = (df: classic.DataFrame) => attempt(df.select(col("q.sym"))).isRight
        val dropQ = (df: classic.DataFrame) => attempt(df.drop(q.col("sym"))).isRight
        assert(selectQ(aliased) == selectQ(regular))
        assert(dropQ(aliased) == dropQ(regular))
        assert(attempt(aliased.select(col("t.sym"))) == Right(3))
        assert(aliased.select("*").columns.length == 7)
      }
  }

  // A name that matches two columns of the left side uses the first one, as a regular USING join
  // does. The old code failed with AMBIGUOUS_REFERENCE. The second `sym` holds a value no quote
  // has, so a join on the wrong column would show.
  gridTest("usingColumns, a name that matches two left columns follows a regular USING join")(
    asOfConfs) { case (singlePass, sortMerge, ansi) =>
    withAsOfConf(singlePass, sortMerge, ansi) {
      val (trades, quotes) = prepareTradesQuotes()
      val other = Seq((5, "ZZ", 7)).toDF("ts2", "sym", "z").asInstanceOf[classic.DataFrame]
      val twice = trades.join(other, trades.col("ts") === other.col("ts2"))
        .asInstanceOf[classic.DataFrame]
      def attempt(f: => DataFrame): Either[String, (Seq[String], Seq[Row])] =
        scala.util.Try { val df = f; (df.columns.toSeq, df.collect().toSeq) }.toEither.left.map {
          case e: AnalysisException => e.getCondition
          case e => e.getClass.getName
        }
      val regular = attempt(twice.join(quotes, Seq("sym"), "inner"))
      val asOf = attempt(twice.joinAsOf(
        quotes, twice.col("ts"), quotes.col("ts"), usingColumns = Seq("sym"), joinType = "inner",
        tolerance = null, allowExactMatches = true, direction = "backward"))
      (regular, asOf) match {
        case (Right((regularColumns, _)), Right((asOfColumns, asOfRows))) =>
          assert(asOfColumns == regularColumns)
          // Fails if the key is the second `sym` ("ZZ"), or the join drops its rows.
          assert(asOfRows.nonEmpty && asOfRows.forall(_.getString(0) == "A"))
        case _ => assert(regular.isLeft && regular == asOf, s"$regular vs $asOf")
      }
    }
  }

  // Right key offsets from the left key (offset 0 is the left key) for each case. The tolerance is
  // 2, so offsets -2 and 2 sit exactly on the tolerance bound.
  private val toleranceCases: Seq[(String, Seq[Int])] = Seq(
    "on_bound_before" -> Seq(-2),
    "on_bound_after" -> Seq(2),
    "past_bound_before" -> Seq(-3),
    "past_bound_after" -> Seq(3),
    "exact_only" -> Seq(0),
    "exact_and_bounds" -> Seq(-2, 0, 1),
    "tie_on_bounds" -> Seq(-2, 2),
    "inside" -> Seq(-1, 2))

  // The right offset the join must pick, or None. Only the match depends on allowExactMatches.
  // The tolerance bound is always inclusive.
  private def expectedOffset(
      direction: String,
      allowExactMatches: Boolean,
      offsets: Seq[Int]): Option[Int] = {
    val matching = offsets.filter { r =>
      math.abs(r) <= 2 && (direction match {
        case "backward" => if (allowExactMatches) r <= 0 else r < 0
        case "forward" => if (allowExactMatches) r >= 0 else r > 0
        case _ => allowExactMatches || r != 0
      })
    }
    if (matching.isEmpty) {
      None
    } else {
      direction match {
        case "backward" => Some(matching.max)
        case "forward" => Some(matching.min)
        case _ => Some(matching.minBy(r => (math.abs(r), r)))
      }
    }
  }

  private def toleranceJoinResults(
      keyType: String,
      direction: String,
      allowExactMatches: Boolean,
      cases: Seq[(String, Seq[Int])]): DataFrame = {
    def key(offset: String): String = keyType match {
      case "INT" => s"10 + $offset"
      case "DATE" => s"date_add(DATE'2024-01-10', $offset)"
      case _ => s"TIMESTAMP'2024-01-10 00:00:00' + make_dt_interval($offset)"
    }
    val leftRows = cases.map(c => s"('${c._1}')").mkString(", ")
    val rightRows = cases.flatMap { case (id, offsets) =>
      offsets.map(o => s"('$id', $o)")
    }.mkString(", ")
    val left = spark.sql(
      s"SELECT case_id, ${key("0")} AS k FROM VALUES $leftRows AS t(case_id)")
    val right = spark.sql(
      s"SELECT case_id, ${key("ro")} AS k, ro FROM VALUES $rightRows AS t(case_id, ro)")
    val tolerance = if (keyType == "INT") lit(2) else lit(Duration.ofDays(2))
    left.joinAsOf(
      right, left.col("k"), right.col("k"), usingColumns = Seq("case_id"),
      joinType = "left", tolerance = tolerance, allowExactMatches = allowExactMatches,
      direction = direction
    ).select(left.col("case_id"), right.col("ro"))
  }

  for {
    keyType <- Seq("INT", "DATE", "TIMESTAMP")
    direction <- Seq("backward", "forward", "nearest")
  } {
    test(s"as-of join - tolerance bound is inclusive: $direction, $keyType keys") {
      for {
        sortMerge <- Seq(false, true)
        singlePass <- if (sortMerge) Seq(false, true) else Seq(false)
        ansi <- Seq(false, true)
        allowExactMatches <- Seq(false, true)
      } {
        withSQLConf(
          SQLConf.SORT_MERGE_AS_OF_JOIN_ENABLED.key -> sortMerge.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_ASOF_JOIN_RESOLUTION.key -> "true",
          SQLConf.ANSI_ENABLED.key -> ansi.toString) {
          // The old rewrite picks an arbitrary row among nearest candidates at equal distance.
          val cases = toleranceCases.filter { c =>
            sortMerge || direction != "nearest" || c._1 != "tie_on_bounds"
          }
          val expected = cases.map { case (id, offsets) =>
            Row(id, expectedOffset(direction, allowExactMatches, offsets)
              .map(Int.box).orNull)
          }
          withClue(s"sortMerge=$sortMerge, singlePass=$singlePass, ansi=$ansi, " +
              s"allowExactMatches=$allowExactMatches: ") {
            val result = toleranceJoinResults(keyType, direction, allowExactMatches, cases)
            // checkAnswer re-analyzes the plan with an encoder, which the single-pass analyzer
            // does not support yet.
            val mismatch = QueryTest.sameRows(expected, result.collect().toSeq)
            assert(mismatch.isEmpty, mismatch.getOrElse(""))
          }
        }
      }
    }
  }
}
