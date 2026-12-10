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

package org.apache.spark.sql.streaming

import java.io.File
import java.sql.Timestamp

import org.apache.logging.log4j.Level

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.sql.{classic, AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.plans.logical.AsOfJoin
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, MicroBatchExecution}
import org.apache.spark.sql.functions.{lit, timestamp_seconds}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

class StreamingAsOfJoinSuite extends StreamTest with AdaptiveSparkPlanHelper {

  import testImplicits._

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.conf.set(SQLConf.SQL_ASOF_JOIN_ENABLED.key, "true")
  }

  override def afterAll(): Unit = {
    spark.conf.unset(SQLConf.SQL_ASOF_JOIN_ENABLED.key)
    super.afterAll()
  }

  private def timestamp(value: String): Timestamp = Timestamp.valueOf(value)

  private def withTradeQuoteViews(
      testCode: MemoryStream[(Timestamp, String, Int)] => Unit): Unit = {
    withTempView("streaming_trades", "static_quotes") {
      val input = MemoryStream[(Timestamp, String, Int)]
      input.toDF().toDF("trade_time", "symbol", "quantity")
        .createOrReplaceTempView("streaming_trades")
      sql(
        """
          |CREATE TEMP VIEW static_quotes(quote_time, symbol, bid_price) AS
          |VALUES (TIMESTAMP '2026-06-29 10:00:00', 'AAPL', 18010),
          |       (TIMESTAMP '2026-06-29 10:00:07', 'AAPL', 18015),
          |       (TIMESTAMP '2026-06-29 10:00:08', 'MSFT', 42050)
          |""".stripMargin)
      testCode(input)
    }
  }

  test("stream-static ASOF join matches against the static snapshot") {
    withTradeQuoteViews { input =>
      val joined = sql(
        """
          |SELECT t.trade_time, t.symbol, t.quantity, q.bid_price
          |FROM streaming_trades t ASOF JOIN static_quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol
          |""".stripMargin)

      testStream(joined)(
        AddData(input,
          (timestamp("2026-06-29 10:00:05"), "AAPL", 100),
          (timestamp("2026-06-29 10:00:09"), "MSFT", 50)),
        CheckNewAnswer(
          (timestamp("2026-06-29 10:00:05"), "AAPL", 100, 18010),
          (timestamp("2026-06-29 10:00:09"), "MSFT", 50, 42050)),
        AddData(input, (timestamp("2026-06-29 10:00:11"), "AAPL", 200)),
        CheckNewAnswer((timestamp("2026-06-29 10:00:11"), "AAPL", 200, 18015)))
    }
  }

  test("stream-static LEFT ASOF join preserves unmatched streaming rows") {
    withTradeQuoteViews { input =>
      val joined = sql(
        """
          |SELECT t.trade_time, t.symbol, t.quantity, q.bid_price
          |FROM streaming_trades t LEFT ASOF JOIN static_quotes q
          |  MATCH_CONDITION (t.trade_time >= q.quote_time)
          |  ON t.symbol = q.symbol
          |""".stripMargin)

      testStream(joined)(
        AddData(input,
          (timestamp("2026-06-29 09:59:59"), "AAPL", 30),
          (timestamp("2026-06-29 10:00:09"), "GOOG", 40),
          (timestamp("2026-06-29 10:00:11"), "AAPL", 200)),
        CheckNewAnswer(
          Row(timestamp("2026-06-29 09:59:59"), "AAPL", 30, null),
          Row(timestamp("2026-06-29 10:00:09"), "GOOG", 40, null),
          Row(timestamp("2026-06-29 10:00:11"), "AAPL", 200, 18015)))
    }
  }

  test("stream-static ASOF join with a static ASOF JOIN USING of a CTE with itself") {
    withTradeQuoteViews { input =>
      val joined = sql(
        """
          |WITH q AS (SELECT * FROM static_quotes)
          |SELECT t.trade_time, t.symbol, p.prev_bid
          |FROM streaming_trades t ASOF JOIN (
          |  SELECT cur.quote_time, symbol, prev.bid_price AS prev_bid
          |  FROM q cur LEFT ASOF JOIN q prev
          |    MATCH_CONDITION (cur.quote_time > prev.quote_time) USING (symbol)) p
          |  MATCH_CONDITION (t.trade_time >= p.quote_time)
          |  ON t.symbol = p.symbol
          |""".stripMargin)

      testStream(joined)(
        AddData(input,
          (timestamp("2026-06-29 10:00:09"), "AAPL", 100),
          (timestamp("2026-06-29 10:00:09"), "MSFT", 50)),
        CheckNewAnswer(
          Row(timestamp("2026-06-29 10:00:09"), "AAPL", 18010),
          Row(timestamp("2026-06-29 10:00:09"), "MSFT", null)))
    }
  }

  Seq("inner", "left").foreach { joinType =>
    test(s"SPARK-62248: stream-static DataFrame $joinType as-of join") {
      withTradeQuoteViews { input =>
        val trades = spark.table("streaming_trades")
        val quotes = spark.table("static_quotes")
        val joined = trades.joinAsOf(
          quotes, trades("trade_time"), quotes("quote_time"),
          joinExprs = trades("symbol") === quotes("symbol"), joinType = joinType,
          tolerance = null, allowExactMatches = true, direction = "backward"
        ).select(trades("trade_time"), trades("symbol"), trades("quantity"), quotes("bid_price"))
        val unmatched = Row(timestamp("2026-06-29 09:59:59"), "AAPL", 30, null)

        testStream(joined)(
          AddData(input,
            (timestamp("2026-06-29 10:00:05"), "AAPL", 100),
            (timestamp("2026-06-29 10:00:09"), "MSFT", 50),
            (timestamp("2026-06-29 09:59:59"), "AAPL", 30)),
          CheckNewAnswer(Seq(
            Row(timestamp("2026-06-29 10:00:05"), "AAPL", 100, 18010),
            Row(timestamp("2026-06-29 10:00:09"), "MSFT", 50, 42050)) ++
            (if (joinType == "left") Seq(unmatched) else Nil): _*))
      }
    }
  }

  test("SPARK-62248: legacy conf rewrites a stream-static DataFrame as-of join to a subquery") {
    withTradeQuoteViews { _ =>
      Seq(false, true).foreach { legacy =>
        withSQLConf(
            SQLConf.LEGACY_AS_OF_JOIN_REWRITE_STREAMING_LEFT_TO_SUBQUERY.key -> legacy.toString) {
          val trades = spark.table("streaming_trades")
          val quotes = spark.table("static_quotes")
          val joined = trades.joinAsOf(
            quotes, trades("trade_time"), quotes("quote_time"),
            joinExprs = trades("symbol") === quotes("symbol"), joinType = "inner",
            tolerance = null, allowExactMatches = true, direction = "backward")
          val asOfJoin = joined.queryExecution.analyzed.collectFirst { case j: AsOfJoin => j }
          assert(asOfJoin.get.requiresSortMergeAsOfJoin == !legacy)
        }
      }
    }
  }

  private val keepBothUsingColumns = SQLConf.LEGACY_DATAFRAME_AS_OF_JOIN_KEEP_BOTH_USING_COLUMNS.key

  // A stream-static LEFT join of trades with quotes on sym.
  private def joinTradesWithQuotes(input: MemoryStream[(Int, String, Int)]): DataFrame = {
    val trades = input.toDF().toDF("ts", "sym", "qty").asInstanceOf[classic.DataFrame]
    val quotes = Seq((2, "A", 100), (4, "A", 200)).toDF("ts", "sym", "bid")
      .asInstanceOf[classic.DataFrame]
    trades.joinAsOf(
      quotes, trades.col("ts"), quotes.col("ts"), usingColumns = Seq("sym"),
      joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward")
  }

  // Unlike a batch join, a streaming join keeps the key column of both sides on purpose: the
  // state of a stateful operator above it then keeps its schema across the upgrade.
  test("stream-static DataFrame LEFT ASOF join with using columns keeps both key columns") {
    // The legacy flag is for batch joins only.
    Seq("false", "true").foreach { legacy =>
      withSQLConf(keepBothUsingColumns -> legacy) {
        val input = MemoryStream[(Int, String, Int)]
        val joined = joinTradesWithQuotes(input)
        assert(joined.columns.toSeq == Seq("ts", "sym", "qty", "ts", "sym", "bid"))
        testStream(joined)(
          AddData(input, (5, "A", 1), (5, "B", 2)),
          CheckNewAnswer(Row(5, "A", 1, 4, "A", 200), Row(5, "B", 2, null, null, null)))
      }
    }
    // A streaming right side keeps both key columns too.
    val quotes = MemoryStream[(Int, String, Int)].toDF().toDF("ts", "sym", "bid")
      .asInstanceOf[classic.DataFrame]
    val trades = Seq((5, "A", 1)).toDF("ts", "sym", "qty").asInstanceOf[classic.DataFrame]
    val staticStream = trades.joinAsOf(
      quotes, trades.col("ts"), quotes.col("ts"), usingColumns = Seq("sym"),
      joinType = "inner", tolerance = null, allowExactMatches = true, direction = "backward")
    assert(staticStream.columns.toSeq == Seq("ts", "sym", "qty", "ts", "sym", "bid"))
  }

  // Restarts `query` from a copy of a checkpoint resource and checks that the state is used.
  // Spark 4.3.0 wrote these checkpoints with 5 shuffle partitions and the HDFS state store, in
  // two batches: (5, A, 1), (5, B, 2), then (5, A, 1), (6, A, 3). It ran the stream-static join
  // with spark.sql.join.sortMergeAsOfJoin.enabled=true, since it rejects the query without it.
  private def checkRestartOfStreamStaticJoin(
      checkpointResource: String,
      query: DataFrame => DataFrame,
      expected: Row): Unit = {
    val resource = getClass.getResource(s"/structured-streaming/$checkpointResource/").toURI
    withTempDir { checkpoint =>
      // Copy the resource, so the test does not change it.
      Utils.copyDirectory(new File(resource), checkpoint)
      val input = MemoryStream[(Int, String, Int)]
      input.addData((5, "A", 1), (5, "B", 2))
      input.addData((5, "A", 1), (6, "A", 3))
      testStream(query(joinTradesWithQuotes(input)))(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        // The restored state drops (6, A, 3), seen in batch 1, so only the new row comes out.
        AddData(input, (6, "A", 3), (7, "A", 9)),
        CheckNewAnswer(expected),
        StopStream)
    }
  }

  test("stream-static DataFrame ASOF join with using columns, then dropDuplicates(), " +
      "restarts from a Spark 4.3.0 checkpoint") {
    // Its state keys are ts, sym, qty, ts, sym, bid.
    checkRestartOfStreamStaticJoin(
      "checkpoint-version-4.3.0-asof-join-using-columns-dedup",
      _.dropDuplicates(),
      Row(7, "A", 9, 4, "A", 200))
  }

  test("stream-static DataFrame ASOF join with using columns, then withColumn and " +
      "dropDuplicates(), restarts from a Spark 4.3.0 checkpoint") {
    // Its state keys are ts, sym, qty, ts, sym, bid, x.
    checkRestartOfStreamStaticJoin(
      "checkpoint-version-4.3.0-asof-join-using-columns-with-column-dedup",
      _.withColumn("x", lit(1)).dropDuplicates(),
      Row(7, "A", 9, 4, "A", 200, 1))
  }

  // A batch LEFT join of one trade with the quote before it, on sym. Its output is
  // sym, ts, qty, ts, bid, or ts, sym, qty, ts, sym, bid with both key columns.
  private def batchTradeWithQuote(singlePass: Boolean = false): classic.DataFrame = {
    withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_ASOF_JOIN_RESOLUTION.key -> "true") {
      val trades = Seq((5, "A", 1)).toDF("ts", "sym", "qty").asInstanceOf[classic.DataFrame]
      val quotes = Seq((2, "A", 100)).toDF("ts", "sym", "bid").asInstanceOf[classic.DataFrame]
      trades.joinAsOf(
        quotes, trades.col("ts"), quotes.col("ts"), usingColumns = Seq("sym"),
        joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward")
    }
  }

  // Each value of the stream with the batch join, then dropDuplicates() on all columns.
  private def dedupWithBatchJoin(input: MemoryStream[Int], join: DataFrame): DataFrame =
    input.toDF().crossJoin(join).dropDuplicates()

  private def assertKeepBothUsingColumnsInOffsetLog(expected: String): StreamAction =
    Execute { q =>
      val metadata = q.offsetLog.getLatest().get._2.metadataOpt.get
      assert(metadata.conf.get(keepBothUsingColumns).contains(expected))
    }

  private val batchJoinInStreamCheckpoint =
    "checkpoint-version-4.3.0-batch-asof-join-using-columns-in-stream-dedup"

  // Copies a checkpoint resource to `checkpoint`, so the test does not change it.
  private def copyCheckpoint(resourceName: String, checkpoint: File): Unit = {
    val resource = getClass.getResource(s"/structured-streaming/$resourceName/").toURI
    Utils.copyDirectory(new File(resource), checkpoint)
  }

  // Spark 4.3.0 wrote this checkpoint with default configs, 5 shuffle partitions and the HDFS
  // state store, in two batches: 1, 2, then 1, 3. Its state keys are value, ts, sym, qty, ts,
  // sym, bid. Its offset log has no keepBothUsingColumns, so the restart reads true, and the
  // state gets both key columns back. The output keeps the columns of the DataFrame. Fails with
  // STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE if the state keys have one key column, and the offset
  // log check fails if the next restart would not read true again.
  Seq(false, true).foreach { singlePass =>
    test("batch DataFrame ASOF join with using columns in a stream, then dropDuplicates(), " +
        s"restarts from a Spark 4.3.0 checkpoint, single-pass analyzer $singlePass") {
      withTempDir { checkpoint =>
        copyCheckpoint(batchJoinInStreamCheckpoint, checkpoint)
        val input = MemoryStream[Int]
        input.addData(1, 2)
        input.addData(1, 3)
        val join = batchTradeWithQuote(singlePass)
        assert(join.columns.toSeq == Seq("sym", "ts", "qty", "ts", "bid"))
        testStream(dedupWithBatchJoin(input, join))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          // The restored state drops 3, seen in batch 1, so only 4 comes out.
          AddData(input, 3, 4),
          CheckNewAnswer(Row(4, "A", 5, 1, 2, 100)),
          assertKeepBothUsingColumnsInOffsetLog("true"),
          StopStream)
      }
    }
  }

  // Fails if a new query gets both key columns back, or if the restart reads the session value
  // instead of the value in the offset log: then the state keys change and the restart fails.
  test("batch DataFrame ASOF join with using columns in a stream returns one key column " +
      "for a new checkpoint, also after a restart with the legacy config") {
    withTempDir { checkpoint =>
      val input = MemoryStream[Int]
      val df = dedupWithBatchJoin(input, batchTradeWithQuote())
      testStream(df)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(input, 1, 2),
        CheckNewAnswer(Row(1, "A", 5, 1, 2, 100), Row(2, "A", 5, 1, 2, 100)),
        assertKeepBothUsingColumnsInOffsetLog("false"),
        StopStream)
      withSQLConf(keepBothUsingColumns -> "true") {
        testStream(df)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, 1, 3),
          CheckNewAnswer(Row(3, "A", 5, 1, 2, 100)),
          assertKeepBothUsingColumnsInOffsetLog("false"),
          StopStream)
      }
    }
  }

  // The DataFrame is built without the legacy config, so only the query start gives the state
  // both key columns. The last restart, with a DataFrame that has both key columns itself, needs
  // that state. Fails if the start does not give the state both key columns, or if the session
  // value at the start is not pinned, so that a restart without the config gives it one.
  test("batch DataFrame ASOF join with using columns in a stream keeps both key columns " +
      "when the query starts with the legacy config") {
    withTempDir { checkpoint =>
      val input = MemoryStream[Int]
      val df = dedupWithBatchJoin(input, batchTradeWithQuote())
      withSQLConf(keepBothUsingColumns -> "true") {
        testStream(df)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, 1, 2),
          CheckNewAnswer(Row(1, "A", 5, 1, 2, 100), Row(2, "A", 5, 1, 2, 100)),
          assertKeepBothUsingColumnsInOffsetLog("true"),
          StopStream)
      }
      testStream(df)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(input, 1, 3),
        CheckNewAnswer(Row(3, "A", 5, 1, 2, 100)),
        assertKeepBothUsingColumnsInOffsetLog("true"),
        StopStream)
      val bothKeys = withSQLConf(keepBothUsingColumns -> "true") {
        dedupWithBatchJoin(input, batchTradeWithQuote())
      }
      testStream(bothKeys)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(input, 3, 4),
        CheckNewAnswer(Row(4, 5, "A", 1, 2, "A", 100)),
        StopStream)
    }
  }

  // A positional rename written for the old output fails when the DataFrame is built, before
  // the query starts, so the restart cannot help with it. Fails if a join with a streaming side
  // stops taking the old names, if the batch join takes them without the legacy config, or if
  // the query does not restart from the Spark 4.3.0 checkpoint with the config set.
  test("positional toDF rename for the old output after a DataFrame ASOF join with using " +
      "columns in a stream") {
    val names = Seq("ts", "sym", "qty", "ts2", "sym2", "bid")
    // A join with a streaming side keeps both key columns, so the old names fit.
    assert(joinTradesWithQuotes(MemoryStream[(Int, String, Int)]).toDF(names: _*).columns.toSeq ==
      names)
    checkError(
      exception = intercept[AnalysisException] {
        batchTradeWithQuote().toDF(names: _*)
      },
      condition = "ASSIGNMENT_ARITY_MISMATCH",
      sqlState = "42802",
      parameters = Map("numTarget" -> "5", "numExpr" -> "6"))
    withTempDir { checkpoint =>
      copyCheckpoint(batchJoinInStreamCheckpoint, checkpoint)
      val input = MemoryStream[Int]
      input.addData(1, 2)
      input.addData(1, 3)
      val join = withSQLConf(keepBothUsingColumns -> "true") {
        batchTradeWithQuote().toDF(names: _*)
      }
      testStream(dedupWithBatchJoin(input, join))(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(input, 3, 4),
        CheckNewAnswer(Row(4, 5, "A", 1, 2, "A", 100)),
        StopStream)
    }
  }

  // Two chained batch joins on column names: trades with quotes on sym, then with venues on ex.
  // Its output is ex, sym, ts, qty, ts, bid, vts, fee, or ts, sym, ex, qty, ts, sym, bid, vts,
  // ex, fee with both key columns.
  private def chain(): DataFrame = {
    val trades = Seq((5, "A", "X", 1)).toDF("ts", "sym", "ex", "qty")
      .asInstanceOf[classic.DataFrame]
    val quotes = Seq((2, "A", 100)).toDF("ts", "sym", "bid").asInstanceOf[classic.DataFrame]
    val venues = Seq((1, "X", 7)).toDF("vts", "ex", "fee").asInstanceOf[classic.DataFrame]
    val first = trades.joinAsOf(
      quotes, trades.col("ts"), quotes.col("ts"), usingColumns = Seq("sym"),
      joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward")
    first.joinAsOf(
      venues, first.col("qty"), venues.col("vts"), usingColumns = Seq("ex"),
      joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward")
  }

  // Two chained batch joins on column names. The last restart, with a DataFrame where both joins
  // have both key columns themselves, needs a state where both have them. Fails if the start
  // gives both key columns back to only one of the joins.
  test("chained batch DataFrame ASOF joins with using columns in a stream keep both key " +
      "columns when the query starts with the legacy config") {
    withTempDir { checkpoint =>
      val input = MemoryStream[Int]
      val df = dedupWithBatchJoin(input, chain())
      withSQLConf(keepBothUsingColumns -> "true") {
        testStream(df)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, 1, 2),
          CheckNewAnswer(
            Row(1, "X", "A", 5, 1, 2, 100, 1, 7), Row(2, "X", "A", 5, 1, 2, 100, 1, 7)),
          StopStream)
      }
      val bothKeys = withSQLConf(keepBothUsingColumns -> "true") {
        dedupWithBatchJoin(input, chain())
      }
      testStream(bothKeys)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(input, 1, 3),
        CheckNewAnswer(Row(3, 5, "A", "X", 1, 2, "A", 100, 1, "X", 7)),
        StopStream)
    }
  }

  // A union of the join with a plan of one-key width cannot get both key columns back: the two
  // sides of the union would then differ in width. The deduplication makes the start and the
  // restart try, and the union check keeps the plan, so the state has one key column. Fails if
  // the query does not start or restart, loses rows, or if another check keeps the plan.
  test("batch DataFrame ASOF join with using columns in a union with a plan of one-key width " +
      "in a stream, then dropDuplicates(), keeps one key column with the legacy config") {
    withTempDir { checkpoint =>
      val input = MemoryStream[Int]
      val sameWidth = Seq(("B", 1, 1, 1, 1)).toDF("a", "b", "c", "d", "e")
      val df = dedupWithBatchJoin(input, batchTradeWithQuote().union(sameWidth))
      val logs = new LogAppender("the restore of a batch as-of join under a union")
      withLogAppender(logs,
          loggerNames = Seq(classOf[MicroBatchExecution].getName),
          level = Some(Level.WARN)) {
        withSQLConf(keepBothUsingColumns -> "true") {
          testStream(df)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(input, 1),
            CheckNewAnswer(Row(1, "A", 5, 1, 2, 100), Row(1, "B", 1, 1, 1, 1)),
            assertKeepBothUsingColumnsInOffsetLog("true"),
            StopStream)
        }
        testStream(df)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          // The restored state drops 1, seen before the restart.
          AddData(input, 1, 3),
          CheckNewAnswer(Row(3, "A", 5, 1, 2, 100), Row(3, "B", 1, 1, 1, 1)),
          StopStream)
      }
      val reasons = logs.loggingEvents.map(_.getMessage.getFormattedMessage)
        .filter(_.contains("cannot get the key column of both sides back"))
      assert(reasons.length == 2, reasons)
      assert(reasons.forall(_.contains(
        "a join is under a union, INTERSECT, EXCEPT or CTE, which match columns by position")),
        reasons)
    }
  }

  // Two joins on different names give their key columns in different orders, so the union
  // pairs other columns with both key columns than with one. Fails if the restart changes which
  // values the union puts under each name: then the two rows become one.
  test("union of batch DataFrame ASOF joins with different using columns in a stream keeps " +
      "its values with the legacy config") {
    val t = Seq((5, "A", "X", 1)).toDF("ts", "sym", "ex", "qty").asInstanceOf[classic.DataFrame]
    val q = Seq((2, "A", "X", 100)).toDF("ts", "sym", "ex", "bid")
      .asInstanceOf[classic.DataFrame]
    def join(key: String): DataFrame = t.joinAsOf(
      q, t.col("ts"), q.col("ts"), usingColumns = Seq(key), joinType = "left",
      tolerance = null, allowExactMatches = true, direction = "backward")
    val union = join("sym").union(join("ex"))
    assert(union.columns.toSeq == Seq("sym", "ts", "ex", "qty", "ts", "ex", "bid"))
    withTempDir { checkpoint =>
      val input = MemoryStream[Int]
      withSQLConf(keepBothUsingColumns -> "true") {
        testStream(dedupWithBatchJoin(input, union))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, 1),
          CheckNewAnswer(Row(1, "A", 5, "X", 1, 2, "X", 100), Row(1, "X", 5, "A", 1, 2, "A", 100)),
          StopStream)
      }
    }
  }

  // A CTE reference keeps the columns that its body had when it was resolved, and the optimizer
  // matches them to the body by position. Fails if the body gets both key columns: the values
  // then move to other columns or fail to cast.
  test("batch DataFrame ASOF join with using columns in a CTE of a streaming SQL query keeps " +
      "its values with the legacy config") {
    withTempView("asof_batch_join", "asof_stream") {
      batchTradeWithQuote().createOrReplaceTempView("asof_batch_join")
      val input = MemoryStream[Int]
      input.toDF().createOrReplaceTempView("asof_stream")
      val df = sql(
        "WITH c AS (TABLE asof_batch_join) SELECT * FROM asof_stream CROSS JOIN c")
        .dropDuplicates()
      withTempDir { checkpoint =>
        withSQLConf(keepBothUsingColumns -> "true") {
          testStream(df)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(input, 1),
            CheckNewAnswer(Row(1, "A", 5, 1, 2, 100)),
            StopStream)
        }
      }
    }
  }

  // dropDuplicates("sym") keys on every column named sym. The first run builds the DataFrame with
  // the legacy config, so its state has the key columns of both sides, as Spark 4.3 writes it.
  // The restart builds it without the config. Fails with STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE if
  // the restart keys on one sym column only.
  test("batch DataFrame ASOF join with using columns in a stream, then dropDuplicates(sym), " +
      "restarts from a checkpoint with both key columns") {
    withTempDir { checkpoint =>
      val input = MemoryStream[Int]
      def query(): DataFrame = input.toDF().crossJoin(batchTradeWithQuote()).dropDuplicates("sym")
      val bothKeys = withSQLConf(keepBothUsingColumns -> "true") { query() }
      withSQLConf(keepBothUsingColumns -> "true") {
        testStream(bothKeys)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, 1),
          CheckNewAnswer(Row(1, 5, "A", 1, 2, "A", 100)),
          StopStream)
      }
      testStream(query())(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        // The restored state has sym A, so the new row is a duplicate.
        AddData(input, 2),
        CheckNewAnswer(),
        assertKeepBothUsingColumnsInOffsetLog("true"),
        StopStream)
    }
  }

  // Checks before the query runs that `df` has a batch DataFrame join on column names that the
  // query start can give both key columns back to, so a restart test reaches the restore.
  private def assertHasJoinToRestore(df: DataFrame): Unit = {
    val plan = df.queryExecution.analyzed
    assert(plan.exists {
      case j: AsOfJoin => j.fromDataFrameUsingColumns
      case _ => false
    }, plan)
  }

  // Runs `query` built with the legacy config, so that the state has the key columns of both
  // sides, as Spark 4.3 writes it, and the offset log reads true. Then restarts `query` built
  // without the config from that checkpoint.
  private def checkRestartWithBothKeyColumns[T](
      input: MemoryStream[T],
      query: () => DataFrame)(
      firstRun: (Seq[T], Seq[Row]),
      restart: (Seq[T], Seq[Row])): Unit = {
    withTempDir { checkpoint =>
      withSQLConf(keepBothUsingColumns -> "true") {
        testStream(query())(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, firstRun._1: _*),
          CheckNewAnswer(firstRun._2: _*),
          assertKeepBothUsingColumnsInOffsetLog("true"),
          StopStream)
      }
      val df = query()
      assertHasJoinToRestore(df)
      testStream(df)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(input, restart._1: _*),
        CheckNewAnswer(restart._2: _*),
        assertKeepBothUsingColumnsInOffsetLog("true"),
        StopStream)
    }
  }

  // A batch join of trades with the quote before each, on sym, with the DataFrame of its right
  // side. Its output is sym, ts, qty, ts, bid, or ts, sym, qty, ts, sym, bid with both key
  // columns.
  private def tradesWithQuotesAndQuotes(): (classic.DataFrame, classic.DataFrame) = {
    val trades = Seq((5, "A", 1), (5, "B", 2)).toDF("ts", "sym", "qty")
      .asInstanceOf[classic.DataFrame]
    val quotes = Seq((2, "A", 100), (3, "B", 200)).toDF("ts", "sym", "bid")
      .asInstanceOf[classic.DataFrame]
    (trades.joinAsOf(
      quotes, trades.col("ts"), quotes.col("ts"), usingColumns = Seq("sym"),
      joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward"),
      quotes)
  }

  // A filter that names the key of the right side through the DataFrame of that side, as Spark
  // 4.3 code wrote it, since sym alone was ambiguous there, does not stop the key columns. Fails
  // with STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE if the restart keeps one key column.
  test("batch DataFrame ASOF join with using columns in a stream, filtered on the right key " +
      "through its DataFrame, then dropDuplicates(), restarts with both key columns") {
    val input = MemoryStream[Int]
    checkRestartWithBothKeyColumns(input, () => {
      val (join, quotes) = tradesWithQuotesAndQuotes()
      dedupWithBatchJoin(input, join.where(quotes("sym") === "A"))
    })(
      (Seq(1, 2), Seq(Row(1, 5, "A", 1, 2, "A", 100), Row(2, 5, "A", 1, 2, "A", 100))),
      // The restored state drops 2, seen before the restart.
      (Seq(2, 3), Seq(Row(3, "A", 5, 1, 2, 100))))
  }

  // So does the condition of a stream-static join that names it. Fails with
  // STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE if the restart keeps one key column.
  test("stream-static join on the right key of a batch DataFrame ASOF join with using columns, " +
      "named through its DataFrame, then dropDuplicates(), restarts with both key columns") {
    val input = MemoryStream[String]
    checkRestartWithBothKeyColumns(input, () => {
      val (join, quotes) = tradesWithQuotesAndQuotes()
      val stream = input.toDF()
      stream.join(join, stream("value") === quotes("sym")).dropDuplicates()
    })(
      (Seq("A"), Seq(Row("A", 5, "A", 1, 2, "A", 100))),
      // The restored state drops A, seen before the restart.
      (Seq("A", "B"), Seq(Row("B", "B", 5, 2, 3, 200))))
  }

  // dropDuplicatesWithinWatermark keys its state on the columns of its input, as dropDuplicates
  // does. Fails with STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE if the restart keeps one key column.
  test("batch DataFrame ASOF join with using columns in a stream, then " +
      "dropDuplicatesWithinWatermark(), restarts with both key columns") {
    val input = MemoryStream[Int]
    checkRestartWithBothKeyColumns(input, () =>
      input.toDF()
        .withColumn("eventTime", timestamp_seconds($"value"))
        .withWatermark("eventTime", "10 seconds")
        .crossJoin(batchTradeWithQuote())
        .dropDuplicatesWithinWatermark())(
      (Seq(1, 2), Seq(
        Row(1, new Timestamp(1000), 5, "A", 1, 2, "A", 100),
        Row(2, new Timestamp(2000), 5, "A", 1, 2, "A", 100))),
      // The restored state drops 2, seen before the restart.
      (Seq(2, 3), Seq(Row(3, new Timestamp(3000), "A", 5, 1, 2, 100))))
  }

  // Only the join whose key columns the deduplication keeps gets them back. A select of the user
  // keeps the key columns of the other join from it, so that join keeps its plan, and a cache of
  // it is read. Fails if a batch of the restarted query reads the cached join without the cache,
  // or with STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE if the state loses its schema.
  test("cached batch DataFrame ASOF join with using columns in a stream that no deduplication " +
      "needs reads its cache after a restart that restores another join") {
    def other(): classic.DataFrame = {
      val trades = Seq((6, "B", 2)).toDF("ts", "sym", "qty").asInstanceOf[classic.DataFrame]
      val quotes = Seq((3, "B", 200)).toDF("ts", "sym", "bid").asInstanceOf[classic.DataFrame]
      trades.joinAsOf(
        quotes, trades.col("ts"), quotes.col("ts"), usingColumns = Seq("sym"),
        joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward")
    }
    val input = MemoryStream[Int]
    def query(b: DataFrame): DataFrame =
      dedupWithBatchJoin(input, batchTradeWithQuote().crossJoin(b.select("qty", "bid")))
    withTempDir { checkpoint =>
      withSQLConf(keepBothUsingColumns -> "true") {
        testStream(query(other()))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, 1),
          CheckNewAnswer(Row(1, 5, "A", 1, 2, "A", 100, 2, 200)),
          assertKeepBothUsingColumnsInOffsetLog("true"),
          StopStream)
      }
      val b = other().cache()
      try {
        assert(spark.sharedState.cacheManager.lookupCachedData(b).isDefined)
        val df = query(b)
        assertHasJoinToRestore(df)
        testStream(df)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          // The restored state drops 1, seen before the restart.
          AddData(input, 1, 3),
          CheckNewAnswer(Row(3, "A", 5, 1, 2, 100, 2, 200)),
          assertStaticSideReadsCache,
          StopStream)
      } finally {
        b.unpersist()
      }
    }
  }

  // With the sort-merge as-of join, a cache of a SQL ASOF JOIN USING serves the same batch
  // DataFrame join on column names. The restart finds the joins to restore before any cache is
  // read, so it still gives both key columns back, and the restored join does not read that
  // cache of one key column. Fails with STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE if the cache hides
  // the join from the restore, and fails if a batch reads the cache.
  test("cached SQL ASOF JOIN USING of a batch DataFrame ASOF join with using columns in a " +
      "stream, then dropDuplicates(), restarts with both key columns") {
    withSQLConf(
        SQLConf.SORT_MERGE_AS_OF_JOIN_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      withTempView("trades", "quotes") {
        val trades = Seq((5, "A", 1)).toDF("ts", "sym", "qty").asInstanceOf[classic.DataFrame]
        val quotes = Seq((2, "A", 100)).toDF("ts", "sym", "bid").asInstanceOf[classic.DataFrame]
        trades.createOrReplaceTempView("trades")
        quotes.createOrReplaceTempView("quotes")
        def join(): DataFrame = trades.joinAsOf(
          quotes, trades.col("ts"), quotes.col("ts"), usingColumns = Seq("sym"),
          joinType = "left", tolerance = null, allowExactMatches = true, direction = "backward")
        val input = MemoryStream[Int]
        withTempDir { checkpoint =>
          withSQLConf(keepBothUsingColumns -> "true") {
            testStream(dedupWithBatchJoin(input, join()))(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(input, 1),
              CheckNewAnswer(Row(1, 5, "A", 1, 2, "A", 100)),
              StopStream)
          }
          val sqlJoin = sql(
            "SELECT * FROM trades LEFT ASOF JOIN quotes " +
              "MATCH_CONDITION (trades.ts >= quotes.ts) USING (sym)").cache()
          try {
            assert(spark.sharedState.cacheManager.lookupCachedData(join()).isDefined)
            val df = dedupWithBatchJoin(input, join())
            assertHasJoinToRestore(df)
            testStream(df)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              // The restored state drops 1, seen before the restart.
              AddData(input, 1, 3),
              CheckNewAnswer(Row(3, "A", 5, 1, 2, 100)),
              AssertOnQuery { q =>
                val plan = q.lastExecution.executedPlan
                assert(find(plan)(_.isInstanceOf[InMemoryTableScanExec]).isEmpty, plan)
                true
              },
              StopStream)
          } finally {
            sqlJoin.unpersist()
          }
        }
      }
    }
  }

  // dropDuplicates("sym") keys on the sym columns, which are keys of the lower join only. The
  // upper join lists the output of the lower one with one key column, so it gets both key
  // columns back too. Fails with STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE if the restart keys on
  // one sym column only.
  test("chained batch DataFrame ASOF joins with using columns in a stream, then " +
      "dropDuplicates(sym), restart with both key columns of the lower join") {
    val input = MemoryStream[Int]
    checkRestartWithBothKeyColumns(input, () =>
      input.toDF().crossJoin(chain()).dropDuplicates("sym"))(
      (Seq(1), Seq(Row(1, 5, "A", "X", 1, 2, "A", 100, 1, "X", 7))),
      // The restored state has sym A, so the new row is a duplicate.
      (Seq(2), Nil))
  }

  // The legacy config only gives the old output to a query whose checkpoint has it. A new
  // checkpoint keeps one key column, so a DataFrame built with the config, which has both key
  // columns itself, does not fit its state. Fails if this is no longer so: then the config
  // doc and the migration guide need a change.
  test("batch DataFrame ASOF join with using columns in a stream: a new checkpoint does not " +
      "take a DataFrame built with the legacy config") {
    withTempDir { checkpoint =>
      val input = MemoryStream[Int]
      testStream(dedupWithBatchJoin(input, batchTradeWithQuote()))(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(input, 1, 2),
        CheckNewAnswer(Row(1, "A", 5, 1, 2, 100), Row(2, "A", 5, 1, 2, 100)),
        StopStream)
      val bothKeys = withSQLConf(keepBothUsingColumns -> "true") {
        dedupWithBatchJoin(input, batchTradeWithQuote())
      }
      val e = intercept[StreamingQueryException] {
        testStream(bothKeys)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, 1, 3),
          CheckNewAnswer(Row(3, 5, "A", 1, 2, "A", 100)))
      }
      checkError(
        e.getCause.asInstanceOf[SparkUnsupportedOperationException],
        condition = "STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE",
        sqlState = Some("XXKST"),
        parameters = Map("storedKeySchema" -> ".*", "newKeySchema" -> ".*"),
        matchPVals = true)
    }
  }

  // withColumn lists the one-key output of the join, so the restart cannot give its state both
  // key columns back. Fails if this case does not fail loudly, or if the advice in the migration
  // guide (set the config before building the DataFrame) does not make the query restart.
  test("batch DataFrame ASOF join with using columns in a stream, then withColumn and " +
      "dropDuplicates(), needs the legacy config when the DataFrame is built") {
    withTempDir { checkpoint =>
      val input = MemoryStream[Int]
      def query(): DataFrame =
        input.toDF().crossJoin(batchTradeWithQuote()).withColumn("x", lit(1)).dropDuplicates()
      // Writes state keys with both key columns, as Spark 4.3 does.
      withSQLConf(keepBothUsingColumns -> "true") {
        testStream(query())(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, 1, 2),
          CheckNewAnswer(Row(1, 5, "A", 1, 2, "A", 100, 1), Row(2, 5, "A", 1, 2, "A", 100, 1)),
          StopStream)
      }
      val e = intercept[StreamingQueryException] {
        testStream(query())(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, 1, 3),
          CheckNewAnswer(Row(3, 5, "A", 1, 2, "A", 100, 1)))
      }
      checkError(
        e.getCause.asInstanceOf[SparkUnsupportedOperationException],
        condition = "STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE",
        sqlState = Some("XXKST"),
        parameters = Map("storedKeySchema" -> ".*", "newKeySchema" -> ".*"),
        matchPVals = true)
      val withConfig = withSQLConf(keepBothUsingColumns -> "true") { query() }
      testStream(withConfig)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(input, 4),
        CheckNewAnswer(Row(3, 5, "A", 1, 2, "A", 100, 1), Row(4, 5, "A", 1, 2, "A", 100, 1)),
        StopStream)
    }
  }

  // A regular join on column names lists the one-key output of the batch join, so the restart
  // cannot give its state both key columns back. Fails if this case does not fail loudly, as the
  // migration guides say, or if their advice (set the config before building the DataFrame)
  // does not make the query restart.
  test("batch DataFrame ASOF join with using columns in a stream, then a join on column names " +
      "and dropDuplicates(), needs the legacy config when the DataFrame is built") {
    withTempDir { checkpoint =>
      val input = MemoryStream[Int]
      def query(): DataFrame = input.toDF().toDF("qty")
        .join(batchTradeWithQuote(), Seq("qty"), "left").dropDuplicates()
      // Writes state keys with both key columns, as Spark 4.3 does.
      withSQLConf(keepBothUsingColumns -> "true") {
        testStream(query())(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, 1, 2),
          CheckNewAnswer(Row(1, 5, "A", 2, "A", 100), Row(2, null, null, null, null, null)),
          assertKeepBothUsingColumnsInOffsetLog("true"),
          StopStream)
      }
      val e = intercept[StreamingQueryException] {
        testStream(query())(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(input, 1, 3),
          CheckNewAnswer(Row(3, null, null, null, null)))
      }
      checkError(
        e.getCause.asInstanceOf[SparkUnsupportedOperationException],
        condition = "STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE",
        sqlState = Some("XXKST"),
        parameters = Map("storedKeySchema" -> ".*", "newKeySchema" -> ".*"),
        matchPVals = true)
      val withConfig = withSQLConf(keepBothUsingColumns -> "true") { query() }
      testStream(withConfig)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(input, 4),
        CheckNewAnswer(Row(3, null, null, null, null, null), Row(4, null, null, null, null, null)),
        StopStream)
    }
  }

  // Also looks into the query stages of adaptive execution, which a batch without state uses.
  private def assertStaticSideReadsCache: StreamAction = AssertOnQuery { q =>
    q.processAllAvailable()
    val plan = q.lastExecution.executedPlan
    assert(find(plan)(_.isInstanceOf[InMemoryTableScanExec]).isDefined, plan)
    true
  }

  // The state of these queries has no key column of the cached batch join, so a restart from a
  // checkpoint of an earlier version keeps their plan. The first run starts with the legacy
  // config, so the offset log reads true, as for a checkpoint written before the config. Fails
  // if a batch of the restarted query reads the static side without the cache, or if the rows
  // change.
  Seq(
    ("no state", (df: DataFrame) => df, OutputMode.Append(),
      Seq(Row(1, "A", 5, 1, 2, 100)), Seq(Row(1, "A", 5, 1, 2, 100), Row(3, "A", 5, 1, 2, 100))),
    ("an aggregation", (df: DataFrame) => df.groupBy("value").count(), OutputMode.Update(),
      Seq(Row(1, 1)), Seq(Row(1, 2), Row(3, 1)))
  ).foreach { case (state, query, outputMode, firstRows, restartRows) =>
    test("stream-static join with a cached batch DataFrame ASOF join with using columns reads " +
        s"the cache after a restart with the legacy config, $state") {
      val join = batchTradeWithQuote().cache()
      try {
        // The batch join is one the restore gives both key columns back to, and it is cached.
        assert(join.queryExecution.analyzed.exists {
          case j: AsOfJoin => j.fromDataFrameUsingColumns
          case _ => false
        })
        assert(spark.sharedState.cacheManager.lookupCachedData(join).isDefined)
        withTempDir { checkpoint =>
          val input = MemoryStream[Int]
          val df = query(input.toDF().crossJoin(join))
          withSQLConf(keepBothUsingColumns -> "true") {
            testStream(df, outputMode)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(input, 1),
              CheckNewAnswer(firstRows: _*),
              assertKeepBothUsingColumnsInOffsetLog("true"),
              StopStream)
          }
          testStream(df, outputMode)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(input, 1, 3),
            CheckNewAnswer(restartRows: _*),
            assertStaticSideReadsCache,
            assertKeepBothUsingColumnsInOffsetLog("true"),
            StopStream)
        }
      } finally {
        join.unpersist()
      }
    }
  }

  // foreachBatch gets the columns of the DataFrame, also when the state has both key columns.
  // Its session has the value of the legacy config in the checkpoint, so a DataFrame join on
  // column names that it runs returns both key columns for a Spark 4.3.0 checkpoint, as in Spark
  // 4.3, and one for a new checkpoint. Fails with UNSUPPORTED_DESERIALIZER if foreachBatch gets
  // more columns than the DataFrame has, and fails if the session value changes.
  test("foreachBatch of a query with a batch DataFrame ASOF join with using columns sees " +
      "the value of the legacy config in the checkpoint") {
    def run(
        checkpoint: File,
        input: MemoryStream[Int],
        newValues: Int*): (Seq[String], String, Seq[String]) = {
      var seen: Option[(Seq[String], String, Seq[String])] = None
      val query = dedupWithBatchJoin(input, batchTradeWithQuote()).writeStream
        .option("checkpointLocation", checkpoint.getCanonicalPath)
        .foreachBatch { (batch: DataFrame, _: Long) =>
          // Reads every partition, so the state store of each one commits.
          batch.collect()
          val session = batch.sparkSession
          val trades = session.range(1).selectExpr("5 AS ts", "'A' AS sym", "1 AS qty")
            .asInstanceOf[classic.DataFrame]
          val quotes = session.range(1).selectExpr("2 AS ts", "'A' AS sym", "100 AS bid")
            .asInstanceOf[classic.DataFrame]
          val join = trades.joinAsOf(
            quotes, trades.col("ts"), quotes.col("ts"), usingColumns = Seq("sym"),
            joinType = "left", tolerance = null, allowExactMatches = true,
            direction = "backward")
          seen = Some(
            (batch.columns.toSeq, session.conf.get(keepBothUsingColumns), join.columns.toSeq))
        }
        .start()
      try {
        input.addData(newValues: _*)
        query.processAllAvailable()
      } finally {
        query.stop()
      }
      seen.get
    }
    withTempDir { checkpoint =>
      copyCheckpoint(batchJoinInStreamCheckpoint, checkpoint)
      val input = MemoryStream[Int]
      input.addData(1, 2)
      input.addData(1, 3)
      assert(run(checkpoint, input, 3, 4) == (
        Seq("value", "sym", "ts", "qty", "ts", "bid"),
        "true",
        Seq("ts", "sym", "qty", "ts", "sym", "bid")))
    }
    withTempDir { checkpoint =>
      assert(run(checkpoint, MemoryStream[Int], 1, 2) == (
        Seq("value", "sym", "ts", "qty", "ts", "bid"),
        "false",
        Seq("sym", "ts", "qty", "ts", "bid")))
    }
  }

  Seq("INNER", "LEFT").foreach { joinType =>
    Seq(false, true).foreach { isLeftStreaming =>
      val inputType = if (isLeftStreaming) "stream-stream" else "static-stream"

      test(s"$inputType $joinType ASOF join is not supported") {
        withTempView("trades", "quotes") {
          val quotesInput = MemoryStream[(Timestamp, String, Int)]
          quotesInput.toDF().toDF("quote_time", "symbol", "bid_price")
            .createOrReplaceTempView("quotes")

          if (isLeftStreaming) {
            val tradesInput = MemoryStream[(Timestamp, String, Int)]
            tradesInput.toDF().toDF("trade_time", "symbol", "quantity")
              .createOrReplaceTempView("trades")
          } else {
            Seq((timestamp("2026-06-29 10:00:05"), "AAPL", 100))
              .toDF("trade_time", "symbol", "quantity")
              .createOrReplaceTempView("trades")
          }

          val joined = sql(
            s"""
               |SELECT t.trade_time, t.symbol, t.quantity, q.bid_price
               |FROM trades t $joinType ASOF JOIN quotes q
               |  MATCH_CONDITION (t.trade_time >= q.quote_time)
               |  ON t.symbol = q.symbol
               |""".stripMargin)
          val error = intercept[AnalysisException] {
            joined.writeStream.format("noop").start()
          }
          assert(error.getMessage.contains(
            "ASOF join with a streaming DataFrame/Dataset on the right is not supported"))
        }
      }
    }
  }
}
