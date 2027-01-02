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

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.time.LocalDateTime

import org.apache.spark.TestUtils.assertSpilled
import org.apache.spark.sql.catalyst.analysis.WindowResolution
import org.apache.spark.sql.catalyst.expressions.{AggregateWindowFunction, Ascending, Attribute, AttributeReference, CodegenObjectFactoryMode, CurrentRow, InterpolateBFill, InterpolateFFill, InterpolateFunction, Rand, RowFrame, SortOrder, SpecifiedWindowFrame, UnboundedFollowing, UnboundedPreceding, UnspecifiedFrame, WindowExpression, WindowSpecDefinition}
import org.apache.spark.sql.catalyst.plans.logical.{Window => LogicalWindow, WindowGroupLimit}
import org.apache.spark.sql.catalyst.util.LinearInterpolation
import org.apache.spark.sql.errors.QueryErrorsBase
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{call_function, col, expr}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DecimalType, DoubleType, IntegerType, LongType, StructField, StructType, TimestampNTZType}

class InterpolateFunctionsSuite extends QueryTest with SharedSparkSession with QueryErrorsBase {

  private val functions = Seq("interpolate_ffill", "interpolate_bfill", "interpolate_linear")

  // In time order. p1 has a NULL value before its first value, two NULL values between two values
  // and a NULL value after its last value. p2 has a row with a NULL ts, which keeps its value and
  // fills no other row.
  private val readings =
    """SELECT * FROM VALUES
      |  ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', NULL),
      |  ('p1', TIMESTAMP_NTZ '2026-01-01 00:15:00', 90),
      |  ('p1', TIMESTAMP_NTZ '2026-01-01 00:30:00', NULL),
      |  ('p1', TIMESTAMP_NTZ '2026-01-01 00:45:00', NULL),
      |  ('p1', TIMESTAMP_NTZ '2026-01-01 01:00:00', 75),
      |  ('p1', TIMESTAMP_NTZ '2026-01-01 01:15:00', NULL),
      |  ('p2', NULL, 20),
      |  ('p2', TIMESTAMP_NTZ '2026-01-01 00:00:00', NULL),
      |  ('p2', TIMESTAMP_NTZ '2026-01-01 00:15:00', 10)
      |  AS t(p, ts, v)""".stripMargin

  private def ts(minutes: Int): LocalDateTime =
    LocalDateTime.of(2026, 1, 1, 0, 0).plusMinutes(minutes)

  /** Runs `f` with the INTERPOLATE functions on and the temporary view `readings`. */
  private def withReadings(f: => Unit): Unit =
    withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true") {
      withTempView("readings") {
        sql(readings).createOrReplaceTempView("readings")
        f
      }
    }

  private def quoted(text: String): String = "\"" + text + "\""

  // The frame that the analyzer gives each INTERPOLATE call, as it shows in a column name. FFILL
  // is a running aggregate, BFILL and LINEAR read the whole partition.
  private val runningFrame = "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"
  private val wholePartition = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
  private def frameOf(function: String): String =
    if (function == "interpolate_ffill") runningFrame else wholePartition
  private def frameSql(function: String): String = s" ${frameOf(function)})"

  private def checkAnalysisError(
      sqlText: String,
      condition: String,
      sqlState: String,
      parameters: Map[String, String],
      fragment: String = ""): Unit = {
    val start = sqlText.indexOf(fragment)
    checkError(
      exception = intercept[AnalysisException](sql(sqlText).collect()),
      condition = condition,
      sqlState = Some(sqlState),
      parameters = parameters,
      queryContext = if (fragment.isEmpty) Array.empty else {
        Array(ExpectedContext(fragment, start, start + fragment.length - 1))
      })
  }

  test("FFILL and BFILL fill a NULL value from the nearest rows with a value") {
    withReadings {
      checkAnswer(
        sql("""SELECT p, ts, v,
              |  interpolate_ffill(v) OVER (PARTITION BY p ORDER BY ts),
              |  interpolate_bfill(v) OVER (PARTITION BY p ORDER BY ts)
              |FROM readings""".stripMargin),
        Seq(
          Row("p1", ts(0), null, null, 90),
          Row("p1", ts(15), 90, 90, 90),
          Row("p1", ts(30), null, 90, 75),
          Row("p1", ts(45), null, 90, 75),
          Row("p1", ts(60), 75, 75, 75),
          Row("p1", ts(75), null, 75, null),
          // A row with a NULL ORDER BY value keeps its value and does not fill the 00:00 row.
          Row("p2", null, 20, 20, 20),
          Row("p2", ts(0), null, null, 10),
          Row("p2", ts(15), 10, 10, 10)))
    }
  }

  test("DESC swaps before and after, NULLS FIRST and NULLS LAST change nothing") {
    withReadings {
      def fills(order: String): DataFrame = sql(
        s"""SELECT p, ts, interpolate_ffill(v) OVER (PARTITION BY p ORDER BY $order),
           |  interpolate_bfill(v) OVER (PARTITION BY p ORDER BY $order)
           |FROM readings""".stripMargin)
      val asc = fills("ts").collect()
      val swapped = asc.map(r => Row(r.get(0), r.get(1), r.get(3), r.get(2))).toSeq
      checkAnswer(fills("ts DESC"), swapped)
      checkAnswer(fills("ts DESC NULLS FIRST"), swapped)
      checkAnswer(fills("ts ASC NULLS LAST"), asc.toSeq)
    }
  }

  test("a TIMESTAMP, a TIMESTAMP_NTZ and a DATE ORDER BY give the same fills") {
    withReadings {
      def fills(order: String): DataFrame = sql(
        s"""SELECT p, v, interpolate_ffill(v) OVER (PARTITION BY p ORDER BY $order),
           |  interpolate_bfill(v) OVER (PARTITION BY p ORDER BY $order)
           |FROM readings""".stripMargin)
      val expected = fills("ts").collect().toSeq
      checkAnswer(fills("CAST(ts AS TIMESTAMP)"), expected)
      // One day for each 15 minutes keeps the order.
      checkAnswer(fills(
        "date_add(DATE '2026-01-01', CAST(timestampdiff(MINUTE, TIMESTAMP_NTZ '2026-01-01', ts) " +
          "/ 15 AS INT))"), expected)
    }
  }

  test("a constant ORDER BY, and a partition with only NULL ORDER BY values") {
    withReadings {
      def fills(order: String, from: String = "readings"): DataFrame = sql(
        s"""SELECT p, ts, v, interpolate_ffill(v) OVER (PARTITION BY p ORDER BY $order) AS f,
           |  interpolate_bfill(v) OVER (PARTITION BY p ORDER BY $order) AS b,
           |  interpolate_linear(v) OVER (PARTITION BY p ORDER BY $order) AS l
           |FROM $from""".stripMargin)
      // No row has a non-NULL ORDER BY value, so every row keeps its value.
      val kept = sql("SELECT p, ts, v, v, v, v FROM readings").collect().toSeq
      checkAnswer(fills("CAST(NULL AS DATE)"), kept)
      // Only the rows of p2 have no ORDER BY value.
      checkAnswer(fills("IF(p = 'p2', NULL, ts)"),
        fills("ts").where("p = 'p1'").collect().toSeq ++ kept.filter(_.getString(0) == "p2"))
      // All rows have the same ORDER BY value, so a NULL value takes the value of a row above or
      // below it. Here 90 is the only value of p1 and p2 has none, so LINEAR, which needs a value
      // on both sides, is NULL for every NULL value.
      checkAnswer(
        fills("DATE '2026-01-01'", "readings WHERE v IS NULL OR v = 90")
          .selectExpr("p", "ts", "coalesce(f, b)", "l <=> IF(b IS NULL, NULL, f)"),
        Seq(0, 15, 30, 45, 75).map(m => Row("p1", ts(m), 90, true)) :+
          Row("p2", ts(0), null, true))
    }
  }

  test("a named window, the column name and the analyzed call") {
    withReadings {
      val df = sql(
        """SELECT interpolate_ffill(v) OVER w, interpolate_bfill(v) OVER (ORDER BY ts DESC)
          |FROM readings WHERE p = 'p1' WINDOW w AS (PARTITION BY p ORDER BY ts)""".stripMargin)
      // An unaliased call is named like every other window call, with its frame.
      assert(df.columns.toSeq == Seq(
        "interpolate_ffill(v) OVER (PARTITION BY p ORDER BY ts ASC NULLS FIRST" +
          frameSql("interpolate_ffill"),
        "interpolate_bfill(v) OVER (ORDER BY ts DESC NULLS LAST" +
          frameSql("interpolate_bfill")))
      checkAnswer(df.select(df.columns.head), Seq(null, 90, 90, 90, 75, 75).map(Row(_)))
      // A DataFrame call and a call inside another expression show the same call text.
      val call = "interpolate_ffill(v) OVER (PARTITION BY p ORDER BY ts)"
      val name = "interpolate_ffill(v) OVER (PARTITION BY p ORDER BY ts ASC NULLS FIRST" +
        frameSql("interpolate_ffill")
      assert(spark.table("readings").select(expr(call)).columns.toSeq == Seq(name))
      assert(sql(s"SELECT coalesce($call, 0) FROM readings").columns.toSeq ==
        Seq(s"coalesce($name, 0)"))
      // The function holds the ORDER BY expression, and the window has the frame of the function.
      // FFILL is a running aggregate, BFILL reads the whole partition. The two calls have
      // different window specs, so they are in two window operators.
      val windows = df.queryExecution.analyzed.collect { case w: LogicalWindow => w }
      assert(windows.length == 2)
      val calls = windows.flatMap(_.windowExpressions).flatMap(_.collect {
        case w @ WindowExpression(f: InterpolateFunction, _) => (f, w.windowSpec)
      })
      assert(calls.length == 2)
      calls.foreach { case (f, spec) =>
        assert(f.order.collect { case a: Attribute => a.name } == Seq("ts"))
        assert(f.isInstanceOf[AggregateWindowFunction] == f.isInstanceOf[InterpolateFFill])
        assert(spec.frameSpecification == SpecifiedWindowFrame(RowFrame, UnboundedPreceding,
          if (f.isInstanceOf[InterpolateFFill]) CurrentRow else UnboundedFollowing))
      }
      assert(calls.map(_._1.prettyName).sorted == Seq("interpolate_bfill", "interpolate_ffill"))
    }
  }

  test("a permanent view needs an alias for an unaliased call, as for LAG") {
    withReadings {
      withTable("t") {
        sql("CREATE TABLE t USING parquet AS SELECT * FROM readings")
        // The column name of each unaliased call, which the error names.
        val names = Seq("interpolate_ffill", "interpolate_bfill").map { f =>
          f -> s"$f(v) OVER (PARTITION BY p ORDER BY ts ASC NULLS FIRST${frameSql(f)}"
        }.toMap + ("lag" -> ("lag(v, 1, NULL) OVER (PARTITION BY p ORDER BY ts ASC NULLS FIRST " +
          "ROWS BETWEEN -1 FOLLOWING AND -1 FOLLOWING)"))
        Seq("interpolate_ffill", "interpolate_bfill", "lag").foreach { f =>
          withView("v1") {
            val call = s"$f(v) OVER (PARTITION BY p ORDER BY ts)"
            checkError(
              exception = intercept[AnalysisException](
                sql(s"CREATE VIEW v1 AS SELECT p, ts, $call FROM t")),
              condition = "CREATE_PERMANENT_VIEW_WITHOUT_ALIAS",
              sqlState = Some("0A000"),
              parameters = Map("name" -> toSQLId(Seq("spark_catalog", "default", "v1")),
                "attr" -> quoted(names(f))))
            sql(s"CREATE VIEW v1 AS SELECT p, ts, $call AS f FROM t")
            checkAnswer(sql("SELECT * FROM v1"), sql(s"SELECT p, ts, $call FROM t"))
          }
        }
      }
      // A temporary view over an unaliased call needs no alias and keeps the generated name.
      withTempView("tv") {
        sql("CREATE TEMPORARY VIEW tv AS SELECT ts, " +
          "interpolate_ffill(v) OVER (PARTITION BY p ORDER BY ts) FROM readings")
        assert(spark.table("tv").columns.toSeq == Seq("ts",
          "interpolate_ffill(v) OVER (PARTITION BY p ORDER BY ts ASC NULLS FIRST" +
            frameSql("interpolate_ffill")))
      }
    }
  }

  test("INTERPOLATE calls in one window operator with other window functions") {
    withReadings {
      val w = "PARTITION BY p ORDER BY ts"
      val calls = Seq(s"lag(v) OVER ($w)", s"sum(v) OVER ($w)") ++
        functions.map(f => s"$f(v) OVER ($w)")
      val mixed = sql(s"SELECT p, ts, v, ${calls.mkString(", ")} FROM readings")
      assert(mixed.queryExecution.analyzed.collect { case w: LogicalWindow => w }.length == 1)
      // Each call computed in its own query. The pair of p and ts is unique in readings.
      val singles = calls.map { call =>
        sql(s"SELECT p, ts, $call FROM readings").collect()
          .map(r => (r.get(0), r.get(1)) -> r.get(2)).toMap
      }
      checkAnswer(mixed, sql("SELECT p, ts, v FROM readings").collect().toSeq.map { r =>
        Row.fromSeq(r.toSeq ++ singles.map(_((r.get(0), r.get(1)))))
      })
    }
  }

  test("FFILL and BFILL take a value of every type, also a TIMESTAMP(9) value") {
    withSQLConf(
        SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true",
        SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      withTempView("source") {
        // Unique times, so every fill has one right value. A NULL time every 10 rows, on some rows
        // with a value and on some rows without one.
        sql("""SELECT CAST(id % 3 AS INT) AS p,
              |  IF(id % 10 = 6, NULL, timestamp_seconds(id)) AS ts,
              |  IF(id % 4 = 0, CAST(id AS INT), NULL) AS x
              |FROM range(0, 200, 1, 3)""".stripMargin).createOrReplaceTempView("source")
        // (the value made from x, keeping NULL as NULL, and how to compare it)
        val types: Seq[(String => String, String => String)] = Seq(
          (x => x, r => r),
          (x => s"CAST($x AS BIGINT) * 10000000000", r => r),
          (x => s"IF($x % 8 = 0, CAST('NaN' AS DOUBLE), $x / 7.0D)", r => s"CAST($r AS STRING)"),
          (x => s"CAST($x / 3 AS DECIMAL(38, 10))", r => r),
          (x => s"concat('a', $x)", r => r),
          (x => s"CAST(CAST($x AS STRING) AS BINARY)", r => s"hex($r)"),
          (x => s"$x % 8 = 0", r => r),
          (x => s"date_add(DATE '2026-01-01', $x)", r => r),
          (x => s"timestamp_seconds($x)", r => r),
          (x => s"CAST(timestamp_seconds($x) AS TIMESTAMP_NTZ(9))", r => s"CAST($r AS STRING)"),
          (x => s"make_interval(0, 0, 0, $x, 0, 0, 0)", r => s"CAST($r AS STRING)"),
          (x => s"IF($x IS NULL, NULL, named_struct('a', $x, 'b', array($x)))",
            r => s"to_json($r)"),
          (x => s"IF($x IS NULL, NULL, map('k', $x))", r => s"to_json($r)"),
          (x => s"parse_json(CAST($x AS STRING))", r => s"to_json($r)"),
          (x => s"CAST($x AS STRING) COLLATE UTF8_LCASE", r => s"collation($r) || $r"))
        val w = "OVER (PARTITION BY p ORDER BY ts)"
        def checkFills(value: String => String, show: String => String, clue: String): Unit = {
          // A fill of the value is the value of the fill of x.
          val rows = sql(
            s"""SELECT ${show(s"interpolate_ffill(${value("x")}) $w")},
               |  ${show(value(s"interpolate_ffill(x) $w"))},
               |  ${show(s"interpolate_bfill(${value("x")}) $w")},
               |  ${show(value(s"interpolate_bfill(x) $w"))}
               |FROM source""".stripMargin).collect()
          assert(rows.length == 200)
          rows.foreach { r =>
            assert(r.get(0) == r.get(1) && r.get(2) == r.get(3), s"$clue: $r")
          }
          assert(rows.count(!_.isNullAt(0)) > 50, clue)
        }
        // FFILL runs as an aggregate and BFILL in the INTERPOLATE frame, with and without code
        // generation. Each partition has more than 60 rows, so the small thresholds spill it. The
        // rows of a spilled partition share one buffer, so a kept value must be a copy.
        val modes = Seq(CodegenObjectFactoryMode.FALLBACK, CodegenObjectFactoryMode.NO_CODEGEN)
        for (mode <- modes; (value, show) <- types) {
          val clue = s"${value("x")}, $mode"
          withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString) {
            checkFills(value, show, clue)
            withSQLConf(
                SQLConf.WINDOW_EXEC_BUFFER_IN_MEMORY_THRESHOLD.key -> "4",
                SQLConf.WINDOW_EXEC_BUFFER_SPILL_THRESHOLD.key -> "16") {
              assertSpilled(sparkContext, clue) {
                checkFills(value, show, s"$clue, spilled")
              }
            }
          }
        }
        checkAnswer(
          sql(s"SELECT interpolate_ffill(NULL) $w, interpolate_bfill(NULL) $w FROM source"),
          Seq.fill(200)(Row(null, null)))
      }
    }
  }

  test("a partition that spills the window buffer gives the same fills") {
    withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true") {
      // Two partitions of 2000 rows, a value every 7 rows and a NULL time every 100 rows. The
      // values are not on one line in time, so a LINEAR fill from other sources than the nearest
      // ones gives another value.
      val input = spark.range(0, 4000, 1, 3).selectExpr("id % 2 AS p", "id",
        "IF(id % 100 = 5, NULL, timestamp_seconds(id)) AS ts",
        "IF(id % 7 = 0, CAST(id * id % 1009 AS INT), NULL) AS v")
      val w = "PARTITION BY p ORDER BY ts"
      // The sources before and after each row from existing window functions, which is exact
      // because the times are unique.
      val source = "IF(ts IS NULL OR v IS NULL, NULL, named_struct('t', unix_micros(ts), 'v', v))"
      val expected = input.selectExpr("p", "id", "v", "ts IS NULL", "unix_micros(ts)",
        s"last_value($source) IGNORE NULLS OVER ($w ROWS UNBOUNDED PRECEDING)",
        s"last_value($source) IGNORE NULLS OVER (PARTITION BY p ORDER BY ts DESC " +
          "ROWS UNBOUNDED PRECEDING)").collect().toSeq.map { r =>
        val (before, after) = (r.getStruct(5), r.getStruct(6))
        if (!r.isNullAt(2) || r.getBoolean(3)) {
          Row(r(0), r(1), r(2), r(2), r(2))
        } else if (before == null || after == null) {
          Row(r(0), r(1), Option(before).map(_.get(1)).orNull,
            Option(after).map(_.get(1)).orNull, null)
        } else {
          Row(r(0), r(1), before.get(1), after.get(1), LinearInterpolation.interpolate(
            IntegerType, before.get(1), before.getLong(0), after.get(1), after.getLong(0),
            r.getLong(4)))
        }
      }
      def fills(): DataFrame = input.selectExpr("p", "id", s"interpolate_ffill(v) OVER ($w)",
        s"interpolate_bfill(v) OVER ($w)", s"interpolate_linear(v) OVER ($w)")
      // FFILL alone, which runs as an aggregate without the INTERPOLATE frame.
      def ffillOnly(): DataFrame =
        input.selectExpr("p", "id", s"interpolate_ffill(v) OVER ($w)")
      val expectedFfill = expected.map(r => Row(r(0), r(1), r(2)))
      checkAnswer(fills(), expected)
      checkAnswer(ffillOnly(), expectedFfill)
      Seq(CodegenObjectFactoryMode.FALLBACK, CodegenObjectFactoryMode.NO_CODEGEN).foreach { mode =>
        withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString,
            SQLConf.WINDOW_EXEC_BUFFER_IN_MEMORY_THRESHOLD.key -> "16",
            SQLConf.WINDOW_EXEC_BUFFER_SPILL_THRESHOLD.key -> "64") {
          assertSpilled(sparkContext, s"interpolate, $mode") {
            checkAnswer(fills(), expected)
          }
          assertSpilled(sparkContext, s"interpolate_ffill only, $mode") {
            checkAnswer(ffillOnly(), expectedFfill)
          }
        }
      }
    }
  }

  test("a spilled partition keeps a STRING value that the next rows write over") {
    withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true") {
      // Two partitions of 2000 rows. a has a STRING value every 7 rows, and the time is NULL every
      // 5 rows, so some rows have a value and a NULL time. The other times are unique. A spilled
      // row is read into a buffer that the next row reuses. b is short on the rows where
      // a has a value and long on the other rows, so on a row where a is NULL, the bytes of b
      // cover the place where the bytes of a were. FFILL keeps its value in an aggregate buffer
      // and BFILL in the INTERPOLATE frame. Each value must survive the next rows, with and
      // without code generation. For FFILL this includes the value of a row with a NULL time,
      // because its frame reads the next row before it returns the value of the current row.
      val input = spark.range(0, 4000, 1, 3).selectExpr("id % 2 AS p", "id",
        "IF(id % 5 = 3, NULL, timestamp_seconds(id)) AS ts",
        "IF(id % 7 = 0, concat('a', id), NULL) COLLATE UTF8_LCASE AS a",
        "concat(repeat('b', IF(id % 7 = 0, 1, 40)), id) AS b")
      val w = "PARTITION BY p ORDER BY ts"
      // A row with a NULL time keeps its value. On the other rows, a fill is the last source up to
      // the row, or the first source from it.
      val source = "IF(ts IS NULL, NULL, a)"
      val expected = input.selectExpr("p", "id", "b",
        s"IF(ts IS NULL, a, last_value($source) IGNORE NULLS OVER ($w ROWS UNBOUNDED PRECEDING))",
        s"IF(ts IS NULL, a, first_value($source) IGNORE NULLS OVER " +
          s"($w ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING))")
        .collect().toSeq
      def fills(): DataFrame = input.selectExpr("p", "id", "b",
        s"interpolate_ffill(a) OVER ($w)", s"interpolate_bfill(a) OVER ($w)")
      checkAnswer(fills(), expected)
      Seq(CodegenObjectFactoryMode.FALLBACK, CodegenObjectFactoryMode.NO_CODEGEN).foreach { mode =>
        withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString,
            SQLConf.WINDOW_EXEC_BUFFER_IN_MEMORY_THRESHOLD.key -> "16",
            SQLConf.WINDOW_EXEC_BUFFER_SPILL_THRESHOLD.key -> "64") {
          assertSpilled(sparkContext, s"interpolate with STRING values, $mode") {
            checkAnswer(fills(), expected)
          }
        }
      }
    }
  }

  test("calls of one kind over columns whose NULL values are on different rows") {
    withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true") {
      // Two partitions of 2000 rows with unique times. a has a value every 7 rows and b every 11
      // rows, so their NULL values are on different rows and their next values come at
      // different rows. The values are not on one line in time, so a LINEAR fill from other
      // sources than the nearest ones gives another value.
      val input = spark.range(0, 4000, 1, 3).selectExpr("id % 2 AS p", "id",
        "timestamp_seconds(id) AS ts",
        "IF(id % 7 = 0, CAST(id * id % 1009 AS INT), NULL) AS a",
        "IF(id % 11 = 3, CAST(id * id % 1021 AS INT), NULL) AS b")
      val w = "PARTITION BY p ORDER BY ts"
      // Without NULL times, a fill is the last value up to the row, or the first value from it.
      def before(c: String): String =
        s"last_value($c) IGNORE NULLS OVER ($w ROWS UNBOUNDED PRECEDING)"
      def after(c: String): String =
        s"first_value($c) IGNORE NULLS OVER ($w ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)"
      // For LINEAR, the nearest sources before and after the row, with their times.
      def source(c: String): String =
        s"IF($c IS NULL, NULL, named_struct('t', unix_micros(ts), 'v', $c))"
      val expected = input.selectExpr("p", "id", "unix_micros(ts)", "a", "b",
        before("a"), after("a"), before("b"), after("b"), before(source("a")),
        after(source("a")), before(source("b")), after(source("b"))).collect().toSeq.map { r =>
        // The LINEAR fill of the value at `value`, from the sources at `first` and `first + 1`.
        def line(value: Int, first: Int): Any = {
          val (earlier, later) = (r.getStruct(first), r.getStruct(first + 1))
          if (!r.isNullAt(value)) {
            r.get(value)
          } else if (earlier == null || later == null) {
            null
          } else {
            LinearInterpolation.interpolate(IntegerType, earlier.get(1), earlier.getLong(0),
              later.get(1), later.getLong(0), r.getLong(2))
          }
        }
        Row(r(0), r(1), r(5), r(6), r(7), r(8), line(3, 9), line(4, 11))
      }
      def fills(): DataFrame = input.selectExpr("p", "id",
        s"interpolate_ffill(a) OVER ($w)", s"interpolate_bfill(a) OVER ($w)",
        s"interpolate_ffill(b) OVER ($w)", s"interpolate_bfill(b) OVER ($w)",
        s"interpolate_linear(a) OVER ($w)", s"interpolate_linear(b) OVER ($w)")
      checkAnswer(fills(), expected)
      withSQLConf(
          SQLConf.WINDOW_EXEC_BUFFER_IN_MEMORY_THRESHOLD.key -> "16",
          SQLConf.WINDOW_EXEC_BUFFER_SPILL_THRESHOLD.key -> "64") {
        assertSpilled(sparkContext, "interpolate with two columns") {
          checkAnswer(fills(), expected)
        }
      }
    }
  }

  test("LINEAR fills a NULL value on the line between the nearest rows with a value") {
    withReadings {
      def linear(order: String): DataFrame = sql(
        s"SELECT p, ts, interpolate_linear(v) OVER (PARTITION BY p ORDER BY $order) FROM readings")
      val expected = Seq(
        Row("p1", ts(0), null), Row("p1", ts(15), 90), Row("p1", ts(30), 85),
        Row("p1", ts(45), 80), Row("p1", ts(60), 75), Row("p1", ts(75), null),
        Row("p2", null, 20), Row("p2", ts(0), null), Row("p2", ts(15), 10))
      checkAnswer(linear("ts"), expected)
      // The same line with DESC, a TIMESTAMP and a DATE with one day for each 15 minutes.
      checkAnswer(linear("ts DESC"), expected)
      checkAnswer(linear("CAST(ts AS TIMESTAMP)"), expected)
      checkAnswer(linear(
        "date_add(DATE '2026-01-01', CAST(timestampdiff(MINUTE, TIMESTAMP_NTZ '2026-01-01', ts) " +
          "/ 15 AS INT))"), expected)
    }
  }

  test("LINEAR is exact for integer and DECIMAL values, and keeps the type of the value") {
    withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true") {
      // The middle of each integer and DECIMAL line is a half, which goes away from zero. FLOAT
      // and DOUBLE keep 1.5.
      val df = sql(
        """SELECT interpolate_linear(i) OVER w, interpolate_linear(b) OVER w,
          |  interpolate_linear(t) OVER w, interpolate_linear(sm) OVER w,
          |  interpolate_linear(d) OVER w, interpolate_linear(d38) OVER w,
          |  interpolate_linear(f) OVER w, interpolate_linear(x) OVER w
          |FROM VALUES
          |  (0, -2, CAST(-9223372036854775808 AS BIGINT), -128Y, -32768S, 1.00BD,
          |    -99999999999999999999999999999999999999BD, 1.0F, 1.0D),
          |  (1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
          |  (2, 1, 9223372036854775807L, 127Y, 32767S, 1.01BD,
          |    99999999999999999999999999999999999998BD, 2.0F, 2.0D)
          |  AS t(s, i, b, t, sm, d, d38, f, x)
          |WINDOW w AS (ORDER BY timestamp_seconds(s))
          |ORDER BY s""".stripMargin)
      assert(df.schema.map(_.dataType.sql) == Seq("INT", "BIGINT", "TINYINT", "SMALLINT",
        "DECIMAL(3,2)", "DECIMAL(38,0)", "FLOAT", "DOUBLE"))
      assert(df.collect().toSeq.map(_.toSeq).apply(1) == Seq(-1, -1L, -1.toByte, -1.toShort,
        BigDecimal("1.01").bigDecimal, BigDecimal(-1).bigDecimal, 1.5f, 1.5d))
      // The exact value 1000000 / 2000001 is below a half. DECIMAL division rounds it to 0.500000
      // first, which would give 1.
      checkAnswer(
        sql("""SELECT interpolate_linear(v) OVER (ORDER BY ts) FROM VALUES
              |  (TIMESTAMP_NTZ '2026-01-01 00:00:00', 0BD),
              |  (TIMESTAMP_NTZ '2026-01-01 00:00:01', NULL),
              |  (TIMESTAMP_NTZ '2026-01-01 00:00:02.000001', 1BD) AS t(ts, v)""".stripMargin),
        Seq(Row(BigDecimal(0)), Row(BigDecimal(0)), Row(BigDecimal(1))))
      // A DECIMAL with more than 18 digits keeps its scale. The middle is a half, which goes away
      // from zero.
      val wide = sql(
        """SELECT interpolate_linear(v) OVER (ORDER BY ts) FROM VALUES
          |  (TIMESTAMP_NTZ '2026-01-01 00:00:00', CAST(1 AS DECIMAL(38, 10))),
          |  (TIMESTAMP_NTZ '2026-01-01 00:00:01', NULL),
          |  (TIMESTAMP_NTZ '2026-01-01 00:00:02', CAST(1.0000000001 AS DECIMAL(38, 10)))
          |  AS t(ts, v)
          |ORDER BY ts""".stripMargin)
      assert(wide.schema.map(_.dataType) == Seq(DecimalType(38, 10)))
      assert(wide.collect().toSeq.map(_.getDecimal(0)) == Seq("1.0000000000", "1.0000000001",
        "1.0000000001").map(new java.math.BigDecimal(_)))
      // From the smallest to the largest BIGINT over the widest TIMESTAMP range.
      checkAnswer(
        sql("""SELECT interpolate_linear(v) OVER (ORDER BY ts) FROM VALUES
              |  (TIMESTAMP '0001-01-01 00:00:00Z', -9223372036854775808L),
              |  (TIMESTAMP '1970-01-01 00:00:00Z', NULL),
              |  (TIMESTAMP '9999-12-31 23:59:59.999999Z', 9223372036854775807L)
              |  AS t(ts, v)""".stripMargin),
        Seq(Row(Long.MinValue), Row(-5590846559709661613L), Row(Long.MaxValue)))
    }
  }

  test("LINEAR takes a numeric value only") {
    withReadings {
      Seq("p" -> "STRING", "CAST(v AS BOOLEAN)" -> "BOOLEAN", "ts" -> "TIMESTAMP_NTZ",
          "INTERVAL '1' DAY" -> "INTERVAL DAY").foreach { case (value, valueType) =>
        val call = s"interpolate_linear($value)"
        checkAnalysisError(s"SELECT $call OVER (ORDER BY ts) FROM readings",
          "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", "42K09",
          Map("sqlExpr" -> quoted(call), "paramIndex" -> "first", "inputSql" -> quoted(value),
            "inputType" -> quoted(valueType), "requiredType" -> quoted("NUMERIC")),
          s"$call OVER (ORDER BY ts)")
      }
      // A NULL value is a DOUBLE NULL, in both ANSI modes.
      Seq("true", "false").foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          val df = sql("SELECT interpolate_linear(NULL) OVER (ORDER BY ts) FROM readings")
          assert(df.schema.map(_.dataType) == Seq(DoubleType), ansi)
          val rows = df.collect()
          assert(rows.nonEmpty && rows.forall(_.isNullAt(0)), ansi)
        }
      }
    }
  }

  test("LINEAR fills a DOUBLE value between ends that differ by more than the largest DOUBLE") {
    withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true") {
      checkAnswer(
        sql("""SELECT interpolate_linear(v) OVER (ORDER BY ts) FROM VALUES
              |  (TIMESTAMP_NTZ '2026-01-01 00:00:00', -1e308D),
              |  (TIMESTAMP_NTZ '2026-01-01 00:10:00', NULL),
              |  (TIMESTAMP_NTZ '2026-01-01 00:20:00', 1e308D)
              |  AS t(ts, v)""".stripMargin),
        Seq(Row(-1e308), Row(0.0), Row(1e308)))
    }
  }

  test("LINEAR fills the infinite value next to one infinite end, in both sort orders") {
    withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true") {
      val infinity = "CAST('Infinity' AS DOUBLE)"
      // The infinite value at the earlier time, then at the later time.
      Seq(
        (infinity, "5.0D", Double.PositiveInfinity, 5.0),
        ("5.0D", infinity, 5.0, Double.PositiveInfinity)).foreach {
        case (earlier, later, earlierValue, laterValue) =>
          Seq("ASC", "DESC").foreach { order =>
            checkAnswer(
              sql(s"""SELECT ts, interpolate_linear(v) OVER (ORDER BY ts $order) FROM VALUES
                     |  (TIMESTAMP_NTZ '2026-01-01 00:00:00', $earlier),
                     |  (TIMESTAMP_NTZ '2026-01-01 00:10:00', NULL),
                     |  (TIMESTAMP_NTZ '2026-01-01 00:20:00', $later)
                     |  AS t(ts, v)""".stripMargin),
              Seq(Row(ts(0), earlierValue), Row(ts(10), Double.PositiveInfinity),
                Row(ts(20), laterValue)))
          }
      }
    }
  }

  test("LINEAR keeps a DOUBLE fill between its ends when they are centuries apart") {
    withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true") {
      // The times are more than 2^53 microseconds apart, so one microsecond before the later row
      // the fraction rounds to 1.0, and the line from 1e20 to 1 would give 0.
      checkAnswer(
        sql("""SELECT interpolate_linear(v) OVER (ORDER BY ts) FROM VALUES
              |  (TIMESTAMP_NTZ '0001-01-01 00:00:00', 1e20D),
              |  (TIMESTAMP_NTZ '9999-12-30 23:59:59.999999', NULL),
              |  (TIMESTAMP_NTZ '9999-12-31 00:00:00', 1.0D)
              |  AS t(ts, v)""".stripMargin),
        Seq(Row(1e20), Row(1.0), Row(1.0)))
    }
  }

  test("a LINEAR call before or between FFILL and BFILL calls of one window") {
    withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true") {
      // Two partitions of 2000 rows, a value every 7 rows and a NULL time every 100 rows. Only
      // LINEAR calls read the ORDER BY value, so the fields of a call start at another place
      // when a LINEAR call comes before it.
      val input = spark.range(0, 4000, 1, 3).selectExpr("id % 2 AS p", "id",
        "IF(id % 100 = 5, NULL, timestamp_seconds(id)) AS ts",
        "IF(id % 7 = 0, CAST(id AS INT), NULL) AS v")
      val w = "PARTITION BY p ORDER BY ts"
      // Each call computed in its own query, by (p, id).
      val single = functions.map { f =>
        f -> input.selectExpr("p", "id", s"$f(v) OVER ($w)").collect()
          .map(r => (r.get(0), r.get(1)) -> r.get(2)).toMap
      }.toMap
      Seq(Seq("interpolate_linear", "interpolate_ffill", "interpolate_bfill"),
          Seq("interpolate_ffill", "interpolate_linear", "interpolate_bfill")).foreach { order =>
        def fills(): DataFrame =
          input.selectExpr(Seq("p", "id") ++ order.map(f => s"$f(v) OVER ($w)"): _*)
        // All calls are in one window operator. FFILL runs as an aggregate, and one frame fills
        // the BFILL and LINEAR calls.
        assert(fills().queryExecution.analyzed.collect { case w: LogicalWindow => w }.length == 1)
        val expected = single(order.head).keys.toSeq.map { case (p, id) =>
          Row.fromSeq(Seq(p, id) ++ order.map(f => single(f)((p, id))))
        }
        checkAnswer(fills(), expected)
        withSQLConf(
            SQLConf.WINDOW_EXEC_BUFFER_IN_MEMORY_THRESHOLD.key -> "16",
            SQLConf.WINDOW_EXEC_BUFFER_SPILL_THRESHOLD.key -> "64") {
          assertSpilled(sparkContext, s"interpolate in the order ${order.mkString(", ")}") {
            checkAnswer(fills(), expected)
          }
        }
      }
    }
  }

  test("a non-deterministic argument or ORDER BY is computed once per row") {
    withReadings {
      def check(query: String, reference: String): Unit = {
        val df = sql(query)
        checkAnswer(df, sql(reference).collect().toSeq)
        val rands = df.queryExecution.optimizedPlan.flatMap(_.expressions.flatMap(_.collect {
          case r: Rand => r
        }))
        assert(rands.length == 1)
      }
      val arg = "IF(rand(42) < 0.5, NULL, v)"
      val w = "PARTITION BY p ORDER BY ts"
      functions.foreach { f =>
        check(s"SELECT p, ts, $f($arg) OVER ($w) FROM readings",
          s"SELECT p, ts, $f(r) OVER ($w) FROM (SELECT *, $arg AS r FROM readings)")
        // A random time for each row.
        val time = "timestamp_seconds(CAST(rand(7) * 1000000 AS BIGINT))"
        check(s"SELECT p, v, $f(v) OVER (PARTITION BY p ORDER BY $time) FROM readings",
          s"SELECT p, v, $f(v) OVER (PARTITION BY p ORDER BY o) FROM " +
            s"(SELECT *, $time AS o FROM readings)")
        check(s"SELECT p, v FROM readings QUALIFY $f($arg) OVER ($w) IS NOT NULL",
          s"SELECT p, v FROM (SELECT *, $arg AS r FROM readings) " +
            s"QUALIFY $f(r) OVER ($w) IS NOT NULL")
        // An aggregate argument in a GROUP BY query.
        check(
          s"SELECT p, ts, $f(IF(rand(1) < 0.5, NULL, max(v))) OVER ($w) FROM readings " +
            "GROUP BY p, ts",
          s"SELECT p, ts, $f(r) OVER ($w) FROM (SELECT p, ts, IF(rand(1) < 0.5, NULL, m) AS r " +
            "FROM (SELECT p, ts, max(v) AS m FROM readings GROUP BY p, ts))")
      }
    }
  }

  test("every call fails while the gate is off") {
    withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "false") {
      withTempView("readings") {
        sql(readings).createOrReplaceTempView("readings")
        // The builder checks the gate. ResolveFunctions calls it only once the argument is
        // resolved, so an error that keeps the argument unresolved comes first.
        val call = "interpolate_ffill(v) OVER (ORDER BY ts)"
        // (the query, the call in it)
        Seq(
          s"SELECT $call FROM readings" -> call,
          s"SELECT * FROM readings WHERE v IN (SELECT $call FROM readings)" -> call,
          s"WITH w AS (SELECT $call FROM readings) SELECT * FROM w" -> call,
          "SELECT builtin.interpolate_ffill(v) OVER (ORDER BY ts) FROM readings" ->
            "builtin.interpolate_ffill(v) OVER (ORDER BY ts)",
          "SELECT SYSTEM.BUILTIN.INTERPOLATE_FFILL(v) OVER (ORDER BY ts) FROM readings" ->
            "SYSTEM.BUILTIN.INTERPOLATE_FFILL(v) OVER (ORDER BY ts)").foreach {
          case (query, fragment) =>
            checkAnalysisError(query, "UNSUPPORTED_FEATURE.INTERPOLATE_WINDOW_FUNCTION", "0A000",
              Map("funcName" -> toSQLId("interpolate_ffill")), fragment)
        }
        Seq("interpolate_bfill", "interpolate_linear").foreach { f =>
          checkAnalysisError(s"SELECT $f(v) OVER (ORDER BY ts) FROM readings",
            "UNSUPPORTED_FEATURE.INTERPOLATE_WINDOW_FUNCTION", "0A000",
            Map("funcName" -> toSQLId(f)), s"$f(v) OVER (ORDER BY ts)")
        }
        // The DataFrame API.
        val df = spark.table("readings")
        checkError(
          exception = intercept[AnalysisException](df.select(expr(call)).collect()),
          condition = "UNSUPPORTED_FEATURE.INTERPOLATE_WINDOW_FUNCTION",
          sqlState = Some("0A000"),
          parameters = Map("funcName" -> toSQLId("interpolate_ffill")),
          queryContext = Array(ExpectedContext(call, 0, call.length - 1)))
        checkError(
          exception = intercept[AnalysisException](df.select(
            call_function("interpolate_ffill", col("v")).over(Window.orderBy("ts"))).collect()),
          condition = "UNSUPPORTED_FEATURE.INTERPOLATE_WINDOW_FUNCTION",
          sqlState = Some("0A000"),
          parameters = Map("funcName" -> toSQLId("interpolate_ffill")),
          context = ExpectedContext(
            fragment = "call_function", callSitePattern = getCurrentClassCallSitePattern))
        // A function of the user with the same name in a schema is not the builtin function.
        withUserDefinedFunction("default.interpolate_ffill" -> false) {
          sql("CREATE FUNCTION default.interpolate_ffill(x INT) RETURNS INT RETURN x + 1")
          checkAnswer(sql("SELECT default.interpolate_ffill(1)"), Row(2))
        }
      }
    }
  }

  test("a written frame is allowed only when it is the frame of the function, as for LAG") {
    withReadings {
      functions.foreach { f =>
        val expected = sql(s"SELECT p, ts, $f(v) OVER (PARTITION BY p ORDER BY ts) FROM readings")
          .collect().toSeq
        val frame = frameOf(f)
        checkAnswer(
          sql(s"SELECT p, ts, $f(v) OVER (PARTITION BY p ORDER BY ts $frame) FROM readings"),
          expected)
        checkAnswer(
          sql(s"SELECT p, ts, $f(v) OVER w FROM readings WINDOW w AS (PARTITION BY p ORDER BY ts " +
            s"$frame)"),
          expected)
        // The frame of the other functions is an error, also in a named window.
        val other = if (frame == runningFrame) wholePartition else runningFrame
        checkAnalysisError(s"SELECT $f(v) OVER (ORDER BY ts $other) FROM readings",
          "WINDOW_FUNCTION_FRAME_NOT_ALLOWED", "42601", Map("funcName" -> toSQLId(f)),
          s"$f(v) OVER (ORDER BY ts $other)")
        checkAnalysisError(
          s"SELECT $f(v) OVER w FROM readings WINDOW w AS (ORDER BY ts $other)",
          "WINDOW_FUNCTION_FRAME_NOT_ALLOWED", "42601", Map("funcName" -> toSQLId(f)),
          s"$f(v) OVER w")
      }
      // A named window without a frame works for all three.
      checkAnswer(
        sql(s"""SELECT p, ts, interpolate_ffill(v) OVER w, interpolate_bfill(v) OVER w,
               |  interpolate_linear(v) OVER w
               |FROM readings WINDOW w AS (PARTITION BY p ORDER BY ts)""".stripMargin),
        sql(s"""SELECT p, ts,
               |  interpolate_ffill(v) OVER (PARTITION BY p ORDER BY ts $runningFrame),
               |  interpolate_bfill(v) OVER (PARTITION BY p ORDER BY ts $wholePartition),
               |  interpolate_linear(v) OVER (PARTITION BY p ORDER BY ts $wholePartition)
               |FROM readings""".stripMargin).collect().toSeq)
    }
  }

  test("FFILL is a running aggregate, alone or with a rank limit") {
    withReadings {
      val w = "PARTITION BY p ORDER BY ts"
      // NULL ORDER BY rows keep their value and fill no row, also without BFILL in the window.
      checkAnswer(
        sql(s"SELECT p, ts, v, interpolate_ffill(v) OVER ($w) FROM readings"),
        Seq(
          Row("p1", ts(0), null, null), Row("p1", ts(15), 90, 90), Row("p1", ts(30), null, 90),
          Row("p1", ts(45), null, 90), Row("p1", ts(60), 75, 75), Row("p1", ts(75), null, 75),
          Row("p2", null, 20, 20), Row("p2", ts(0), null, null), Row("p2", ts(15), 10, 10)))
      // With NULLS LAST, the NULL ORDER BY rows come after a source. A NULL value stays NULL.
      checkAnswer(
        sql(s"""SELECT p, ts, v, interpolate_ffill(v) OVER ($w NULLS LAST)
               |FROM (SELECT * FROM readings WHERE p = 'p2' UNION ALL SELECT 'p2', NULL, NULL)
               |""".stripMargin),
        Seq(
          Row("p2", ts(0), null, null), Row("p2", ts(15), 10, 10), Row("p2", null, 20, 20),
          Row("p2", null, null, null)))
      // The group limit depends on the threshold, so the test pins it.
      withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "1000") {
        // A window with only running frames gets a group limit for a rank filter. FFILL reads
        // only the rows up to the current row, so the limit keeps its fills.
        val limited = sql(
          s"""SELECT p, ts, v, interpolate_ffill(v) OVER w AS f FROM readings
             |WINDOW w AS ($w) QUALIFY row_number() OVER w <= 4""".stripMargin)
        assert(limited.queryExecution.optimizedPlan.collect {
          case l: WindowGroupLimit => l
        }.length == 1)
        checkAnswer(limited, Seq(
          Row("p1", ts(0), null, null), Row("p1", ts(15), 90, 90), Row("p1", ts(30), null, 90),
          Row("p1", ts(45), null, 90),
          Row("p2", null, 20, 20), Row("p2", ts(0), null, null), Row("p2", ts(15), 10, 10)))
        // With BFILL in the window, the window reads the whole partition and gets no limit.
        val whole = sql(
          s"""SELECT p, ts, v, interpolate_ffill(v) OVER w AS f FROM readings
             |WINDOW w AS ($w) QUALIFY row_number() OVER w <= 4
             |  AND interpolate_bfill(v) OVER w IS NOT NULL""".stripMargin)
        assert(whole.queryExecution.optimizedPlan.collect {
          case l: WindowGroupLimit => l
        }.isEmpty)
        checkAnswer(whole, Seq(
          Row("p1", ts(0), null, null), Row("p1", ts(15), 90, 90), Row("p1", ts(30), null, 90),
          Row("p1", ts(45), null, 90),
          Row("p2", null, 20, 20), Row("p2", ts(0), null, null), Row("p2", ts(15), 10, 10)))
      }
    }
  }

  test("resolveFrame gives the frame of the function, before or after resolveOrder") {
    val v = AttributeReference("v", IntegerType)()
    val ts = AttributeReference("ts", TimestampNTZType)()
    Seq[(InterpolateFunction, SpecifiedWindowFrame)](
      InterpolateFFill(v) -> SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow),
      InterpolateBFill(v) -> SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
    ).foreach { case (function, frame) =>
      val call = WindowExpression(function,
        WindowSpecDefinition(Nil, Seq(SortOrder(ts, Ascending)), UnspecifiedFrame))
      // The window spec has its frame before the call has its ORDER BY expression.
      assert(WindowResolution.resolveFrame(call).windowSpec.frameSpecification == frame)
      val frameFirst = WindowResolution.resolveOrder(WindowResolution.resolveFrame(call))
      assert(frameFirst == WindowResolution.resolveFrame(WindowResolution.resolveOrder(call)))
      assert(frameFirst.windowSpec.frameSpecification == frame)
      assert(frameFirst.windowFunction.asInstanceOf[InterpolateFunction].order == Seq(ts))
      // Running both again changes nothing.
      assert(
        WindowResolution.resolveOrder(WindowResolution.resolveFrame(frameFirst)) == frameFirst)
    }
  }

  test("the errors of a call") {
    withReadings {
      functions.foreach { f =>
        val name = Map("funcName" -> toSQLId(f))
        def call(over: String): String = s"SELECT $f(v) $over FROM readings"
        checkAnalysisError(s"SELECT $f(v) FROM readings", "WINDOW_FUNCTION_WITHOUT_OVER_CLAUSE",
          "42601", Map("funcName" -> quoted(s"$f(v)")), s"SELECT $f(v) FROM readings")
        checkAnalysisError(call("OVER (PARTITION BY p)"), "WINDOW_FUNCTION_FRAME_NOT_ORDERED",
          "42601", Map("wf_name" -> f, "wf_expr" -> s"$f(readings.v)"))
        // Every written frame other than the frame of the function, also the default frame and
        // the whole partition in RANGE. The frame of the other functions is checked above.
        Seq("ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
            "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING").foreach { frame =>
          checkAnalysisError(call(s"OVER (ORDER BY ts $frame)"),
            "WINDOW_FUNCTION_FRAME_NOT_ALLOWED", "42601", name, s"$f(v) OVER (ORDER BY ts $frame)")
        }
        checkAnalysisError(
          s"SELECT $f(v) OVER w FROM readings WINDOW w AS (ORDER BY ts ROWS CURRENT ROW)",
          "WINDOW_FUNCTION_FRAME_NOT_ALLOWED", "42601", name, s"$f(v) OVER w")
        Seq(s"$f(DISTINCT v)" -> "DISTINCT", s"$f(v) FILTER (WHERE v > 0)" -> "FILTER CLAUSE",
            s"$f(v) IGNORE NULLS" -> "IGNORE NULLS", s"$f(v) RESPECT NULLS" -> "RESPECT NULLS",
            s"$f(v) WITHIN GROUP (ORDER BY v)" -> "WITHIN GROUP (ORDER BY ...)").foreach {
          case (function, syntax) =>
            checkAnalysisError(s"SELECT $function OVER (ORDER BY ts) FROM readings",
              "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX", "42000",
              Map("prettyName" -> toSQLId(f), "syntax" -> syntax), s"$function OVER (ORDER BY ts)")
        }
        checkAnalysisError(s"SELECT $f(v, 1) OVER (ORDER BY ts) FROM readings",
          "WRONG_NUM_ARGS.WITHOUT_SUGGESTION", "42605",
          Map("functionName" -> toSQLId(f), "expectedNum" -> "1", "actualNum" -> "2",
            "docroot" -> "https://spark.apache.org/docs/latest"),
          s"$f(v, 1) OVER (ORDER BY ts)")
        // Each error points to the call.
        checkAnalysisError(call("OVER (ORDER BY ts, v)"),
          "WINDOW_FUNCTION_REQUIRES_SINGLE_ORDER_BY", "42601", name ++ Map("count" -> "2"),
          s"$f(v) OVER (ORDER BY ts, v)")
        Seq("v" -> "INT", "p" -> "STRING", "CAST(v AS DOUBLE)" -> "DOUBLE",
            "CAST(v AS BIGINT)" -> "BIGINT").foreach { case (o, t) =>
          checkAnalysisError(call(s"OVER (ORDER BY $o)"), "INTERPOLATE_ORDER_BY_TYPE_MISMATCH",
            "42K09", name ++ Map("orderBy" -> quoted(o), "orderByType" -> toSQLType(t)),
            s"$f(v) OVER (ORDER BY $o)")
        }
        withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
          checkAnalysisError(call("OVER (ORDER BY CAST(ts AS TIMESTAMP_NTZ(9)))"),
            "UNSUPPORTED_FEATURE.INTERPOLATE_TIMESTAMP_NANOS", "0A000",
            name ++ Map("orderBy" -> quoted("CAST(ts AS TIMESTAMP_NTZ(9))"),
              "orderByType" -> toSQLType("TIMESTAMP_NTZ(9)")),
            s"$f(v) OVER (ORDER BY CAST(ts AS TIMESTAMP_NTZ(9)))")
        }
      }
      // A DataFrame call points to the code that builds it.
      checkError(
        exception = intercept[AnalysisException](spark.table("readings").select(
          call_function("interpolate_ffill", col("v")).over(Window.orderBy("ts", "v")))),
        condition = "WINDOW_FUNCTION_REQUIRES_SINGLE_ORDER_BY",
        sqlState = Some("42601"),
        parameters = Map("funcName" -> toSQLId("interpolate_ffill"), "count" -> "2"),
        context = ExpectedContext(
          fragment = "over", callSitePattern = getCurrentClassCallSitePattern))
    }
  }

  test("streaming input is rejected during analysis, after the other errors") {
    withTempDir { dir =>
      Files.write(new File(dir, "rows.json").toPath,
        """{"k": 1, "s": 0, "v": 10}""".getBytes(StandardCharsets.UTF_8))
      val schema = StructType(Seq(StructField("k", IntegerType), StructField("s", LongType),
        StructField("v", IntegerType)))
      def input(): DataFrame = spark.readStream.schema(schema).json(dir.getCanonicalPath)
        .selectExpr("k", "timestamp_seconds(s) AS ts", "v")
      def error(call: String): AnalysisException =
        intercept[AnalysisException](input().selectExpr(call))
      // A call on a streaming input, which is the whole selected expression.
      def checkCall(call: String, condition: String, sqlState: String,
          parameters: Map[String, String]): Unit = {
        checkError(
          exception = error(call),
          condition = condition,
          sqlState = Some(sqlState),
          parameters = parameters,
          queryContext = Array(ExpectedContext(call, 0, call.length - 1)))
      }
      withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "false") {
        checkCall("interpolate_ffill(v) OVER (ORDER BY ts)",
          "UNSUPPORTED_FEATURE.INTERPOLATE_WINDOW_FUNCTION", "0A000",
          Map("funcName" -> toSQLId("interpolate_ffill")))
      }
      withSQLConf(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key -> "true") {
        functions.foreach { f =>
          checkCall(s"$f(v) OVER (PARTITION BY k ORDER BY ts)",
            "INTERPOLATE_STREAMING_NOT_SUPPORTED", "0A000", Map("funcName" -> toSQLId(f)))
        }
        checkCall("interpolate_ffill(v) OVER (ORDER BY ts, k)",
          "WINDOW_FUNCTION_REQUIRES_SINGLE_ORDER_BY", "42601",
          Map("funcName" -> toSQLId("interpolate_ffill"), "count" -> "2"))
        checkCall("interpolate_ffill(v) OVER (ORDER BY v)", "INTERPOLATE_ORDER_BY_TYPE_MISMATCH",
          "42K09", Map("funcName" -> toSQLId("interpolate_ffill"), "orderBy" -> quoted("v"),
            "orderByType" -> toSQLType("INT")))
        // A stream read in a subquery.
        input().createOrReplaceTempView("stream")
        withTempView("stream") {
          checkAnalysisError(
            "SELECT * FROM (SELECT interpolate_bfill(v) OVER (ORDER BY ts) FROM stream)",
            "INTERPOLATE_STREAMING_NOT_SUPPORTED", "0A000",
            Map("funcName" -> toSQLId("interpolate_bfill")),
            "interpolate_bfill(v) OVER (ORDER BY ts)")
        }
      }
    }
  }
}
