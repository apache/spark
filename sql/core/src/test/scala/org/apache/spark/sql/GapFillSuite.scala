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
import java.sql.Date
import java.time.{Duration, LocalDateTime}
import java.util.Locale

import scala.concurrent.duration._

import org.apache.spark.{SparkArithmeticException, SparkException, SparkRuntimeException, TaskContext, TaskKilledException}
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskStart}
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, CodegenObjectFactoryMode, Expression, GapFillNeighbors, GapFillRows, GenericInternalRow, Literal, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.CodeGenerator
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Filter, GapFillMethod, Generate, LogicalPlan, Project, UnresolvedGapFill, Window}
import org.apache.spark.sql.catalyst.trees.TreePattern.GAP_FILL_ROWS
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, GapFillBins}
import org.apache.spark.sql.catalyst.util.DateTimeConstants.{MICROS_PER_DAY, MICROS_PER_MINUTE}
import org.apache.spark.sql.execution.{GenerateExec, InputAdapter, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.functions.{count, sum}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, CharType, DateType, DayTimeIntervalType, LongType, NullType, TimestampNTZType, TimestampType, VarcharType}
import org.apache.spark.unsafe.types.UTF8String

class GapFillSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  private val readings =
    """SELECT * FROM VALUES
      |  ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 90),
      |  ('p1', TIMESTAMP_NTZ '2026-01-01 00:45:00', 75)
      |  AS t(p, ts, v)""".stripMargin

  private val gapFill = "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)"

  private def ntz(s: String): LocalDateTime = LocalDateTime.parse(s.replace(' ', 'T'))

  /** Runs `f` with GAP FILL on and the temporary view `readings`. */
  private def withReadings(f: => Unit): Unit = withReadingsAnd()(f)

  // The readings view, with GAP FILL and the other `confs` set.
  private def withReadingsAnd(confs: (String, String)*)(f: => Unit): Unit =
    withSQLConf((SQLConf.GAP_FILL_ENABLED.key -> "true") +: confs: _*) {
      withTempView("readings") {
        sql(readings).createOrReplaceTempView("readings")
        f
      }
    }

  // The CHAR and VARCHAR confs at their defaults, with `changes` applied.
  private def charConfs(changes: (String, String)*): Seq[(String, String)] = {
    val values = changes.toMap
    Seq(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING, SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO,
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS).map { conf =>
      conf.key -> values.getOrElse(conf.key, "false")
    }
  }

  private def generateOf(plan: LogicalPlan): Generate =
    plan.collectFirst { case g @ Generate(_: GapFillRows, _, _, _, _, _) => g }.get

  private def generatorOf(sqlText: String): GapFillRows =
    generateOf(sql(sqlText).queryExecution.analyzed).generator.asInstanceOf[GapFillRows]

  /** Checks the error of `sqlText`, and that it points at `fragment` when one is given. */
  private def checkAnalysisError(
      sqlText: String,
      condition: String,
      parameters: Map[String, String],
      fragment: String = "",
      sqlState: Option[String] = None): Unit = {
    val start = sqlText.indexOf(fragment)
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = condition,
      sqlState = sqlState,
      parameters = parameters,
      queryContext = if (fragment.isEmpty) Array.empty else {
        Array(ExpectedContext(fragment, start, start + fragment.length - 1))
      })
  }

  test("GAP FILL in SQL text is rejected when the operator is disabled") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "false") {
      withTempView("metrics") {
        spark.sql("SELECT TIMESTAMP_NTZ '2024-01-01 00:00:00' AS ts, 1 AS v")
          .createOrReplaceTempView("metrics")
        checkError(
          exception = intercept[AnalysisException] {
            spark.sql("SELECT * FROM metrics GAP FILL (ORDER BY ts BIN WIDTH INTERVAL '5' MINUTE)")
          },
          condition = "UNSUPPORTED_FEATURE.GAP_FILL",
          parameters = Map.empty[String, String])
      }
    }
  }

  test("GAP FILL adds a row at each bin start that has no row") {
    withReadingsAnd(SQLConf.OPERATOR_PIPE_SYNTAX_ENABLED.key -> "true") {
      Seq(s"SELECT * FROM readings $gapFill", s"FROM readings |> $gapFill").foreach { query =>
        val df = sql(query)
        assert(df.columns.toSeq == Seq("p", "ts", "v"))
        checkAnswer(df, Seq(
          Row("p1", ntz("2026-01-01 00:00:00"), 90),
          Row("p1", ntz("2026-01-01 00:15:00"), null),
          Row("p1", ntz("2026-01-01 00:30:00"), null),
          Row("p1", ntz("2026-01-01 00:45:00"), 75)))
      }
    }
  }

  test("an error that GAP FILL hits while it evaluates a constant is raised as it is") {
    withReadings {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val query =
          "SELECT * FROM readings GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 MINUTE * (1 / 0))"
        // A CONSTANT is evaluated in its turn too, before the range is checked.
        val constant = "SELECT * FROM readings GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 MINUTE " +
          "RANGE BETWEEN TIMESTAMP_NTZ '2026-01-02 00:00:00' " +
          "AND TIMESTAMP_NTZ '2026-01-01 00:00:00' " +
          "FILL (v CONSTANT 1 / 0))"
        Seq(query, constant).foreach { sqlText =>
          val start = sqlText.indexOf("1 / 0")
          checkError(
            exception = intercept[SparkArithmeticException](sql(sqlText)),
            condition = "DIVIDE_BY_ZERO",
            parameters = Map("config" -> "\"spark.sql.ansi.enabled\""),
            context = ExpectedContext("1 / 0", start, start + 4))
        }
      }
    }
  }

  test("GAP FILL is rejected when its input resolves after the Resolution batch") {
    // HAVING over a GROUP BY with a generator and a window function resolves only in the last
    // analyzer batch, after ResolveGapFill has run.
    val input = "SELECT explode(array(a)) AS col, count(*) OVER () AS cnt, a " +
      "FROM VALUES (1), (2), (3), (NULL) AS t(a) GROUP BY a HAVING a IS NOT NULL"
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      checkError(
        exception = intercept[AnalysisException] {
          spark.sql(s"SELECT * FROM ($input) GAP FILL (ORDER BY a BIN WIDTH 1)")
        },
        condition = "UNSUPPORTED_FEATURE.GAP_FILL",
        parameters = Map.empty[String, String])
      // A clause column that the input does not have is reported as unresolved.
      checkAnalysisError(
        s"SELECT * FROM ($input) GAP FILL (ORDER BY a BIN WIDTH 1 FILL (nope NULL))",
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        Map("objectName" -> "`nope`", "proposal" -> "`a`, `col`, `cnt`"), "nope")
      // A name in a value, such as a function or a session variable, also waits for the input.
      // It is not an input column, so it is not reported as unresolved.
      withSessionVariable("w") {
        sql("DECLARE VARIABLE w INT DEFAULT 1")
        Seq("BIN WIDTH w", "BIN WIDTH 1 ALIGN TO current_date",
            "BIN WIDTH 1 FILL (cnt CONSTANT current_date)").foreach { clause =>
          checkError(
            exception = intercept[AnalysisException] {
              spark.sql(s"SELECT * FROM ($input) GAP FILL (ORDER BY a $clause)")
            },
            condition = "UNSUPPORTED_FEATURE.GAP_FILL",
            parameters = Map.empty[String, String])
        }
      }
      // The missing column is reported, not the function name that comes before it.
      checkAnalysisError(
        s"SELECT * FROM ($input) GAP FILL (ORDER BY a BIN WIDTH 1 ALIGN TO current_date " +
          "FILL (nope NULL))",
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        Map("objectName" -> "`nope`", "proposal" -> "`a`, `col`, `cnt`"), "nope")
      // A missing ORDER BY column is reported, also when a value names an input column.
      checkAnalysisError(
        s"SELECT * FROM ($input) GAP FILL (ORDER BY nope BIN WIDTH a)",
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        Map("objectName" -> "`nope`", "proposal" -> "`a`, `col`, `cnt`"), "nope")
    }
  }

  test("a session variable or a function name is not a GAP FILL column") {
    withReadings {
      withSessionVariable("w") {
        sql("DECLARE VARIABLE w INT DEFAULT 1")
        val bins = "BIN WIDTH INTERVAL 15 MINUTES"
        Seq(
          (s"PARTITION BY w ORDER BY ts $bins", "w", "`w`", "`p`, `v`, `ts`"),
          (s"PARTITION BY system.session.w ORDER BY ts $bins", "system.session.w",
            "`system`.`session`.`w`", "`readings`.`p`, `readings`.`v`, `readings`.`ts`"),
          (s"ORDER BY w $bins", "w", "`w`", "`p`, `v`, `ts`"),
          (s"ORDER BY ts $bins FILL (w FFILL)", "w", "`w`", "`p`, `v`, `ts`"),
          (s"PARTITION BY session_user ORDER BY ts $bins", "session_user", "`session_user`",
            "`ts`, `p`, `v`")).foreach { case (clause, fragment, name, proposal) =>
          checkAnalysisError(
            s"SELECT * FROM readings GAP FILL ($clause)",
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            Map("objectName" -> name, "proposal" -> proposal),
            fragment)
        }
        // An input column with the name of a session variable is a column.
        val generator = generatorOf(
          s"SELECT * FROM (SELECT p, ts, v AS w FROM readings) GAP FILL (ORDER BY ts $bins " +
            "FILL (w FFILL))")
        assert(generator.fillMethods == Seq(GapFillMethod.Null, GapFillMethod.ForwardFill))
      }
    }
  }

  test("a GAP FILL error names a column with a backtick or a dot as one name") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      val backtick = "GAP FILL (ORDER BY `a``b` BIN WIDTH INTERVAL 1 HOUR)"
      checkAnalysisError(s"SELECT * FROM (SELECT 1 AS `a``b`) $backtick",
        "GAP_FILL_TIME_TYPE_MISMATCH", Map("columnName" -> "`a``b`", "columnType" -> "\"INT\""),
        backtick)
      val dot = "GAP FILL (ORDER BY `x.y` BIN WIDTH INTERVAL 1 HOUR FILL (`x.y` NULL))"
      checkAnalysisError(
        s"SELECT * FROM (SELECT TIMESTAMP_NTZ '2026-01-01 00:00:00' AS `x.y`, 1 AS v) $dot",
        "GAP_FILL_INVALID_FILL_COLUMN", Map("columnName" -> "`x.y`"), dot)
    }
  }

  test("a whole clause value can be a session variable or a function name") {
    withReadings {
      withSessionVariable("bw", "mg") {
        sql("DECLARE VARIABLE bw INTERVAL DAY TO SECOND DEFAULT INTERVAL '15' MINUTE")
        sql("DECLARE VARIABLE mg INTERVAL DAY TO SECOND DEFAULT INTERVAL '1' HOUR")
        // Parentheses around the name keep the name as the whole value.
        Seq("bw", "(bw)").foreach { binWidth =>
          val generator = generatorOf(
            s"SELECT * FROM readings GAP FILL (ORDER BY ts BIN WIDTH $binWidth MAX GAP mg)")
          assert(generator.binWidth == Literal(Duration.ofMinutes(15)))
          assert(generator.maxGap.contains(Literal(Duration.ofHours(1))))
        }
      }
      val query = "SELECT current_date() AS today, * FROM (SELECT CAST(ts AS DATE) AS d " +
        "FROM readings) GAP FILL (ORDER BY d BIN WIDTH INTERVAL 1 DAY ALIGN TO current_date " +
        "RANGE BETWEEN current_date AND current_date)"
      val plan = sql(query).queryExecution.optimizedPlan
      val today = plan.collectFirst { case p: Project => p.projectList.head }.get match {
        case Alias(Literal(days: Int, DateType), "today") => days
      }
      val generator = generateOf(plan).generator.asInstanceOf[GapFillRows]
      assert(generator.alignTo == Literal(today, DateType))
      assert(generator.rangeStart.contains(Literal(today, DateType)))
      assert(generator.rangeEnd.contains(Literal(today, DateType)))
    }
  }

  test("the optimizer can run again over an optimized GAP FILL plan") {
    withReadings {
      // As it does for the subqueries of a row-level DELETE, UPDATE or MERGE. Nothing above GAP
      // FILL reads p, so ColumnPruning puts a Project in place of the Window under the Generate,
      // and an empty input puts an empty relation there.
      Seq("readings", "(SELECT * FROM readings WHERE false)").foreach { input =>
        val optimized = sql(s"SELECT max(v) FROM $input GAP FILL (PARTITION BY p ORDER BY ts " +
          "BIN WIDTH INTERVAL 1 HOUR)").queryExecution.optimizedPlan
        assert(!generateOf(optimized).child.isInstanceOf[Window], input)
        val again = spark.sessionState.optimizer.execute(optimized)
        assert(generateOf(again).generator == generateOf(optimized).generator, input)
      }
    }
  }

  test("a view knows the session variables that GAP FILL clause values read") {
    withReadings {
      withSessionVariable("bw", "n") {
        sql("DECLARE VARIABLE bw INTERVAL DAY TO SECOND DEFAULT INTERVAL '15' MINUTE")
        sql("DECLARE VARIABLE n INT DEFAULT 3")
        // A temporary view analyzes its text again when it is read, so it reads the variables
        // again, as a view with SELECT n does.
        Seq("bw", "bw + INTERVAL '0' MINUTE").foreach { binWidth =>
          withTempView("gap_fill_view") {
            sql("CREATE TEMPORARY VIEW gap_fill_view AS SELECT * FROM readings GAP FILL (" +
              s"PARTITION BY p ORDER BY ts BIN WIDTH $binWidth FILL (v CONSTANT n))")
            sql("SET VAR bw = INTERVAL '30' MINUTE")
            sql("SET VAR n = 5")
            val generator = generatorOf("SELECT * FROM gap_fill_view")
            assert(generator.binWidth == Literal(Duration.ofMinutes(30)))
            assert(generator.fillMethods == Seq(GapFillMethod.Constant(Literal(5))))
          }
        }
        // A persisted view cannot read a session variable.
        withTable("gap_fill_view_input") {
          sql(s"CREATE TABLE gap_fill_view_input USING parquet AS $readings")
          Seq(
            "BIN WIDTH bw" -> "bw",
            "BIN WIDTH bw + INTERVAL '0' MINUTE" -> "bw",
            "BIN WIDTH INTERVAL 15 MINUTES FILL (v CONSTANT n)" -> "n").foreach {
            case (values, variable) =>
              withView("gap_fill_persisted_view") {
                checkError(
                  exception = intercept[AnalysisException] {
                    sql("CREATE VIEW gap_fill_persisted_view AS SELECT * FROM " +
                      s"gap_fill_view_input GAP FILL (PARTITION BY p ORDER BY ts $values)")
                  },
                  condition = "INVALID_TEMP_OBJ_REFERENCE",
                  parameters = Map(
                    "obj" -> "VIEW",
                    "objName" -> "`spark_catalog`.`default`.`gap_fill_persisted_view`",
                    "tempObj" -> "VARIABLE",
                    "tempObjName" -> s"`$variable`"))
              }
          }
        }
      }
    }
  }

  test("a constant can be an expression that is replaced before it runs") {
    withReadings {
      val generator = generatorOf(
        "SELECT * FROM readings GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
          "ALIGN TO TIMESTAMP_NTZ '2026-01-01 00:10:00' - INTERVAL 5 MINUTES " +
          "RANGE BETWEEN TIMESTAMP_NTZ '2026-01-02 00:00:00' - INTERVAL 1 DAY " +
          "AND to_timestamp_ntz('2026-01-01 01:00:00') FILL (v CONSTANT nvl(NULL, 1)))")
      assert(generator.alignTo == Literal(ntz("2026-01-01 00:05:00")))
      assert(generator.rangeStart.contains(Literal(ntz("2026-01-01 00:00:00"))))
      assert(generator.rangeEnd.contains(Literal(ntz("2026-01-01 01:00:00"))))
      assert(generator.fillMethods == Seq(GapFillMethod.Null, GapFillMethod.Constant(Literal(1))))
      sql("SELECT * FROM (SELECT CAST(ts AS DATE) AS d FROM readings) GAP FILL (ORDER BY d " +
        "BIN WIDTH INTERVAL 1 DAY RANGE BETWEEN to_date('2026-01-01') AND DATE '2026-01-03')")
    }
  }

  test("the clause values that read the current time see the time of the whole query") {
    withReadings {
      withTempView("gap_fill_now") {
        val now = "localtimestamp()"
        val gapFillNow = "SELECT * FROM (SELECT p, ts, v, ts AS t FROM readings) GAP FILL (" +
          s"PARTITION BY p ORDER BY ts BIN WIDTH $now - ($now - INTERVAL 15 MINUTES) " +
          s"ALIGN TO $now RANGE BETWEEN $now - INTERVAL 1 DAY AND $now " +
          s"MAX GAP $now - ($now - INTERVAL 1 HOUR) FILL (t CONSTANT $now))"
        // A temporary view of a DataFrame keeps its analyzed plan, so each query that reads it
        // must still get its own time.
        sql(gapFillNow).createOrReplaceTempView("gap_fill_now")
        Seq(s"($gapFillNow)", "gap_fill_now").foreach { input =>
          val plan = sql(s"SELECT $now AS now, * FROM $input").queryExecution.optimizedPlan
          val time = plan.collectFirst { case p: Project => p.projectList.head }.get match {
            case Alias(Literal(micros: Long, TimestampNTZType), "now") => micros
          }
          val generator = generateOf(plan).generator
          // ALIGN TO, range_start, range_end and the CONSTANT, in clause order.
          assert(generator.collect { case Literal(micros: Long, TimestampNTZType) => micros } ==
            Seq(time, time - MICROS_PER_DAY, time, time))
          // BIN WIDTH and MAX GAP.
          assert(generator.collect { case Literal(micros: Long, _: DayTimeIntervalType) => micros }
            == Seq(15 * MICROS_PER_MINUTE, 60 * MICROS_PER_MINUTE))
        }
      }
      // Such a value is checked when the optimizer evaluates it. It is the current time, so
      // only the form of the values is checked.
      val query = "SELECT * FROM readings GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
        "RANGE BETWEEN localtimestamp() + INTERVAL 1 MICROSECOND AND localtimestamp())"
      val df = sql(query)
      // The error points at the GAP FILL clause, as an error of the analyzer does.
      val start = query.indexOf("GAP FILL")
      checkError(
        exception = intercept[AnalysisException](df.queryExecution.optimizedPlan),
        condition = "GAP_FILL_INVALID_RANGE",
        parameters = Map("rangeStart" -> "TIMESTAMP_NTZ '.+'", "rangeEnd" -> "TIMESTAMP_NTZ '.+'"),
        matchPVals = true,
        queryContext = Array(ExpectedContext(query.substring(start), start, query.length - 1)))
      // A cast of a special datetime string, such as 'today', reads the clock for itself, both in
      // a clause value and when a CONSTANT is cast to its column type, so it gives the date of
      // current_date() unless the query runs over midnight. A TIME CONSTANT that is cast to the
      // TIMESTAMP_NTZ type of its column gets the date of the whole query, from ComputeCurrentTime.
      Seq("true", "false").foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          val query = "SELECT current_date() AS today, * FROM (SELECT CAST(ts AS DATE) AS d, " +
            "CAST(ts AS DATE) AS d2, ts AS t FROM readings) GAP FILL (ORDER BY d " +
            "BIN WIDTH INTERVAL 1 DAY RANGE BETWEEN CAST('yesterday' AS DATE) AND " +
            "CAST('today' AS DATE) FILL (d2 CONSTANT 'today', t CONSTANT TIME '00:05:00'))"
          // Analysis keeps them as expressions, so that the optimizer evaluates them.
          val analyzed = generatorOf(query)
          val kept = (analyzed.rangeStart ++ analyzed.rangeEnd).toSeq ++
            analyzed.fillMethods.collect { case GapFillMethod.Constant(value) => value }
          assert(kept.size == 4 && kept.forall(!_.isInstanceOf[Literal]))
          // The optimizer gives the same values to a GAP FILL in a subquery.
          Seq(query, s"SELECT current_date() AS today WHERE EXISTS ($query)",
              s"SELECT current_date() AS today, (SELECT max(d2) FROM ($query)) AS d2").foreach {
            sqlText =>
              val plan = sql(sqlText).queryExecution.optimizedPlan
              val today = plan.collectFirst { case p: Project => p.projectList.head }.get match {
                case Alias(Literal(days: Int, DateType), "today") => days
              }
              val generators = plan.collectWithSubqueries {
                case Generate(generator: GapFillRows, _, _, _, _, _) => generator
              }
              assert(generators.size == 1)
              val generator = generators.head
              assert(generator.rangeStart.contains(Literal(today - 1, DateType)))
              assert(generator.rangeEnd.contains(Literal(today, DateType)))
              assert(generator.fillMethods == Seq(
                GapFillMethod.Constant(Literal(today, DateType)),
                GapFillMethod.Constant(Literal(
                  today * MICROS_PER_DAY + 5 * MICROS_PER_MINUTE, TimestampNTZType))))
          }
        }
      }
    }
  }

  test("the window function and the generator hold the same evaluated clause values") {
    withReadings {
      // SpecialDatetimeValues reads the clock for each cast of 'now', and the optimizer gives
      // the window function the values of the generator.
      val now = "CAST('now' AS TIMESTAMP_NTZ)"
      val query = "SELECT * FROM readings GAP FILL (PARTITION BY p ORDER BY ts " +
        s"BIN WIDTH INTERVAL 15 MINUTES ALIGN TO $now RANGE BETWEEN $now AND $now)"
      Seq(query, s"SELECT 1 WHERE EXISTS ($query)",
          s"SELECT (SELECT count(*) FROM ($query)) AS n").foreach { sqlText =>
        val plan = sql(sqlText).queryExecution.optimizedPlan
        val Seq(generator) = plan.collectWithSubqueries {
          case Generate(generator: GapFillRows, _, _, _, _, _) => generator
        }
        val Seq(neighbors) = plan.collectWithSubqueries { case w: Window =>
          w.windowExpressions.flatMap(_.collect { case n: GapFillNeighbors => n })
        }.flatten
        val values = Seq(generator.alignTo) ++ generator.rangeStart ++ generator.rangeEnd
        assert(values.forall(_.isInstanceOf[Literal]), sqlText)
        assert(Seq(neighbors.alignTo) ++ neighbors.rangeStart ++ neighbors.rangeEnd == values,
          sqlText)
      }
    }
  }

  test("each value column of the generator reads its own fields of the window function") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // GapFillRows finds the fields of a column from its own list of columns, where a NULL or
      // CONSTANT column has no field, and GapFillNeighbors builds the struct from the FFILL,
      // BFILL and LINEAR columns alone. Each method is tried in each position, in two column
      // orders of the input, and a few lists repeat a method.
      val input = "SELECT * FROM VALUES ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', " +
        "1, 2L, 3.0D, 4.0F, 5S) AS t(p, ts, a, b, c, d, e)"
      val inputs = Seq(input, s"SELECT c, a, ts, e, p, d, b FROM ($input)")
      val methods = Seq("FFILL", "BFILL", "LINEAR", "CONSTANT 0", "NULL")
      val lists = methods.permutations.toSeq ++ Seq(
        Seq("LINEAR", "LINEAR", "NULL", "BFILL", "BFILL"),
        Seq("CONSTANT 0", "NULL", "CONSTANT 0", "NULL", "FFILL"),
        Seq("NULL", "NULL", "NULL", "NULL", "NULL"))
      val queries = for {
        from <- inputs
        list <- lists
      } yield {
        val fills = Seq("a", "b", "c", "d", "e").zip(list).collect {
          case (column, method) if method != "NULL" => s"$column $method"
        }
        val fill = if (fills.isEmpty) "" else fills.mkString(" FILL (", ", ", ")")
        s"SELECT * FROM ($from) " +
          s"GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES$fill)"
      }
      // The query above GAP FILL drops the FFILL column a but keeps the later FFILL column e, so
      // a column pruning that drops a from only one of the two nodes fails here.
      val pruned = s"SELECT p, ts, e FROM ($input) GAP FILL (PARTITION BY p ORDER BY ts " +
        "BIN WIDTH INTERVAL 15 MINUTES FILL (a FFILL, e FFILL))"
      (queries :+ pruned).foreach { query =>
        val execution = sql(query).queryExecution
        Seq(execution.analyzed, execution.optimizedPlan).foreach { plan =>
          val generator = generateOf(plan).generator.asInstanceOf[GapFillRows]
          val Seq(function) = windowsOf(plan).flatMap(_.windowExpressions.flatMap(_.collect {
            case neighbors: GapFillNeighbors => neighbors
          }))
          // The struct that the generator reads is the one that the window function writes.
          assert(generator.neighbors.dataType == function.dataType, query)
          val withFields = generator.valueColumns.zip(generator.fillMethods).zipWithIndex.filter {
            case ((_, method), _) => GapFillNeighbors.hasValueFields(method)
          }
          // The window function reads these columns with these methods, in the same order.
          assert(function.valueColumns.map(_.canonicalized) ==
            withFields.map(_._1._1.canonicalized), query)
          assert(function.fillMethods == withFields.map(_._1._2), query)
          // The field that the generator reads first for each of them is the first field of
          // that column in the struct. Its name ends in the index of that column among the
          // columns of the window function.
          val fields = GapFillNeighbors.firstValueFields(generator.fillMethods)
          val names = function.dataType.fieldNames
          withFields.zipWithIndex.foreach { case (((_, method), column), index) =>
            val name = if (method == GapFillMethod.BackwardFill) "next" else "last"
            assert(names(fields(column)) == s"${name}_$index", query)
          }
        }
      }
    }
  }

  test("the GAP FILL generator rejects a window function struct of other value columns") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      val generator = generateOf(sql("SELECT * FROM VALUES ('p1', " +
        "TIMESTAMP_NTZ '2026-01-01 00:00:00', 1, 5S) AS t(p, ts, a, e) GAP FILL (PARTITION BY p " +
        "ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL (a FFILL, e FFILL))")
        .queryExecution.analyzed).generator.asInstanceOf[GapFillRows]
      val withoutA = generator.copy(
        valueColumns = generator.valueColumns.tail, fillMethods = generator.fillMethods.tail)
      val onlyE = GapFillNeighbors.structType(
        TimestampNTZType, withoutA.valueColumns.map(_.dataType), withoutA.fillMethods)
      val both = "STRUCT<next_time: TIMESTAMP_NTZ, first: BOOLEAN NOT NULL, last_0: INT, " +
        "last_1: SMALLINT>"
      val single = "STRUCT<next_time: TIMESTAMP_NTZ, first: BOOLEAN NOT NULL, last_0: SMALLINT>"
      // Each iterator checks the struct once, so the generator of the query itself passes.
      generator.newIterator()
      // The generator drops the FFILL column a and the window function keeps it, and the other
      // way round. Both columns have a field of their own type, so either way the types differ.
      Seq(
        (withoutA, single, both),
        (generator.copy(neighbors =
          generator.neighbors.asInstanceOf[AttributeReference].withDataType(onlyE)), both, single)
      ).foreach { case (broken, needed, given) =>
        checkError(
          exception = intercept[SparkException](broken.newIterator()),
          condition = "INTERNAL_ERROR",
          sqlState = "XX000",
          parameters = Map("message" ->
            (s"The GAP FILL generator needs a struct of type $needed, but its window function " +
              s"gives $given.")))
      }
    }
  }

  test("only a plan that holds GAP FILL has the GAP FILL generator tree pattern") {
    withReadings {
      // EvalGapFillCurrentTimeValues prunes on this pattern, so other generators skip the rule.
      Seq("SELECT explode(array(1, 2))",
        "SELECT * FROM readings LATERAL VIEW explode(array(1)) e AS x").foreach { query =>
        assert(!sql(query).queryExecution.analyzed.containsPattern(GAP_FILL_ROWS), query)
      }
      Seq(s"SELECT p FROM readings $gapFill",
        s"SELECT * FROM (SELECT * FROM readings $gapFill) g JOIN readings r ON g.p = r.p")
        .foreach { query =>
          assert(sql(query).queryExecution.analyzed.containsPattern(GAP_FILL_ROWS), query)
        }
      // In a subquery, the pattern is at the root of the subquery plan that holds GAP FILL.
      Seq(s"SELECT (SELECT count(*) FROM readings $gapFill) AS n",
        s"SELECT 1 WHERE EXISTS (SELECT 1 FROM readings $gapFill)").foreach { query =>
        val analyzed = sql(query).queryExecution.analyzed
        assert(analyzed.collectWithSubqueries { case p => p.subqueries }.flatten
          .exists(_.containsPattern(GAP_FILL_ROWS)), query)
      }
    }
  }

  test("GAP FILL output columns keep the table name of their input column") {
    withReadings {
      sql(s"SELECT t.p, t.ts, t.v, bin_start, is_generated FROM ($readings) AS t GAP FILL (" +
        "PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES BIN_START IS_GENERATED)")
      val join = "VALUES ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 1) AS a(p, ts, v) " +
        "JOIN VALUES ('p1', 2) AS b(p, v) ON a.p = b.p " +
        "GAP FILL (PARTITION BY a.p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)"
      sql(s"SELECT a.p, b.p, a.v, b.v FROM $join")
      checkAnalysisError(s"SELECT v FROM $join", "AMBIGUOUS_REFERENCE",
        Map("name" -> "`v`", "referenceNames" -> "[`a`.`v`, `b`.`v`]"), "v")
      // A table alias replaces every table name.
      sql(s"SELECT g.p, g.v FROM readings $gapFill AS g")
      checkAnalysisError(s"SELECT readings.v FROM readings $gapFill AS g",
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        Map("objectName" -> "`readings`.`v`", "proposal" -> "`g`.`ts`, `g`.`v`, `g`.`p`"),
        "readings.v")
    }
  }

  test("GAP FILL keeps the letter case of each input column") {
    withReadingsAnd(SQLConf.CASE_SENSITIVE.key -> "false") {
      for {
        columns <- Seq("p, ts, v, w", "p, ts, v, V, w", "p, ts, V, w, v", "p, ts, TS, v, w",
          "p, TS, ts, v, w", "p, P, ts, v, w", "P, p, TS, ts, w, V, v, W")
        clause <- Seq(
          "PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL (v FFILL, w BFILL)",
          "PARTITION BY P ORDER BY TS BIN WIDTH INTERVAL 15 MINUTES FILL (V FFILL, W BFILL)")
      } {
        val input = s"SELECT $columns FROM (SELECT *, v * 10 AS w FROM readings)"
        val df = sql(s"SELECT * FROM ($input) GAP FILL ($clause)")
        assert(df.columns.mkString(", ") == columns, clause)
        // The generator reads and returns a repeated column only once.
        val generate = generateOf(df.queryExecution.analyzed)
        assert(generate.generatorOutput.length == 3, s"$columns: $clause")
        // Each copy of a column has the values of that column, also in the two added rows.
        val rows = Seq(
          ("00:00", 90, 900), ("00:15", 90, 750), ("00:30", 90, 750), ("00:45", 75, 750))
        checkAnswer(df, rows.map { case (time, v, w) =>
          Row.fromSeq(columns.toLowerCase(Locale.ROOT).split(", ").toSeq.map {
            case "p" => "p1"
            case "ts" => ntz(s"2026-01-01 $time:00")
            case "v" => v
            case "w" => w
          })
        })
      }
    }
  }

  test("GAP FILL keeps the CHAR type and the comment of its input columns") {
    withSQLConf((SQLConf.GAP_FILL_ENABLED.key -> "true") +: charConfs(): _*) {
      withTable("gap_fill_char") {
        sql("CREATE TABLE gap_fill_char (p STRING, ts TIMESTAMP_NTZ, c CHAR(5), " +
          "w STRING COMMENT 'hello') USING parquet")
        val df = sql(s"SELECT * FROM gap_fill_char $gapFill WHERE c = 'ab'")
        assert(CharVarcharUtils.getRawType(df.schema("c").metadata).contains(CharType(5)))
        assert(df.schema("w").getComment().contains("hello"))
        // The comparison pads 'ab' to the CHAR length, as it does without GAP FILL.
        assert(df.queryExecution.optimizedPlan.exists(_.expressions.exists(_.exists {
          case Literal(v: UTF8String, _) => v.toString == "ab   "
          case _ => false
        })))
      }
    }
  }

  test("a CONSTANT on a CHAR or VARCHAR column is padded and checked as an INSERT does") {
    val createTable = "CREATE TABLE gap_fill_char_constant (ts TIMESTAMP_NTZ, c CHAR(5), " +
      "w VARCHAR(2)) USING parquet"
    def fill(columns: String, input: String = "gap_fill_char_constant"): String =
      s"SELECT * FROM $input GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL ($columns))"
    // The last two keep CHAR and VARCHAR as their own types in the plan.
    Seq(
      Nil,
      Seq(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true"),
      Seq(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true")).foreach { confs =>
      withSQLConf((SQLConf.GAP_FILL_ENABLED.key -> "true") +: charConfs(confs: _*): _*) {
        withTable("gap_fill_char_constant") {
          sql(createTable)
          val schema = spark.table("gap_fill_char_constant").schema
          assert(generatorOf(fill("c CONSTANT 'ab', w CONSTANT 'xy'")).fillMethods == Seq(
            GapFillMethod.Constant(Literal.create("ab   ", schema("c").dataType)),
            GapFillMethod.Constant(Literal.create("xy", schema("w").dataType))))
          assert(generatorOf(fill("c CONSTANT NULL")).fillMethods.head ==
            GapFillMethod.Constant(Literal(null, schema("c").dataType)))
          checkError(
            exception = intercept[SparkRuntimeException](sql(fill("w CONSTANT 'xyz'"))),
            condition = "EXCEED_LIMIT_LENGTH",
            parameters = Map("limit" -> "2"))
          // A value that reads the clock is padded and checked too, when the optimizer
          // evaluates it. This one always gives 'true'.
          val clock = "CAST(current_date() IS NOT NULL AS STRING)"
          val optimized = sql(fill(s"c CONSTANT $clock")).queryExecution.optimizedPlan
          assert(generateOf(optimized).generator.asInstanceOf[GapFillRows].fillMethods.head ==
            GapFillMethod.Constant(Literal.create("true ", schema("c").dataType)))
          // Analysis passes, and the optimizer raises the error.
          val tooLong = sql(fill("w CONSTANT CAST(current_date() AS STRING)"))
          checkError(
            exception = intercept[SparkRuntimeException](tooLong.queryExecution.optimizedPlan),
            condition = "EXCEED_LIMIT_LENGTH",
            parameters = Map("limit" -> "2"))
        }
      }
    }
    // With first-class types a CAST also makes a CHAR or VARCHAR column. Its type is then only in
    // its data type, not in its metadata as for a table column.
    val castInput =
      "(SELECT ts, CAST('a' AS CHAR(5)) AS c, CAST('b' AS VARCHAR(2)) AS w FROM readings)"
    Seq(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS)
      .foreach { conf =>
        withReadings {
          withSQLConf(charConfs(conf.key -> "true"): _*) {
            assert(generatorOf(fill("c CONSTANT 'ab', w CONSTANT 'xy'", castInput)).fillMethods ==
              Seq(
                GapFillMethod.Constant(Literal.create("ab   ", CharType(5))),
                GapFillMethod.Constant(Literal.create("xy", VarcharType(2)))))
            checkError(
              exception = intercept[SparkRuntimeException](
                sql(fill("w CONSTANT 'xyz'", castInput))),
              condition = "EXCEED_LIMIT_LENGTH",
              parameters = Map("limit" -> "2"))
          }
        }
      }
    // The legacy conf alone takes the value as a STRING, as an INSERT does. The columns still
    // have CHAR and VARCHAR as their raw types, as the table is made with the default confs.
    withSQLConf((SQLConf.GAP_FILL_ENABLED.key -> "true") +: charConfs(): _*) {
      withTable("gap_fill_char_constant") {
        sql(createTable)
        withSQLConf(charConfs(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true"): _*) {
          val schema = spark.table("gap_fill_char_constant").schema
          assert(CharVarcharUtils.getRawType(schema("c").metadata).contains(CharType(5)))
          assert(generatorOf(fill("c CONSTANT 'ab'")).fillMethods == Seq(
            GapFillMethod.Constant(Literal.create("ab", schema("c").dataType)),
            GapFillMethod.Null))
          assert(generatorOf(fill("w CONSTANT 'xyz'")).fillMethods == Seq(
            GapFillMethod.Null,
            GapFillMethod.Constant(Literal.create("xyz", schema("w").dataType))))
          // First-class CHAR and VARCHAR types still check the value.
          withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
            checkError(
              exception = intercept[SparkRuntimeException](sql(fill("w CONSTANT 'xyz'"))),
              condition = "EXCEED_LIMIT_LENGTH",
              parameters = Map("limit" -> "2"))
          }
        }
      }
    }
  }

  test("a CONSTANT with a NULL element on a CHAR or VARCHAR array column keeps the NULL") {
    // With first-class types, these columns are an ARRAY<CHAR(3)> and an ARRAY<VARCHAR(3)> that
    // hold no NULL element. The other elements are still padded and checked.
    val input = "(SELECT ts, array(CAST('a' AS CHAR(3))) AS c, " +
      "array(CAST('b' AS VARCHAR(3))) AS w FROM readings)"
    def fill(columns: String): String =
      s"SELECT * FROM $input GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL ($columns))"
    Seq(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS)
      .foreach { conf =>
        Seq("true", "false").foreach { ansi =>
          withReadingsAnd((SQLConf.ANSI_ENABLED.key -> ansi) +: charConfs(conf.key -> "true"): _*) {
            assert(generatorOf(fill("c CONSTANT array('ab', NULL), w CONSTANT array('ab', NULL)"))
              .fillMethods == Seq(
                GapFillMethod.Constant(Literal.create(Seq("ab ", null), ArrayType(CharType(3)))),
                GapFillMethod.Constant(Literal.create(Seq("ab", null), ArrayType(VarcharType(3))))))
            checkError(
              exception = intercept[SparkRuntimeException](
                sql(fill("w CONSTANT array('abcd', NULL)"))),
              condition = "EXCEED_LIMIT_LENGTH",
              parameters = Map("limit" -> "3"))
          }
        }
      }
  }

  test("FFILL and BFILL take a value of any type") {
    withReadings {
      val point = "X'0101000000000000000000F03F0000000000000040'"
      val values = Seq("map('a', v)", "parse_json('1')", s"st_geomfromwkb($point)",
        s"st_geogfromwkb($point)", "make_interval(0, 0, 0, 1, 0, 0, 0)",
        "named_struct('m', map('a', v))")
      val columns = values.indices.map(i => s"c$i")
      val input = values.zip(columns).map { case (v, c) => s"$v AS $c" }.mkString(", ")
      Seq("FFILL", "BFILL").foreach { method =>
        val fill = columns.map(c => s"$c $method").mkString(", ")
        sql(s"SELECT * FROM (SELECT ts, $input FROM readings) GAP FILL (ORDER BY ts " +
          s"BIN WIDTH INTERVAL 15 MINUTES FILL ($fill))").queryExecution.assertAnalyzed()
      }
    }
  }

  test("a hidden column of a USING join cannot be used in or after GAP FILL") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      val using = "VALUES ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 1) AS t1(k, ts, v) " +
        "JOIN VALUES ('p1', 2) AS t2(k, w) USING (k)"
      val partitionBy = "GAP FILL (PARTITION BY t2.k ORDER BY ts BIN WIDTH INTERVAL 1 HOUR)"
      checkAnalysisError(
        s"SELECT * FROM $using $partitionBy",
        "GAP_FILL_COLUMNS_NOT_IN_INPUT",
        Map("columnName" -> "`t2`.`k`", "clause" -> "PARTITION BY"), partitionBy)
      // A column that is not in the input comes before a nested column in an earlier clause.
      val fill =
        "GAP FILL (PARTITION BY s.a ORDER BY ts BIN WIDTH INTERVAL 1 HOUR FILL (t2.k NULL))"
      checkAnalysisError(
        "SELECT * FROM VALUES ('p1', named_struct('a', 1), TIMESTAMP_NTZ '2026-01-01 00:00:00') " +
          s"AS t1(k, s, ts) JOIN VALUES ('p1') AS t2(k) USING (k) $fill",
        "GAP_FILL_COLUMNS_NOT_IN_INPUT",
        Map("columnName" -> "`t2`.`k`", "clause" -> "FILL"), fill)
      val gapFilled = s"$using GAP FILL (PARTITION BY k ORDER BY ts BIN WIDTH INTERVAL 1 HOUR)"
      assert(sql(s"SELECT * FROM $gapFilled").columns.toSeq == Seq("k", "ts", "v", "w"))
      sql(s"SELECT t1.k, k FROM $gapFilled")
      val allColumns = "`t1`.`k`, `t2`.`w`, `t1`.`v`, `t1`.`ts`"
      Seq(
        s"SELECT t2.k FROM $gapFilled" -> allColumns,
        s"SELECT k FROM $gapFilled WHERE t2.k = 'p1'" -> allColumns,
        s"SELECT k FROM $gapFilled ORDER BY t2.k" -> "`t1`.`k`").foreach { case (query, proposal) =>
        checkAnalysisError(query, "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          Map("objectName" -> "`t2`.`k`", "proposal" -> proposal), "t2.k")
      }
    }
  }

  test("an optional reference after GAP FILL to a column it hides is NULL") {
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      val gapFilled = "VALUES ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 1) AS t1(k, ts, v) " +
        "JOIN VALUES ('p1', 2) AS t2(k, w) USING (k) " +
        "GAP FILL (PARTITION BY k ORDER BY ts BIN WIDTH INTERVAL 1 HOUR)"
      // GAP FILL hides the right key of the USING join and the column of its window function.
      Seq(s"SELECT k FROM $gapFilled ORDER BY t2.k?",
          s"SELECT k FROM $gapFilled WHERE neighbors? IS NULL").foreach { query =>
        val plan = sql(query).queryExecution.analyzed
        assert(plan.exists(_.expressions.exists(_.exists {
          case Literal(null, NullType) => true
          case _ => false
        })), plan.treeString)
      }
      // Without the `?`, the reference fails as before.
      val allColumns = "`t1`.`k`, `t1`.`ts`, `t1`.`v`, `t2`.`w`"
      checkAnalysisError(s"SELECT k FROM $gapFilled WHERE neighbors IS NULL",
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        Map("objectName" -> "`neighbors`", "proposal" -> allColumns), "neighbors")
    }
  }

  test("a metadata column of the input cannot be used in or after GAP FILL") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      withTempDir { dir =>
        val path = new File(dir, "readings").getCanonicalPath
        sql(readings).write.parquet(path)
        val input = s"parquet.`$path`"
        val fillMetadata =
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL (_metadata FFILL))"
        checkAnalysisError(s"SELECT * FROM $input $fillMetadata", "GAP_FILL_COLUMNS_NOT_IN_INPUT",
          Map("columnName" -> "`_metadata`", "clause" -> "FILL"), fillMetadata)
        val gapFilled = s"$input $gapFill"
        Seq(
          s"SELECT _metadata FROM $gapFilled",
          s"SELECT p FROM $gapFilled WHERE _metadata.file_size > 0",
          s"SELECT p FROM $gapFilled ORDER BY _metadata.file_name",
          s"SELECT p FROM $gapFilled GROUP BY p HAVING max(_metadata.file_size) > 0")
          .foreach { query =>
            checkAnalysisError(query, "GAP_FILL_METADATA_COLUMN_NOT_SUPPORTED",
              Map("columnName" -> "`_metadata`"), gapFill)
          }
        // Selected before GAP FILL, it is a normal column, also as a PARTITION BY column.
        sql(s"SELECT _metadata.file_size FROM (SELECT *, _metadata FROM $input) $gapFill")
        sql(s"SELECT _metadata.file_size FROM (SELECT *, _metadata FROM $input) " +
          "GAP FILL (PARTITION BY _metadata ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)")
          .queryExecution.assertAnalyzed()
        // The file can be on either side of a join.
        val clause = "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)"
        Seq(
          s"$input AS a JOIN VALUES ('p1', 2) AS b(k, w) ON a.p = b.k",
          s"VALUES ('p1', 2) AS b(k, w) JOIN $input AS a ON a.p = b.k").foreach { join =>
          checkAnalysisError(s"SELECT _metadata FROM $join $clause",
            "GAP_FILL_METADATA_COLUMN_NOT_SUPPORTED", Map("columnName" -> "`_metadata`"), clause)
        }
        // When a select above GAP FILL drops the column that GAP FILL outputs for a selected
        // metadata column, a later reference resolves to the column of the input.
        val dropped = "SELECT _metadata.file_size FROM (SELECT p, ts FROM " +
          s"(SELECT *, _metadata FROM $input) $clause)"
        checkAnalysisError(dropped, "GAP_FILL_METADATA_COLUMN_NOT_SUPPORTED",
          Map("columnName" -> "`_metadata`"), clause, sqlState = Some("0A000"))
      }
    }
  }

  // GAP FILL inputs over `readings` that read a CTE whose body refers to an outer query.
  private val cteClause = "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)"
  private val cteOuter = "SELECT * FROM VALUES (TIMESTAMP_NTZ '2026-01-01 00:10:00') AS o(x)"
  private val correlatedCte = "c AS (SELECT * FROM readings WHERE ts > o.x)"

  private def checkCorrelatedCteInputs(): Unit = {
    Seq(
      s"$cteOuter WHERE EXISTS (WITH $correlatedCte SELECT 1 FROM c $cteClause)",
      s"$cteOuter WHERE EXISTS (WITH $correlatedCte, d AS (SELECT * FROM c) " +
        s"SELECT 1 FROM d $cteClause)",
      s"$cteOuter WHERE EXISTS (WITH $correlatedCte SELECT 1 FROM c " +
        s"JOIN (SELECT * FROM c $cteClause) g ON c.p = g.p)",
      s"$cteOuter, LATERAL (WITH $correlatedCte SELECT * FROM c $cteClause)").foreach { query =>
      checkAnalysisError(query, "GAP_FILL_CORRELATED_INPUT", Map.empty, cteClause)
    }
    // The same CTE is fine when GAP FILL does not read it.
    sql(s"$cteOuter WHERE EXISTS (WITH $correlatedCte SELECT 1 FROM c " +
      s"JOIN (SELECT * FROM readings $cteClause) g ON c.p = g.p)").queryExecution.assertAnalyzed()
  }

  // Metadata columns above GAP FILL over the table `gap_fill_metadata`.
  private val metadataClause = "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)"

  private def checkMetadataColumnsOfTable(): Unit = {
    val table = s"gap_fill_metadata $metadataClause"
    val join = "gap_fill_metadata a JOIN gap_fill_metadata b ON a.p = b.p"
    val using = "readings a JOIN readings b USING (p, ts, v) JOIN gap_fill_metadata c ON a.p = c.p"
    val joinClause = "GAP FILL (PARTITION BY a.p ORDER BY a.ts BIN WIDTH INTERVAL 15 MINUTES)"
    Seq(
      s"SELECT _metadata.file_size FROM $table" -> metadataClause,
      s"SELECT p FROM $table WHERE _metadata.file_size > 0" -> metadataClause,
      s"SELECT p FROM $table ORDER BY _metadata.file_name" -> metadataClause,
      s"SELECT g._metadata.file_size FROM $table AS g" -> s"$metadataClause AS g",
      s"SELECT a._metadata.file_size FROM $join $joinClause" -> joinClause,
      s"SELECT b._metadata.file_size FROM $join $joinClause" -> joinClause,
      s"SELECT c._metadata.file_size FROM $using $joinClause" -> joinClause).foreach {
      case (query, fragment) =>
        checkAnalysisError(query, "GAP_FILL_METADATA_COLUMN_NOT_SUPPORTED",
          Map("columnName" -> "`_metadata`"), fragment)
    }
    // Selected before GAP FILL, it is a normal column.
    sql("SELECT m.file_size FROM (SELECT *, _metadata AS m FROM gap_fill_metadata) " +
      metadataClause).queryExecution.assertAnalyzed()
  }

  private def checkMetadataColumnOfTableInHaving(): Unit = {
    checkAnalysisError(
      s"SELECT p FROM gap_fill_metadata $metadataClause GROUP BY p " +
        "HAVING max(_metadata.file_size) > 0",
      "GAP_FILL_METADATA_COLUMN_NOT_SUPPORTED", Map("columnName" -> "`_metadata`"), metadataClause)
  }

  test("GAP FILL rejects an input that reads a CTE whose body references an outer query") {
    withReadings {
      checkCorrelatedCteInputs()
    }
  }

  test("a metadata column of a catalog table cannot be used after GAP FILL") {
    withReadings {
      withTable("gap_fill_metadata") {
        sql("CREATE TABLE gap_fill_metadata USING parquet AS SELECT * FROM readings")
        checkMetadataColumnsOfTable()
        checkMetadataColumnOfTableInHaving()
      }
    }
  }

  test("a DataFrame sort on an input column does not pass the column through GAP FILL") {
    withReadings {
      val input = spark.table("readings")
      val gapFilled = sql(s"SELECT * FROM readings $gapFill")
      // A partition column passes through, so it can be used above GAP FILL.
      gapFilled.orderBy(input("p")).queryExecution.assertAnalyzed()
      // The operator parameter shows the Sort with the id of `v`, which changes from run to run,
      // so the id matches any number.
      checkError(
        exception = intercept[AnalysisException](gapFilled.orderBy(input("v"))),
        condition = "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION",
        sqlState = Some("XX000"),
        parameters = Map(
          "missingAttributes" -> "\"v\"",
          "input" -> "\"p\", \"ts\", \"v\"",
          "operator" -> "!Sort \\[v#\\d+ ASC NULLS FIRST\\], true",
          "operation" -> "\"v\""),
        matchPVals = true)
    }
  }

  test("a column of a GAP FILL DataFrame resolves by its plan id") {
    withReadingsAnd(SQLConf.OPERATOR_PIPE_SYNTAX_ENABLED.key -> "true") {
      Seq(s"SELECT * FROM readings $gapFill", s"FROM readings |> $gapFill").foreach { query =>
        // Spark Connect puts the plan id of a DataFrame on its parsed plan and on its columns.
        val plan = spark.sessionState.sqlParser.parsePlan(query)
        plan.setTagValue(LogicalPlan.PLAN_ID_TAG, 0L)
        val v = UnresolvedAttribute("v")
        v.setTagValue(LogicalPlan.PLAN_ID_TAG, 0L)
        assert(classic.Dataset.ofRows(spark, Project(Seq(v), plan)).columns.toSeq == Seq("v"))
      }
    }
  }

  test("a column of a GAP FILL DataFrame over a USING join resolves by its plan id") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.OPERATOR_PIPE_SYNTAX_ENABLED.key -> "true") {
      // The right key of a USING join is a hidden column, so the GAP FILL Project gets the hidden
      // output tag. The analyzer copies tags only into a node without tags, so GAP FILL must copy
      // the plan id itself.
      val query = "FROM VALUES ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 1) AS t1(k, ts, v) " +
        "JOIN VALUES ('p1', 2) AS t2(k, w) USING (k) " +
        "|> GAP FILL (PARTITION BY k ORDER BY ts BIN WIDTH INTERVAL 1 HOUR)"
      val plan = spark.sessionState.sqlParser.parsePlan(query)
      assert(plan.isInstanceOf[UnresolvedGapFill], plan.nodeName)
      plan.setTagValue(LogicalPlan.PLAN_ID_TAG, 0L)
      val analyzed = classic.Dataset.ofRows(spark, plan).queryExecution.analyzed
      val gapFillProject = analyzed.collectFirst {
        case p @ Project(_, Generate(_: GapFillRows, _, _, _, _, _)) => p
      }.get
      assert(gapFillProject.getTagValue(Project.hiddenOutputTag).isDefined)
      val v = UnresolvedAttribute("v")
      v.setTagValue(LogicalPlan.PLAN_ID_TAG, 0L)
      assert(classic.Dataset.ofRows(spark, Project(Seq(v), plan)).columns.toSeq == Seq("v"))
    }
  }

  test("GAP FILL passes only its partition columns after the optimizer prunes its input") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.PLAN_CHANGE_VALIDATION.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (p STRING, ts TIMESTAMP_NTZ, v INT) USING parquet")
        sql("INSERT INTO t VALUES ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 90), " +
          "('p1', TIMESTAMP_NTZ '2026-01-01 00:45:00', 75)")
        val (t0, t15, t30, t45) = (ntz("2026-01-01 00:00:00"), ntz("2026-01-01 00:15:00"),
          ntz("2026-01-01 00:30:00"), ntz("2026-01-01 00:45:00"))
        // A constant column, or a constant time column, frees an input of the GAP FILL Generate,
        // and the optimizer prunes it. A constant before the partition column moves its position.
        Seq(
          "ts, 'x' AS c, p, v" -> Seq(Row(t0, "x", "p1", 90), Row(t15, null, "p1", null),
            Row(t30, null, "p1", null), Row(t45, "x", "p1", 75)),
          "TIMESTAMP_NTZ '2026-01-01 00:00:00' AS ts, p, v" ->
            Seq(Row(t0, "p1", 90), Row(t0, "p1", 75)),
          "ts, p, 'x' AS c, v" -> Seq(Row(t0, "p1", "x", 90), Row(t15, "p1", null, null),
            Row(t30, "p1", null, null), Row(t45, "p1", "x", 75))
        ).foreach { case (columns, expected) =>
          val df = sql(s"SELECT * FROM (SELECT $columns FROM t) $gapFill")
          val generate = generateOf(df.queryExecution.optimizedPlan)
          assert(generate.requiredChildOutput.map(_.name) == Seq("p"), columns)
          checkAnswer(df, expected)
        }
      }
    }
  }

  test("GAP FILL in a LATERAL subquery over one row stays below the join") {
    withReadings {
      Seq("ts2", "w, ts2").foreach { columns =>
        val df = sql(s"SELECT * FROM readings, LATERAL (SELECT $columns FROM " +
          "(SELECT TIMESTAMP_NTZ '2026-01-01 00:00:00' AS ts2, 1 AS w) GAP FILL (ORDER BY ts2 " +
          "BIN WIDTH INTERVAL 15 MINUTES RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:00:00' " +
          "AND TIMESTAMP_NTZ '2026-01-01 01:00:00'))")
        // GAP FILL reads its one row, not the rows of readings.
        assert(!generateOf(df.queryExecution.optimizedPlan).child.output.exists(_.name == "p"))
      }
    }
  }

  test("GAP FILL accepts an input whose own subquery refers to the input") {
    withReadings {
      Seq(
        "SELECT * FROM readings r WHERE EXISTS (SELECT 1 FROM readings u WHERE u.v = r.v)",
        "SELECT p, ts, (SELECT max(u.v) FROM readings u WHERE u.p = r.p) AS v FROM readings r",
        "SELECT r.p, r.ts, l.v FROM readings r, LATERAL (SELECT r.v + 1 AS v) l").foreach {
        input => sql(s"SELECT * FROM ($input) $gapFill").queryExecution.assertAnalyzed()
      }
    }
  }

  test("GAP FILL rejects an input that references an outer query") {
    withReadings {
      Seq("", "PARTITION BY p").foreach { partitionBy =>
        val clause = s"GAP FILL ($partitionBy ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)"
        val query = "SELECT * FROM VALUES ('p1') AS o(p), LATERAL (" +
          s"SELECT * FROM (SELECT * FROM readings WHERE readings.p = o.p) $clause)"
        checkAnalysisError(query, "GAP_FILL_CORRELATED_INPUT", Map.empty, clause,
          sqlState = Some("0A000"))
      }
      // A clause column of the outer query is not a column of the input.
      val outerPartitionBy = "GAP FILL (PARTITION BY o.p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)"
      checkAnalysisError(
        s"SELECT * FROM VALUES ('p1') AS o(p), LATERAL (SELECT * FROM readings $outerPartitionBy)",
        "GAP_FILL_COLUMNS_NOT_IN_INPUT",
        Map("columnName" -> "`o`.`p`", "clause" -> "PARTITION BY"), outerPartitionBy)
      // Neither is a nested field of one. Under HAVING the field resolves without an alias. It
      // comes before a nested column of the input in an earlier clause.
      val outer = "(SELECT named_struct('a', 'p1') AS s) AS o"
      val nestedClause =
        "GAP FILL (PARTITION BY n.a ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL (s.a NULL))"
      val sub = s"SELECT 1 FROM (SELECT *, named_struct('a', 1) AS n FROM readings) $nestedClause"
      Seq(
        s"SELECT * FROM $outer WHERE EXISTS ($sub)",
        s"SELECT count(*) FROM $outer GROUP BY s HAVING EXISTS ($sub)").foreach { query =>
        checkAnalysisError(query, "GAP_FILL_COLUMNS_NOT_IN_INPUT",
          Map("columnName" -> "`o`.`s`", "clause" -> "FILL"), nestedClause)
      }
      // A clause error comes first.
      val timeClause = "GAP FILL (ORDER BY v BIN WIDTH INTERVAL 15 MINUTES)"
      checkAnalysisError(
        "SELECT * FROM VALUES ('p1') AS o(p), LATERAL (" +
          s"SELECT * FROM (SELECT * FROM readings WHERE readings.p = o.p) $timeClause)",
        "GAP_FILL_TIME_TYPE_MISMATCH", Map("columnName" -> "`v`", "columnType" -> "\"INT\""),
        timeClause)
      // An outer reference above GAP FILL is fine.
      sql(s"SELECT * FROM VALUES (90) AS o(v) WHERE EXISTS (" +
        s"SELECT 1 FROM readings $gapFill AS g WHERE g.v = o.v)")
    }
  }

  test("GAP FILL rejects a streaming input") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      withTempView("rates") {
        spark.readStream.format("rate").load().createOrReplaceTempView("rates")
        val clause = "GAP FILL (ORDER BY timestamp BIN WIDTH INTERVAL 1 MINUTE)"
        checkAnalysisError(s"SELECT * FROM rates $clause",
          "GAP_FILL_STREAMING_NOT_SUPPORTED", Map.empty, clause, sqlState = Some("0A000"))
        // A clause error comes first.
        val timeClause = "GAP FILL (ORDER BY value BIN WIDTH INTERVAL 1 MINUTE)"
        checkAnalysisError(
          s"SELECT * FROM rates $timeClause",
          "GAP_FILL_TIME_TYPE_MISMATCH",
          Map("columnName" -> "`value`", "columnType" -> "\"BIGINT\""), timeClause)
      }
    }
  }

  test("a recursive reference cannot be below GAP FILL") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      def recursive(step: String, query: String): String =
        s"""WITH RECURSIVE r(ts, v) AS (
           |  SELECT TIMESTAMP_NTZ '2026-01-01 00:00:00', 1
           |  UNION ALL
           |  SELECT ts + INTERVAL 1 HOUR, v + 1 FROM $step WHERE v < 3)
           |$query""".stripMargin
      val clause = "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)"
      checkError(
        exception = intercept[AnalysisException] {
          sql(recursive(s"(SELECT * FROM r $clause)", "SELECT * FROM r"))
        },
        condition = "INVALID_RECURSIVE_REFERENCE.PLACE",
        parameters = Map.empty)
      // GAP FILL over the result of the recursion is fine.
      sql(recursive("r", s"SELECT * FROM r $clause")).queryExecution.assertAnalyzed()
    }
  }

  test("one GAP FILL used twice in a self-join or a self-union gets its own columns") {
    withReadings {
      withTempView("g") {
        val clause = "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
          "BIN_START IS_GENERATED)"
        sql(s"SELECT * FROM readings $clause AS x").createOrReplaceTempView("g")
        val cte = s"WITH g AS (SELECT * FROM readings $clause AS x) "
        val join = "SELECT a.v, b.v FROM g a JOIN g b ON a.p = b.p AND a.bin_start = b.bin_start"
        val union = "SELECT * FROM g UNION ALL SELECT * FROM g"
        Seq(join, union, cte + join, cte + union).foreach { query =>
          val df = sql(query)
          // CheckAnalysis and the optimizer see each CTE reference inlined.
          val plan = InlineCTE(alwaysInline = true)(df.queryExecution.analyzed)
          val Seq(g1, g2) =
            plan.collect { case g @ Generate(_: GapFillRows, _, _, _, _, _) => g }
          assert(g1.outputSet.intersect(g2.outputSet).isEmpty)
          assert(g1.child.outputSet.intersect(g2.child.outputSet).isEmpty)
          // Each GAP FILL gives the 2 input rows and the 2 added rows.
          assert(df.count() == (if (query.endsWith(join)) 4 else 8))
        }
      }
    }
  }

  test("over an input that resolved in time, each pass of the checks reports clause errors in " +
      "clause order") {
    withReadings {
      checkAnalysisError(
        "SELECT * FROM readings GAP FILL (ORDER BY ts BIN WIDTH 1 + true FILL (nope NULL))",
        "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
        Map("sqlExpr" -> "\"(1 + true)\"", "left" -> "\"INT\"", "right" -> "\"BOOLEAN\""),
        "1 + true")
      // UNRESOLVED_MAP_KEY comes from the first pass, so it comes before the type error of the
      // second pass in the earlier BIN WIDTH clause.
      Seq("INTERVAL 15 MINUTES", "1 + true").foreach { binWidth =>
        val mapKey = s"SELECT * FROM readings GAP FILL (ORDER BY ts BIN WIDTH $binWidth " +
          "FILL (v CONSTANT map('a', 1)[a]))"
        val key = mapKey.indexOf("[a]") + 1
        checkError(
          exception = intercept[AnalysisException](sql(mapKey)),
          condition = "UNRESOLVED_MAP_KEY.WITH_SUGGESTION",
          parameters = Map("objectName" -> "`a`", "proposal" -> "`p`, `v`, `ts`"),
          context = ExpectedContext("a", key, key))
      }
    }
  }

  test("an unaligned row gets its bin start, and the appended columns come last") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      val df = sql("SELECT * FROM VALUES " +
        "(TIMESTAMP_NTZ '2026-01-01 00:07:00', 60, 'p2', 'a'), " +
        "(TIMESTAMP_NTZ '2026-01-01 00:30:00', 50, 'p2', 'b') AS t(ts, v, p, w) " +
        "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
        "IS_GENERATED BIN_START)")
      assert(df.columns.toSeq == Seq("ts", "v", "p", "w", "bin_start", "is_generated"))
      checkAnswer(df, Seq(
        Row(ntz("2026-01-01 00:00:00"), null, "p2", null, ntz("2026-01-01 00:00:00"), true),
        Row(ntz("2026-01-01 00:07:00"), 60, "p2", "a", ntz("2026-01-01 00:00:00"), false),
        Row(ntz("2026-01-01 00:15:00"), null, "p2", null, ntz("2026-01-01 00:15:00"), true),
        Row(ntz("2026-01-01 00:30:00"), 50, "p2", "b", ntz("2026-01-01 00:30:00"), false)))
    }
  }

  test("a row with a NULL time is kept unchanged and adds or fills no row") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      val input = "SELECT * FROM VALUES ('p1', CAST(NULL AS TIMESTAMP_NTZ), 7), " +
        "('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', NULL), " +
        "('p1', TIMESTAMP_NTZ '2026-01-01 00:30:00', 3), " +
        "('p2', CAST(NULL AS TIMESTAMP_NTZ), 1), ('p2', CAST(NULL AS TIMESTAMP_NTZ), 2) " +
        "AS t(p, ts, v)"
      def query(range: String, fill: String): String = s"SELECT * FROM ($input) GAP FILL " +
        s"(PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES $range $fill BIN_START " +
        "IS_GENERATED)"
      // The window function reads only FFILL, BFILL and LINEAR columns, so with no FILL clause or
      // only a CONSTANT it has no value column, and a row with a NULL time still keeps its value.
      // The value 7 of the row with a NULL time is never the value before or after a gap, so the
      // row at 00:15 gets NULL with FFILL and LINEAR, and 3 with BFILL.
      Seq(("FILL (v FFILL)", null, 3), ("FILL (v BFILL)", 3, null), ("FILL (v LINEAR)", null, null),
        ("", null, null), ("FILL (v CONSTANT 0)", 0, 0)).foreach {
        case (fill, inGap, afterLast) =>
          val rows = Seq(
            Row("p1", null, 7, null, false),
            Row("p1", ntz("2026-01-01 00:00:00"), null, ntz("2026-01-01 00:00:00"), false),
            // The value of the row with a NULL time does not fill the gap.
            Row("p1", ntz("2026-01-01 00:15:00"), inGap, ntz("2026-01-01 00:15:00"), true),
            Row("p1", ntz("2026-01-01 00:30:00"), 3, ntz("2026-01-01 00:30:00"), false),
            Row("p2", null, 1, null, false),
            Row("p2", null, 2, null, false))
          checkAnswer(sql(query("", fill)), rows)
          // A partition whose rows all have a NULL time keeps its rows and gets no added row,
          // also with RANGE BETWEEN.
          checkAnswer(
            sql(query("RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:00:00' " +
              "AND TIMESTAMP_NTZ '2026-01-01 01:00:00'", fill)),
            rows :+
              Row("p1", ntz("2026-01-01 00:45:00"), afterLast, ntz("2026-01-01 00:45:00"), true))
      }
    }
  }

  test("an empty input gives an empty result, also with RANGE BETWEEN") {
    withReadings {
      // gap-fill.sql has this case without PARTITION BY.
      checkAnswer(
        sql("SELECT * FROM (SELECT * FROM readings WHERE v > 100) GAP FILL (PARTITION BY p " +
          "ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
          "RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:00:00' " +
          "AND TIMESTAMP_NTZ '2026-01-01 01:00:00')"),
        Seq.empty)
    }
  }

  test("RANGE BETWEEN adds the bin starts from its start to before its end") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // The range starts between two bin starts and ends at the bin start 01:00, which it does
      // not include. Rows outside the range are kept, and the row before it fills the gap inside
      // it.
      checkAnswer(
        sql("SELECT * FROM VALUES ('p1', TIMESTAMP_NTZ '2025-12-31 23:50:00', 5), " +
          "('p1', TIMESTAMP_NTZ '2026-01-01 01:10:00', 8) AS t(p, ts, v) " +
          "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
          "RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:05:00' " +
          "AND TIMESTAMP_NTZ '2026-01-01 01:00:00' FILL (v FFILL) IS_GENERATED)"),
        Seq(
          Row("p1", ntz("2025-12-31 23:50:00"), 5, false),
          Row("p1", ntz("2026-01-01 00:15:00"), 5, true),
          Row("p1", ntz("2026-01-01 00:30:00"), 5, true),
          Row("p1", ntz("2026-01-01 00:45:00"), 5, true),
          Row("p1", ntz("2026-01-01 01:10:00"), 8, false)))
      // A series wholly before the range gets the bins of the range after its last row, and one
      // wholly after it gets them before its first row, without a FFILL value. Neither gets the
      // bin between its rows, which is outside the range.
      checkAnswer(
        sql("SELECT * FROM VALUES ('a', TIMESTAMP_NTZ '2025-12-31 22:00:00', 1), " +
          "('a', TIMESTAMP_NTZ '2025-12-31 22:30:00', 2), " +
          "('b', TIMESTAMP_NTZ '2026-01-01 02:00:00', 3), " +
          "('b', TIMESTAMP_NTZ '2026-01-01 02:30:00', 4) AS t(p, ts, v) " +
          "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
          "RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:00:00' " +
          "AND TIMESTAMP_NTZ '2026-01-01 00:30:00' FILL (v FFILL) IS_GENERATED)"),
        Seq(
          Row("a", ntz("2025-12-31 22:00:00"), 1, false),
          Row("a", ntz("2025-12-31 22:30:00"), 2, false),
          Row("a", ntz("2026-01-01 00:00:00"), 2, true),
          Row("a", ntz("2026-01-01 00:15:00"), 2, true),
          Row("b", ntz("2026-01-01 00:00:00"), null, true),
          Row("b", ntz("2026-01-01 00:15:00"), null, true),
          Row("b", ntz("2026-01-01 02:00:00"), 3, false),
          Row("b", ntz("2026-01-01 02:30:00"), 4, false)))
    }
  }

  test("MAX GAP measures a gap between neighbouring rows, or from or to the range edge") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      def times(rows: (String, String)*): String = rows.map { case (partition, time) =>
        s"('$partition', TIMESTAMP_NTZ '$time')"
      }.mkString("SELECT * FROM VALUES ", ", ", " AS t(p, ts)")
      // A gap equal to MAX GAP is filled.
      checkAnswer(
        sql(s"SELECT * FROM (${times("a" -> "2026-01-01 00:00:00", "a" -> "2026-01-01 00:30:00",
          "a" -> "2026-01-01 01:01:00")}) GAP FILL (PARTITION BY p ORDER BY ts " +
          "BIN WIDTH INTERVAL 15 MINUTES MAX GAP INTERVAL 30 MINUTES IS_GENERATED)"),
        Seq(
          Row("a", ntz("2026-01-01 00:00:00"), false),
          Row("a", ntz("2026-01-01 00:15:00"), true),
          Row("a", ntz("2026-01-01 00:30:00"), false),
          Row("a", ntz("2026-01-01 01:01:00"), false)))
      // With RANGE BETWEEN, the gap starts at the range start only when no row comes before it,
      // and ends at the range end only when no row comes at or after it.
      val input = times(
        "a" -> "2026-01-01 00:30:00",
        "b" -> "2026-01-01 00:31:00",
        "c" -> "2025-12-31 23:20:00", "c" -> "2026-01-01 00:20:00",
        "d" -> "2026-01-01 00:30:00", "d" -> "2026-01-01 01:10:00")
      checkAnswer(
        sql(s"SELECT * FROM ($input) GAP FILL (PARTITION BY p ORDER BY ts " +
          "BIN WIDTH INTERVAL 15 MINUTES RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:00:00' " +
          "AND TIMESTAMP_NTZ '2026-01-01 01:00:00' MAX GAP INTERVAL 30 MINUTES IS_GENERATED)"),
        Seq(
          Row("a", ntz("2026-01-01 00:00:00"), true),
          Row("a", ntz("2026-01-01 00:15:00"), true),
          Row("a", ntz("2026-01-01 00:30:00"), false),
          Row("a", ntz("2026-01-01 00:45:00"), true),
          Row("b", ntz("2026-01-01 00:31:00"), false),
          Row("b", ntz("2026-01-01 00:45:00"), true),
          Row("c", ntz("2025-12-31 23:20:00"), false),
          Row("c", ntz("2026-01-01 00:20:00"), false),
          Row("d", ntz("2026-01-01 00:00:00"), true),
          Row("d", ntz("2026-01-01 00:15:00"), true),
          Row("d", ntz("2026-01-01 00:30:00"), false),
          Row("d", ntz("2026-01-01 01:10:00"), false)))
      // Without RANGE BETWEEN, the bin start before an unaligned first row is added. No row comes
      // before it, so MAX GAP does not apply.
      checkAnswer(
        sql(s"SELECT * FROM (${times("e" -> "2026-01-01 00:07:00",
          "e" -> "2026-01-01 00:22:00")}) GAP FILL (PARTITION BY p ORDER BY ts " +
          "BIN WIDTH INTERVAL 15 MINUTES MAX GAP INTERVAL 1 MINUTE IS_GENERATED)"),
        Seq(
          Row("e", ntz("2026-01-01 00:00:00"), true),
          Row("e", ntz("2026-01-01 00:07:00"), false),
          Row("e", ntz("2026-01-01 00:22:00"), false)))
    }
  }

  test("a gap too long for a long is longer than any MAX GAP") {
    // The bins of both times fit in a long, also from the grid origin of America/Los_Angeles, 8
    // hours after 1970-01-01 in UTC, but the gap between them does not. In UTC, MAX GAP is
    // compared as exact time. In America/Los_Angeles, it is added on the calendar.
    def query(maxGap: String): String = "SELECT v, is_generated FROM VALUES " +
      "(timestamp_micros(-9223372000000000000), 1), " +
      "(timestamp_micros(9223372000000000000), 2) AS t(ts, v) " +
      "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
      "RANGE BETWEEN TIMESTAMP '2026-01-01 00:00:00' AND TIMESTAMP '2026-01-01 01:00:00' " +
      s"$maxGap IS_GENERATED)"
    Seq("UTC", "America/Los_Angeles").foreach { zone =>
      withSQLConf(
          SQLConf.GAP_FILL_ENABLED.key -> "true",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone) {
        Seq("INTERVAL 1 DAY", "INTERVAL '106751991 04:00:54.775807' DAY TO SECOND").foreach {
          maxGap => checkAnswer(sql(query(s"MAX GAP $maxGap")), Seq(Row(1, false), Row(2, false)))
        }
        checkAnswer(sql(query("")),
          Seq(Row(1, false), Row(2, false)) ++ Seq.fill(4)(Row(null, true)))
      }
    }
  }

  test("the TIMESTAMP grid starts at 1970-01-01 in the session time zone") {
    // The zone is 5 hours 30 minutes ahead of UTC, so the hours of the grid are local hours.
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Kolkata") {
      checkAnswer(
        sql("SELECT CAST(ts AS STRING), is_generated FROM VALUES " +
          "(TIMESTAMP '2026-01-01 00:10:00'), (TIMESTAMP '2026-01-01 01:50:00') AS t(ts) " +
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 HOUR IS_GENERATED)"),
        Seq(
          Row("2026-01-01 00:00:00", true),
          Row("2026-01-01 00:10:00", false),
          Row("2026-01-01 01:00:00", true),
          Row("2026-01-01 01:50:00", false)))
    }
  }

  test("bins of a day or more follow the TIME_BUCKET grid in the session time zone") {
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      def query(rows: Seq[String], clause: String): DataFrame =
        sql(s"SELECT CAST(ts AS STRING), is_generated, bin_start = time_bucket($clause, ts) " +
          s"FROM VALUES ${rows.map(time => s"(TIMESTAMP '$time')").mkString(", ")} AS t(ts) " +
          s"GAP FILL (ORDER BY ts BIN WIDTH $clause BIN_START IS_GENERATED)")
      // A day bin is 25 hours long when the clocks move back. gap-fill.sql has the day bin of 23
      // hours when they move forward.
      checkAnswer(
        query(Seq("2026-10-31 00:00:00", "2026-11-03 00:00:00"), "INTERVAL 1 DAY"),
        Seq(
          Row("2026-10-31 00:00:00", false, true),
          Row("2026-11-01 00:00:00", true, true),
          Row("2026-11-02 00:00:00", true, true),
          Row("2026-11-03 00:00:00", false, true)))
      // The whole days of a bin are calendar days, and the rest is exact time. One 36 hour bin
      // after midnight of 2026-03-07 is one calendar day and 12 hours later, so 1 PM.
      checkAnswer(
        sql("SELECT CAST(ts AS STRING), is_generated FROM VALUES " +
          "(TIMESTAMP '2026-03-07 00:00:00'), (TIMESTAMP '2026-03-10 00:00:00') AS t(ts) " +
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 36 HOURS " +
          "ALIGN TO TIMESTAMP '2026-03-07 00:00:00' IS_GENERATED)"),
        Seq(
          Row("2026-03-07 00:00:00", false),
          Row("2026-03-08 13:00:00", true),
          Row("2026-03-10 00:00:00", false)))
    }
  }

  test("TIMESTAMP_NTZ bins of a day or more ignore the session time zone") {
    // Half past two on 2026-03-08 does not exist in the session time zone.
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      checkAnswer(
        sql("SELECT * FROM VALUES (TIMESTAMP_NTZ '2026-03-07 02:30:00'), " +
          "(TIMESTAMP_NTZ '2026-03-09 02:30:00') AS t(ts) GAP FILL (ORDER BY ts " +
          "BIN WIDTH INTERVAL 1 DAY ALIGN TO TIMESTAMP_NTZ '2026-03-07 02:30:00' IS_GENERATED)"),
        Seq(
          Row(ntz("2026-03-07 02:30:00"), false),
          Row(ntz("2026-03-08 02:30:00"), true),
          Row(ntz("2026-03-09 02:30:00"), false)))
    }
  }

  test("bins of a day or more on a grid of exact time are the linear grid") {
    // A TIMESTAMP_NTZ grid, and a TIMESTAMP grid in UTC, whose days are 24 hours. ALIGN TO is not
    // at midnight. The first row is before ALIGN TO, so its bin number is negative and rounds
    // down. The second row is before 1970, and with 1 day bins it is one microsecond before a bin
    // start. The last row is on a bin start, after 1970.
    def query(timeType: String, binWidth: String, last: String): String =
      s"SELECT CAST(ts AS STRING), v, CAST(bin_start AS STRING), is_generated FROM VALUES " +
        s"($timeType '1969-12-20 12:00:00', 0), " +
        s"($timeType '1969-12-30 05:59:59.999999', 1), ($timeType '$last', 2) AS t(ts, v) " +
        s"GAP FILL (ORDER BY ts BIN WIDTH $binWidth " +
        s"ALIGN TO $timeType '1969-12-29 06:00:00' BIN_START IS_GENERATED)"
    def added(time: String): Row = Row(time, null, time, true)
    def days(from: Int, to: Int): Seq[Row] =
      (from to to).map(day => added(f"1969-12-$day%02d 06:00:00"))
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          Seq("TIMESTAMP_NTZ", "TIMESTAMP").foreach { timeType =>
            checkAnswer(sql(query(timeType, "INTERVAL 1 DAY", "1970-01-02 06:00:00")),
              Seq(added("1969-12-20 06:00:00"),
                Row("1969-12-20 12:00:00", 0, "1969-12-20 06:00:00", false)) ++ days(21, 29) ++
              Seq(Row("1969-12-30 05:59:59.999999", 1, "1969-12-29 06:00:00", false),
                added("1969-12-30 06:00:00"), added("1969-12-31 06:00:00"),
                added("1970-01-01 06:00:00"),
                Row("1970-01-02 06:00:00", 2, "1970-01-02 06:00:00", false)))
            checkAnswer(sql(query(timeType, "INTERVAL 7 DAYS", "1970-01-12 06:00:00")), Seq(
              added("1969-12-15 06:00:00"),
              Row("1969-12-20 12:00:00", 0, "1969-12-15 06:00:00", false),
              added("1969-12-22 06:00:00"), added("1969-12-29 06:00:00"),
              Row("1969-12-30 05:59:59.999999", 1, "1969-12-29 06:00:00", false),
              added("1970-01-05 06:00:00"),
              Row("1970-01-12 06:00:00", 2, "1970-01-12 06:00:00", false)))
          }
        }
      }
    }
  }

  test("a bin start that two bin numbers share in a skipped day is added once") {
    // Pacific/Apia skipped 2011-12-30.
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Pacific/Apia") {
      checkAnswer(
        sql("SELECT CAST(ts AS STRING), is_generated FROM VALUES " +
          "(TIMESTAMP '2011-12-28 00:00:00'), (TIMESTAMP '2012-01-01 00:00:00') AS t(ts) " +
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 DAY IS_GENERATED)"),
        Seq(
          Row("2011-12-28 00:00:00", false),
          Row("2011-12-29 00:00:00", true),
          Row("2011-12-31 00:00:00", true),
          Row("2012-01-01 00:00:00", false)))
    }
  }

  test("the first row added after a row can be one microsecond after it") {
    // The first row of each query is one microsecond before a bin start, which is then the first
    // row added after it: the start of a day of 23 hours, a start that two bin numbers share in a
    // skipped day (Pacific/Apia skipped 2011-12-30), and the start of a 15 minute bin.
    def query(first: String, second: String, binWidth: String): String =
      s"SELECT CAST(ts AS STRING), is_generated FROM VALUES (TIMESTAMP '$first'), " +
        s"(TIMESTAMP '$second') AS t(ts) GAP FILL (ORDER BY ts BIN WIDTH $binWidth IS_GENERATED)"
    val cases = Seq(
      ("America/Los_Angeles",
        query("2026-03-07 23:59:59.999999", "2026-03-10 00:00:00", "INTERVAL 1 DAY"),
        Seq(
          Row("2026-03-07 00:00:00", true),
          Row("2026-03-07 23:59:59.999999", false),
          Row("2026-03-08 00:00:00", true),
          Row("2026-03-09 00:00:00", true),
          Row("2026-03-10 00:00:00", false))),
      ("Pacific/Apia",
        query("2011-12-29 23:59:59.999999", "2012-01-01 00:00:00", "INTERVAL 1 DAY"),
        Seq(
          Row("2011-12-29 00:00:00", true),
          Row("2011-12-29 23:59:59.999999", false),
          Row("2011-12-31 00:00:00", true),
          Row("2012-01-01 00:00:00", false))),
      ("UTC",
        query("2026-01-01 00:14:59.999999", "2026-01-01 00:45:00", "INTERVAL 15 MINUTES"),
        Seq(
          Row("2026-01-01 00:00:00", true),
          Row("2026-01-01 00:14:59.999999", false),
          Row("2026-01-01 00:15:00", true),
          Row("2026-01-01 00:30:00", true),
          Row("2026-01-01 00:45:00", false))))
    // With ALIGN TO 2 microseconds before 1970-01-01 and 1 microsecond bins, the bin number of the
    // row is the largest long. The bin start one microsecond after it fits in a long, but it is
    // after the year 9999, so the row added there fails.
    val lastBin = "SELECT * FROM VALUES (timestamp_micros(9223372036854775805)) AS t(ts) " +
      "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 MICROSECOND ALIGN TO timestamp_micros(-2) " +
      "RANGE BETWEEN timestamp_micros(9223372036854775805) " +
      "AND timestamp_micros(9223372036854775807))"
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          cases.foreach { case (zone, rowsQuery, expected) =>
            withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone) {
              checkAnswer(sql(rowsQuery), expected)
            }
          }
          withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
            checkOverflow(lastBin)
          }
        }
      }
    }
  }

  test("a bin start far from ALIGN TO is added while its number times the width is not a long") {
    // ALIGN TO one microsecond after the smallest long. With 15 minute bins, the bin start after
    // the row fits in a long, but its bin number times the width does not. With 1 microsecond
    // bins, only the bin starts 1 and 2 have bin numbers that do not fit in a long. Each grid has
    // the same bin starts as one with ALIGN TO on the row.
    def query(binWidth: String, row: Long, rangeEnd: Long, alignTo: Long): String =
      "SELECT unix_micros(ts), is_generated FROM VALUES " +
        s"(timestamp_micros($row)) AS t(ts) GAP FILL (ORDER BY ts BIN WIDTH $binWidth " +
        s"ALIGN TO timestamp_micros($alignTo) RANGE BETWEEN timestamp_micros($row) " +
        s"AND timestamp_micros($rangeEnd) IS_GENERATED)"
    val cases = Seq(
      ("INTERVAL 15 MINUTES", -54775807L, 2000000000L,
        Seq(Row(-54775807L, false), Row(845224193L, true), Row(1745224193L, true))),
      ("INTERVAL 1 MICROSECOND", -2L, 3L,
        Row(-2L, false) +: (-1L to 2L).map(Row(_, true))))
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          cases.foreach { case (binWidth, row, rangeEnd, expected) =>
            Seq(Long.MinValue + 1, row).foreach { alignTo =>
              checkAnswer(sql(query(binWidth, row, rangeEnd, alignTo)), expected)
            }
          }
        }
      }
    }
  }

  test("FFILL, BFILL and LINEAR take values also from across a gap longer than MAX GAP") {
    // A fill method skips NULL values when it looks for the value before or after a gap, and MAX
    // GAP only keeps rows from being added in a gap longer than it. So in the first series BFILL
    // takes the value 9 of 01:30, from after the 60 minute gap that MAX GAP leaves unfilled, and
    // in the second series FFILL takes the value 1 of 00:00, from before such a gap. LINEAR uses
    // both values: at 00:15 it is 1 + 8 * 15 / 90 and at 01:15 it is 1 + 4 * 75 / 90, rounded.
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      def query(rows: String, method: String): String = "SELECT ts, v, is_generated FROM VALUES " +
        rows + " AS t(ts, v) GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
        s"MAX GAP INTERVAL 40 MINUTES FILL (v $method) IS_GENERATED)"
      Seq(("FFILL", 1, 1), ("BFILL", 9, 5), ("LINEAR", 2, 4)).foreach {
        case (method, firstGap, secondGap) =>
          checkAnswer(
            sql(query("(TIMESTAMP_NTZ '2026-01-01 00:00:00', 1), " +
              "(TIMESTAMP_NTZ '2026-01-01 00:30:00', CAST(NULL AS INT)), " +
              "(TIMESTAMP_NTZ '2026-01-01 01:30:00', 9)", method)),
            Seq(
              Row(ntz("2026-01-01 00:00:00"), 1, false),
              Row(ntz("2026-01-01 00:15:00"), firstGap, true),
              Row(ntz("2026-01-01 00:30:00"), null, false),
              Row(ntz("2026-01-01 01:30:00"), 9, false)))
          checkAnswer(
            sql(query("(TIMESTAMP_NTZ '2026-01-01 00:00:00', 1), " +
              "(TIMESTAMP_NTZ '2026-01-01 01:00:00', CAST(NULL AS INT)), " +
              "(TIMESTAMP_NTZ '2026-01-01 01:30:00', 5)", method)),
            Seq(
              Row(ntz("2026-01-01 00:00:00"), 1, false),
              Row(ntz("2026-01-01 01:00:00"), null, false),
              Row(ntz("2026-01-01 01:15:00"), secondGap, true),
              Row(ntz("2026-01-01 01:30:00"), 5, false)))
      }
    }
  }

  test("MAX GAP adds its whole days to a TIMESTAMP as calendar days") {
    // A gap is too long when the earlier time plus MAX GAP comes before the later time, with `+`
    // in the session time zone. The clocks move back on 2026-11-01 and forward on 2026-03-08.
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      def query(first: String, second: String, maxGap: String): DataFrame =
        sql("SELECT CAST(ts AS STRING), v, is_generated FROM VALUES " +
          s"(TIMESTAMP '$first', 1), (TIMESTAMP '$second', 2) AS t(ts, v) GAP FILL (ORDER BY ts " +
          s"BIN WIDTH INTERVAL 1 DAY MAX GAP $maxGap FILL (v FFILL) IS_GENERATED)")
      val fallBack = Seq(Row("2026-10-31 00:00:00", 1, false), Row("2026-11-02 00:00:00", 2, false))
      // Two calendar days are 49 hours here. 48 HOURS is the same interval as 2 DAYS.
      Seq("INTERVAL 2 DAYS", "INTERVAL 48 HOURS").foreach { maxGap =>
        checkAnswer(query("2026-10-31 00:00:00", "2026-11-02 00:00:00", maxGap),
          fallBack :+ Row("2026-11-01 00:00:00", 1, true))
      }
      checkAnswer(
        query("2026-10-31 00:00:00", "2026-11-02 00:00:00", "INTERVAL '1 23' DAY TO HOUR"),
        fallBack)
      // Two calendar days and 30 minutes are 47 hours and 30 minutes here, more than 2 DAYS.
      checkAnswer(query("2026-03-07 00:00:00", "2026-03-09 00:30:00", "INTERVAL 2 DAYS"),
        Seq(Row("2026-03-07 00:00:00", 1, false), Row("2026-03-09 00:30:00", 2, false)))
      // The gap from the range start is measured the same way.
      checkAnswer(
        sql("SELECT CAST(ts AS STRING), is_generated FROM VALUES " +
          "(TIMESTAMP '2026-11-02 00:00:00') AS t(ts) GAP FILL (ORDER BY ts BIN WIDTH " +
          "INTERVAL 1 DAY RANGE BETWEEN TIMESTAMP '2026-10-31 00:00:00' " +
          "AND TIMESTAMP '2026-11-02 00:00:01' MAX GAP INTERVAL 2 DAYS IS_GENERATED)"),
        Seq(
          Row("2026-10-31 00:00:00", true),
          Row("2026-11-01 00:00:00", true),
          Row("2026-11-02 00:00:00", false)))
      // And the gap to the range end.
      def toRangeEnd(end: String): DataFrame =
        sql("SELECT CAST(ts AS STRING) FROM VALUES (TIMESTAMP '2026-10-31 00:00:00') AS t(ts) " +
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 DAY RANGE BETWEEN " +
          s"TIMESTAMP '2026-10-31 00:00:00' AND TIMESTAMP '$end' MAX GAP INTERVAL 2 DAYS)")
      checkAnswer(toRangeEnd("2026-11-02 00:00:00"),
        Seq(Row("2026-10-31 00:00:00"), Row("2026-11-01 00:00:00")))
      checkAnswer(toRangeEnd("2026-11-02 00:00:00.000001"), Row("2026-10-31 00:00:00"))
      // A day added to a time keeps its local time and, in the repeated hour, its offset. So from
      // the first 01:30 of 2026-11-01 one day is 25 hours, and from the second it is 24 hours. A
      // day added to 02:30 on 2026-03-07 gets to 02:30, which the next day skips, so it moves on
      // to 03:30 and is 24 hours too.
      def filled(first: String, second: String): Boolean =
        sql(s"SELECT count(*) FROM VALUES (TIMESTAMP '$first'), (TIMESTAMP '$second') AS t(ts) " +
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 HOUR MAX GAP INTERVAL 1 DAY IS_GENERATED) " +
          s"WHERE is_generated AND ts > TIMESTAMP '$first'").head().getLong(0) > 0
      Seq(
        ("2026-11-01 01:30:00-07:00", "2026-11-02 01:30:00", true),
        ("2026-11-01 01:30:00-07:00", "2026-11-02 01:30:00.000001", false),
        ("2026-11-01 01:30:00-08:00", "2026-11-02 01:30:00", true),
        ("2026-11-01 01:30:00-08:00", "2026-11-02 01:30:00.000001", false),
        ("2026-03-07 02:30:00", "2026-03-08 03:30:00", true),
        ("2026-03-07 02:30:00", "2026-03-08 03:30:00.000001", false)).foreach {
        case (first, second, expected) => assert(filled(first, second) == expected, (first, second))
      }
      // A MAX GAP under a day is exact time. From 00:30 before the clocks move back to 01:30
      // after it is 2 hours, with the bin starts 01:00, 01:30 and again 01:00 between them.
      def subDay(maxGap: String): DataFrame =
        sql("SELECT count(*) FROM VALUES (TIMESTAMP '2026-11-01 00:30:00'), " +
          "(TIMESTAMP '2026-11-01 01:30:00-08:00') AS t(ts) GAP FILL (ORDER BY ts " +
          s"BIN WIDTH INTERVAL 30 MINUTES MAX GAP $maxGap)")
      checkAnswer(subDay("INTERVAL 90 MINUTES"), Row(2L))
      checkAnswer(subDay("INTERVAL 2 HOURS"), Row(5L))
      // A sum too large for a long comes after every time, so the gap to the range end is not
      // too long.
      checkAnswer(
        sql("SELECT CAST(ts AS STRING), v FROM VALUES (TIMESTAMP '2026-01-01 00:00:00', 1) " +
          "AS t(ts, v) GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES RANGE BETWEEN " +
          "TIMESTAMP '2026-01-01 00:00:00' AND TIMESTAMP '2026-01-01 01:00:00' " +
          "MAX GAP INTERVAL '106751991 04:00:54.775807' DAY TO SECOND FILL (v FFILL))"),
        Seq("00:00", "00:15", "00:30", "00:45").map(time => Row(s"2026-01-01 $time:00", 1)))
    }
  }

  test("rows whose partition columns are NULL form one partition") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      checkAnswer(
        sql("SELECT * FROM VALUES (CAST(NULL AS STRING), TIMESTAMP_NTZ '2026-01-01 00:00:00'), " +
          "(NULL, TIMESTAMP_NTZ '2026-01-01 00:30:00'), " +
          "('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00') AS t(p, ts) " +
          "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES IS_GENERATED)"),
        Seq(
          Row(null, ntz("2026-01-01 00:00:00"), false),
          Row(null, ntz("2026-01-01 00:15:00"), true),
          Row(null, ntz("2026-01-01 00:30:00"), false),
          Row("p1", ntz("2026-01-01 00:00:00"), false)))
    }
  }

  test("a column that PARTITION BY repeats gives the rows of the column once") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      val input = "SELECT * FROM VALUES ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 90), " +
        "('p1', TIMESTAMP_NTZ '2026-01-01 00:30:00', 60), " +
        "('p2', TIMESTAMP_NTZ '2026-01-01 00:00:00', 40), " +
        "('p2', TIMESTAMP_NTZ '2026-01-01 00:30:00', 20) AS t(p, ts, v)"
      // Each series fills its own gap, as with PARTITION BY p.
      Seq("p, p", "p, P", "p, t.p").foreach { columns =>
        val df = sql(s"$input GAP FILL (PARTITION BY $columns ORDER BY ts " +
          "BIN WIDTH INTERVAL 15 MINUTES FILL (v FFILL))")
        assert(df.columns.toSeq == Seq("p", "ts", "v"), columns)
        checkAnswer(df, Seq(
          Row("p1", ntz("2026-01-01 00:00:00"), 90),
          Row("p1", ntz("2026-01-01 00:15:00"), 90),
          Row("p1", ntz("2026-01-01 00:30:00"), 60),
          Row("p2", ntz("2026-01-01 00:00:00"), 40),
          Row("p2", ntz("2026-01-01 00:15:00"), 40),
          Row("p2", ntz("2026-01-01 00:30:00"), 20)))
      }
    }
  }

  test("FFILL takes the last non-NULL value before the gap") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // Only one of the two rows at midnight has a value, so their order does not matter.
      checkAnswer(
        sql("SELECT * FROM VALUES ('p', TIMESTAMP_NTZ '2026-01-01 00:00:00', NULL), " +
          "('p', TIMESTAMP_NTZ '2026-01-01 00:00:00', 5), " +
          "('p', TIMESTAMP_NTZ '2026-01-01 00:30:00', 6), " +
          "('q', TIMESTAMP_NTZ '2026-01-01 00:00:00', 4), " +
          "('q', TIMESTAMP_NTZ '2026-01-01 00:30:00', NULL), " +
          "('q', TIMESTAMP_NTZ '2026-01-01 01:00:00', 7) AS t(p, ts, v) " +
          "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL (v FFILL) " +
          "IS_GENERATED) WHERE is_generated"),
        Seq(
          Row("p", ntz("2026-01-01 00:15:00"), 5, true),
          Row("q", ntz("2026-01-01 00:15:00"), 4, true),
          Row("q", ntz("2026-01-01 00:45:00"), 4, true)))
    }
  }

  test("FFILL takes a value from a row next to which no row is added") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // No row is added next to the row at 00:00, and the row at 00:15 has no value, so the row
      // added at 00:30 takes the value of the row at 00:00.
      val query = "SELECT * FROM VALUES (TIMESTAMP_NTZ '2026-01-01 00:00:00', 5), " +
        "(TIMESTAMP_NTZ '2026-01-01 00:15:00', NULL), " +
        "(TIMESTAMP_NTZ '2026-01-01 00:45:00', 7) AS t(ts, v) " +
        "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL (v FFILL) IS_GENERATED)"
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          checkAnswer(sql(query), Seq(
            Row(ntz("2026-01-01 00:00:00"), 5, false),
            Row(ntz("2026-01-01 00:15:00"), null, false),
            Row(ntz("2026-01-01 00:30:00"), 5, true),
            Row(ntz("2026-01-01 00:45:00"), 7, false)))
        }
      }
    }
  }

  test("FFILL with bins of a day fills the row added at a local midnight") {
    // The generator finds the rows added after a row on the grid of the session time zone. The
    // first row is at a bin start, so no row is added before it, and the row added at midnight of
    // 2026-07-02 takes the value of the row at 23:30. On a UTC grid, no bin would start between
    // the rows at 23:30 and 00:30.
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      val query = "SELECT CAST(ts AS STRING), v, is_generated FROM VALUES " +
        "(TIMESTAMP '2026-07-01 00:00:00', 0), (TIMESTAMP '2026-07-01 23:30:00', 1), " +
        "(TIMESTAMP '2026-07-02 00:30:00', 2) AS t(ts, v) " +
        "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 DAY FILL (v FFILL) IS_GENERATED)"
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          checkAnswer(sql(query), Seq(
            Row("2026-07-01 00:00:00", 0, false),
            Row("2026-07-01 23:30:00", 1, false),
            Row("2026-07-02 00:00:00", 1, true),
            Row("2026-07-02 00:30:00", 2, false)))
        }
      }
    }
  }

  test("each FFILL column takes the last non-NULL value of its own column") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // i is NULL at 00:30 and s is not, so the row added at 00:45 takes i from 00:00 and s from
      // 00:30.
      val query = "SELECT * FROM VALUES (TIMESTAMP_NTZ '2026-01-01 00:00:00', 1, 'a'), " +
        "(TIMESTAMP_NTZ '2026-01-01 00:30:00', NULL, 'b'), " +
        "(TIMESTAMP_NTZ '2026-01-01 01:00:00', 3, 'c') AS t(ts, i, s) " +
        "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL (i FFILL, s FFILL) IS_GENERATED)"
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          checkAnswer(sql(query), Seq(
            Row(ntz("2026-01-01 00:00:00"), 1, "a", false),
            Row(ntz("2026-01-01 00:15:00"), 1, "a", true),
            Row(ntz("2026-01-01 00:30:00"), null, "b", false),
            Row(ntz("2026-01-01 00:45:00"), 1, "b", true),
            Row(ntz("2026-01-01 01:00:00"), 3, "c", false)))
        }
      }
    }
  }

  test("an FFILL column after a NULL and a CONSTANT column takes the value of its own column") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // Every value is different, so a value read from the field of another column shows. The row
      // added at 00:45 takes v from 00:00, as v is NULL at 00:30, and w from 00:30.
      val query = "SELECT * FROM VALUES (TIMESTAMP_NTZ '2026-01-01 00:00:00', 1, 2, 10, 20), " +
        "(TIMESTAMP_NTZ '2026-01-01 00:30:00', 3, 4, NULL, 40), " +
        "(TIMESTAMP_NTZ '2026-01-01 01:00:00', 5, 6, 60, NULL) AS t(ts, n, c, v, w) " +
        "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
        "FILL (n NULL, c CONSTANT 0, v FFILL, w FFILL) IS_GENERATED)"
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          checkAnswer(sql(query), Seq(
            Row(ntz("2026-01-01 00:00:00"), 1, 2, 10, 20, false),
            Row(ntz("2026-01-01 00:15:00"), null, 0, 10, 20, true),
            Row(ntz("2026-01-01 00:30:00"), 3, 4, null, 40, false),
            Row(ntz("2026-01-01 00:45:00"), null, 0, 10, 40, true),
            Row(ntz("2026-01-01 01:00:00"), 5, 6, 60, null, false)))
        }
      }
    }
  }

  test("FFILL and BFILL copy a value of any type") {
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
        SQLConf.GEOSPATIAL_ENABLED.key -> "true") {
      // The points (1, 2) and (2, 3) as WKB, for the rows with v = 1 and v = 2.
      val points = Map(
        1 -> "0101000000000000000000F03F0000000000000040",
        2 -> "010100000000000000000000400000000000000840")
      val point = s"unhex(IF(v = 1, '${points(1)}', '${points(2)}'))"
      val columns = Seq("s", "a", "m", "n", "t9", "j", "g", "gg", "iv")
      // The row added at 00:15 takes the value of the row before it with FFILL, and of the row
      // after it with BFILL.
      Seq("FFILL" -> 1, "BFILL" -> 2).foreach { case (method, v) =>
        checkAnswer(
          sql("SELECT s, a, m, n, CAST(t9 AS STRING), CAST(j AS STRING), " +
            "hex(st_asbinary(g)), hex(st_asbinary(gg)), CAST(iv AS STRING) FROM (SELECT ts, " +
            "concat('v', v) AS s, array(v) AS a, map('k', v) AS m, named_struct('x', v) AS n, " +
            "CAST('2026-01-01 00:00:00.123456789' AS TIMESTAMP_NTZ(9)) + " +
            "make_dt_interval(0, 0, v) AS t9, parse_json(CAST(v AS STRING)) AS j, " +
            s"st_geomfromwkb($point) AS g, st_geogfromwkb($point) AS gg, " +
            "make_interval(0, 0, 0, v, 0, 0, 0) AS iv FROM VALUES " +
            "(TIMESTAMP_NTZ '2026-01-01 00:00:00', 1), " +
            "(TIMESTAMP_NTZ '2026-01-01 00:30:00', 2) AS t(ts, v)) GAP FILL (ORDER BY ts " +
            "BIN WIDTH INTERVAL 15 MINUTES FILL (" +
            columns.map(c => s"$c $method").mkString(", ") + ") IS_GENERATED) WHERE is_generated"),
          Row(s"v$v", Seq(v), Map("k" -> v), Row(v), s"2026-01-01 00:0$v:00.123456789", s"$v",
            points(v), points(v), s"$v days"))
      }
    }
  }

  test("FFILL keeps its value when the window buffer has spilled") {
    // The rows of one spill file of the window buffer are read into one reused buffer, and the
    // interpreted projection of the frame copies a string only with the default collation, so the
    // frame must copy the value that it keeps. Only every third row has a value, and the bytes of
    // the pad of the rows between take its place. The query reads the pad, so that it stays in the
    // buffer. A spill file holds up to 64 rows. The TIMESTAMP grid starts at midnight in the
    // session time zone, so the zone is set.
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
        SQLConf.WINDOW_EXEC_BUFFER_IN_MEMORY_THRESHOLD.key -> "1",
        SQLConf.WINDOW_EXEC_BUFFER_SPILL_THRESHOLD.key -> "64",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
        SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.NO_CODEGEN.toString) {
      checkAnswer(
        sql("SELECT count(*), count_if(s = concat('v', (unix_seconds(ts) DIV 1800) - " +
          "(unix_seconds(ts) DIV 1800) % 3)), count(pad) FROM (" +
          "SELECT timestamp_seconds(id * 1800) AS ts, " +
          "IF(id % 3 = 0, collate(concat('v', id), 'UTF8_LCASE'), NULL) AS s, " +
          "repeat('x', 64) AS pad FROM range(300)) GAP FILL (ORDER BY ts " +
          "BIN WIDTH INTERVAL 15 MINUTES FILL (s FFILL) IS_GENERATED) WHERE is_generated"),
        Row(299, 299, 0))
    }
  }

  test("CONSTANT and NULL fill an added row with a value that is cast once") {
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "false") {
      // With ANSI mode off, 300 wraps to 44 as a TINYINT and 1 / 0 is NULL.
      checkAnswer(
        sql("SELECT * FROM VALUES (TIMESTAMP_NTZ '2026-01-01 00:00:00', CAST(1 AS TINYINT), " +
          "1.0D, 2, 'a', 3), (TIMESTAMP_NTZ '2026-01-01 00:30:00', CAST(4 AS TINYINT), 5.0D, 6, " +
          "'b', 7) AS t(ts, b, d, i, s, x) GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
          "FILL (b CONSTANT 300, d CONSTANT 1 / 0, i CONSTANT NULL, s CONSTANT upper('unknown'), " +
          "x NULL)) WHERE b = 44"),
        Row(ntz("2026-01-01 00:15:00"), 44.toByte, null, null, "UNKNOWN", null))
    }
  }

  test("an added row copies a passed column from an input row of its partition") {
    withReadings {
      // The optimizer replaces the partition column of the window with the literal.
      val folded = sql(s"SELECT * FROM (SELECT 'k' AS p, ts, v FROM readings) $gapFill")
      assert(windowsOf(folded.queryExecution.optimizedPlan).head.partitionSpec.forall(_.foldable))
      checkAnswer(folded.select("p"), Seq.fill(4)(Row("k")))
      checkAnswer(
        sql("SELECT s.a, ts FROM (SELECT named_struct('a', p, 'b', 1) AS s, ts FROM readings) " +
          "GAP FILL (PARTITION BY s ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)"),
        Seq(
          Row("p1", ntz("2026-01-01 00:00:00")),
          Row("p1", ntz("2026-01-01 00:15:00")),
          Row("p1", ntz("2026-01-01 00:30:00")),
          Row("p1", ntz("2026-01-01 00:45:00"))))
    }
  }

  test("GAP FILL keeps the child partitioning on its partition columns") {
    withReadings {
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        def numShuffles(df: DataFrame): Int =
          df.queryExecution.executedPlan.collect { case s: ShuffleExchangeExec => s }.size
        val byPartition = sql(s"SELECT p, count(*) FROM readings $gapFill GROUP BY p")
        checkAnswer(byPartition, Row("p1", 4))
        assert(numShuffles(byPartition) == 1)
        // The time column has a new id, so a partitioning on it is not kept.
        val byTime = sql(s"SELECT ts, count(*) FROM readings $gapFill GROUP BY ts")
        assert(byTime.count() == 4)
        assert(numShuffles(byTime) == 2)
      }
    }
  }

  test("EXPLAIN shows the GAP FILL clause in a readable form") {
    withReadings {
      withSQLConf(
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        def explain(query: String): String = {
          val exec = sql(query).queryExecution.executedPlan.collectFirst {
            case g: GenerateExec if g.generator.isInstanceOf[GapFillRows] => g
          }.get
          exec.simpleString(SQLConf.get.maxToStringFields).replaceAll("#\\d+", "#x")
        }
        assert(explain("SELECT * FROM (SELECT p, CAST(ts AS TIMESTAMP) AS ts, v, upper(p) AS w " +
          "FROM readings) GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
          "ALIGN TO TIMESTAMP '2026-01-01 00:05:00' RANGE BETWEEN " +
          "TIMESTAMP '2026-01-01 00:00:00' AND TIMESTAMP '2026-01-01 01:00:00' " +
          "MAX GAP INTERVAL 1 HOUR FILL (v FFILL, w CONSTANT 'x') BIN_START IS_GENERATED)") ==
          "Generate gapfillrows(neighbors=neighbors#x, orderBy=ts#x, " +
          "binWidth=INTERVAL '0 00:15:00' DAY TO SECOND, alignTo=2026-01-01 00:05:00, " +
          "range=[2026-01-01 00:00:00, 2026-01-01 01:00:00), " +
          "maxGap=INTERVAL '0 01:00:00' DAY TO SECOND, fill=[v#x FFILL, w#x CONSTANT 'x'], " +
          "zone=America/Los_Angeles), [p#x], false, " +
          "[ts#x, v#x, w#x, bin_start#x, is_generated#x]")
        assert(explain(s"SELECT * FROM readings $gapFill") ==
          "Generate gapfillrows(neighbors=neighbors#x, orderBy=ts#x, " +
          "binWidth=INTERVAL '0 00:15:00' DAY TO SECOND, alignTo=1970-01-01 00:00:00), " +
          "[p#x], false, [ts#x, v#x]")
        // A DATE time column shows ALIGN TO and RANGE BETWEEN as dates, and no time zone, also
        // when the session has one.
        assert(explain("SELECT * FROM (SELECT p, CAST(ts AS DATE) AS day, v FROM readings) " +
          "GAP FILL (PARTITION BY p ORDER BY day BIN WIDTH INTERVAL 7 DAYS " +
          "ALIGN TO DATE '2026-01-02' RANGE BETWEEN DATE '2025-12-26' AND DATE '2026-01-16' " +
          "MAX GAP INTERVAL 14 DAYS FILL (v FFILL))") ==
          "Generate gapfillrows(neighbors=neighbors#x, orderBy=day#x, " +
          "binWidth=INTERVAL '7 00:00:00' DAY TO SECOND, alignTo=2026-01-02, " +
          "range=[2025-12-26, 2026-01-16), maxGap=INTERVAL '14 00:00:00' DAY TO SECOND, " +
          "fill=[v#x FFILL]), [p#x], false, [day#x, v#x]")
      }
    }
  }

  test("GAP FILL reports the number of rows it outputs") {
    withReadings {
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(s"SELECT * FROM readings $gapFill")
        df.collect()
        val metrics = df.queryExecution.executedPlan.collectFirst {
          case g: GenerateExec if g.generator.isInstanceOf[GapFillRows] => g.metrics
        }.get
        assert(metrics("numOutputRows").value == 4)
      }
    }
  }

  // Two rows whose gap has `bins` bins of 1 microsecond: the second row is `bins + 1`
  // microseconds after the first one.
  private def microsecondGap(bins: Long): String = {
    val seconds = java.math.BigDecimal.valueOf(bins + 1, 6).toPlainString
    "SELECT * FROM VALUES (TIMESTAMP_NTZ '1970-01-01 00:00:00'), " +
      s"(TIMESTAMP_NTZ '1970-01-01 00:00:00' + INTERVAL '$seconds' SECOND) " +
      "AS t(ts) GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 MICROSECOND)"
  }

  test("a long gap is made one row at a time") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // The gap has the most bins that one row can add.
      assert(sql(microsecondGap(GapFillBins.MAX_ADDED_ROWS)).limit(3).collect().length == 3)
    }
  }

  test("GAP FILL checks for a task kill while it adds the rows of a gap") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // Cancel the stage after its task starts to add the rows. Then only the kill check in the
      // loop over the added rows can stop the task.
      val listener = new SparkListener {
        override def onTaskStart(taskStart: SparkListenerTaskStart): Unit = {
          val stageId = taskStart.stageId
          new Thread(() => {
            Thread.sleep(2000)
            sparkContext.cancelStage(stageId)
          }).start()
        }
      }
      sparkContext.addSparkListener(listener)
      try {
        // Each of 100 rows adds about 2 * 10^9 one-microsecond bins. The aggregate in the same
        // stage takes every row, so the loop does not return between rows.
        val ex = intercept[SparkException] {
          sql("SELECT count(*) FROM (SELECT timestamp_micros(id * 2000000000) AS ts " +
            "FROM range(100)) GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 MICROSECOND)").collect()
        }
        // The ids of the job and the stage change from run to run.
        checkError(
          exception = ex,
          condition = "SPARK_JOB_CANCELLED",
          sqlState = Some("XXKDA"),
          parameters = Map("jobId" -> "\\d+", "reason" -> "because Stage \\d+ was cancelled"),
          matchPVals = true)
        sparkContext.listenerBus.waitUntilEmpty(20.seconds.toMillis)
        eventually(timeout(20.seconds)) {
          assert(sparkContext.statusTracker.getExecutorInfos.map(_.numRunningTasks()).sum == 0)
        }
      } finally {
        sparkContext.removeSparkListener(listener)
      }
    }
  }

  test("GAP FILL counts the added rows of every input row toward the next task kill check") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      val generator = generateOf(sql("SELECT * FROM VALUES (TIMESTAMP_NTZ '1970-01-01 00:00:00') " +
        "AS t(ts) GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 MICROSECOND)")
        .queryExecution.optimizedPlan).generator.asInstanceOf[GapFillRows]
      // One iterator makes the rows of input rows 1000 microseconds apart, so each input row adds
      // 999 rows, fewer than the 1024 added rows between two checks.
      val times = Seq(0L, 1000L, 2000L)
      val rows = generator.newIterator()
      val context = TaskContext.empty()
      context.markInterrupted("killed by the test")
      var addedRows = 0
      TaskContext.withTaskContext(context) {
        intercept[TaskKilledException] {
          times.indices.foreach { i =>
            val neighbors = new GenericInternalRow(2)
            if (i + 1 < times.length) {
              neighbors.update(GapFillNeighbors.NEXT_TIME_FIELD, times(i + 1))
            } else {
              neighbors.setNullAt(GapFillNeighbors.NEXT_TIME_FIELD)
            }
            neighbors.setBoolean(GapFillNeighbors.FIRST_FIELD, i == 0)
            rows.start(false, times(i), neighbors).foreach { row =>
              if (row ne rows.row) addedRows += 1
            }
          }
        }
      }
      // The check comes at the 1024th added row, the 25th row added after the second input row.
      assert(addedRows == 1023)
    }
  }

  /**
   * Returns the query context of an error that GAP FILL raises at run time when it runs `query`,
   * which is the GAP FILL clause. The clause ends at the last closing parenthesis of `query`.
   */
  private def clauseContext(query: String): ExpectedContext = {
    val start = query.indexOf("GAP FILL")
    val stop = query.lastIndexOf(')')
    ExpectedContext(query.substring(start, stop + 1), start, stop)
  }

  /** Checks that `query` fails with GAP_FILL_DATETIME_OVERFLOW. */
  private def checkOverflow(query: String): Unit = checkError(
    exception = intercept[SparkArithmeticException](sql(query).collect()),
    condition = "GAP_FILL_DATETIME_OVERFLOW",
    sqlState = "22008",
    parameters = Map.empty[String, String],
    context = clauseContext(query))

  test("a row that would add too many rows fails before any added row is made") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      def checkTooManyRows(query: String, numRows: Long): Unit = checkError(
        exception = intercept[SparkRuntimeException](sql(query).collect()),
        condition = "GAP_FILL_TOO_MANY_ROWS",
        sqlState = "54000",
        parameters = Map("numRows" -> numRows.toString, "limit" -> "2147483632"),
        context = clauseContext(query))
      // One more bin than the limit, after the first row.
      val tooLong = microsecondGap(GapFillBins.MAX_ADDED_ROWS + 1)
      checkTooManyRows(tooLong, 2147483633L)
      // The first row comes before the rows that it adds, so LIMIT 1 would take only that row if
      // the added rows were checked one at a time. They are checked first, so the query fails.
      checkTooManyRows(s"$tooLong LIMIT 1", 2147483633L)
      // The rows before and after one row count together. gap-fill.sql has the whole range in 1
      // second bins around one row.
      checkTooManyRows("SELECT * FROM VALUES (TIMESTAMP_NTZ '2026-01-01 00:00:00') AS t(ts) " +
        "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 MICROSECOND RANGE BETWEEN " +
        "TIMESTAMP_NTZ '2026-01-01 00:00:00' - INTERVAL 1500 SECONDS AND " +
        "TIMESTAMP_NTZ '2026-01-01 00:00:00' + INTERVAL 1000 SECONDS)", 2499999999L)
      // MAX GAP skips only a gap longer than itself, so a gap of 50 minutes still adds too many
      // rows with MAX GAP 1 HOUR.
      checkTooManyRows("SELECT * FROM VALUES (TIMESTAMP_NTZ '2026-01-01 00:00:00'), " +
        "(TIMESTAMP_NTZ '2026-01-01 00:50:00') AS t(ts) GAP FILL (ORDER BY ts " +
        "BIN WIDTH INTERVAL 1 MICROSECOND MAX GAP INTERVAL 1 HOUR)", 2999999999L)
      // A bin start after the year 9999 is checked first.
      checkOverflow("SELECT * FROM VALUES (TIMESTAMP_NTZ '9999-12-31 00:00:00'), " +
        "(TIMESTAMP_NTZ '9999-12-31 00:00:00' + INTERVAL 2 DAYS) AS t(ts) " +
        "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 MICROSECOND)")
    }
  }

  test("a bin start that GAP FILL outputs must be between the years 1 and 9999") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      def input(times: String*): String =
        times.map(time => s"('p', $time)").mkString("SELECT * FROM VALUES ", ", ", " AS t(p, ts)")
      val lastDay = "TIMESTAMP_NTZ '9999-12-31 00:00:00'"
      val afterLastDay = s"$lastDay + INTERVAL 2 DAYS"
      val dayBins = "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 1 DAY)"
      // An added row at 10000-01-01, also when no column is read. gap-fill.sql has the same
      // added row with every column read.
      val afterYear9999 = s"SELECT count(*) FROM (${input(lastDay, afterLastDay)}) $dayBins"
      checkOverflow(afterYear9999)
      // An added row before the year 1.
      checkOverflow(s"SELECT p FROM (${input(
        "TIMESTAMP_NTZ '0001-01-01 00:00:00' - INTERVAL 7 MINUTES")}) " +
        "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)")
      // The BIN_START of an input row. Without BIN_START, the row is kept as it is.
      checkOverflow(s"SELECT * FROM (${input(afterLastDay)}) " +
        "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 1 DAY BIN_START)")
      checkAnswer(sql(s"SELECT * FROM (${input(afterLastDay)}) $dayBins"),
        Row("p", LocalDateTime.of(10000, 1, 2, 0, 0)))
      // A time whose bin start does not fit in a long, also when no bin start is output.
      checkOverflow("SELECT * FROM VALUES ('p', timestamp_micros(-9223372036854775807)) " +
        "AS t(p, ts) GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
        "RANGE BETWEEN TIMESTAMP '2026-01-01 00:00:00' AND TIMESTAMP '2026-01-01 01:00:00')")
      // The same time with FFILL and no RANGE BETWEEN. The generator raises it with the query
      // context.
      checkOverflow("SELECT * FROM VALUES ('p', timestamp_micros(-9223372036854775807), 1) " +
        "AS t(p, ts, v) GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
        "FILL (v FFILL))")
      // A bin start that is computed but not output, such as the next one after the range end.
      checkAnswer(
        sql(s"SELECT * FROM (${input(lastDay)}) GAP FILL (PARTITION BY p ORDER BY ts " +
          s"BIN WIDTH INTERVAL 1 DAY RANGE BETWEEN $lastDay " +
          "AND TIMESTAMP_NTZ '9999-12-31 23:59:59.999999' BIN_START)"),
        Row("p", ntz("9999-12-31 00:00:00"), ntz("9999-12-31 00:00:00")))
      // On a calendar-day grid only the check of the last bin start of a run rejects
      // 10000-01-01: the first bin start after the row, 9999-12-31 00:00 local time, is in range.
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
        checkOverflow("SELECT * FROM VALUES (TIMESTAMP '9999-12-30 00:00:00'), " +
          "(TIMESTAMP '9999-12-30 00:00:00' + INTERVAL 3 DAYS) AS t(ts) " +
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 DAY)")
      }
      // On an exact grid of whole days, the start of the bin after a time must fit in a long, as
      // TIME_BUCKET finds it. In the second query no bin start of the late row is output or
      // checked: MAX GAP drops the gap before it, and it is neither first nor followed by a row.
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        checkOverflow("SELECT * FROM VALUES (timestamp_micros(9223372036854775806)) AS t(ts) " +
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 DAY)")
        checkOverflow("SELECT * FROM VALUES (TIMESTAMP '2026-01-01 00:00:00'), " +
          "(timestamp_micros(9223372036854775806)) AS t(ts) " +
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 DAY MAX GAP INTERVAL 1 DAY)")
      }
    }
  }

  // The first row is at ALIGN TO, and the start of the bin after it does not fit in a long. The
  // second row is in the same bin, so no row is added between them.
  private def nearMaxRows(binWidth: String): String = "SELECT unix_micros(ts), is_generated " +
    "FROM VALUES (timestamp_micros(9223372036854775000)), " +
    "(timestamp_micros(9223372036854775807)) AS t(ts) GAP FILL (ORDER BY ts " +
    s"BIN WIDTH $binWidth ALIGN TO timestamp_micros(9223372036854775000) IS_GENERATED)"

  test("a next bin start that does not fit in a long fails with day bins in a zone that " +
    "changes its clocks") {
    // In a zone whose offset changes, the search for the bin of the first row also computes the
    // start of the next bin, as the search of TIME_BUCKET does.
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      checkOverflow(nearMaxRows("INTERVAL 1 DAY"))
      // The same for a later row. The first row is far from the limit, and MAX GAP drops the gap
      // before the late row, so the error comes from the search for the bin of the late row.
      checkOverflow("SELECT * FROM VALUES (TIMESTAMP '2026-01-01 00:00:00'), " +
        "(timestamp_micros(9223372036854775806)) AS t(ts) " +
        "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 DAY MAX GAP INTERVAL 1 DAY)")
    }
  }

  test("with day bins on an exact grid GAP FILL fails on the times where TIME_BUCKET fails") {
    // In UTC, `GapFillBins.binOf` finds the bin of a time without the calendar search of
    // TIME_BUCKET, so this ties the two: both fail exactly on the times whose next bucket start
    // does not fit in a long, which are those from the start of the last such bucket on. Each
    // time is a bin start, so GAP FILL adds no bin start before it, which would be after the
    // year 9999 and fail for that reason.
    val lastBucketStart = Long.MaxValue / MICROS_PER_DAY * MICROS_PER_DAY
    val epoch = "TIMESTAMP '1970-01-01 00:00:00'"
    def isOverflow(e: Throwable): Boolean = Iterator.iterate(e)(_.getCause)
      .takeWhile(_ != null).exists(_.isInstanceOf[ArithmeticException])
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      Seq(lastBucketStart - 2 * MICROS_PER_DAY, lastBucketStart - MICROS_PER_DAY,
          lastBucketStart).foreach { time =>
        val timeBucketFails = try {
          sql(s"SELECT unix_micros(time_bucket(INTERVAL 1 DAY, timestamp_micros($time), " +
            s"$epoch))").collect()
          false
        } catch {
          case e: Exception if isOverflow(e) => true
        }
        assert(timeBucketFails == (time >= lastBucketStart), time)
        // One row on a bin start, so GAP FILL adds no row and outputs no bin start, and only
        // finds the bin.
        val gapFill = s"SELECT unix_micros(ts) FROM VALUES (timestamp_micros($time)) AS t(ts) " +
          s"GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 DAY ALIGN TO $epoch)"
        if (timeBucketFails) checkOverflow(gapFill) else checkAnswer(sql(gapFill), Row(time))
      }
    }
  }

  test("a next bin start that does not fit in a long raises no error with bins under a day") {
    // The check of the added rows finds no bin start after the first row, so GAP FILL gives
    // only the input rows.
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      checkAnswer(sql(nearMaxRows("INTERVAL 15 MINUTES")),
        Seq(Row(9223372036854775000L, false), Row(9223372036854775807L, false)))
    }
  }

  test("the GAP FILL generator keeps the GAP FILL clause as its query context") {
    withReadingsAnd(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      def contexts(expressions: Seq[Expression]): Seq[Option[(String, Int, Int)]] =
        expressions.flatMap(_.collect { case generator: GapFillRows => generator }).map {
          generator => Option(generator.getContextOrNull())
            .map(context => (context.fragment, context.startIndex, context.stopIndex))
        }
      // Both queries read p above GAP FILL, so the Window stays under the Generate, and the
      // optimizer copies the generator with its evaluated clause values each time it runs. It
      // runs twice for the subqueries of a row-level DELETE, UPDATE or MERGE. The second query
      // reads only some of the columns of GAP FILL.
      Seq("SELECT *", "SELECT p, ts").foreach { select =>
        val query = s"$select FROM readings GAP FILL (PARTITION BY p ORDER BY ts " +
          "BIN WIDTH INTERVAL 15 MINUTES FILL (v FFILL))"
        val clause = clauseContext(query)
        val expected = Seq(Some((clause.fragment, clause.startIndex, clause.stopIndex)))
        val execution = sql(query).queryExecution
        val optimized = execution.optimizedPlan
        val again = spark.sessionState.optimizer.execute(optimized)
        Seq(optimized, again).foreach { plan =>
          assert(generateOf(plan).child.isInstanceOf[Window], query)
          assert(contexts(plan.flatMap(_.expressions)) == expected, query)
        }
        assert(contexts(execution.executedPlan.flatMap(_.expressions)) == expected, query)
      }
    }
  }

  test("BFILL takes the first non-NULL value after the gap") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // Only one of the two rows at half past midnight has a value, so their order does not matter.
      checkAnswer(
        sql("SELECT * FROM VALUES ('p', TIMESTAMP_NTZ '2026-01-01 00:00:00', 1), " +
          "('p', TIMESTAMP_NTZ '2026-01-01 00:30:00', NULL), " +
          "('p', TIMESTAMP_NTZ '2026-01-01 00:30:00', 7), " +
          "('p', TIMESTAMP_NTZ '2026-01-01 01:00:00', NULL), " +
          "('p', TIMESTAMP_NTZ '2026-01-01 01:30:00', NULL), " +
          "('p', TIMESTAMP_NTZ '2026-01-01 02:00:00', 9), " +
          "('q', TIMESTAMP_NTZ '2026-01-01 00:00:00', 5), " +
          "('q', TIMESTAMP_NTZ '2026-01-01 00:30:00', NULL) AS t(p, ts, v) " +
          "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL (v BFILL) " +
          "IS_GENERATED) WHERE is_generated"),
        Seq(
          Row("p", ntz("2026-01-01 00:15:00"), 7, true),
          Row("p", ntz("2026-01-01 00:45:00"), 9, true),
          Row("p", ntz("2026-01-01 01:15:00"), 9, true),
          Row("p", ntz("2026-01-01 01:45:00"), 9, true),
          // No value comes after the last gap of the partition.
          Row("q", ntz("2026-01-01 00:15:00"), null, true)))
    }
  }

  test("BFILL and LINEAR take the first and the last of tied rows in window order") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // The two rows at 01:00 tie on the time, and the window orders by the time only, so either
      // can come first. A row added before them takes the first one, and a row added after them
      // takes the last one. Each order of the tie gives one of these two results.
      val rows = sql("SELECT ts, b, l FROM VALUES " +
        "(TIMESTAMP_NTZ '2026-01-01 00:00:00', 0, 0), " +
        "(TIMESTAMP_NTZ '2026-01-01 01:00:00', 10, 10), " +
        "(TIMESTAMP_NTZ '2026-01-01 01:00:00', 20, 20), " +
        "(TIMESTAMP_NTZ '2026-01-01 02:00:00', 100, 100) AS t(ts, b, l) " +
        "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 30 MINUTES FILL (b BFILL, l LINEAR) " +
        "IS_GENERATED) WHERE is_generated ORDER BY ts").collect().toSeq
      val tenFirst = Seq(
        Row(ntz("2026-01-01 00:30:00"), 10, 5), Row(ntz("2026-01-01 01:30:00"), 100, 60))
      val twentyFirst = Seq(
        Row(ntz("2026-01-01 00:30:00"), 20, 10), Row(ntz("2026-01-01 01:30:00"), 100, 55))
      assert(rows == tenFirst || rows == twentyFirst, rows)
    }
  }

  test("each BFILL and LINEAR column waits for its own next value") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      checkAnswer(
        sql("SELECT * FROM VALUES " +
          "(TIMESTAMP_NTZ '2026-01-01 00:00:00', 1, 10, 10, 0), " +
          "(TIMESTAMP_NTZ '2026-01-01 00:30:00', 2, NULL, NULL, NULL), " +
          "(TIMESTAMP_NTZ '2026-01-01 01:00:00', NULL, NULL, NULL, 60), " +
          "(TIMESTAMP_NTZ '2026-01-01 01:30:00', 4, 40, 40, NULL), " +
          "(TIMESTAMP_NTZ '2026-01-01 02:00:00', 5, 50, 50, 120) AS t(ts, a, b, f, l) " +
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
          "FILL (a BFILL, b BFILL, f FFILL, l LINEAR) IS_GENERATED) WHERE is_generated"),
        Seq(
          Row(ntz("2026-01-01 00:15:00"), 2, 40, 10, 15, true),
          Row(ntz("2026-01-01 00:45:00"), 4, 40, 10, 45, true),
          Row(ntz("2026-01-01 01:15:00"), 4, 40, 10, 75, true),
          Row(ntz("2026-01-01 01:45:00"), 5, 50, 40, 105, true)))
    }
  }

  test("LINEAR fills a column of each numeric type") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // The rows are a quarter, a half and three quarters of the way through the gap. The math of
      // each type, its rounding and its edge values are tested in LinearInterpolationSuite.
      val fills = sql("SELECT CAST(a AS STRING), CAST(b AS STRING), CAST(c AS STRING), " +
        "CAST(d AS STRING), CAST(e AS STRING), CAST(f AS STRING), CAST(g AS STRING) FROM VALUES " +
        "(TIMESTAMP_NTZ '2026-01-01 00:00:00', CAST(0 AS TINYINT), CAST(0 AS SMALLINT), 0, " +
        "CAST(0 AS BIGINT), CAST(1.00 AS DECIMAL(10, 2)), CAST(0.1 AS FLOAT), 0.1D), " +
        "(TIMESTAMP_NTZ '2026-01-01 01:00:00', CAST(1 AS TINYINT), CAST(1 AS SMALLINT), 1, " +
        "CAST(1 AS BIGINT), CAST(2.01 AS DECIMAL(10, 2)), CAST(0.7 AS FLOAT), 0.7D) " +
        "AS t(ts, a, b, c, d, e, f, g) GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
        "FILL (a LINEAR, b LINEAR, c LINEAR, d LINEAR, e LINEAR, f LINEAR, g LINEAR) " +
        "IS_GENERATED) WHERE is_generated ORDER BY ts").collect().map(_.toSeq).toSeq
      // The integers round half away from zero, and FLOAT is computed in DOUBLE.
      val expected = Seq(15, 30, 45).zip(Seq("0", "1", "1")).zip(Seq("1.25", "1.51", "1.76")).map {
        case ((minutes, integer), decimal) =>
          val part = minutes / 60.0d
          Seq(integer, integer, integer, integer, decimal,
            (0.1f.toDouble + (0.7f.toDouble - 0.1f.toDouble) * part).toFloat.toString,
            (0.1d + (0.7d - 0.1d) * part).toString)
      }
      assert(fills == expected)
    }
  }

  test("LINEAR counts the time in days for DATE and exactly for any time") {
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      checkAnswer(
        sql("SELECT * FROM VALUES (DATE '2026-01-01', 0), (DATE '2026-01-04', 31) AS t(d, v) " +
          "GAP FILL (ORDER BY d BIN WIDTH INTERVAL 1 DAY FILL (v LINEAR) IS_GENERATED) " +
          "WHERE is_generated"),
        Seq(Row(Date.valueOf("2026-01-02"), 10, true), Row(Date.valueOf("2026-01-03"), 21, true)))
      // Only dates before 1970-01-01 catch a DATE time read with getLong instead of getInt, and
      // only a BIGINT value keeps such a misread in the result.
      checkAnswer(
        sql("SELECT * FROM VALUES (DATE '1969-12-28', 0L), (DATE '1969-12-31', 30L) AS t(d, v) " +
          "GAP FILL (ORDER BY d BIN WIDTH INTERVAL 1 DAY FILL (v LINEAR) IS_GENERATED) " +
          "WHERE is_generated"),
        Seq(Row(Date.valueOf("1969-12-29"), 10L, true), Row(Date.valueOf("1969-12-30"), 20L, true)))
      // The differences of the times do not fit in a long. The values lie on the line v = t.
      checkAnswer(
        sql("SELECT count(*), count_if(v = unix_micros(ts)), count_if(d = unix_micros(ts)) " +
          "FROM (SELECT timestamp_micros(v) AS ts, v, CAST(v AS DECIMAL(20, 0)) AS d FROM " +
          "VALUES (-9000000000000000000), (9000000000000000000) AS t(v)) " +
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES RANGE BETWEEN " +
          "TIMESTAMP '2026-01-01 00:00:00' AND TIMESTAMP '2026-01-01 01:00:00' " +
          "FILL (v LINEAR, d LINEAR) IS_GENERATED) WHERE is_generated"),
        Row(4, 4, 4))
    }
  }

  test("LINEAR on a TIMESTAMP uses the elapsed time across a clock change") {
    // The clocks move forward on 2026-03-08, so the two rows are 119 hours apart, not 120. The
    // values lie on the line of the elapsed time: 1 + 5 * hours / 119, rounded half away from zero.
    // A line over the local clock time would give 4, 5 and 6 on 03-09, 03-10 and 03-11. The row at
    // the start of the day of the first row comes before it, so it has no LINEAR value.
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      checkAnswer(
        sql("SELECT CAST(ts AS STRING), i FROM VALUES (TIMESTAMP '2026-03-06 12:00:00', 1), " +
          "(TIMESTAMP '2026-03-11 12:00:00', 6) AS t(ts, i) GAP FILL (ORDER BY ts " +
          "BIN WIDTH INTERVAL 1 DAY FILL (i LINEAR) IS_GENERATED) WHERE is_generated"),
        Seq(
          Row("2026-03-06 00:00:00", null),
          Row("2026-03-07 00:00:00", 2),
          Row("2026-03-08 00:00:00", 3),
          Row("2026-03-09 00:00:00", 3),
          Row("2026-03-10 00:00:00", 4),
          Row("2026-03-11 00:00:00", 5)))
    }
  }

  test("BFILL and LINEAR at the range edges and with MAX GAP") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      checkAnswer(
        sql("SELECT ts, b, l, is_generated FROM VALUES " +
          "(TIMESTAMP_NTZ '2026-01-01 00:30:00', 3, 30), " +
          "(TIMESTAMP_NTZ '2026-01-01 01:00:00', 6, 60), " +
          "(TIMESTAMP_NTZ '2026-01-01 03:00:00', 9, 90) AS t(ts, b, l) " +
          "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
          "RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:00:00' " +
          "AND TIMESTAMP_NTZ '2026-01-01 03:30:00' MAX GAP INTERVAL 30 MINUTES " +
          "FILL (b BFILL, l LINEAR) IS_GENERATED)"),
        Seq(
          // LINEAR gives NULL before the first value and after the last one.
          Row(ntz("2026-01-01 00:00:00"), 3, null, true),
          Row(ntz("2026-01-01 00:15:00"), 3, null, true),
          Row(ntz("2026-01-01 00:30:00"), 3, 30, false),
          Row(ntz("2026-01-01 00:45:00"), 6, 45, true),
          Row(ntz("2026-01-01 01:00:00"), 6, 60, false),
          // The gap to the row at 3 AM is longer than MAX GAP.
          Row(ntz("2026-01-01 03:00:00"), 9, 90, false),
          Row(ntz("2026-01-01 03:15:00"), null, null, true)))
    }
  }

  test("a row added before the first row takes the next BFILL value when that row has none") {
    // The first row at 00:07 has a NULL value, so the rows added before it take the value of the
    // next row instead. The input row itself keeps its NULL value.
    val query = "SELECT ts, v, is_generated FROM VALUES " +
      "(TIMESTAMP_NTZ '2026-01-01 00:07:00', CAST(NULL AS INT)), " +
      "(TIMESTAMP_NTZ '2026-01-01 00:30:00', 5) AS t(ts, v) " +
      "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES %s FILL (v BFILL) IS_GENERATED)"
    val rows = Seq(
      Row(ntz("2026-01-01 00:00:00"), 5, true),
      Row(ntz("2026-01-01 00:07:00"), null, false),
      Row(ntz("2026-01-01 00:15:00"), 5, true),
      Row(ntz("2026-01-01 00:30:00"), 5, false))
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          checkAnswer(sql(query.format("")), rows)
          checkAnswer(
            sql(query.format("RANGE BETWEEN TIMESTAMP_NTZ '2025-12-31 23:45:00' " +
              "AND TIMESTAMP_NTZ '2026-01-01 00:45:00'")),
            Row(ntz("2025-12-31 23:45:00"), 5, true) +: rows)
        }
      }
    }
  }

  test("BFILL and LINEAR wait across long runs of NULL values in a buffer that spills") {
    // The TIMESTAMP grid is in the session time zone, so the zone is set.
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
        SQLConf.WINDOW_EXEC_BUFFER_IN_MEMORY_THRESHOLD.key -> "1",
        SQLConf.WINDOW_EXEC_BUFFER_SPILL_THRESHOLD.key -> "100",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      // Every 1000th row has a value, so up to 999 gaps wait for it, and the buffer of the series
      // spills every 100 rows, so each scan reads across about 10 spill files to find it. The
      // values lie on the line of the time in seconds.
      val df = sql("SELECT count(*), " +
        "count_if(b = ((unix_seconds(ts) DIV 1800 + 1) DIV 1000) * 1000 + 999), " +
        "count_if(l = unix_seconds(ts)) FROM (" +
        "SELECT timestamp_seconds(id * 1800) AS ts, " +
        "CASE WHEN id % 1000 = 999 THEN id END AS b, " +
        "CASE WHEN id % 1000 = 999 THEN id * 1800 END AS l FROM range(10000)) " +
        "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL (b BFILL, l LINEAR) " +
        "IS_GENERATED) WHERE is_generated")
      // LINEAR has no value before the first row with a value.
      checkAnswer(df, Row(9999, 9999, 9000))
      val spilled = df.queryExecution.executedPlan.collectFirst {
        case w: WindowExec => w.metrics("spillSize").value
      }.get
      assert(spilled > 0)
    }
  }

  test("DATE bins are whole days from DATE '1970-01-01' in no time zone") {
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      def query(clause: String): DataFrame = sql("SELECT * FROM VALUES " +
        "(DATE '2026-01-03', 1), (DATE '2026-01-10', 2) AS t(d, v) " +
        s"GAP FILL (ORDER BY d BIN WIDTH $clause FILL (v FFILL) BIN_START IS_GENERATED)")
      // 1970-01-01 and 2026-01-01 are both a Thursday.
      checkAnswer(query("INTERVAL 7 DAYS"), Seq(
        Row(Date.valueOf("2026-01-01"), null, Date.valueOf("2026-01-01"), true),
        Row(Date.valueOf("2026-01-03"), 1, Date.valueOf("2026-01-01"), false),
        Row(Date.valueOf("2026-01-08"), 1, Date.valueOf("2026-01-08"), true),
        Row(Date.valueOf("2026-01-10"), 2, Date.valueOf("2026-01-08"), false)))
      checkAnswer(query("INTERVAL 7 DAYS ALIGN TO DATE '2026-01-02'"), Seq(
        Row(Date.valueOf("2026-01-02"), null, Date.valueOf("2026-01-02"), true),
        Row(Date.valueOf("2026-01-03"), 1, Date.valueOf("2026-01-02"), false),
        Row(Date.valueOf("2026-01-09"), 1, Date.valueOf("2026-01-09"), true),
        Row(Date.valueOf("2026-01-10"), 2, Date.valueOf("2026-01-09"), false)))
      // A row before the ALIGN TO date is in the bin that starts a whole number of bins before
      // that date, so the row of 2026-01-03 is in the bin of 2025-12-30.
      checkAnswer(query("INTERVAL 7 DAYS ALIGN TO DATE '2026-01-06'"), Seq(
        Row(Date.valueOf("2025-12-30"), null, Date.valueOf("2025-12-30"), true),
        Row(Date.valueOf("2026-01-03"), 1, Date.valueOf("2025-12-30"), false),
        Row(Date.valueOf("2026-01-06"), 1, Date.valueOf("2026-01-06"), true),
        Row(Date.valueOf("2026-01-10"), 2, Date.valueOf("2026-01-06"), false)))
      // A whole number of days by value is a day bin, also when it is written in hours. The
      // clocks move forward on 2026-03-08 in the session time zone.
      checkAnswer(
        sql("SELECT * FROM VALUES (DATE '2026-03-07'), (DATE '2026-03-10') AS t(d) " +
          "GAP FILL (ORDER BY d BIN WIDTH INTERVAL '24' HOUR IS_GENERATED)"),
        Seq(
          Row(Date.valueOf("2026-03-07"), false),
          Row(Date.valueOf("2026-03-08"), true),
          Row(Date.valueOf("2026-03-09"), true),
          Row(Date.valueOf("2026-03-10"), false)))
    }
  }

  test("MAX GAP compares DATE gaps in microseconds, with 24 hours a day") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      def query(clause: String): DataFrame = sql("SELECT * FROM VALUES " +
        "(DATE '2026-01-01'), (DATE '2026-01-03') AS t(d) " +
        s"GAP FILL (ORDER BY d BIN WIDTH INTERVAL 1 DAY $clause IS_GENERATED)")
      checkAnswer(query("MAX GAP INTERVAL 47 HOURS"),
        Seq(Row(Date.valueOf("2026-01-01"), false), Row(Date.valueOf("2026-01-03"), false)))
      checkAnswer(query("MAX GAP INTERVAL 48 HOURS"), Seq(
        Row(Date.valueOf("2026-01-01"), false),
        Row(Date.valueOf("2026-01-02"), true),
        Row(Date.valueOf("2026-01-03"), false)))
      // The gaps from the range start and to the range end are 2 days each.
      checkAnswer(
        query("RANGE BETWEEN DATE '2025-12-30' AND DATE '2026-01-05' MAX GAP INTERVAL 2 DAYS"),
        Seq(
          Row(Date.valueOf("2025-12-30"), true),
          Row(Date.valueOf("2025-12-31"), true),
          Row(Date.valueOf("2026-01-01"), false),
          Row(Date.valueOf("2026-01-02"), true),
          Row(Date.valueOf("2026-01-03"), false),
          Row(Date.valueOf("2026-01-04"), true)))
      // A gap of 2^32 - 1 days is too long for a long in microseconds.
      def edges(clause: String): DataFrame = sql("SELECT v, is_generated FROM VALUES " +
        "(date_from_unix_date(-2147483648), 1), " +
        "(date_from_unix_date(2147483647), 2) AS t(d, v) GAP FILL (ORDER BY d " +
        "BIN WIDTH INTERVAL 1 DAY RANGE BETWEEN DATE '2026-01-01' AND DATE '2026-01-05' " +
        s"$clause IS_GENERATED)")
      checkAnswer(edges("MAX GAP INTERVAL 1 DAY"), Seq(Row(1, false), Row(2, false)))
      checkAnswer(edges(""), Seq(Row(1, false), Row(2, false)) ++ Seq.fill(4)(Row(null, true)))
    }
  }

  test("a DATE bin start that GAP FILL outputs must be between the years 1 and 9999") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      checkOverflow("SELECT * FROM VALUES (DATE '9999-12-30'), (DATE '9999-12-30' + 3) AS t(d) " +
        "GAP FILL (ORDER BY d BIN WIDTH INTERVAL 1 DAY)")
      // 0001-01-01 is a Monday, and the 7 day bins start on Thursdays, as 1970-01-01 does. So a
      // row would be added before it at the start of its bin, 0000-12-28.
      checkOverflow("SELECT * FROM VALUES (DATE '0001-01-01') AS t(d) " +
        "GAP FILL (ORDER BY d BIN WIDTH INTERVAL 7 DAYS)")
      // The range ends at the next bin start, in the year 10000, which is not output.
      checkAnswer(
        sql("SELECT * FROM VALUES (DATE '9999-12-30') AS t(d) GAP FILL (ORDER BY d " +
          "BIN WIDTH INTERVAL 2 DAYS ALIGN TO DATE '9999-12-30' " +
          "RANGE BETWEEN DATE '9999-12-30' AND DATE '9999-12-30' + 2 BIN_START)"),
        Row(Date.valueOf("9999-12-30"), Date.valueOf("9999-12-30")))
    }
  }


  // Two series. With FFILL each gets one added row: a at 00:15 with 1, b at 00:30 with 5.
  private val twoSeries =
    """SELECT * FROM VALUES
      |  ('a', TIMESTAMP_NTZ '2026-01-01 00:00:00', 1),
      |  ('a', TIMESTAMP_NTZ '2026-01-01 00:30:00', 3),
      |  ('b', TIMESTAMP_NTZ '2026-01-01 00:15:00', 5),
      |  ('b', TIMESTAMP_NTZ '2026-01-01 00:45:00', 7)
      |  AS t(p, ts, v)""".stripMargin

  private val ffill =
    "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL (v FFILL) " +
      "IS_GENERATED)"

  private val twoSeriesRows = Seq(
    Row("a", ntz("2026-01-01 00:00:00"), 1, false),
    Row("a", ntz("2026-01-01 00:15:00"), 1, true),
    Row("a", ntz("2026-01-01 00:30:00"), 3, false),
    Row("b", ntz("2026-01-01 00:15:00"), 5, false),
    Row("b", ntz("2026-01-01 00:30:00"), 5, true),
    Row("b", ntz("2026-01-01 00:45:00"), 7, false))

  /** Runs `f` with GAP FILL on and the table `series` of `twoSeries`. */
  private def withSeries(f: => Unit): Unit =
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      withTable("series") {
        sql(s"CREATE TABLE series USING parquet AS $twoSeries")
        f
      }
    }

  private def windowsOf(plan: LogicalPlan): Seq[Window] = plan.collect { case w: Window => w }

  test("the GAP FILL grid rejects a clause value that is not a number of days or microseconds") {
    checkError(
      exception = intercept[SparkException] {
        GapFillBins(
          TimestampNTZType, Literal("15 minutes"), Literal(0L), None, None, None, None, null)
      },
      condition = "INTERNAL_ERROR",
      sqlState = "XX000",
      parameters = Map("message" ->
        "A GAP FILL clause value must be a number of days or microseconds, but got 15 minutes."))
  }

  test("the GAP FILL grid has a time zone only for a TIMESTAMP time, its EXPLAIN text raises no " +
      "error") {
    // The analyzer sets the session time zone only for a TIMESTAMP time column. The grid, which
    // is made when the query runs, rejects any other pair. The EXPLAIN text, which is made when
    // the query starts, shows the times in UTC without a time zone, and the time zone it has.
    val binWidth = Literal(MICROS_PER_MINUTE)
    Seq(
      (TimestampType, None, "A GAP FILL time of type TIMESTAMP needs the session time zone.",
        "1970-01-01 00:00:00"),
      (TimestampNTZType, Some("UTC"),
        "A GAP FILL time of type TIMESTAMP_NTZ has no time zone, but got UTC.",
        "1970-01-01 00:00:00"),
      (DateType, Some("UTC"), "A GAP FILL time of type DATE has no time zone, but got UTC.",
        "1970-01-01"),
      (LongType, None, "GAP FILL has no time of type BIGINT.", "1970-01-01 00:00:00")).foreach {
      case (timeType, timeZoneId, message, alignToText) =>
        val alignTo = if (timeType == DateType) Literal(0) else Literal(0L)
        checkError(
          exception = intercept[SparkException] {
            GapFillBins(timeType, binWidth, alignTo, None, None, None, timeZoneId, null)
          },
          condition = "INTERNAL_ERROR",
          sqlState = "XX000",
          parameters = Map("message" -> message))
        val explainText = GapFillRows.clauseArgs(AttributeReference("ts", timeType)(),
          Nil, Nil, binWidth, alignTo, None, None, None, timeZoneId)
        assert(explainText.contains(s"alignTo=$alignToText"), explainText)
        assert(explainText.filter(_.startsWith("zone=")) == timeZoneId.map(z => s"zone=$z").toSeq,
          explainText)
    }
  }

  test("GAP FILL is a Window that reads each series and a Generate that reads one row") {
    withSeries {
      val df = sql(s"SELECT * FROM series $ffill")
      checkAnswer(df, twoSeriesRows)
      val Seq(window) = windowsOf(df.queryExecution.optimizedPlan)
      val Seq(neighbors) = window.windowExpressions.flatMap(_.collect {
        case WindowExpression(f: GapFillNeighbors, _) => f
      })
      assert(neighbors.valueColumns.map(_.references.head.name) == Seq("v"))
      assert(generateOf(df.queryExecution.optimizedPlan).child.isInstanceOf[Window])
      val executed = withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        sql(s"SELECT * FROM series $ffill").queryExecution.executedPlan
      }
      assert(executed.exists(_.isInstanceOf[WindowExec]))
      assert(executed.exists {
        case g: GenerateExec => g.generator.isInstanceOf[GapFillRows]
        case _ => false
      })
    }
  }

  /** The whole-stage code generation stage that runs the GAP FILL generator of `df`, if any. */
  private def gapFillCodegenStage(df: DataFrame): Option[WholeStageCodegenExec] = {
    def stageNodes(plan: SparkPlan): Seq[SparkPlan] = plan match {
      case _: InputAdapter => Nil
      case _ => plan +: plan.children.flatMap(stageNodes)
    }
    df.queryExecution.executedPlan.collect { case stage: WholeStageCodegenExec => stage }.find {
      stage => stageNodes(stage.child).exists {
        case g: GenerateExec => g.generator.isInstanceOf[GapFillRows]
        case _ => false
      }
    }
  }

  /** Whether the GAP FILL generator of `df` runs inside a whole-stage code generation stage. */
  private def generatorInCodegenStage(df: DataFrame): Boolean = gapFillCodegenStage(df).isDefined

  /**
   * The interpreted generator in a plan without generated code, then with generated code for the
   * other expressions only, then the generated code of the whole stage. The last mode also turns
   * on the code generation of GAP FILL, so that its generator runs in the stage.
   */
  private val codegenModes = Seq(
    Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.NO_CODEGEN.toString),
    Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString),
    Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString,
      SQLConf.ENABLE_GAP_FILL_CODEGEN.key -> "true"))

  test("the GAP FILL generator runs in whole-stage code generation and gives the rows of eval") {
    val input = "SELECT p, ts, i, s, CAST(d AS DECIMAL(10, 2)) AS d, CAST(x AS DOUBLE) AS x, " +
      "arr, c, n FROM VALUES " +
      "('a', NULL, 9, 'no time', 9.99, 9.0, array(9), 9, 9), " +
      "('a', TIMESTAMP '2026-01-01 00:07:00', 1, 's1', 1.00, NULL, array(1), 1, 1), " +
      "('a', TIMESTAMP '2026-01-01 00:30:00', NULL, NULL, NULL, 2.5, NULL, NULL, NULL), " +
      "('a', TIMESTAMP '2026-01-01 01:15:00', 4, 's4', 4.25, NULL, array(4, 4), 4, 4), " +
      "('a', TIMESTAMP '2026-01-01 03:00:00', 7, 's7', 7.75, 7.5, array(7), 7, 7), " +
      "('b', TIMESTAMP '2026-01-01 00:00:00', 10, 'b0', 10.00, 1.0, array(10), 10, 10), " +
      "('b', TIMESTAMP '2026-01-01 00:45:00', 13, 'b3', NULL, NULL, array(13, NULL), 13, 13), " +
      "(NULL, TIMESTAMP '2026-01-01 00:20:00', 5, 'np', 5.00, 5.0, NULL, 5, 5) " +
      "AS t(p, ts, i, s, d, x, arr, c, n)"
    val fill = "FILL (i LINEAR, s FFILL, d LINEAR, x BFILL, arr BFILL, c CONSTANT 0)"
    val days = "SELECT * FROM VALUES ('a', TIMESTAMP '2026-03-06 12:00:00', 1, 'a6'), " +
      "('a', TIMESTAMP '2026-03-11 12:00:00', 6, 'a11'), " +
      "('b', TIMESTAMP '2026-03-07 23:30:00', 2, NULL) AS t(p, ts, i, s)"
    val dates = "SELECT * FROM VALUES (DATE '2026-01-01', 1, 'a'), " +
      "(DATE '2026-01-04', 31, NULL), (DATE '2026-01-05', NULL, 'c'), (NULL, 7, 'z') " +
      "AS t(dt, v, s)"
    // Each query has no two rows of a series at the same time, so the order of its rows is fixed.
    val queries = Seq(
      s"SELECT * FROM ($input) GAP FILL (PARTITION BY p ORDER BY ts " +
        s"BIN WIDTH INTERVAL 15 MINUTES $fill BIN_START AS b IS_GENERATED AS g)",
      s"SELECT * FROM ($input) GAP FILL (PARTITION BY p ORDER BY ts " +
        "BIN WIDTH INTERVAL 15 MINUTES RANGE BETWEEN TIMESTAMP '2025-12-31 23:30:00' " +
        s"AND TIMESTAMP '2026-01-01 04:00:00' MAX GAP INTERVAL 1 HOUR $fill IS_GENERATED)",
      s"SELECT * FROM (SELECT p, CAST(ts AS TIMESTAMP_NTZ) AS ts, i, s, x FROM ($input)) " +
        "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 20 MINUTES " +
        "ALIGN TO TIMESTAMP_NTZ '2026-01-01 00:05:00' FILL (i LINEAR, s BFILL, x FFILL) BIN_START)",
      // Day bins follow the calendar days of the session time zone across a daylight saving change.
      s"SELECT * FROM ($days) GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 1 DAY " +
        "FILL (i LINEAR, s FFILL) BIN_START IS_GENERATED)",
      s"SELECT * FROM ($dates) GAP FILL (ORDER BY dt BIN WIDTH INTERVAL 1 DAY " +
        "RANGE BETWEEN DATE '2025-12-30' AND DATE '2026-01-08' MAX GAP INTERVAL 3 DAYS " +
        "FILL (v LINEAR, s BFILL) BIN_START IS_GENERATED)",
      // An aggregate in the same stage takes every row, so the loop over the rows of an input
      // row never stops in the middle.
      s"SELECT p, count(*), count(i), sum(i), max(s), sum(d), sum(x), count(c), count(n) " +
        s"FROM ($input) GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 5 MINUTES " +
        s"$fill) GROUP BY p ORDER BY p")
    // A time whose bin start does not fit in a long. gap-fill.sql has an added row after the
    // year 9999 in each mode.
    val overflow = "SELECT * FROM VALUES ('p', timestamp_micros(-9223372036854775807)) " +
      "AS t(p, ts) GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)"
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "3") {
      queries.foreach { query =>
        val Seq(interpreted, compiled, wholeStage) = codegenModes.map { mode =>
          withSQLConf(mode: _*) {
            val df = sql(query)
            val wholeStageOn = mode.head._2 == "true"
            assert(generatorInCodegenStage(df) == wholeStageOn, query)
            df.collect().toSeq
          }
        }
        assert(compiled == interpreted, query)
        assert(wholeStage == interpreted, query)
      }
      // A LIMIT in the stage stops the rows of a gap with the most bins that one row can add.
      // The GAP FILL Generate outputs only the 5 rows that the LIMIT takes: the generated loop
      // checks the LIMIT before each row, and without whole-stage code generation the LIMIT reads
      // the rows of the generator one at a time.
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          val df = sql("SELECT count(*), count_if(is_generated) FROM (SELECT * FROM VALUES " +
            "(TIMESTAMP_NTZ '1970-01-01 00:00:00'), " +
            "(TIMESTAMP_NTZ '1970-01-01 00:00:00' + INTERVAL '2147.483633' SECOND) " +
            "AS t(ts) GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 1 MICROSECOND IS_GENERATED) " +
            "LIMIT 5)")
          checkAnswer(df, Row(5, 4))
          val generatedRows = df.queryExecution.executedPlan.collectFirst {
            case generate: GenerateExec if generate.generator.isInstanceOf[GapFillRows] =>
              generate.metrics("numOutputRows").value
          }.get
          assert(generatedRows == 5, mode)
        }
      }
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          checkOverflow(overflow)
        }
      }
    }
  }

  test("GAP FILL makes its rows interpreted when its code generation is off") {
    // With adaptive execution off, the executed plan shows its code generation stages.
    withReadingsAnd(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val query = "SELECT * FROM readings GAP FILL (PARTITION BY p ORDER BY ts " +
        "BIN WIDTH INTERVAL 15 MINUTES FILL (v FFILL) BIN_START IS_GENERATED)"
      val interpreted = withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
        sql(query).collect().toSeq
      }
      Seq("true" -> true, "false" -> false).foreach { case (enabled, inStage) =>
        withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
            SQLConf.ENABLE_GAP_FILL_CODEGEN.key -> enabled) {
          val df = sql(query)
          checkAnswer(df, interpreted)
          assert(generatorInCodegenStage(df) == inStage, enabled)
        }
      }
    }
  }

  test("an expression with state above GAP FILL keeps one state in each code generation mode") {
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      // The stage returns after each row and goes on with the rows of the same input row on its
      // next call, so its code must hold the state of monotonically_increasing_id only once.
      val query = "SELECT monotonically_increasing_id() AS id FROM VALUES " +
        "(TIMESTAMP_NTZ '2026-01-01 00:00:00'), (TIMESTAMP_NTZ '2026-01-01 03:00:00') AS t(ts) " +
        "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)"
      // Nothing above GAP FILL reads p, so a Project takes the place of the Window under the
      // Generate, and GAP FILL still runs in the stage.
      val overProject = "SELECT max(v) FROM VALUES " +
        "('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 1), " +
        "('p1', TIMESTAMP_NTZ '2026-01-01 01:00:00', 2) AS t(p, ts, v) " +
        "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES FILL (v FFILL))"
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          val wholeStageOn = mode.head._2 == "true"
          val df = sql(query)
          assert(generatorInCodegenStage(df) == wholeStageOn, mode)
          val ids = df.collect().map(_.getLong(0))
          assert(ids.length == 13 && ids.distinct.length == 13, (mode, ids.toSeq))
          val pruned = sql(overProject)
          assert(generatorInCodegenStage(pruned) == wholeStageOn, mode)
          checkAnswer(pruned, Row(2))
        }
      }
    }
  }

  /**
   * Runs a cartesian product and a zip of the RDD of a GAP FILL query with itself, in the modes of
   * `codegenModes` and in a stage with whole-stage code generation where the generator is
   * interpreted because its own code generation is off. A cartesian product or a zip of an RDD with
   * itself can make a task compute a partition more than once and read the rows of those
   * computations in turn. `partitioned` says whether the executed GenerateExec keeps child columns
   * in its output, as it does for the partition columns of PARTITION BY.
   */
  private def checkRowsOfPartitionComputedMoreThanOnce(
      query: String,
      numRows: Int,
      partitioned: Boolean): Unit = {
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val modes = codegenModes :+ Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString,
        SQLConf.ENABLE_GAP_FILL_CODEGEN.key -> "false")
      modes.foreach { mode =>
        withSQLConf(mode: _*) {
          val df = sql(query)
          val inStage = mode.contains(SQLConf.ENABLE_GAP_FILL_CODEGEN.key -> "true")
          assert(generatorInCodegenStage(df) == inStage, mode)
          val generates = df.queryExecution.executedPlan.collect {
            case g: GenerateExec if g.generator.isInstanceOf[GapFillRows] => g
          }
          assert(generates.length == 1, (mode, df.queryExecution.executedPlan))
          assert(generates.head.requiredChildOutput.nonEmpty == partitioned, mode)
          val rows = df.rdd
          assert(rows.count() == numRows, mode)
          assert(rows.cartesian(rows).count() == numRows * numRows, mode)
          val pairs = rows.zip(rows).collect()
          assert(pairs.length == numRows, mode)
          pairs.foreach { case (left, right) => assert(left == right, mode) }
        }
      }
    }
  }

  test("GAP FILL gives its rows again when a task computes its partition more than once") {
    checkRowsOfPartitionComputedMoreThanOnce(
      "SELECT * FROM VALUES (TIMESTAMP_NTZ '2026-01-01 00:00:00'), " +
        "(TIMESTAMP_NTZ '2026-01-01 01:00:00') AS t(ts) " +
        "GAP FILL (ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)",
      numRows = 5,
      partitioned = false)
  }

  test("GAP FILL with PARTITION BY gives its rows again when a task computes its partition " +
      "more than once") {
    checkRowsOfPartitionComputedMoreThanOnce(
      "SELECT * FROM VALUES ('a', TIMESTAMP_NTZ '2026-01-01 00:00:00'), " +
        "('a', TIMESTAMP_NTZ '2026-01-01 01:00:00'), " +
        "('b', TIMESTAMP_NTZ '2026-01-01 00:00:00'), " +
        "('b', TIMESTAMP_NTZ '2026-01-01 01:00:00') AS t(k, ts) " +
        "GAP FILL (PARTITION BY k ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES)",
      numRows = 10,
      partitioned = true)
  }

  test("a value column that the GAP FILL input repeats compiles in whole-stage code generation") {
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.ENABLE_GAP_FILL_CODEGEN.key -> "true",
        SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString,
        SQLConf.CODEGEN_FALLBACK.key -> "false") {
      withTable("gap_fill_repeated") {
        sql(s"CREATE TABLE gap_fill_repeated USING parquet AS $readings")
        // The optimizer drops the alias of `v AS v`, so the generator reads the same column twice.
        // Without the fallback, a stage that does not compile fails the query.
        val df = sql(s"SELECT * FROM (SELECT p, ts, v, v AS v FROM gap_fill_repeated) $gapFill")
        val Seq(first, second) =
          generateOf(df.queryExecution.optimizedPlan).generator.asInstanceOf[GapFillRows]
            .valueColumns
        assert(first.semanticEquals(second), Seq(first, second))
        assert(generatorInCodegenStage(df))
        checkAnswer(df, Seq(
          Row("p1", ntz("2026-01-01 00:00:00"), 90, 90),
          Row("p1", ntz("2026-01-01 00:15:00"), null, null),
          Row("p1", ntz("2026-01-01 00:30:00"), null, null),
          Row("p1", ntz("2026-01-01 00:45:00"), 75, 75)))
      }
    }
  }

  test("the generated GAP FILL loop over a wide input is small enough for HotSpot to compile") {
    // The TIMESTAMP grid is in the session time zone, so the zone is set.
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.ENABLE_GAP_FILL_CODEGEN.key -> "true",
        SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString,
        SQLConf.CODEGEN_FALLBACK.key -> "false",
        // The Window under GAP FILL has more fields than the default limit of 100.
        SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "200") {
      withTempView("wide") {
        // 100 value columns of five types, each NULL in one row of five. Each of the two series
        // has a row every 30 minutes, so GAP FILL adds a row between each two.
        val types = Seq("INT", "STRING", "DECIMAL(10, 2)", "DOUBLE", "BIGINT")
        val values = (0 until 100).map { column =>
          s"CAST(IF((id + $column) % 5 = 0, NULL, id + $column) AS " +
            s"${types(column % types.length)}) AS v$column"
        }
        spark.range(20)
          .selectExpr(Seq("CAST(id % 2 AS STRING) AS p",
            "timestamp_seconds(id DIV 2 * 1800) AS ts") ++ values: _*)
          .createOrReplaceTempView("wide")
        val wideGapFill = "SELECT * FROM wide GAP FILL (PARTITION BY p ORDER BY ts " +
          "BIN WIDTH INTERVAL 15 MINUTES FILL (v0 FFILL, v1 FFILL, v3 CONSTANT 0) IS_GENERATED)"
        Seq(
          wideGapFill -> 38,
          // An aggregate in the same stage.
          s"SELECT p, count(*), count(v1), sum(v0), max(v99) FROM ($wideGapFill) GROUP BY p" -> 2
        ).foreach { case (query, numRows) =>
          val df = sql(query)
          val stage = gapFillCodegenStage(df)
          assert(stage.isDefined, df.queryExecution.executedPlan)
          // Every method of the stage, also the loop, is at most the 8000 bytes that HotSpot
          // compiles.
          val maxMethodSize = CodeGenerator.compile(stage.get.doCodeGen()._2)._2.maxMethodCodeSize
          assert(maxMethodSize <= CodeGenerator.DEFAULT_JVM_HUGE_METHOD_LIMIT, maxMethodSize)
          val expected = withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
            sql(query).collect().toSeq
          }
          assert(expected.length == numRows, query)
          checkAnswer(df, expected)
        }
      }
    }
  }

  test("the rows of a series come in time order, the added rows before its first row first") {
    // Each input row gives the rows added before it, then itself, then the rows added after it.
    // Only the first row of a series with a time adds rows before it, here from the range start.
    // The NULL time comes first in the window order and adds no rows.
    val query = "SELECT * FROM VALUES ('a', NULL, 0), " +
      "('a', TIMESTAMP_NTZ '2026-01-01 00:20:00', 1), " +
      "('a', TIMESTAMP_NTZ '2026-01-01 00:50:00', 2), " +
      "('b', TIMESTAMP_NTZ '2026-01-01 00:35:00', 3) AS t(p, ts, v) " +
      "GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES " +
      "RANGE BETWEEN TIMESTAMP_NTZ '2026-01-01 00:00:00' AND TIMESTAMP_NTZ '2026-01-01 01:00:00' " +
      "FILL (v FFILL) IS_GENERATED)"
    val expected = Seq(
      Row("a", null, 0, false),
      Row("a", ntz("2026-01-01 00:00:00"), null, true),
      Row("a", ntz("2026-01-01 00:15:00"), null, true),
      Row("a", ntz("2026-01-01 00:20:00"), 1, false),
      Row("a", ntz("2026-01-01 00:30:00"), 1, true),
      Row("a", ntz("2026-01-01 00:45:00"), 1, true),
      Row("a", ntz("2026-01-01 00:50:00"), 2, false),
      Row("b", ntz("2026-01-01 00:00:00"), null, true),
      Row("b", ntz("2026-01-01 00:15:00"), null, true),
      Row("b", ntz("2026-01-01 00:30:00"), null, true),
      Row("b", ntz("2026-01-01 00:35:00"), 3, false),
      Row("b", ntz("2026-01-01 00:45:00"), 3, true))
    // With one shuffle partition, the shuffle below the Window puts both series in one partition,
    // sorted by the partition column and the time, and no exchange above the Window changes the
    // order. So the rows come in the order of the window, also between the two series.
    withSQLConf(
        SQLConf.GAP_FILL_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          assert(sql(query).collect().toSeq == expected, mode)
        }
      }
    }
  }

  test("a filter on a partition column goes below GAP FILL, other filters stay above it") {
    withSeries {
      def filterBelowWindow(df: DataFrame): Boolean =
        windowsOf(df.queryExecution.optimizedPlan).exists(_.child.exists(_.isInstanceOf[Filter]))
      def filterAboveGenerate(df: DataFrame): Boolean =
        df.queryExecution.optimizedPlan.exists {
          case f: Filter => f.exists(_.isInstanceOf[Generate])
          case _ => false
        }
      val byPartition = sql(s"SELECT * FROM series $ffill WHERE p = 'a'")
      checkAnswer(byPartition, twoSeriesRows.take(3))
      assert(filterBelowWindow(byPartition) && !filterAboveGenerate(byPartition))
      // An expression on a partition column also keeps or drops a whole series.
      checkAnswer(sql(s"SELECT * FROM series $ffill WHERE concat(p, 'x') = 'bx'"),
        twoSeriesRows.drop(3))
      Seq(
        "v = 1" -> twoSeriesRows.take(2),
        "ts >= TIMESTAMP_NTZ '2026-01-01 00:30:00'" -> Seq(2, 4, 5).map(twoSeriesRows),
        "is_generated" -> Seq(1, 4).map(twoSeriesRows),
        "v = 5 OR ts = TIMESTAMP_NTZ '2026-01-01 00:15:00'" -> Seq(1, 3, 4).map(twoSeriesRows))
        .foreach { case (condition, rows) =>
          val df = sql(s"SELECT * FROM series $ffill WHERE $condition")
          checkAnswer(df, rows)
          assert(filterAboveGenerate(df) && !filterBelowWindow(df), condition)
        }
      // A conjunction is split: the partition part goes below, the value part stays above.
      val both = sql(s"SELECT * FROM series $ffill WHERE p = 'b' AND v > 5")
      checkAnswer(both, twoSeriesRows.drop(5))
      assert(filterBelowWindow(both) && filterAboveGenerate(both))
      // The same through the DataFrame API.
      val gapFilled = sql(s"SELECT * FROM series $ffill")
      checkAnswer(gapFilled.where($"p" === "a" && $"v" === 1), twoSeriesRows.take(2))
    }
  }

  test("column pruning keeps every row of GAP FILL") {
    withSeries {
      checkAnswer(sql(s"SELECT p FROM series $ffill"), twoSeriesRows.map(row => Row(row.get(0))))
      checkAnswer(sql(s"SELECT count(*) FROM series $ffill"), Row(6L))
      checkAnswer(sql(s"SELECT ts FROM series $ffill WHERE is_generated"),
        Seq(Row(ntz("2026-01-01 00:15:00")), Row(ntz("2026-01-01 00:30:00"))))
      checkAnswer(sql(s"SELECT p, v FROM (SELECT *, v * 2 AS w FROM series) $ffill"),
        twoSeriesRows.map(row => Row(row.get(0), row.get(2))))
    }
  }

  test("DataFrame operations on top of GAP FILL see the added rows as normal rows") {
    withSeries {
      val gapFilled = sql(s"SELECT * FROM series $ffill")
      checkAnswer(gapFilled.where($"is_generated").select("ts", "v"),
        Seq(Row(ntz("2026-01-01 00:15:00"), 1), Row(ntz("2026-01-01 00:30:00"), 5)))
      assert(gapFilled.orderBy("p", "ts").limit(2).collect().toSeq == twoSeriesRows.take(2))
      assert(gapFilled.orderBy($"ts".desc, $"p".desc).collect().head == twoSeriesRows(5))
      checkAnswer(gapFilled.groupBy("p").agg(count("*"), sum("v")),
        Seq(Row("a", 3L, 5L), Row("b", 3L, 17L)))
      checkAnswer(gapFilled.union(gapFilled).groupBy("is_generated").count(),
        Seq(Row(false, 8L), Row(true, 4L)))
      val names = sql("SELECT * FROM VALUES ('a', 'first'), ('b', 'second') AS n(p, name)")
      checkAnswer(gapFilled.join(names, "p").where($"is_generated").select("name", "v"),
        Seq(Row("first", 1), Row("second", 5)))
      checkAnswer(gapFilled.distinct().where($"p" === "b"), twoSeriesRows.drop(3))
      checkAnswer(gapFilled.where($"v" > 2).select("p").distinct(), Seq(Row("a"), Row("b")))
      assert(gapFilled.limit(0).collect().isEmpty)
    }
  }

  test("GAP FILL in scalar, EXISTS, IN and LATERAL subqueries, with the correlation above it") {
    withSeries {
      val gapFilled = s"(SELECT * FROM series $ffill)"
      val outer = "VALUES ('a'), ('b'), ('c') AS o(p)"
      checkAnswer(sql(s"SELECT (SELECT count(*) FROM $gapFilled) AS n"), Row(6L))
      checkAnswer(sql(s"SELECT p, (SELECT count(*) FROM $gapFilled g WHERE g.p = o.p) " +
        s"FROM $outer"), Seq(Row("a", 3L), Row("b", 3L), Row("c", 0L)))
      checkAnswer(sql(s"SELECT p, (SELECT max(g.v) FROM $gapFilled g WHERE g.p = o.p " +
        s"AND g.is_generated) FROM $outer"), Seq(Row("a", 1), Row("b", 5), Row("c", null)))
      checkAnswer(sql(s"SELECT * FROM $outer WHERE EXISTS (SELECT 1 FROM $gapFilled g " +
        "WHERE g.p = o.p AND g.is_generated AND g.v > 2)"), Row("b"))
      checkAnswer(sql(s"SELECT * FROM $outer WHERE NOT EXISTS (SELECT 1 FROM $gapFilled g " +
        "WHERE g.p = o.p)"), Row("c"))
      checkAnswer(sql(s"SELECT * FROM $outer WHERE p IN (SELECT p FROM $gapFilled " +
        "WHERE is_generated AND v = 1)"), Row("a"))
      checkAnswer(sql(s"SELECT * FROM $outer WHERE (p, 5) IN (SELECT p, v FROM $gapFilled)"),
        Row("b"))
      checkAnswer(sql(s"SELECT o.p, g.ts FROM $outer, LATERAL (SELECT ts FROM $gapFilled g " +
        "WHERE g.p = o.p AND g.is_generated) g"),
        Seq(Row("a", ntz("2026-01-01 00:15:00")), Row("b", ntz("2026-01-01 00:30:00"))))
    }
  }

  test("a CTE, a temporary view, a persisted view and a cached GAP FILL give the same rows") {
    withSeries {
      checkAnswer(sql(s"WITH g AS (SELECT * FROM series $ffill) " +
        "SELECT a.p, a.ts, a.v, b.is_generated FROM g a JOIN g b ON a.p = b.p AND a.ts = b.ts"),
        twoSeriesRows)
      checkAnswer(sql(s"WITH g AS (SELECT * FROM series $ffill) " +
        "SELECT * FROM g UNION ALL SELECT * FROM g"), twoSeriesRows ++ twoSeriesRows)
      withTempView("gap_filled") {
        sql(s"CREATE TEMPORARY VIEW gap_filled AS SELECT * FROM series $ffill")
        checkAnswer(sql("SELECT * FROM gap_filled WHERE p = 'b'"), twoSeriesRows.drop(3))
      }
      withView("gap_filled_view") {
        sql(s"CREATE VIEW gap_filled_view AS SELECT * FROM series $ffill")
        checkAnswer(sql("SELECT * FROM gap_filled_view"), twoSeriesRows)
        checkAnswer(sql("SELECT v FROM gap_filled_view WHERE is_generated"),
          Seq(Row(1), Row(5)))
      }
      val cached = sql(s"SELECT * FROM series $ffill").cache()
      try {
        checkAnswer(cached, twoSeriesRows)
        checkAnswer(cached.where($"p" === "a"), twoSeriesRows.take(3))
        assert(sql(s"SELECT * FROM series $ffill").queryExecution.withCachedData.exists {
          case _: InMemoryRelation => true
          case _ => false
        })
      } finally {
        cached.unpersist()
      }
    }
  }

  test("a window function above GAP FILL sees the added rows") {
    withSeries {
      checkAnswer(
        sql(s"SELECT p, ts, row_number() OVER (PARTITION BY p ORDER BY ts) AS n, " +
          s"lag(v) OVER (PARTITION BY p ORDER BY ts) AS before FROM series $ffill"),
        Seq(
          Row("a", ntz("2026-01-01 00:00:00"), 1, null),
          Row("a", ntz("2026-01-01 00:15:00"), 2, 1),
          Row("a", ntz("2026-01-01 00:30:00"), 3, 1),
          Row("b", ntz("2026-01-01 00:15:00"), 1, null),
          Row("b", ntz("2026-01-01 00:30:00"), 2, 5),
          Row("b", ntz("2026-01-01 00:45:00"), 3, 5)))
      // A rank filter above GAP FILL is a group limit on the window above it only.
      checkAnswer(
        sql(s"SELECT p, ts FROM (SELECT *, rank() OVER (PARTITION BY p ORDER BY ts DESC) AS r " +
          s"FROM series $ffill) WHERE r = 1"),
        Seq(Row("a", ntz("2026-01-01 00:30:00")), Row("b", ntz("2026-01-01 00:45:00"))))
    }
  }

  test("a window function below GAP FILL with the same window shares its Window node") {
    withSeries {
      val input = "SELECT p, ts, v, sum(v) OVER (PARTITION BY p ORDER BY ts) AS s FROM series"
      // CollapseWindow puts the two functions into one Window.
      val collapsed = sql(s"SELECT * FROM ($input) $ffill")
      checkAnswer(collapsed, Seq(
        Row("a", ntz("2026-01-01 00:00:00"), 1, 1L, false),
        Row("a", ntz("2026-01-01 00:15:00"), 1, null, true),
        Row("a", ntz("2026-01-01 00:30:00"), 3, 4L, false),
        Row("b", ntz("2026-01-01 00:15:00"), 5, 5L, false),
        Row("b", ntz("2026-01-01 00:30:00"), 5, null, true),
        Row("b", ntz("2026-01-01 00:45:00"), 7, 12L, false)))
      val Seq(window) = windowsOf(collapsed.queryExecution.optimizedPlan)
      assert(window.windowExpressions.size == 2)
      // When GAP FILL reads the sum, the two windows stay apart.
      val apart = sql(s"SELECT * FROM ($input) GAP FILL (PARTITION BY p ORDER BY ts " +
        "BIN WIDTH INTERVAL 15 MINUTES FILL (s FFILL)) WHERE p = 'b'")
      checkAnswer(apart, Seq(
        Row("b", ntz("2026-01-01 00:15:00"), 5, 5L),
        Row("b", ntz("2026-01-01 00:30:00"), null, 5L),
        Row("b", ntz("2026-01-01 00:45:00"), 7, 12L)))
      assert(windowsOf(apart.queryExecution.optimizedPlan).size == 2)
      // TransposeWindow can move the GAP FILL window below a window with more partition columns.
      val transposed = sql("SELECT * FROM (SELECT p, ts, v, count(*) OVER (PARTITION BY p, v) " +
        s"AS c FROM series) $ffill WHERE is_generated")
      checkAnswer(transposed, Seq(
        Row("a", ntz("2026-01-01 00:15:00"), 1, null, true),
        Row("b", ntz("2026-01-01 00:30:00"), 5, null, true)))
      val top = windowsOf(transposed.queryExecution.optimizedPlan).head
      assert(!top.windowExpressions.exists(_.exists(_.isInstanceOf[GapFillNeighbors])))
    }
  }

  test("GAP FILL over GAP FILL adds the outer bins between the rows of the inner one") {
    withSeries {
      checkAnswer(
        sql(s"SELECT * FROM (SELECT * FROM series GAP FILL (PARTITION BY p ORDER BY ts " +
          "BIN WIDTH INTERVAL 30 MINUTES FILL (v FFILL))) GAP FILL (PARTITION BY p ORDER BY ts " +
          "BIN WIDTH INTERVAL 10 MINUTES FILL (v FFILL) IS_GENERATED) WHERE p = 'b'"),
        Seq(
          // The inner GAP FILL adds b at 00:00 before 00:15, which is not on its 30 minute grid.
          Row("b", ntz("2026-01-01 00:00:00"), null, false),
          Row("b", ntz("2026-01-01 00:10:00"), null, true),
          Row("b", ntz("2026-01-01 00:15:00"), 5, false),
          Row("b", ntz("2026-01-01 00:20:00"), 5, true),
          Row("b", ntz("2026-01-01 00:30:00"), 5, false),
          Row("b", ntz("2026-01-01 00:40:00"), 5, true),
          Row("b", ntz("2026-01-01 00:45:00"), 7, false)))
    }
  }

  test("GAP FILL adds the bins of its range around a time that the optimizer makes constant") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      // Every row has the same time, so the window order is a constant. Only one row of a time
      // has a value, so the FFILL and BFILL values are fixed.
      val query = "SELECT * FROM (SELECT p, TIMESTAMP_NTZ '2026-01-01 00:07:00' AS ts, v, " +
        "v AS w FROM VALUES ('a', 1), ('a', NULL), ('b', NULL) AS t(p, v)) GAP FILL (" +
        "PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES RANGE BETWEEN " +
        "TIMESTAMP_NTZ '2026-01-01 00:00:00' AND TIMESTAMP_NTZ '2026-01-01 00:45:00' " +
        "FILL (v FFILL, w BFILL) IS_GENERATED)"
      // The generated code reads the constant time as a literal.
      codegenModes.foreach { mode =>
        withSQLConf(mode: _*) {
          checkAnswer(sql(query), Seq(
            Row("a", ntz("2026-01-01 00:00:00"), null, 1, true),
            Row("a", ntz("2026-01-01 00:07:00"), 1, 1, false),
            Row("a", ntz("2026-01-01 00:07:00"), null, null, false),
            Row("a", ntz("2026-01-01 00:15:00"), 1, null, true),
            Row("a", ntz("2026-01-01 00:30:00"), 1, null, true),
            Row("b", ntz("2026-01-01 00:00:00"), null, null, true),
            Row("b", ntz("2026-01-01 00:07:00"), null, null, false),
            Row("b", ntz("2026-01-01 00:15:00"), null, null, true),
            Row("b", ntz("2026-01-01 00:30:00"), null, null, true)))
        }
      }
      // The optimizer puts the constant into both expressions.
      val df = sql(query)
      val Seq(window) = windowsOf(df.queryExecution.optimizedPlan)
      assert(window.windowExpressions.head.collectFirst {
        case f: GapFillNeighbors => f.timeColumn.foldable
      }.get)
      assert(generateOf(df.queryExecution.optimizedPlan).generator
        .asInstanceOf[GapFillRows].timeColumn.foldable)
    }
  }

  test("filters on a CTE read twice and on a partition keep BFILL and LINEAR right") {
    withSQLConf(SQLConf.GAP_FILL_ENABLED.key -> "true") {
      withTable("readings_bl") {
        sql("CREATE TABLE readings_bl USING parquet AS SELECT * FROM VALUES " +
          "('a', TIMESTAMP_NTZ '2026-01-01 00:00:00', 0), " +
          "('a', TIMESTAMP_NTZ '2026-01-01 00:15:00', NULL), " +
          "('a', TIMESTAMP_NTZ '2026-01-01 01:00:00', 40), " +
          "('b', TIMESTAMP_NTZ '2026-01-01 00:00:00', 8) AS t(p, ts, v)")
        val gapFilled = "SELECT * FROM readings_bl GAP FILL (PARTITION BY p ORDER BY ts " +
          "BIN WIDTH INTERVAL 15 MINUTES FILL (v LINEAR) IS_GENERATED)"
        // The filter on the partition goes below the window, and the next value of a is still
        // the one at 1 AM.
        checkAnswer(sql(s"SELECT ts, v FROM ($gapFilled) WHERE p = 'a' AND is_generated"),
          Seq(Row(ntz("2026-01-01 00:30:00"), 20), Row(ntz("2026-01-01 00:45:00"), 30)))
        // Each reference of the CTE has its own filter, so the CTE gets their disjunction. A CTE
        // that is not MATERIALIZED is inlined first, and then each reference gets only its own.
        val cte = sql(s"WITH g AS MATERIALIZED ($gapFilled) SELECT p, v FROM g WHERE p = 'b' " +
          "UNION ALL SELECT p, v FROM g WHERE v = 30")
        checkAnswer(cte, Seq(Row("b", 8), Row("a", 30)))
        // The filter is searched in the inner children too, where an engine that keeps the CTE as
        // a reused relation can hold its plan.
        def plans(plan: LogicalPlan): Seq[LogicalPlan] =
          plan +: (plan.children ++ plan.innerChildren.collect { case p: LogicalPlan => p })
            .flatMap(plans)
        assert(plans(cte.queryExecution.optimizedPlan).exists {
          case filter: Filter => filter.condition.sql.contains(" OR ")
          case _ => false
        }, cte.queryExecution.optimizedPlan)
        checkAnswer(
          sql("SELECT ts, v FROM readings_bl GAP FILL (PARTITION BY p ORDER BY ts " +
            "BIN WIDTH INTERVAL 15 MINUTES FILL (v BFILL)) WHERE p = 'a' AND v = 40"),
          Seq(
            Row(ntz("2026-01-01 00:30:00"), 40),
            Row(ntz("2026-01-01 00:45:00"), 40),
            Row(ntz("2026-01-01 01:00:00"), 40)))
      }
    }
  }
}
