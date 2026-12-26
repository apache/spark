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

package org.apache.spark.sql.execution.command.v2

import java.util.TimeZone

import test.org.apache.spark.sql.connector.catalog.functions.JavaAverage
import test.org.apache.spark.sql.connector.catalog.functions.JavaStrLen.JavaStrLenStaticMagic

import org.apache.spark.{SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.{AnalysisException, MapTypeBufferAgg, QueryTest, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.NormalizePlan
import org.apache.spark.sql.catalyst.plans.logical.{AddCheckConstraint, Filter, LogicalPlan}
import org.apache.spark.sql.catalyst.util.{AttributeNameParser, StoredExpressionText}
import org.apache.spark.sql.catalyst.util.QuotingUtils.quoteNameParts
import org.apache.spark.sql.connector.{ConstantStringOfAnyArity, StrLen, StrLenDefault, StrLenMagic}
import org.apache.spark.sql.connector.catalog.{Identifier, InMemoryCatalog, Table, TableCatalog, TableChange}
import org.apache.spark.sql.connector.catalog.constraints.{Check, Constraint}
import org.apache.spark.sql.connector.catalog.functions.{ScalarFunction, UnboundFunction}
import org.apache.spark.sql.execution.CommandExecutionMode
import org.apache.spark.sql.execution.command.DDLCommandTestUtils
import org.apache.spark.sql.functions.udaf
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.metricview.serde.{AssetSource, Column, DimensionExpression, MeasureExpression, MetricView, MetricViewFactory}
import org.apache.spark.sql.types.{DataType, StringType}
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

// A V2 function that a test binds to the name of a built-in function to shadow it.
private object ConstantString extends ScalarFunction[UTF8String] {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = StringType
  override def name(): String = "constant_string"
  override def produceResult(input: InternalRow): UTF8String = UTF8String.fromString("OK")
}

// A V2 function that counts its calls.
private object CountingString extends ScalarFunction[UTF8String] {
  @volatile var calls = 0
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = StringType
  override def name(): String = "counting_string"
  override def produceResult(input: InternalRow): UTF8String = {
    calls += 1
    input.getUTF8String(0)
  }
}

@DataSourceV2Test
class CheckConstraintSuite extends QueryTest with CommandSuiteBase with DDLCommandTestUtils {
  override protected def command: String = "Check CONSTRAINT"

  test("Nondeterministic expression -- alter table") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (i DOUBLE) $defaultUsing")
      val query =
        s"""
          |ALTER TABLE $t ADD CONSTRAINT c1 CHECK (i > rand(0))
          |""".stripMargin
      val error = intercept[AnalysisException] {
        sql(query)
      }
      checkError(
        exception = error,
        condition = "NON_DETERMINISTIC_CHECK_CONSTRAINT",
        sqlState = "42621",
        parameters = Map("checkCondition" -> "i > rand(0)"),
        context = ExpectedContext(
          fragment = "i > rand(0)",
          start = 67,
          stop = 77
        )
      )
    }
  }

  test("Nondeterministic expression -- create table") {
    Seq(
      "CREATE TABLE t(i DOUBLE CHECK (i > rand(0)))",
      "CREATE TABLE t(i DOUBLE, CONSTRAINT c1 CHECK (i > rand(0)))",
      "REPLACE TABLE t(i DOUBLE CHECK (i > rand(0)))",
      "REPLACE TABLE t(i DOUBLE, CONSTRAINT c1 CHECK (i > rand(0)))"
    ).foreach { query =>
      withTable("t") {
        val error = intercept[AnalysisException] {
          sql(query)
        }
        checkError(
          exception = error,
          condition = "NON_DETERMINISTIC_CHECK_CONSTRAINT",
          sqlState = "42621",
          parameters = Map("checkCondition" -> "i > rand(0)"),
          context = ExpectedContext(
            fragment = "i > rand(0)"
          )
        )
      }
    }
  }

  test("Expression referring a column of another table -- alter table") {
    withNamespaceAndTable("ns", "tbl_1", nonPartitionCatalog) { t1 =>
      withNamespaceAndTable("ns", "tbl_2", nonPartitionCatalog) { t2 =>
        sql(s"CREATE TABLE $t1(i DOUBLE) $defaultUsing")
        sql(s"CREATE TABLE $t2(j STRING) $defaultUsing")
        val query =
          s"""
            |ALTER TABLE $t1 ADD CONSTRAINT c1 CHECK (len($t2.j) > 0)
            |""".stripMargin
        val error = intercept[AnalysisException] {
          sql(query)
        }
        checkError(
          exception = error,
          condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          sqlState = "42703",
          parameters = Map(
            "objectName" -> quoteNameParts(AttributeNameParser.parseAttributeName(s"$t2.j")),
            "proposal" -> quoteNameParts(AttributeNameParser.parseAttributeName(s"$t1.i"))),
          context = ExpectedContext(
            fragment = s"$t2.j",
            start = 73,
            stop = 104
          )
        )
      }
    }
  }

  test("Expression referring a column of another table -- create and replace table") {
    withTable("t", "t2") {
      sql("CREATE TABLE t(i double) USING parquet")
      val query = "CREATE TABLE t2(j string check(t.i > 0)) USING parquet"
      val error = intercept[AnalysisException] {
        sql(query)
      }
      checkError(
        exception = error,
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        sqlState = "42703",
        parameters = Map("objectName" -> "`t`.`i`", "proposal" -> "`j`"),
        context = ExpectedContext(
          fragment = "t.i"
        )
      )
    }
  }

  private def checkSubqueryError(query: String, condition: String): Unit = {
    checkError(
      exception = intercept[AnalysisException] {
        sql(query)
      },
      condition = "SUBQUERY_IN_CHECK_CONSTRAINT",
      sqlState = "42621",
      parameters = Map("checkCondition" -> condition),
      context = ExpectedContext(fragment = condition))
  }

  test("SPARK-60781: Subquery in check constraint -- alter table") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT) $defaultUsing")
      // An unresolved subquery, one that needs no resolution, and one that fails in the child
      // `Filter` of the command.
      Seq("id > (SELECT 0)", "id > (SELECT 0 AS a)", "id > (SELECT 1 FROM missing)").foreach { c =>
        checkSubqueryError(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($c)", c)
      }
      assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)
      // A missing table is reported first.
      val missing = s"$nonPartitionCatalog.ns.missing"
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $missing ADD CONSTRAINT c1 CHECK (id > (SELECT 0))")
        },
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> s"`$nonPartitionCatalog`.`ns`.`missing`"),
        context = ExpectedContext(fragment = missing))
    }
  }

  test("SPARK-60781: Subquery in check constraint -- create and replace table") {
    // An unresolved subquery and one that needs no resolution.
    Seq("id > (SELECT 0)", "id > (SELECT 0 AS a)").foreach { c =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        val schema = s"(id INT, CONSTRAINT c1 CHECK ($c)) $defaultUsing"
        checkSubqueryError(s"CREATE TABLE $t $schema", c)
        sql(s"CREATE TABLE $t (id INT) $defaultUsing")
        checkSubqueryError(s"REPLACE TABLE $t $schema", c)
        assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)
      }
    }
  }

  test("SPARK-60823: Alter table add check constraint on a path") {
    withTempPath { dir =>
      spark.range(1).write.parquet(dir.getCanonicalPath)
      val path = s"parquet.`${dir.getCanonicalPath}`"
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $path ADD CONSTRAINT c1 CHECK (id > 0)")
        },
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> s"`parquet`.`${dir.getCanonicalPath}`"),
        context = ExpectedContext(fragment = path))
    }
  }

  private def getCheckConstraint(table: Table): Check = {
    assert(table.constraints.length == 1)
    assert(table.constraints.head.isInstanceOf[Check])
    table.constraints.head.asInstanceOf[Check]
    table.constraints.head.asInstanceOf[Check]
  }

  test("Predicate should be null if it can't be converted to V2 predicate") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id bigint, j string) $defaultUsing")
      sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (from_json(j, 'a INT').a > 1)")
      val table = loadTable(nonPartitionCatalog, "ns", "tbl")
      val constraint = getCheckConstraint(table)
      assert(constraint.name() == "c1")
      assert(constraint.toDDL ==
        "CONSTRAINT c1 CHECK (from_json(j, 'a INT').a > 1) ENFORCED NORELY")
      assert(constraint.predicateSql() == "from_json(j, 'a INT').a > 1")
      assert(constraint.predicate() == null)
    }
  }

  test("SPARK-61337: CHECK violations list only values from the row") {
    def check(columns: String, condition: String, row: String, expected: String): Unit = {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t ($columns, CONSTRAINT c1 CHECK ($condition)) $defaultUsing")
        assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() == null)
        checkError(
          exception = intercept[SparkRuntimeException] {
            sql(s"INSERT INTO $t VALUES ($row)")
          },
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters = Map(
            "constraintName" -> "c1",
            "expression" -> condition,
            "values" -> expected))
      }
    }

    withSessionVariable("v", "w") {
      sql("DECLARE VARIABLE v STRING DEFAULT 'x'")
      sql("DECLARE VARIABLE w STRING DEFAULT 'y'")
      Seq(false, true).foreach { legacy =>
        withSQLConf(SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_CHECK_CONSTRAINT.key -> legacy.toString) {
          check("owner STRING", "owner <> current_user AND owner <> v", "'x'", " - owner : x")
          // The column names shadow the function and variable. Keep w to force the SQL text path.
          check("owner STRING, current_user STRING, v STRING",
            "owner = current_user OR owner = v OR owner = w", "'a', 'b', 'c'",
            " - current_user : b\n - owner : a\n - v : c")
          check("a ARRAY<STRING>", "a[0] <> v", "array('x')", " - a[0] : x")
          check("id INT", "v = w", "1", "")
        }
      }
    }
  }

  test("SPARK-62678: CREATE TABLE stores the predicate of a row value comparison by its fields") {
    // As for the comparisons of the fields written out, so that a write checks the predicate.
    withSQLConf(SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
      Seq(
        "(a, b) IS NOT NULL" -> "a IS NOT NULL AND b IS NOT NULL",
        "(a, b) <> (1, 2)" -> "NOT (a = 1 AND b = 2)").foreach { case (rowValues, fields) =>
        val predicates = Seq(rowValues, fields).map { cond =>
          var predicate: AnyRef = null
          withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
            sql(s"CREATE TABLE $t (a INT, b INT, CONSTRAINT c1 CHECK ($cond)) $defaultUsing")
            predicate = getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate()
          }
          predicate
        }
        assert(predicates.head != null, rowValues)
        assert(predicates.head == predicates(1), rowValues)
      }
    }
  }

  test("SPARK-59962: Check added by ALTER TABLE reading a computed value twice") {
    // NULLIF reads `id + 1` twice. A predicate stored with a column pre-evaluated under the ALTER
    // TABLE would make every later write fail to resolve it.
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id bigint, data string) $defaultUsing")
      sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (nullif(id + 1, 3) > 0)")
      // `nullif(3, 3)` is NULL, which a check accepts.
      sql(s"INSERT INTO $t VALUES (2, 'a')")
      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (-5, 'b')")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters = Map(
          "constraintName" -> "c1",
          "expression" -> "nullif(id + 1, 3) > 0",
          "values" -> " - id : -5"))
      checkAnswer(sql(s"SELECT * FROM $t"), Row(2, "a"))
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE reading the current time") {
    // The check compares with the time of the write, not the time of the ALTER TABLE. 'now' is
    // read after the snapshot `current_timestamp()` takes, so only `<=` holds for a row written
    // with `current_timestamp()`. A string with only a time part and 'today' read the date after
    // that snapshot too, so their rows step two days ahead in case the date changes in between.
    Seq(
      ("TIMESTAMP", "current_timestamp()", "current_timestamp()", "INTERVAL 1 DAY"),
      ("TIMESTAMP", "CAST('now' AS TIMESTAMP)", "current_timestamp()", "INTERVAL 1 DAY"),
      ("TIMESTAMP", "to_timestamp('now')", "current_timestamp()", "INTERVAL 1 DAY"),
      ("TIMESTAMP", "CAST('23:59:59.999999' AS TIMESTAMP)", "current_timestamp()",
        "INTERVAL 2 DAYS"),
      ("TIMESTAMP_LTZ(9)", "CAST('23:59:59.999999' AS TIMESTAMP_LTZ(9))", "current_timestamp()",
        "INTERVAL 2 DAYS"),
      ("TIMESTAMP", "CAST(TIME '23:59:59.999999' AS TIMESTAMP)", "current_timestamp()",
        "INTERVAL 1 DAY"),
      ("TIMESTAMP_NTZ", "CAST(TIME '23:59:59.999999' AS TIMESTAMP_NTZ)", "localtimestamp()",
        "INTERVAL 1 DAY"),
      ("TIMESTAMP_NTZ", "CAST('now' AS TIMESTAMP_NTZ)", "localtimestamp()", "INTERVAL 1 DAY"),
      ("TIMESTAMP_NTZ(9)", "CAST('now' AS TIMESTAMP_NTZ(9))", "localtimestamp()", "INTERVAL 1 DAY"),
      ("TIMESTAMP_LTZ(9)", "CAST('now' AS TIMESTAMP_LTZ(9))", "current_timestamp()",
        "INTERVAL 1 DAY"),
      ("DATE", "current_date()", "current_date()", "1"),
      ("DATE", "CAST('today' AS DATE)", "current_date()", "2")
    ).foreach { case (dataType, now, current, step) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, created $dataType) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT valid_time CHECK (created <= $now)")
        val check = getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl"))
        assert(check.predicateSql() == s"created <= $now")
        assert(check.predicate() == null, now)

        sql(s"INSERT INTO $t VALUES (1, $current)")
        checkAnswer(spark.table(t).select("id"), Seq(Row(1)))

        val error = intercept[SparkRuntimeException] {
          sql(s"INSERT INTO $t VALUES (2, $current + $step)")
        }
        assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION")
        assert(error.getMessageParameters.get("constraintName") == "valid_time")
      }
    }
  }

  test("SPARK-60032: Normalizing an optimized ALTER TABLE keeps the decision of the analysis") {
    // `NormalizePlan` calls `storeAnalyzedQuery` again. In the optimized plan the condition holds
    // the time of the ALTER TABLE, so deciding there would store the predicate.
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, created TIMESTAMP) $defaultUsing")
      val plan = spark.sessionState.sqlParser.parsePlan(
        s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (created <= current_timestamp())")
      val qe = spark.sessionState.executePlan(plan, CommandExecutionMode.SKIP)
      def omitsPredicate(p: LogicalPlan): Boolean = p.collectFirst {
        case a: AddCheckConstraint => a.checkConstraint.omitPredicate.contains(true)
      }.getOrElse(fail(s"Expected AddCheckConstraint, but got: $p"))
      assert(omitsPredicate(qe.analyzed))
      assert(omitsPredicate(NormalizePlan(qe.optimizedPlan)))
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE on a column qualified by the table") {
    // ALTER TABLE resolves `tbl.id` as the column `id` of the table `tbl`, not as the field `id` of
    // its struct column `tbl`. A write that parses `predicateSql` reads `tbl.id` as the field, so
    // the test fails if this constraint is stored without a predicate. `nullif` has no V2 form
    // before the optimizer replaces it, so the test also fails if the predicate is built from the
    // analyzed condition.
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id BIGINT, tbl STRUCT<id: BIGINT>) $defaultUsing")
      sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (nullif(tbl.id, 3) > 0)")
      sql(s"INSERT INTO $t VALUES (3, named_struct('id', -1L))")
      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (-1, named_struct('id', 3L))")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters = Map(
          "constraintName" -> "c1",
          "expression" -> "nullif(tbl.id, 3) > 0",
          "values" -> " - id : -1"))
      checkAnswer(spark.table(t).select("id"), Seq(Row(3)))
    }
    // The same holds for a condition that also reads the current time: it keeps the predicate.
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id BIGINT, ts TIMESTAMP, tbl STRUCT<id: BIGINT>) $defaultUsing")
      sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK " +
        "(tbl.id > 0 AND ts <= current_timestamp() + INTERVAL 1 DAY)")
      assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null)
      sql(s"INSERT INTO $t VALUES (1, current_timestamp(), named_struct('id', -1L))")
      checkAnswer(spark.table(t).select("id"), Seq(Row(1)))
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE on a fixed datetime") {
    // 'epoch' and a full datetime string do not read the current date, so the predicate is kept.
    Seq(
      "TIMESTAMP" -> "created >= CAST('epoch' AS TIMESTAMP)",
      "TIMESTAMP" -> "created >= 'epoch'",
      "TIMESTAMP" -> "created >= CAST('2020-01-01 00:00:00' AS TIMESTAMP)",
      "TIMESTAMP_NTZ(9)" -> "created >= CAST('epoch' AS TIMESTAMP_NTZ(9))",
      "TIMESTAMP_LTZ(9)" -> "created >= 'epoch'").foreach { case (dataType, cond) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, created $dataType) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($cond)")
        assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null,
          cond)
      }
    }
    // A write that parses `predicateSql` fails to resolve `tbl.created`, so this fails if the
    // constraint is stored without a predicate.
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, created TIMESTAMP) $defaultUsing")
      sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (tbl.created >= 'epoch')")
      sql(s"INSERT INTO $t VALUES (1, TIMESTAMP '2020-01-01 00:00:00')")
      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (2, TIMESTAMP '1960-01-01 00:00:00')")
      }
      assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION")
      checkAnswer(spark.table(t).select("id"), Seq(Row(1)))
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE with a parameter marker") {
    // Under the legacy parameter substitution, the marker stays in `predicateSql`, which a write
    // cannot bind, so the constraint keeps the predicate built from the optimized plan. Otherwise
    // the marker is substituted before parsing and the constraint is stored without a predicate.
    Seq(true, false).foreach { legacy =>
      withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> legacy.toString) {
        withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
          sql(s"CREATE TABLE $t (id INT, ts TIMESTAMP) $defaultUsing")
          spark.sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK " +
            "(ts >= current_timestamp() - make_interval(0, 0, 0, :d))", Map("d" -> 1))
          val check = getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl"))
          assert(check.predicateSql().contains(":d") == legacy, check.predicateSql())
          assert((check.predicate() != null) == legacy, check.predicateSql())

          sql(s"INSERT INTO $t VALUES (1, current_timestamp())")
          val error = intercept[SparkRuntimeException] {
            sql(s"INSERT INTO $t VALUES (2, current_timestamp() - INTERVAL 2 DAYS)")
          }
          assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION")
          checkAnswer(spark.table(t).select("id"), Seq(Row(1)))
        }
      }
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE reading the current database") {
    withNamespace(s"$nonPartitionCatalog.ns2") {
      sql(s"CREATE NAMESPACE $nonPartitionCatalog.ns2")
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        withCurrentCatalogAndNamespace {
          sql(s"CREATE TABLE $t (id INT, db STRING) $defaultUsing")
          sql(s"USE $nonPartitionCatalog.ns")
          sql(s"ALTER TABLE $t ADD CONSTRAINT valid_db CHECK (db = current_database())")
          assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() ==
            null)

          sql(s"USE $nonPartitionCatalog.ns2")
          sql(s"INSERT INTO $t VALUES (1, 'ns2')")
          checkError(
            exception = intercept[SparkRuntimeException] {
              sql(s"INSERT INTO $t VALUES (2, 'ns')")
            },
            condition = "CHECK_CONSTRAINT_VIOLATION",
            sqlState = "23001",
            parameters = Map(
              "constraintName" -> "valid_db",
              "expression" -> "db = current_database()",
              "values" -> " - db : ns"))
          checkAnswer(spark.table(t).select("id"), Seq(Row(1)))
        }
      }
    }
    // `current_path` without parentheses parses as the function under any settings, so unlike
    // `current_user` it is stored without a predicate.
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, p STRING) $defaultUsing")
      sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (p = current_path)")
      assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() == null)
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE resolving names in the session") {
    // A write would resolve a variable or an IDENTIFIER clause in its own session, so such a
    // condition keeps the predicate built from the optimized plan. The name is gone by the time of
    // the write, so the write fails if the constraint is stored without a predicate.
    def checkKeepsPredicate(cond: String)(dropName: => Unit): Unit = {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, ts TIMESTAMP) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($cond)")
        assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null,
          cond)
        dropName
        sql(s"INSERT INTO $t VALUES (1, current_timestamp())")
        checkAnswer(spark.table(t).select("id"), Seq(Row(1)))
      }
    }
    withSessionVariable("days", "c") {
      sql("DECLARE VARIABLE days INT DEFAULT 30")
      checkKeepsPredicate("ts >= current_timestamp() - make_interval(0, 0, 0, days)") {
        sql("DROP TEMPORARY VARIABLE days")
      }
      sql("DECLARE VARIABLE c STRING DEFAULT 'ts'")
      checkKeepsPredicate("IDENTIFIER(c) <= current_timestamp() + INTERVAL 1 DAY") {
        sql("DROP TEMPORARY VARIABLE c")
      }
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE comparing a CHAR column") {
    // ALTER TABLE pads 'OPEN' to the length of `status`, but a write that parses `predicateSql`
    // does not, so the constraint keeps the predicate built from the optimized plan.
    Seq(
      ("status = 'OPEN' OR closed <= current_date()", "OPEN", true),
      ("status <> 'CLOSED' OR closed <= current_date()", "CLOSED", false)
    ).foreach { case (cond, status, accepted) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, status CHAR(10), closed DATE) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($cond)")
        assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null,
          cond)
        val insert = s"INSERT INTO $t VALUES (1, '$status', DATE'2999-01-01')"
        if (accepted) {
          sql(insert)
          checkAnswer(spark.table(t).select("id"), Seq(Row(1)))
        } else {
          val error = intercept[SparkRuntimeException](sql(insert))
          assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION", cond)
        }
      }
    }
  }

  test("SPARK-62070: Check constraint of CREATE TABLE comparing a CHAR column") {
    // CREATE TABLE stores the predicate without padding 'OPEN' to the length of `status`.
    // A write pads it when it converts the predicate back.
    // A write also pads it when it parses `predicateSql`, which `current_date()` makes it do,
    // with or without the legacy config for CHECK constraints.
    // A write that treats CHAR as STRING pads neither the values nor the literal.
    Seq(
      ("status = 'OPEN'", "OPEN", true, Nil),
      ("status <> 'CLOSED'", "CLOSED", false, Nil),
      ("status = 'OPEN' AND closed <= current_date()", "OPEN", true, Nil),
      ("status <> 'CLOSED' AND closed <= current_date()", "CLOSED", false, Nil),
      ("status <> 'CLOSED' AND closed <= current_date()", "CLOSED", false,
        Seq(SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_CHECK_CONSTRAINT.key -> "true")),
      ("status <> 'CLOSED' AND closed <= current_date()", "CLOSED", false,
        Seq(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true"))
    ).foreach { case (cond, status, accepted, confs) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, status CHAR(10), closed DATE, " +
          s"CONSTRAINT c1 CHECK ($cond)) $defaultUsing")
        val insert = s"INSERT INTO $t VALUES (1, '$status', DATE'2000-01-01')"
        withSQLConf(confs: _*) {
          if (accepted) {
            sql(insert)
          } else {
            val error = intercept[SparkRuntimeException](sql(insert))
            assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION", s"$cond $confs")
          }
        }
        checkAnswer(spark.table(t).select("id"), if (accepted) Seq(Row(1)) else Nil)
      }
    }
  }

  test("SPARK-62070: UPDATE and MERGE with a check constraint comparing a CHAR column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, status CHAR(10), " +
        s"CONSTRAINT c1 CHECK (status <> 'CLOSED')) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, 'OPEN')")
      Seq(
        s"UPDATE $t SET status = 'CLOSED'",
        s"MERGE INTO $t t USING (SELECT 1 AS id) s ON t.id = s.id " +
          "WHEN MATCHED THEN UPDATE SET status = 'CLOSED'"
      ).foreach { stmt =>
        val error = intercept[SparkRuntimeException](sql(stmt))
        assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION", stmt)
      }
      checkAnswer(spark.table(t), Row(1, "OPEN      "))
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE with an error in a branch") {
    // The optimizer keeps an expression that fails in a branch that may not run, and so does the
    // check for the current date.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      // A cast to DATE, TIMESTAMP or TIMESTAMP_NTZ fails in `SpecialDatetimeValues`, so this one
      // casts to TIMESTAMP_LTZ(9).
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, ts TIMESTAMP) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK " +
          "(id < IF(false, hour(CAST(CAST(1/0 AS STRING) AS TIMESTAMP_LTZ(9))), 100))")
        sql(s"INSERT INTO $t VALUES (1, current_timestamp())")
        checkAnswer(spark.table(t).select("id"), Seq(Row(1)))
      }
      Seq("TIMESTAMP", "DATE").foreach { to =>
        withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
          sql(s"CREATE TABLE $t (id INT) $defaultUsing")
          val error = intercept[AnalysisException] {
            sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK " +
              s"(rand() > 0 OR CAST(CAST(1/0 AS STRING) AS $to) IS NOT NULL)")
          }
          assert(error.getCondition == "NON_DETERMINISTIC_CHECK_CONSTRAINT", to)
        }
      }
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE with a function without parentheses") {
    // A write that parses `predicateSql` resolves `user` or `current_date` to a column of that name
    // added later, so such a condition keeps the predicate built from the optimized plan.
    Seq(
      ("owner STRING", "owner = user", "user STRING", "'', ''"),
      ("d DATE", "d <= current_date", "current_date DATE", "DATE'2999-01-01', DATE'2999-12-31'"),
      ("d DATE", "d <= `current_date`", "current_date DATE", "DATE'2999-01-01', DATE'2999-12-31'")
    ).foreach { case (column, cond, added, values) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, $column) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($cond)")
        assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null,
          cond)
        sql(s"ALTER TABLE $t ADD COLUMN $added")
        val error = intercept[SparkRuntimeException](sql(s"INSERT INTO $t VALUES (1, $values)"))
        assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION", cond)
      }
    }
    // With `spark.sql.ansi.enforceReservedKeywords`, the keyword parses as the function, which a
    // write with the default settings resolves to such a column. Without
    // `spark.sql.legacy.useCurrentConfigsForCheckConstraint`, the DDL fails instead.
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, owner STRING) $defaultUsing")
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.ENFORCE_RESERVED_KEYWORDS.key -> "true",
          SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_CHECK_CONSTRAINT.key -> "true") {
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (owner = user)")
      }
      assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null)
      sql(s"ALTER TABLE $t ADD COLUMN user STRING")
      val error = intercept[SparkRuntimeException](sql(s"INSERT INTO $t VALUES (1, '', '')"))
      assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION")
    }
    // A column with such a name keeps the predicate too. A write with
    // `spark.sql.ansi.enforceReservedKeywords` parses `user` as the function, and a case-sensitive
    // one resolves `USER` to the function, so both would accept a NULL row without it.
    Seq("user", "`USER`").foreach { name =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, user STRING, ts TIMESTAMP) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($name IS NOT NULL AND ts <= now())")
        assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null,
          name)
      }
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE does not call a user-defined function") {
    // `HandleSpecialCommand` runs before `CheckAnalysis` rejects such a condition, so it must not
    // evaluate the function.
    withV2Function("strlen", StrLen(CountingString)) {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, ts TIMESTAMP) $defaultUsing")
        CountingString.calls = 0
        val error = intercept[AnalysisException] {
          sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK " +
            s"(ts <= CAST(fun_$catalog.ns.strlen('12:00:00') AS TIMESTAMP))")
        }
        assert(error.getCondition == "USER_DEFINED_FUNCTION_IN_CHECK_CONSTRAINT")
        assert(CountingString.calls == 0)
      }
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE in a session that reads its text " +
      "differently") {
    // A write with the default settings reads `"ts"` as a string and `'C:\temp'` with a tab, so
    // such a condition keeps the predicate built from the optimized plan. Without
    // `spark.sql.legacy.useCurrentConfigsForCheckConstraint`, the DDL fails instead.
    val legacy = SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_CHECK_CONSTRAINT.key -> "true"
    val escaped = "path <> 'C:\\temp' OR ts <= current_timestamp()"
    Seq(
      (Seq(SQLConf.DOUBLE_QUOTED_IDENTIFIERS.key -> "true"), "\"ts\" <= current_timestamp()",
        "'a'"),
      (Seq(SQLConf.ESCAPED_STRING_LITERALS.key -> "true"), escaped, "'C:\\\\temp'"),
      // The legacy config of generated columns does not change how a write reads the text.
      (Seq(SQLConf.ESCAPED_STRING_LITERALS.key -> "true",
        SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_GENERATED_COLUMN.key -> "true"), escaped,
        "'C:\\\\temp'")
    ).foreach { case (confs, cond, path) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, path STRING, ts TIMESTAMP) $defaultUsing")
        withSQLConf((SQLConf.ANSI_ENABLED.key -> "true") +: legacy +: confs: _*) {
          sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($cond)")
        }
        assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null,
          cond)
        val error = intercept[SparkRuntimeException] {
          sql(s"INSERT INTO $t VALUES (1, $path, current_timestamp() + INTERVAL 1 DAY)")
        }
        assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION", cond)
      }
    }
    // A write with `spark.sql.variable.substitute` replaces the placeholder.
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, path STRING, ts TIMESTAMP) $defaultUsing")
      withSQLConf(SQLConf.VARIABLE_SUBSTITUTE_ENABLED.key -> "false", legacy) {
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK " +
          "(path <> '${spark.sql.session.timeZone}' OR ts <= current_timestamp())")
      }
      assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null)
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE with a constant in the session time " +
      "zone") {
    // A write that parses `predicateSql` would read the bound in its own time zone.
    Seq(
      "ts >= '2024-01-01 00:00:00'",
      "ts >= TIMESTAMP '2024-01-01 00:00:00'",
      "ts >= to_timestamp('2024-01-01 00:00:00', 'yyyy-MM-dd HH:mm:ss')",
      "ts >= make_timestamp(DATE'2024-01-01', TIME'00:00:00')"
    ).foreach { bound =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, ts TIMESTAMP) $defaultUsing")
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($bound AND ts <= current_timestamp())")
        }
        assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null,
          bound)
        // 2024-01-01 00:30:00 UTC is before the bound read in America/Los_Angeles.
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          sql(s"INSERT INTO $t VALUES (1, timestamp_seconds(1704069000))")
        }
        checkAnswer(spark.table(t).select("id"), Row(1))
      }
    }
    // A date constant and a timestamp without time zone depend on no time zone.
    Seq(
      ("d DATE", "d >= DATE '2024-01-01' AND d <= current_date()"),
      ("ts TIMESTAMP_NTZ", "ts >= '2024-01-01 00:00:00' AND ts <= localtimestamp()")
    ).foreach { case (column, cond) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, $column) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($cond)")
        assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() == null,
          cond)
      }
    }
  }

  test("SPARK-61560: Check constraint with a time-zone-dependent cast in another session time " +
      "zone") {
    // `CAST(ts AS DATE)` depends on the session time zone, which the V2 cast does not carry. The
    // predicate is stored anyway: it describes the condition, and a write enforces it with the
    // constants of this session. Stored without it, a write would re-parse `predicateSql` and read
    // the TIMESTAMP bound in its own time zone.
    assert(TimeZone.getDefault.getID == "America/Los_Angeles")
    val cond = "ts <= TIMESTAMP '2024-01-01 00:00:00' AND CAST(ts AS DATE) >= DATE '2023-01-01'"
    def checkEnforced(ddlTimeZone: String)(addConstraint: String => Unit): Unit = {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> ddlTimeZone) {
          addConstraint(t)
        }
        assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null)
        // The write runs in America/Los_Angeles, where the bound reads as 2024-01-01 08:00:00 UTC.
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          // 2023-12-31 12:00:00 UTC meets the bound in both zones.
          sql(s"INSERT INTO $t VALUES (1, timestamp_seconds(1704024000))")
          // 2024-01-01 00:30:00 UTC is beyond the bound read in UTC, but before the bound read in
          // America/Los_Angeles. Its date in the writer's zone, 2023-12-31, meets the date
          // conjunct.
          val insertBeyondUtcBound = s"INSERT INTO $t VALUES (2, timestamp_seconds(1704069000))"
          if (ddlTimeZone == "UTC") {
            val error = intercept[SparkRuntimeException](sql(insertBeyondUtcBound))
            assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION")
            checkAnswer(spark.table(t).select("id"), Row(1))
          } else {
            sql(insertBeyondUtcBound)
            checkAnswer(spark.table(t).select("id"), Seq(Row(1), Row(2)))
          }
        }
      }
    }
    Seq("UTC", "America/Los_Angeles").foreach { ddlTimeZone =>
      checkEnforced(ddlTimeZone) { t =>
        sql(s"CREATE TABLE $t (id INT, ts TIMESTAMP, CONSTRAINT c1 CHECK ($cond)) $defaultUsing")
      }
      checkEnforced(ddlTimeZone) { t =>
        sql(s"CREATE TABLE $t (id INT) $defaultUsing")
        sql(s"REPLACE TABLE $t (id INT, ts TIMESTAMP, CONSTRAINT c1 CHECK ($cond)) $defaultUsing")
      }
      checkEnforced(ddlTimeZone) { t =>
        sql(s"CREATE TABLE $t (id INT, ts TIMESTAMP) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($cond)")
      }
    }
  }

  test("SPARK-60032: Check constraint added by ALTER TABLE under the legacy config") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, ts TIMESTAMP) $defaultUsing")
      withSQLConf(SQLConf.FREEZE_CURRENT_VALUES_IN_CHECK_CONSTRAINT.key -> "true") {
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (ts <= current_timestamp())")
      }
      assert(getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl")).predicate() != null)
    }
  }

  test("SPARK-60451: Check constraint added by CREATE or REPLACE TABLE on a special datetime") {
    // Evaluating a cast does not give the value of a special value such as 'today' or 'epoch'. As
    // with `current_date()`, a constraint on one that reads the current date is stored without a
    // predicate and writes read its text.
    Seq(true, false).foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
        Seq(
          ("CREATE", "d DATE", "d <= CAST('today' AS DATE)", "current_date()",
            "DATE'9999-12-31'"),
          ("CREATE", "d DATE", "d <= 'today'", "current_date()", "DATE'9999-12-31'"),
          ("CREATE", "d TIMESTAMP", "d <= CAST('now' AS TIMESTAMP)", "current_timestamp()",
            "TIMESTAMP'9999-12-31 00:00:00'"),
          ("CREATE", "d TIMESTAMP_NTZ(9)", "d <= CAST('today' AS TIMESTAMP_NTZ(9))",
            "CAST(TIMESTAMP_NTZ'2020-01-01 00:00:00' AS TIMESTAMP_NTZ(9))",
            "CAST(TIMESTAMP_NTZ'9999-12-31 00:00:00' AS TIMESTAMP_NTZ(9))"),
          ("CREATE", "d TIMESTAMP_LTZ(9)", "d <= CAST('now' AS TIMESTAMP_LTZ(9))",
            "CAST(TIMESTAMP'2020-01-01 00:00:00' AS TIMESTAMP_LTZ(9))",
            "CAST(TIMESTAMP'9999-12-31 00:00:00' AS TIMESTAMP_LTZ(9))"),
          ("REPLACE", "d DATE", "d <= CAST('today' AS DATE)", "current_date()",
            "DATE'9999-12-31'")
        ).foreach { case (command, column, cond, accepted, rejected) =>
          withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
            if (command == "REPLACE") sql(s"CREATE TABLE $t (id INT) $defaultUsing")
            sql(s"$command TABLE $t (id INT, $column, CONSTRAINT c1 CHECK ($cond)) $defaultUsing")
            val check = getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl"))
            assert(check.predicate() == null, s"$command $cond $ansi")
            sql(s"INSERT INTO $t VALUES (1, $accepted)")
            val error = intercept[SparkRuntimeException] {
              sql(s"INSERT INTO $t VALUES (2, $rejected)")
            }
            assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION", s"$command $cond $ansi")
            checkAnswer(spark.table(t).select("id"), Seq(Row(1)))
          }
        }
        // 'epoch' has a fixed value, so the predicate compares with it, as with ALTER TABLE, also
        // in an expression around it.
        Seq(
          ("d DATE", "d >= CAST('epoch' AS DATE)", "DATE'1970-01-01'", "DATE'1969-12-31'"),
          ("d DATE", "d >= CAST('epoch' AS DATE) - 1", "DATE'1969-12-31'", "DATE'1969-12-30'"),
          ("d TIMESTAMP", "d >= 'epoch'", "TIMESTAMP'2020-01-01 00:00:00'",
            "TIMESTAMP'1960-01-01 00:00:00'"),
          ("d TIMESTAMP_NTZ(9)", "d >= CAST('epoch' AS TIMESTAMP_NTZ(9))",
            "CAST(TIMESTAMP_NTZ'2020-01-01 00:00:00' AS TIMESTAMP_NTZ(9))",
            "CAST(TIMESTAMP_NTZ'1960-01-01 00:00:00' AS TIMESTAMP_NTZ(9))"),
          ("d TIMESTAMP_LTZ(9)", "d >= CAST('epoch' AS TIMESTAMP_LTZ(9))",
            "CAST(TIMESTAMP'2020-01-01 00:00:00' AS TIMESTAMP_LTZ(9))",
            "CAST(TIMESTAMP'1960-01-01 00:00:00' AS TIMESTAMP_LTZ(9))")
        ).foreach { case (column, cond, accepted, rejected) =>
          withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
            sql(s"CREATE TABLE $t (id INT, $column) $defaultUsing")
            sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($cond)")
            val altered = getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl"))
            sql(s"DROP TABLE $t")
            sql(s"CREATE TABLE $t (id INT, $column, CONSTRAINT c1 CHECK ($cond)) $defaultUsing")
            val check = getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl"))
            assert(check.predicate() != null && check.predicate() == altered.predicate(),
              s"$cond $ansi")
            sql(s"INSERT INTO $t VALUES (1, $accepted)")
            val error = intercept[SparkRuntimeException] {
              sql(s"INSERT INTO $t VALUES (2, $rejected)")
            }
            assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION", s"$cond $ansi")
            checkAnswer(spark.table(t).select("id"), Seq(Row(1)))
          }
        }
        // `SpecialDatetimeValues` reads the string of the outer cast before the cast of 'epoch'
        // in it has a value, so giving the inner cast its value first would change the outer one.
        // A string that reads the current date is 'epoch' only until that date changes.
        Seq(
          "d <= CAST(CASE WHEN CAST('epoch' AS DATE) IS NULL THEN 'today' ELSE '2000-01-01' END " +
            "AS DATE)",
          "d >= CAST(CASE WHEN current_date() > DATE'9999-01-01' THEN 'today' ELSE 'epoch' END " +
            "AS DATE)"
        ).foreach { cond =>
          withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
            sql(s"CREATE TABLE $t (id INT, d DATE, CONSTRAINT c1 CHECK ($cond)) $defaultUsing")
            val check = getCheckConstraint(loadTable(nonPartitionCatalog, "ns", "tbl"))
            assert(check.predicate() == null, s"$cond $ansi")
          }
        }
      }
    }
  }

  private def withV2Function(name: String, function: UnboundFunction)(f: => Unit): Unit = {
    val funCatalog = spark.sessionState.catalogManager.catalog(s"fun_$catalog")
      .asInstanceOf[InMemoryCatalog]
    val ident = Identifier.of(Array("ns"), name)
    withNamespace(s"fun_$catalog.ns") {
      sql(s"CREATE NAMESPACE fun_$catalog.ns")
      funCatalog.createFunction(ident, function)
      try f finally funCatalog.dropFunction(ident)
    }
  }

  // CREATE TABLE, REPLACE TABLE and, if `inAlter`, ALTER TABLE fail at the call in the condition.
  private def checkUserDefinedFunctionRejected(
      cond: String,
      call: String,
      functionName: String,
      inAlter: Boolean = true): Unit = {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, name STRING) $defaultUsing")
      val alter = if (inAlter) Seq(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($cond)") else Nil
      (alter ++ Seq(
        s"CREATE TABLE ${t}_2 (id INT, name STRING, CONSTRAINT c1 CHECK ($cond)) $defaultUsing",
        s"REPLACE TABLE $t (id INT, name STRING, CONSTRAINT c1 CHECK ($cond)) $defaultUsing"
      )).foreach { query =>
        checkError(
          exception = intercept[AnalysisException](sql(query)),
          condition = "USER_DEFINED_FUNCTION_IN_CHECK_CONSTRAINT",
          sqlState = "42621",
          parameters = Map("checkCondition" -> cond, "functionName" -> functionName),
          context = ExpectedContext(fragment = call))
      }
    }
  }

  test("SPARK-60777: Check constraint cannot call a user-defined function") {
    val strlen = s"fun_$catalog.ns.strlen"
    Seq(
      (StrLenDefault, s"$strlen(name) < 10", s"$strlen(name)", "`strlen_default`"),
      // The optimizer folds a call with constant arguments, but the DDL does not.
      (StrLenDefault, s"id < $strlen('abc')", s"$strlen('abc')", "`strlen_default`"),
      (StrLenMagic, s"$strlen(name) < 10", s"$strlen(name)", "`strlen_magic`"),
      (new JavaStrLenStaticMagic, s"$strlen(name) < 10", s"$strlen(name)", "`strlen`")
    ).foreach { case (function, cond, call, functionName) =>
      withV2Function("strlen", StrLen(function)) {
        checkUserDefinedFunctionRejected(cond, call, functionName)
      }
    }

    withUserDefinedFunction("tmp_len" -> true, "tmp_sql_len" -> true, "sql_len" -> false) {
      spark.udf.register("tmp_len", (s: String) => s.length)
      checkUserDefinedFunctionRejected("tmp_len(name) < 10", "tmp_len(name)", "`tmp_len`")
      // ALTER TABLE keeps failing with UNSUPPORTED_SQL_UDF_USAGE on a SQL function.
      sql("CREATE TEMPORARY FUNCTION tmp_sql_len(x STRING) RETURNS INT RETURN length(x)")
      checkUserDefinedFunctionRejected(
        "tmp_sql_len(name) < 10", "tmp_sql_len(name)", "`tmp_sql_len`", inAlter = false)
      sql("CREATE FUNCTION sql_len(x STRING) RETURNS INT RETURN length(x)")
      checkUserDefinedFunctionRejected(
        "sql_len(name) < 10",
        "sql_len(name)",
        "`spark_catalog`.`default`.`sql_len`",
        inAlter = false)
    }
  }

  test("SPARK-60800: Check constraint cannot call an aggregate or window function") {
    def checkRejected(call: String): Unit = {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT) $defaultUsing")
        val cond = s"$call > 0"
        Seq(
          s"CREATE TABLE ${t}_2 (id INT, CONSTRAINT c1 CHECK ($cond)) $defaultUsing",
          s"REPLACE TABLE $t (id INT, CONSTRAINT c1 CHECK ($cond)) $defaultUsing"
        ).foreach { query =>
          checkError(
            exception = intercept[AnalysisException](sql(query)),
            condition = "AGGREGATE_OR_WINDOW_FUNCTION_IN_CHECK_CONSTRAINT",
            sqlState = "42621",
            parameters = Map("checkCondition" -> cond),
            context = ExpectedContext(fragment = call))
        }
      }
    }

    checkRejected("max(id)")
    // These are aggregate functions, but not an `AggregateExpression`.
    checkRejected("grouping(id)")
    checkRejected("grouping_id()")
    checkRejected("row_number() OVER (ORDER BY id)")
    // `row_number()` has no `WindowExpression`, and `abs(id)` is not a `WindowFunction`.
    checkRejected("row_number()")
    checkRejected("abs(id) OVER ()")
    // A user-defined aggregate function fails in the same way as a built-in one.
    withUserDefinedFunction("tmp_agg" -> true) {
      spark.udf.register("tmp_agg", udaf(MapTypeBufferAgg))
      checkRejected("tmp_agg(id)")
    }
    withV2Function("avg", new JavaAverage) {
      checkRejected(s"fun_$catalog.ns.avg(CAST(id AS DOUBLE))")
    }
  }

  test("SPARK-60821: Check constraint cannot call a generator function") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT) $defaultUsing")
      val call = "explode(array(id))"
      val cond = s"$call IS NOT NULL"
      Seq(
        s"CREATE TABLE ${t}_2 (id INT, CONSTRAINT c1 CHECK ($cond)) $defaultUsing",
        s"REPLACE TABLE $t (id INT, CONSTRAINT c1 CHECK ($cond)) $defaultUsing"
      ).foreach { query =>
        checkError(
          exception = intercept[AnalysisException](sql(query)),
          condition = "GENERATOR_IN_CHECK_CONSTRAINT",
          sqlState = "42621",
          parameters = Map("checkCondition" -> cond),
          context = ExpectedContext(fragment = call))
      }
    }
  }

  test("SPARK-60777: Existing check constraint calling a user-defined function still works") {
    withUserDefinedFunction("tmp_len" -> true) {
      spark.udf.register("tmp_len", (s: String) => s.length)
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, name STRING) $defaultUsing")
        val check = Constraint.check("c1").predicateSql("tmp_len(name) < 10").build()
        spark.sessionState.catalogManager.catalog(nonPartitionCatalog).asInstanceOf[TableCatalog]
          .alterTable(Identifier.of(Array("ns"), "tbl"), TableChange.addConstraint(check, null))
        sql(s"INSERT INTO $t VALUES (1, 'abc')")
        checkError(
          exception = intercept[SparkRuntimeException] {
            sql(s"INSERT INTO $t VALUES (2, 'abcdefghijklmnop')")
          },
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters = Map(
            "constraintName" -> "c1",
            "expression" -> "tmp_len(name) < 10",
            "values" -> " - name : abcdefghijklmnop"))
        checkAnswer(spark.table(t).select("id"), Row(1))
      }
    }
  }

  test("SPARK-60777: Check constraint is not shadowed in the session of a write") {
    def checkEnforced(t: String): Unit = {
      // The settings of the write do shadow the built-in function outside of the constraint.
      checkAnswer(sql("SELECT upper('x')"), Row("OK"))
      checkError(
        exception = intercept[SparkRuntimeException] {
          sql(s"INSERT INTO $t VALUES (1, 'x')")
        },
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters = Map(
          "constraintName" -> "c1",
          "expression" -> "UPPER(s) <> 'X'",
          "values" -> " - s : x"))
      checkAnswer(spark.table(t), Nil)
    }

    withV2Function("upper", StrLen(ConstantString)) {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, s STRING) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (UPPER(s) <> 'X')")
        withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
          sql(s"SET PATH = fun_$catalog.ns, system.builtin")
          try checkEnforced(t) finally sql("SET PATH = DEFAULT_PATH")
        }
        spark.udf.register("upper", (_: String) => "OK")
        try {
          withSQLConf(SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "first") {
            checkEnforced(t)
          }
        } finally {
          sql("DROP TEMPORARY FUNCTION upper")
        }
      }
    }
  }

  test("SPARK-62157: OBJECT constructor of a check constraint is not shadowed") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false") {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (typeof(object('a', id)) = 'object<a:int>')")
        spark.udf.register("object", (_: String, _: Int) => "shadow")
        try {
          withSQLConf(SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "first") {
            checkAnswer(sql("SELECT object('a', 1)"), Row("shadow"))
            sql(s"INSERT INTO $t VALUES (1)")
            checkAnswer(spark.table(t), Row(1))
          }
        } finally {
          sql("DROP TEMPORARY FUNCTION object")
        }
      }
    }
  }

  test("SPARK-59243: Nested JSON constructors of a check constraint are not shadowed") {
    Seq(
      "json_array" -> """json_array(json_array(s)) <> '[["bad"]]'""",
      "json_object" -> """json_object('a', json_object('b', s)) <> '{"a":{"b":"bad"}}'"""
    ).foreach { case (name, cond) =>
      withV2Function(name, ConstantStringOfAnyArity("OK")) {
        withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
          sql(s"CREATE TABLE $t (id INT, s STRING) $defaultUsing")
          sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($cond)")
          withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
            sql(s"SET PATH = fun_$catalog.ns, system.builtin")
            try {
              // The path does shadow the nested calls outside of the constraint.
              checkAnswer(sql(s"SELECT $cond FROM VALUES ('bad') AS t(s)"), Row(true))
              sql(s"INSERT INTO $t VALUES (1, 'good')")
              val e = intercept[SparkRuntimeException] {
                sql(s"INSERT INTO $t VALUES (2, 'bad')")
              }
              assert(e.getCondition == "CHECK_CONSTRAINT_VIOLATION", s"for $cond")
              checkAnswer(spark.table(t), Row(1, "good"))
            } finally {
              sql("SET PATH = DEFAULT_PATH")
            }
          }
        }
      }
    }
  }

  test("SPARK-60777: Check constraint calling built-in functions is enforced") {
    Seq(
      "exists(a, x -> upper(CAST(x AS STRING)) = '2')",
      "struct(id AS x).x > 0",
      "extract(YEAR FROM d) < 2100"
    ).foreach { cond =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, a ARRAY<INT>, d DATE) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($cond)")
        sql(s"INSERT INTO $t VALUES (1, array(2), DATE'2020-01-01')")
        val error = intercept[SparkRuntimeException] {
          sql(s"INSERT INTO $t VALUES (-1, array(-1), DATE'2999-01-01')")
        }
        assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION", cond)
        checkAnswer(spark.table(t).select("id"), Row(1))
      }
    }
  }

  test("SPARK-60856: Check constraint with a subscript of a lambda variable") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, a ARRAY<ARRAY<INT>>, " +
        s"CONSTRAINT c1 CHECK (forall(a, x -> x[0] > 0))) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, array(array(1)))")
      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (2, array(array(-1)))")
      }
      assert(error.getCondition == "CHECK_CONSTRAINT_VIOLATION")
      checkAnswer(spark.table(t), Row(1, Seq(Seq(1))))
    }
  }

  def getConstraintCharacteristics(): Seq[(String, String)] = {
    Seq(
      ("", s"ENFORCED NORELY"),
      ("NORELY", s"ENFORCED NORELY"),
      ("RELY", s"ENFORCED RELY"),
      ("ENFORCED", s"ENFORCED NORELY"),
      ("ENFORCED NORELY", s"ENFORCED NORELY"),
      ("ENFORCED RELY", s"ENFORCED RELY")
    )
  }

  test("Create table with check constraint") {
    getConstraintCharacteristics().foreach { case (characteristic, expectedDDL) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        val constraintStr = s"CONSTRAINT c1 CHECK (id > 0) $characteristic"
        sql(s"CREATE TABLE $t (id bigint, data string, $constraintStr) $defaultUsing")
        val table = loadTable(nonPartitionCatalog, "ns", "tbl")
        val constraint = getCheckConstraint(table)
        assert(constraint.name() == "c1")
        assert(constraint.toDDL == s"CONSTRAINT c1 CHECK (id > 0) $expectedDDL")
      }
    }
  }

  test("Create table with check constraint: char/varchar type") {
    Seq(true, false).foreach { preserveCharVarcharTypeInfo =>
      withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key ->
        preserveCharVarcharTypeInfo.toString) {
        Seq("CHAR(10)", "VARCHAR(10)").foreach { dt =>
          withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
            val constraintStr = "CONSTRAINT c1 CHECK (LENGTH(name) > 0)"
            sql(s"CREATE TABLE $t (id bigint, name $dt, $constraintStr) $defaultUsing")
            val table = loadTable(nonPartitionCatalog, "ns", "tbl")
            val constraint = getCheckConstraint(table)
            assert(constraint.name() == "c1")
            assert(constraint.toDDL ==
              s"CONSTRAINT c1 CHECK (LENGTH(name) > 0) ENFORCED NORELY")
            assert(constraint.predicateSql() == "LENGTH(name) > 0")
          }
        }
      }
    }
  }

  test("Replace table with check constraint") {
    getConstraintCharacteristics().foreach { case (characteristic, expectedDDL) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        val constraintStr = s"CONSTRAINT c1 CHECK (id > 0) $characteristic"
        sql(s"CREATE TABLE $t (id bigint) $defaultUsing")
        sql(s"REPLACE TABLE $t (id bigint, data string, $constraintStr) $defaultUsing")
        val table = loadTable(nonPartitionCatalog, "ns", "tbl")
        val constraint = getCheckConstraint(table)
        assert(constraint.name() == "c1")
        assert(constraint.toDDL == s"CONSTRAINT c1 CHECK (id > 0) $expectedDDL")
      }
    }
  }

  test("Replace table with check constraint using atomic catalog") {
    getConstraintCharacteristics().foreach { case (characteristic, expectedDDL) =>
      withNamespaceAndTable("ns", "tbl", atomicCatalog) { t =>
        val constraintStr = s"CONSTRAINT c1 CHECK (id > 0) $characteristic"
        sql(s"CREATE TABLE $t (id bigint) $defaultUsing")
        sql(s"REPLACE TABLE $t (id bigint, data string, $constraintStr) $defaultUsing")
        val table = loadTable(atomicCatalog, "ns", "tbl")
        val constraint = getCheckConstraint(table)
        assert(constraint.name() == "c1")
        assert(constraint.toDDL == s"CONSTRAINT c1 CHECK (id > 0) $expectedDDL")
      }
    }
  }

  test("Alter table add check constraint") {
    getConstraintCharacteristics().foreach { case (characteristic, expectedDDL) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id bigint, data string) $defaultUsing")
        assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)
        sql(s"INSERT INTO $t VALUES (1, 'a'), (null, 'b')")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (id > 0) $characteristic")
        val table = loadTable(nonPartitionCatalog, "ns", "tbl")
        assert(table.version() == "2")
        assert(table.validatedVersion() == "1")
        val constraint = getCheckConstraint(table)
        assert(constraint.name() == "c1")
        assert(constraint.toDDL == s"CONSTRAINT c1 CHECK (id > 0) $expectedDDL")
      }
    }
  }

  test("Alter table add new check constraint with violation") {
    getConstraintCharacteristics().foreach { case (characteristic, expectedDDL) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id bigint, data string) $defaultUsing")
        assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)
        sql(s"INSERT INTO $t VALUES (-1, 'a'), (2, 'b')")
        val error = intercept[SparkRuntimeException] {
          sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (id > 0) $characteristic")
        }
        checkError(
          exception = error,
          condition = "NEW_CHECK_CONSTRAINT_VIOLATION",
          parameters = Map("expression" -> "id > 0", "tableName" -> "non_part_test_catalog.ns.tbl")
        )
        assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)
      }
    }
  }

  test("SPARK-60824: Alter table add check constraint that always holds") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT NOT NULL, data STRING) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, 'a')")
      // The optimizer replaces the scan that validates the existing rows with an empty relation.
      sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (id IS NOT NULL)")
      val table = loadTable(nonPartitionCatalog, "ns", "tbl")
      assert(table.validatedVersion() == "1")
      assert(getCheckConstraint(table).toDDL ==
        "CONSTRAINT c1 CHECK (id IS NOT NULL) ENFORCED NORELY")
    }
  }

  test("Alter table add new check constraint with nested column") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, s STRUCT<num INT, str STRING>) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, struct(-1, 'test')), (2, struct(5, 'valid'))")

      // Add an invalid check constraint
      val error = intercept[SparkRuntimeException] {
        sql(s"ALTER TABLE $t ADD CONSTRAINT positive_num CHECK (s.num > 0)")
      }
      checkError(
        exception = error,
        condition = "NEW_CHECK_CONSTRAINT_VIOLATION",
        parameters = Map("expression" -> "s.num > 0", "tableName" -> "non_part_test_catalog.ns.tbl")
      )
      assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)

      // Add a valid check constraint
      sql(s"ALTER TABLE $t ADD CONSTRAINT valid_positive_num CHECK (s.num >= -1)")
      val table = loadTable(nonPartitionCatalog, "ns", "tbl")
      assert(table.version() == "2")
      assert(table.validatedVersion() == "1")
      val constraint = getCheckConstraint(table)
      assert(constraint.name() == "valid_positive_num")
      assert(constraint.toDDL ==
        "CONSTRAINT valid_positive_num CHECK (s.num >= -1) ENFORCED NORELY")
    }
  }

  test("Alter table add new check constraint with violation - map type column") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, m MAP<STRING, INT>) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, map('a', -1, 'b', 2)), (2, map('a', 5))")

      // Add an invalid check constraint
      val error = intercept[SparkRuntimeException] {
        sql(s"ALTER TABLE $t ADD CONSTRAINT positive_map_val CHECK (m['a'] > 0)")
      }
      checkError(
        exception = error,
        condition = "NEW_CHECK_CONSTRAINT_VIOLATION",
        parameters = Map(
          "expression" -> "m['a'] > 0",
          "tableName" -> "non_part_test_catalog.ns.tbl")
      )
      assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)

      // Add a valid check constraint
      sql(s"ALTER TABLE $t ADD CONSTRAINT valid_map_val CHECK (m['a'] >= -1)")
      val table = loadTable(nonPartitionCatalog, "ns", "tbl")
      assert(table.version() == "2")
      assert(table.validatedVersion() == "1")
      val constraint = getCheckConstraint(table)
      assert(constraint.name() == "valid_map_val")
      assert(constraint.toDDL ==
        "CONSTRAINT valid_map_val CHECK (m['a'] >= -1) ENFORCED NORELY")
    }
  }

  test("Alter table add new check constraint with violation - array type column") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, a ARRAY<INT>) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, array(1, -2, 3)), (2, array(5, 6, 7))")

      // Add an invalid check constraint
      val error = intercept[SparkRuntimeException] {
        sql(s"ALTER TABLE $t ADD CONSTRAINT positive_array CHECK (a[1] > 0)")
      }
      checkError(
        exception = error,
        condition = "NEW_CHECK_CONSTRAINT_VIOLATION",
        parameters = Map("expression" -> "a[1] > 0", "tableName" -> "non_part_test_catalog.ns.tbl")
      )
      assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)

      // Add a valid check constraint
      sql(s"ALTER TABLE $t ADD CONSTRAINT valid_array CHECK (a[1] >= -2)")
      val table = loadTable(nonPartitionCatalog, "ns", "tbl")
      assert(table.version() == "2")
      assert(table.validatedVersion() == "1")
      val constraint = getCheckConstraint(table)
      assert(constraint.name() == "valid_array")
      assert(constraint.toDDL ==
        "CONSTRAINT valid_array CHECK (a[1] >= -2) ENFORCED NORELY")
    }
  }

  test("Add duplicated check constraint") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id bigint, data string) $defaultUsing")
      assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)

      sql(s"ALTER TABLE $t ADD CONSTRAINT abc CHECK (id > 0)")
      // Constraint names are case-insensitive
      Seq("abc", "ABC").foreach { name =>
        val error = intercept[AnalysisException] {
          sql(s"ALTER TABLE $t ADD CONSTRAINT $name CHECK (id>0)")
        }
        checkError(
          exception = error,
          condition = "CONSTRAINT_ALREADY_EXISTS",
          sqlState = "42710",
          parameters = Map("constraintName" -> "abc",
            "oldConstraint" -> "CONSTRAINT abc CHECK (id > 0) ENFORCED NORELY")
        )
      }
    }
  }

  private def checkAddToViewError(view: String, viewName: String): Unit = {
    val query = s"ALTER TABLE $view ADD CONSTRAINT c1 CHECK (id > 0)"
    checkError(
      exception = intercept[AnalysisException] {
        sql(query)
      },
      condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
      sqlState = "42809",
      parameters = Map("viewName" -> viewName, "operation" -> "ALTER TABLE ... ADD CONSTRAINT"),
      context = ExpectedContext(fragment = query, start = 0, stop = query.length - 1))
  }

  test("SPARK-60822: Check constraint cannot be added to a view") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (-1), (10)")
      withTempView("tv") {
        withView("v") {
          // A view that hides the violating row of its table, and one that no table backs.
          sql(s"CREATE TEMPORARY VIEW tv AS SELECT * FROM $t WHERE id > 5")
          sql("CREATE VIEW v AS SELECT id FROM range(3)")
          checkAddToViewError("tv", "`tv`")
          checkAddToViewError("v", "`spark_catalog`.`default`.`v`")
        }
      }
      assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)
    }
  }

  test("SPARK-60822: Check constraint cannot be added to a metric view") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT) $defaultUsing")
      val yaml = MetricViewFactory.toYAML(MetricView(
        "0.1",
        AssetSource(t),
        None,
        Seq(
          Column("id", DimensionExpression("id"), 0),
          Column("cnt", MeasureExpression("count(1)"), 1))))
      withView("mv") {
        sql(s"CREATE VIEW mv WITH METRICS LANGUAGE YAML AS $$$$\n$yaml\n$$$$")
        checkAddToViewError("mv", "`spark_catalog`.`default`.`mv`")
      }
    }
  }

  test("Check constraint violation on table insert - top level column") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, CONSTRAINT positive_id CHECK (id > 0), " +
        s" CONSTRAINT less_than_100 CHECK(abs(id) < 100)) $defaultUsing")
      var error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (-1)")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters =
          Map("constraintName" -> "positive_id", "expression" -> "id > 0", "values" -> " - id : -1")
      )

      error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (100)")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters =
          Map("constraintName" -> "less_than_100", "expression" -> "abs(id) < 100",
            "values" -> " - id : 100")
      )
    }
  }

  test("Check constraint with current_timestamp function") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      // Create table with a constraint using current_timestamp
      sql(s"CREATE TABLE $t (id INT, creation_time TIMESTAMP, " +
        s"CONSTRAINT valid_time CHECK (creation_time <= current_timestamp())) $defaultUsing")

      // Insert valid data (current or past timestamp)
      sql(s"INSERT INTO $t VALUES (1, current_timestamp()), (2, TIMESTAMP '2020-01-01 00:00:00')")
      checkAnswer(spark.table(t).select("id"), Seq(Row(1), Row(2)))

      // Insert valid data with null timestamp
      sql(s"INSERT INTO $t VALUES (3, null)")
      checkAnswer(spark.table(t).select("id"), Seq(Row(1), Row(2), Row(3)))

      // Future timestamp should fail validation
      val tomorrow = "current_timestamp() + INTERVAL 1 DAY"
      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (4, $tomorrow)")
      }
      assert(error.getMessage.contains("CHECK_CONSTRAINT_VIOLATION"))
      assert(error.getMessageParameters.get("constraintName") == "valid_time")
      assert(error.getMessageParameters.get("expression") == "creation_time <= current_timestamp()")
    }
  }

  test("Check constraint with current_timestamp function - update operation") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { t =>
      // Create table with a constraint using current_timestamp
      sql(s"CREATE TABLE $t (id INT, creation_time TIMESTAMP, " +
        s"CONSTRAINT valid_time CHECK (creation_time <= current_timestamp())) $defaultUsing")

      // Insert initial data
      sql(s"INSERT INTO $t VALUES (1, current_timestamp()), (2, TIMESTAMP '2020-01-01 00:00:00')")

      // Valid update with current or past timestamp
      sql(s"UPDATE $t SET creation_time = TIMESTAMP '2021-01-01 00:00:00' WHERE id = 1")
      checkAnswer(spark.table(t).select("id")
        .where("creation_time = TIMESTAMP '2021-01-01 00:00:00'"),
        Seq(Row(1)))

      // Valid update with null timestamp
      sql(s"UPDATE $t SET creation_time = null WHERE id = 2")
      checkAnswer(sql(s"SELECT * FROM $t WHERE id = 2"), Seq(Row(2, null)))

      // Future timestamp should fail validation
      val tomorrow = "current_timestamp() + INTERVAL 1 DAY"
      val error = intercept[SparkRuntimeException] {
        sql(s"UPDATE $t SET creation_time = $tomorrow WHERE id = 1")
      }
      assert(error.getMessage.contains("CHECK_CONSTRAINT_VIOLATION"))
      assert(error.getMessageParameters.get("constraintName") == "valid_time")
      assert(error.getMessageParameters.get("expression") == "creation_time <= current_timestamp()")
    }
  }

  test("Check constraint with current_timestamp function - merge operation") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { target =>
      withNamespaceAndTable("ns", "source", rowLevelOPCatalog) { source =>
        // Create target table with constraint using current_timestamp
        sql(s"CREATE TABLE $target (id INT, creation_time TIMESTAMP, " +
          s"CONSTRAINT valid_time CHECK (creation_time <= current_timestamp())) $defaultUsing")

        // Create source table without constraints
        sql(s"CREATE TABLE $source (id INT, creation_time TIMESTAMP) $defaultUsing")

        // Insert initial data
        sql(s"INSERT INTO $target VALUES (1, TIMESTAMP '2020-01-01 00:00:00')")
        sql(s"INSERT INTO $source VALUES " +
          s"(2, TIMESTAMP '2021-01-01 00:00:00'), " +
          s"(3, current_timestamp()), " +
          s"(4, null)")

        // Valid merge with past timestamps or null
        sql(
          s"""
             |MERGE INTO $target t
             |USING (SELECT * FROM $source WHERE id IN (2, 4)) s
             |ON t.id = s.id
             |WHEN MATCHED THEN UPDATE SET creation_time = s.creation_time
             |WHEN NOT MATCHED THEN INSERT (id, creation_time) VALUES (s.id, s.creation_time)
             |""".stripMargin)

        checkAnswer(spark.table(target).orderBy("id"),
          Seq(Row(1, java.sql.Timestamp.valueOf("2020-01-01 00:00:00")),
              Row(2, java.sql.Timestamp.valueOf("2021-01-01 00:00:00")),
              Row(4, null)))

        // Future timestamp should fail validation
        val tomorrow = "current_timestamp() + INTERVAL 1 DAY"
        sql(s"INSERT INTO $source VALUES (5, $tomorrow)")

        val error = intercept[SparkRuntimeException] {
          sql(
            s"""
               |MERGE INTO $target t
               |USING (SELECT * FROM $source WHERE id = 5) s
               |ON t.id = s.id
               |WHEN NOT MATCHED THEN INSERT (id, creation_time) VALUES (s.id, s.creation_time)
               |""".stripMargin)
        }

        assert(error.getMessage.contains("CHECK_CONSTRAINT_VIOLATION"))
        assert(error.getMessageParameters.get("constraintName") == "valid_time")
        assert(error.getMessageParameters.get("expression") ==
          "creation_time <= current_timestamp()")
      }
    }
  }

  test("Check constraint with current_date function") {
    // Create another table with other current_* functions
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, creation_date DATE, " +
        s"CONSTRAINT valid_date CHECK (creation_date <= current_date())) $defaultUsing")

      // Insert valid data (current or past timestamp)
      sql(s"INSERT INTO $t VALUES (1, current_date()), (2, DATE'2020-01-01')")
      checkAnswer(spark.table(t).select("id"), Seq(Row(1), Row(2)))

      // Future date should fail validation
      val tomorrow = "DATE'9999-12-31'"
      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (3, $tomorrow)")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters = Map(
          "constraintName" -> "valid_date",
          "expression" -> "creation_date <= current_date()",
          "values" -> " - creation_date : 2932896"
        )
      )
    }
  }

  test("Check constraint with current_database function") {
    withNamespaceAndTable("test_db", "tbl", nonPartitionCatalog) { t =>
      sql(s"USE $nonPartitionCatalog.test_db")
      sql(s"CREATE TABLE $t (id INT, db STRING, " +
        s"CONSTRAINT valid_db CHECK (db = current_database())) $defaultUsing")

      // Insert valid data (current database)
      sql(s"INSERT INTO $t VALUES (1, current_database()), (2, 'test_db')")
      checkAnswer(spark.table(t).select("id"), Seq(Row(1), Row(2)))

      // Invalid database should fail validation
      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (3, 'invalid_db')")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters = Map(
          "constraintName" -> "valid_db",
          "expression" -> "db = current_database()",
          "values" -> " - db : invalid_db"
        )
      )
    }
  }

  test("Check constraint with current_database function - update operation") {
    withNamespaceAndTable("test_db", "tbl", rowLevelOPCatalog) { t =>
      sql(s"USE $rowLevelOPCatalog.test_db")
      sql(s"CREATE TABLE $t (id INT, db STRING, " +
        s"CONSTRAINT valid_db CHECK (db = current_database())) $defaultUsing")

      // Insert initial valid data
      sql(s"INSERT INTO $t VALUES (1, current_database()), (2, 'test_db')")
      checkAnswer(spark.table(t).select("id"), Seq(Row(1), Row(2)))

      // Valid update with current database value
      sql(s"UPDATE $t SET db = 'test_db' WHERE id = 1")
      checkAnswer(spark.table(t).where("id = 1"), Seq(Row(1, "test_db")))

      // Invalid database should fail validation
      val error = intercept[SparkRuntimeException] {
        sql(s"UPDATE $t SET db = 'invalid_db' WHERE id = 2")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters = Map(
          "constraintName" -> "valid_db",
          "expression" -> "db = current_database()",
          "values" -> " - db : invalid_db"
        )
      )
    }
  }

  test("Check constraint with current_database function - merge operation") {
    withNamespaceAndTable("test_db", "target", rowLevelOPCatalog) { target =>
      withNamespaceAndTable("test_db", "source", rowLevelOPCatalog) { source =>
        sql(s"USE $rowLevelOPCatalog.test_db")
        sql(s"CREATE TABLE $target (id INT, db STRING, " +
          s"CONSTRAINT valid_db CHECK (db = current_database())) $defaultUsing")
        sql(s"CREATE TABLE $source (id INT, db STRING) $defaultUsing")

        // Insert initial valid data
        sql(s"INSERT INTO $target VALUES (1, current_database()), (2, 'test_db')")
        sql(s"INSERT INTO $source VALUES (3, 'test_db'), (4, 'invalid_db')")

        // Valid merge with current database value
        sql(
          s"""
             |MERGE INTO $target t
             |USING (SELECT * FROM $source WHERE id = 3) s
             |ON t.id = s.id
             |WHEN NOT MATCHED THEN INSERT (id, db) VALUES (s.id, s.db)
             |""".stripMargin)
        checkAnswer(spark.table(target).orderBy("id"),
          Seq(Row(1, "test_db"), Row(2, "test_db"), Row(3, "test_db")))

        // Invalid database should fail validation
        val error = intercept[SparkRuntimeException] {
          sql(
            s"""
               |MERGE INTO $target t
               |USING (SELECT * FROM $source WHERE id = 4) s
               |ON t.id = s.id
               |WHEN NOT MATCHED THEN INSERT (id, db) VALUES (s.id, s.db)
               |""".stripMargin)
        }
        checkError(
          exception = error,
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters = Map(
            "constraintName" -> "valid_db",
            "expression" -> "db = current_database()",
            "values" -> " - db : invalid_db"
          )
        )
      }
    }
  }

  test("Check constraint violation on table insert - nested column") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT," +
        s" s STRUCT<num INT, str STRING> CONSTRAINT positive_num CHECK (s.num > 0)) $defaultUsing")

      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (1, struct(-1, 'test'))")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters = Map(
          "constraintName" -> "positive_num",
          "expression" -> "s.num > 0",
          "values" -> " - s.num : -1"
        )
      )
    }
  }

  test("Check constraint violation on table insert - map type column") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT," +
        s" m MAP<STRING, INT> CONSTRAINT positive_num CHECK (m['a'] > 0)) $defaultUsing")

      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (1, map('a', -1))")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters = Map(
          "constraintName" -> "positive_num",
          "expression" -> "m['a'] > 0",
          "values" -> " - m['a'] : -1"
        )
      )
    }
  }

  test("Check constraint violation on table insert - array type column") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT," +
        s" a ARRAY<INT>, CONSTRAINT positive_array CHECK (a[1] > 0)) $defaultUsing")

      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT INTO $t VALUES (1, array(1, -2, 3))")
      }

      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters = Map(
          "constraintName" -> "positive_array",
          "expression" -> "a[1] > 0",
          "values" -> " - a[1] : -2"
        )
      )
    }
  }

  test("SPARK-60764: Check constraint violation on table insert - " +
    "special characters in the condition") {
    Seq(
      """id > 0 OR s = "x"""",
      """id > 0 OR s = 'x"y'""",
      "id > 0 OR\n s = 'xy'",
      """id > 0 OR s = 'x\\y'""",
      """id > 0 OR s = 'x\qy'"""
    ).foreach { condition =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, s STRING) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($condition)")
        // Read from `range` so that the check runs in whole-stage codegen.
        sql(s"INSERT INTO $t SELECT id + 1, 'ok' FROM range(2)")
        val error = intercept[SparkRuntimeException] {
          sql(s"INSERT INTO $t SELECT id, 'ok' FROM range(2)")
        }
        checkError(
          exception = error,
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters = Map(
            "constraintName" -> "c1",
            "expression" -> condition,
            "values" -> " - id : 0\n - s : ok"
          )
        )
      }
    }
  }

  test("SPARK-60764: Check constraint violation on table insert - " +
    "special characters in the names") {
    Seq("a\"b", "a\nb", "a\\b").foreach { name =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, `$name` STRING) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT `$name` CHECK (id > 0 OR `$name` = 'x')")
        // Read from `range` so that the check runs in whole-stage codegen.
        sql(s"INSERT INTO $t SELECT id + 1, 'ok' FROM range(2)")
        val error = intercept[SparkRuntimeException] {
          sql(s"INSERT INTO $t SELECT id, 'ok' FROM range(2)")
        }
        checkError(
          exception = error,
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters = Map(
            "constraintName" -> name,
            "expression" -> s"id > 0 OR `$name` = 'x'",
            "values" -> s" - $name : ok\n - id : 0"
          )
        )
      }
    }
  }

  test("Check constraint violation on table update - top level column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, value INT," +
        s" CONSTRAINT positive_id CHECK (id > 0)," +
        s" CONSTRAINT less_than_100 CHECK(abs(value) < 100)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (5, 10)")
      var error = intercept[SparkRuntimeException] {
        sql(s"UPDATE $t SET id = -1 WHERE value = 10")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters =
          Map("constraintName" -> "positive_id", "expression" -> "id > 0", "values" -> " - id : -1")
      )

      error = intercept[SparkRuntimeException] {
        sql(s"UPDATE $t SET value = -100 WHERE id = 5")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters =
          Map("constraintName" -> "less_than_100", "expression" -> "abs(value) < 100",
            "values" -> " - value : -100")
      )
    }
  }

  test("Check constraint violation on table update - nested column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, value INT," +
        s" s STRUCT<num INT, str STRING> CONSTRAINT positive_num CHECK (s.num > 0)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (5, 10, struct(5, 'test'))")
      val error = intercept[SparkRuntimeException] {
        sql(s"UPDATE $t SET s = named_struct('num', -1, 'str', 'test') WHERE value = 10")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters =
          Map("constraintName" -> "positive_num",
            "expression" -> "s.num > 0", "values" -> " - s.num : -1")
      )
    }
  }

  test("Check constraint violation on table update - map type column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, value INT," +
        s" m MAP<STRING, INT> CONSTRAINT positive_num CHECK (m['a'] > 0)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (5, 10, map('a', 5))")
      val error = intercept[SparkRuntimeException] {
        sql(s"UPDATE $t SET m = map('a', -1) WHERE value = 10")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters =
          Map("constraintName" -> "positive_num",
            "expression" -> "m['a'] > 0", "values" -> " - m['a'] : -1")
      )
    }
  }

  test("Check constraint violation on table update - array type column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, value INT," +
        s" a ARRAY<INT>, CONSTRAINT positive_array CHECK (a[1] > 0)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (5, 10, array(5, 6))")
      val error = intercept[SparkRuntimeException] {
        sql(s"UPDATE $t SET a = array(1, -2) WHERE value = 10")
      }
      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters =
          Map("constraintName" -> "positive_array",
            "expression" -> "a[1] > 0", "values" -> " - a[1] : -2")
      )
    }
  }

  test("Check constraint violation on table merge - top level column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { target =>
      withNamespaceAndTable("ns", "tbl2", rowLevelOPCatalog) { source =>
        sql(s"CREATE TABLE $target (id INT, value INT," +
          s" CONSTRAINT positive_id CHECK (id > 0)," +
          s" CONSTRAINT less_than_100 CHECK(abs(id) < 100)) $defaultUsing")
        sql(s"CREATE TABLE $source (id INT, value INT) $defaultUsing")
        sql(s"INSERT INTO $target VALUES (5, 10)")
        sql(s"INSERT INTO $source VALUES (-1, 20)")

        var error = intercept[SparkRuntimeException] {
          sql(
            s"""
               |MERGE INTO $target t
               |USING $source s
               |ON t.value = s.value
               |WHEN NOT MATCHED THEN INSERT(id, value) VALUES (s.id, s.value)
               |""".stripMargin)
        }
        checkError(
          exception = error,
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters =
            Map("constraintName" -> "positive_id", "expression" -> "id > 0",
              "values" -> " - id : -1")
        )

        error = intercept[SparkRuntimeException] {
          sql(
            s"""
               |MERGE INTO $target t
               |USING $source s
               |ON t.value = s.value
               |WHEN NOT MATCHED THEN INSERT(id, value) VALUES (100, s.value)
               |""".stripMargin)
        }
        checkError(
          exception = error,
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters =
            Map("constraintName" -> "less_than_100", "expression" -> "abs(id) < 100",
              "values" -> " - id : 100")
        )

        error = intercept[SparkRuntimeException] {
          sql(
            s"""
               |MERGE INTO $target t
               |USING $source s
               |ON t.value = s.value
               |WHEN MATCHED THEN UPDATE SET id = s.id
               |WHEN NOT MATCHED THEN INSERT(id, value) VALUES (s.id, s.value)
               |""".stripMargin)
        }
        checkError(
          exception = error,
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters =
            Map("constraintName" -> "positive_id", "expression" -> "id > 0",
              "values" -> " - id : -1")
        )
      }
    }
  }

  test("Check constraint violation on table merge - nested column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { target =>
      withNamespaceAndTable("ns", "tbl2", rowLevelOPCatalog) { source =>
        sql(s"CREATE TABLE $target (id INT, value INT," +
          s" s STRUCT<num INT, str STRING> " +
          s"CONSTRAINT positive_num CHECK (s.num > 0)) $defaultUsing")
        sql(s"CREATE TABLE $source (id INT, value INT) $defaultUsing")
        sql(s"INSERT INTO $target VALUES (5, 10, struct(5, 'test'))")
        sql(s"INSERT INTO $source VALUES (-1, 20)")

        val error = intercept[SparkRuntimeException] {
          sql(
            s"""
               |MERGE INTO $target t
               |USING $source s
               |ON t.value = s.value
               |WHEN NOT MATCHED THEN INSERT(id, value, s) VALUES
               |  (s.id, s.value, named_struct('num', -1, 'str', 'test'))
               |""".stripMargin)
        }
        checkError(
          exception = error,
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters =
            Map("constraintName" -> "positive_num", "expression" -> "s.num > 0",
              "values" -> " - s.num : -1")
        )
      }
    }
  }

  test("Check constraint violation on table merge - map type column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { target =>
      withNamespaceAndTable("ns", "tbl2", rowLevelOPCatalog) { source =>
        sql(s"CREATE TABLE $target (id INT, value INT," +
          s" m MAP<STRING, INT> CONSTRAINT positive_num CHECK (m['a'] > 0)) $defaultUsing")
        sql(s"CREATE TABLE $source (id INT, value INT) $defaultUsing")
        sql(s"INSERT INTO $target VALUES (5, 10, map('a', 5))")
        sql(s"INSERT INTO $source VALUES (-1, 20)")

        val error = intercept[SparkRuntimeException] {
          sql(
            s"""
               |MERGE INTO $target t
               |USING $source s
               |ON t.value = s.value
               |WHEN NOT MATCHED THEN INSERT(id, value, m) VALUES (s.id, s.value, map('a', -1))
               |""".stripMargin)
        }
        checkError(
          exception = error,
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters =
            Map("constraintName" -> "positive_num", "expression" -> "m['a'] > 0",
              "values" -> " - m['a'] : -1")
        )
      }
    }
  }

  test("Check constraint violation on table merge - array type column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { target =>
      withNamespaceAndTable("ns", "tbl2", rowLevelOPCatalog) { source =>
        sql(s"CREATE TABLE $target (id INT, value INT," +
          s" a ARRAY<INT>, CONSTRAINT positive_array CHECK (a[1] > 0)) $defaultUsing")
        sql(s"CREATE TABLE $source (id INT, value INT) $defaultUsing")
        sql(s"INSERT INTO $target VALUES (5, 10, array(5, 6))")
        sql(s"INSERT INTO $source VALUES (-1, 20)")

        val error = intercept[SparkRuntimeException] {
          sql(
            s"""
               |MERGE INTO $target t
               |USING $source s
               |ON t.value = s.value
               |WHEN NOT MATCHED THEN INSERT(id, value, a) VALUES (s.id, s.value, array(1, -2))
               |""".stripMargin)
        }
        checkError(
          exception = error,
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters =
            Map("constraintName" -> "positive_array", "expression" -> "a[1] > 0",
              "values" -> " - a[1] : -2")
        )
      }
    }
  }

  test("Check constraint violation on insert overwrite by position") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, value INT," +
        s" CONSTRAINT positive_value CHECK (value > 0)) $defaultUsing")
      // First insert valid data
      sql(s"INSERT INTO $t VALUES (1, 10)")

      // Try to overwrite with invalid data
      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT OVERWRITE TABLE $t SELECT 2, -5")
      }

      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters = Map(
          "constraintName" -> "positive_value",
          "expression" -> "value > 0",
          "values" -> " - value : -5"
        )
      )
    }
  }

  test("Check constraint violation on insert overwrite by name") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, value INT," +
        s" CONSTRAINT positive_value CHECK (value > 0)) $defaultUsing")
      // First insert valid data
      sql(s"INSERT INTO $t VALUES (1, 10)")

      // Try to overwrite with invalid data using column names
      val error = intercept[SparkRuntimeException] {
        sql(s"INSERT OVERWRITE TABLE $t BY NAME SELECT -5 as value, 2 as id")
      }

      checkError(
        exception = error,
        condition = "CHECK_CONSTRAINT_VIOLATION",
        sqlState = "23001",
        parameters = Map(
          "constraintName" -> "positive_value",
          "expression" -> "value > 0",
          "values" -> " - value : -5"
        )
      )
    }
  }

  test("Check constraint validation succeeds on table insert - top level column") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, CONSTRAINT positive_id CHECK (id > 0)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1), (null)")
      checkAnswer(spark.table(t), Seq(Row(1), Row(null)))
    }
  }

  test("Check constraint validation succeeds on table insert - top level column with function") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, CONSTRAINT less_than_10 CHECK (abs(id) < 10)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1), (null)")
      checkAnswer(spark.table(t), Seq(Row(1), Row(null)))
    }
  }

  test("Check constraint validation succeeds on table insert - nested column") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT," +
        s" s STRUCT<num INT, str STRING> CONSTRAINT positive_num CHECK (s.num > 0)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, struct(5, 'test')), (2, struct(null, 'test'))")
      checkAnswer(spark.table(t), Seq(Row(1, Row(5, "test")), Row(2, Row(null, "test"))))
    }
  }

  test("Check constraint validation succeeds on table insert - map type column") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT," +
        s" m MAP<STRING, INT> CONSTRAINT positive_num CHECK (m['a'] > 0)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, map('a', 10, 'b', 20)), (2, map('a', null))")
      checkAnswer(spark.table(t), Seq(Row(1, Map("a" -> 10, "b" -> 20)), Row(2, Map("a" -> null))))
    }
  }

  test("Check constraint validation succeeds on table insert - array type column") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT," +
        s" a ARRAY<INT>, CONSTRAINT positive_array CHECK (a[1] > 0)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, array(5, 6, 7)), (2, array(8, null))")
      checkAnswer(spark.table(t), Seq(Row(1, Seq(5, 6, 7)), Row(2, Seq(8, null))))
    }
  }

  test("Check constraint validation succeeds on table update - top level column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, value INT," +
        s" CONSTRAINT positive_id CHECK (id > 0)," +
        s" CONSTRAINT less_than_100 CHECK(abs(value) < 100)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, 10), (2, 20)")
      sql(s"UPDATE $t SET id = null WHERE value = 10")
      checkAnswer(spark.table(t), Seq(Row(null, 10), Row(2, 20)))
    }
  }

  test("Check constraint validation succeeds on table update - nested column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, value INT," +
        s" s STRUCT<num INT, str STRING> CONSTRAINT positive_num CHECK (s.num > 0)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, 10, struct(5, 'test')), (2, 20, struct(10, 'test'))")
      sql(s"UPDATE $t SET s = named_struct('num', null, 'str', 'test') WHERE value = 10")
      checkAnswer(spark.table(t), Seq(Row(1, 10, Row(null, "test")), Row(2, 20, Row(10, "test"))))
    }
  }

  test("Check constraint validation succeeds on table update - map type column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, value INT," +
        s" m MAP<STRING, INT> CONSTRAINT positive_num CHECK (m['a'] > 0)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, 10, map('a', 5)), (2, 20, map('b', 10))")
      sql(s"UPDATE $t SET m = map('a', null) WHERE value = 10")
      checkAnswer(spark.table(t), Seq(Row(1, 10, Map("a" -> null)), Row(2, 20, Map("b" -> 10))))
    }
  }

  test("Check constraint validation succeeds on table update - array type column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, value INT," +
        s" a ARRAY<INT>, CONSTRAINT positive_array CHECK (a[1] > 0)) $defaultUsing")
      sql(s"INSERT INTO $t VALUES (1, 10, array(5, 6)), (2, 20, array(7, 8))")
      sql(s"UPDATE $t SET a = array(null, 1) WHERE value = 10")
      checkAnswer(spark.table(t), Seq(Row(1, 10, Seq(null, 1)), Row(2, 20, Seq(7, 8))))
    }
  }

  test("Check constraint validation succeeds on table merge - top level column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { target =>
      withNamespaceAndTable("ns", "tbl2", rowLevelOPCatalog) { source =>
        sql(s"CREATE TABLE $target (id INT, value INT," +
          s" CONSTRAINT positive_id CHECK (id > 0)," +
          s" CONSTRAINT less_than_100 CHECK(abs(value) < 100)) $defaultUsing")
        sql(s"CREATE TABLE $source (id INT, value INT) $defaultUsing")
        sql(s"INSERT INTO $target VALUES (1, 10), (2, 20)")
        sql(s"INSERT INTO $source VALUES (3, 30), (4, 40)")

        sql(
          s"""
             |MERGE INTO $target t
             |USING $source s
             |ON t.value = s.value
             |WHEN NOT MATCHED THEN INSERT(id, value) VALUES (s.id, s.value)
             |""".stripMargin)
        checkAnswer(spark.table(target), Seq(Row(1, 10), Row(2, 20), Row(3, 30), Row(4, 40)))
      }
    }
  }

  test("Check constraint validation succeeds on table merge - nested column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { target =>
      withNamespaceAndTable("ns", "tbl2", rowLevelOPCatalog) { source =>
        sql(s"CREATE TABLE $target (id INT, value INT," +
          s" s STRUCT<num INT, str STRING> " +
          s"CONSTRAINT positive_num CHECK (s.num > 0)) $defaultUsing")
        sql(s"CREATE TABLE $source (id INT, value INT) $defaultUsing")
        sql(s"INSERT INTO $target VALUES (1, 10, struct(5, 'test')), (2, 20, struct(10, 'test'))")
        sql(s"INSERT INTO $source VALUES (3, 30), (4, 40)")

        sql(
          s"""
             |MERGE INTO $target t
             |USING $source s
             |ON t.value = s.value
             |WHEN NOT MATCHED THEN INSERT(id, value) VALUES (s.id, s.value)
             |""".stripMargin)
        checkAnswer(spark.table(target),
          Seq(Row(1, 10, Row(5, "test")), Row(2, 20, Row(10, "test")),
            Row(3, 30, null), Row(4, 40, null)))
      }
    }
  }

  test("Check constraint validation succeeds on table merge - map type column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { target =>
      withNamespaceAndTable("ns", "tbl2", rowLevelOPCatalog) { source =>
        sql(s"CREATE TABLE $target (id INT, value INT," +
          s" m MAP<STRING, INT> CONSTRAINT positive_num CHECK (m['a'] > 0)) $defaultUsing")
        sql(s"CREATE TABLE $source (id INT, value INT) $defaultUsing")
        sql(s"INSERT INTO $target VALUES (1, 10, map('a', 5)), (2, 20, map('b', 10))")
        sql(s"INSERT INTO $source VALUES (3, 30), (4, 40)")

        sql(
          s"""
             |MERGE INTO $target t
             |USING $source s
             |ON t.value = s.value
             |WHEN NOT MATCHED THEN INSERT(id, value) VALUES (s.id, s.value)
             |""".stripMargin)
        checkAnswer(spark.table(target),
          Seq(Row(1, 10, Map("a" -> 5)), Row(2, 20, Map("b" -> 10)),
            Row(3, 30, null), Row(4, 40, null)))
      }
    }
  }

  test("Check constraint validation succeeds on table merge - array type column") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { target =>
      withNamespaceAndTable("ns", "tbl2", rowLevelOPCatalog) { source =>
        sql(s"CREATE TABLE $target (id INT, value INT," +
          s" a ARRAY<INT>, CONSTRAINT positive_array CHECK (a[1] > 0)) $defaultUsing")
        sql(s"CREATE TABLE $source (id INT, value INT) $defaultUsing")
        sql(s"INSERT INTO $target VALUES (1, 10, array(5, 6)), (2, 20, array(7, 8))")
        sql(s"INSERT INTO $source VALUES (3, 30), (4, 40)")

        sql(
          s"""
             |MERGE INTO $target t
             |USING $source s
             |ON t.value = s.value
             |WHEN NOT MATCHED THEN INSERT(id, value) VALUES (s.id, s.value)
             |""".stripMargin)
        checkAnswer(spark.table(target),
          Seq(Row(1, 10, Seq(5, 6)), Row(2, 20, Seq(7, 8)),
            Row(3, 30, null), Row(4, 40, null)))
      }
    }
  }

  test("SPARK-61927: Check constraint is not evaluated on rows a join or a subquery removes") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { target =>
      withNamespaceAndTable("ns", "tbl2", nonPartitionCatalog) { source =>
        sql(s"CREATE TABLE $target (id INT, value INT," +
          s" CONSTRAINT positive_id CHECK (id > 0)) $defaultUsing")
        sql(s"CREATE TABLE $source (id INT, value INT) $defaultUsing")
        sql(s"INSERT INTO $source VALUES (-1, 10), (1, 20)")

        sql(s"INSERT INTO $target SELECT s.id, s.value FROM $source s " +
          "JOIN VALUES (20) AS v(value) ON s.value = v.value")
        sql(s"INSERT INTO $target SELECT id, value FROM $source " +
          "WHERE value IN (SELECT * FROM VALUES (20))")
        checkAnswer(spark.table(target), Seq(Row(1, 20), Row(1, 20)))
      }
    }
  }

  test("SPARK-61927: Check constraint is not evaluated on source rows a merge does not insert") {
    withNamespaceAndTable("ns", "tbl", rowLevelOPCatalog) { target =>
      withNamespaceAndTable("ns", "tbl2", rowLevelOPCatalog) { source =>
        sql(s"CREATE TABLE $target (id INT, value INT," +
          s" CONSTRAINT positive_id CHECK (id > 0)) $defaultUsing")
        sql(s"CREATE TABLE $source (id INT, value INT) $defaultUsing")
        sql(s"INSERT INTO $target VALUES (5, 10)")
        sql(s"INSERT INTO $source VALUES (-1, 10), (1, 20)")

        sql(
          s"""
             |MERGE INTO $target t
             |USING $source s
             |ON t.value = s.value
             |WHEN NOT MATCHED THEN INSERT(id, value) VALUES (s.id, s.value)
             |""".stripMargin)
        checkAnswer(spark.table(target), Seq(Row(5, 10), Row(1, 20)))
      }
    }
  }

  test("Check constraint with constant valid expression should be optimized out") {
    Seq(
      "1 > 0",
      "abs(-99) < 100",
      "null",
      "current_date() > DATE'2023-01-01'"
    ).foreach { constant =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, value INT," +
          s" CONSTRAINT positive_id CHECK ($constant)) $defaultUsing")
        val optimizedPlan =
          sql(s"INSERT INTO $t VALUES (1, 10), (2, 20)").queryExecution.optimizedPlan
        val filter = optimizedPlan.collectFirst {
          case f: Filter => f
        }
        assert(filter.isEmpty)
      }
    }
  }

  test("Check constraint with constant invalid expression should throw error") {
    Seq(
      "1 < 0",
      "abs(-99) > 100",
      "current_date() < DATE'2023-01-01'"
    ).foreach { constant =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, value INT," +
          s" CONSTRAINT positive_id CHECK ($constant)) $defaultUsing")
        val error = intercept[SparkRuntimeException] {
          sql(s"INSERT INTO $t VALUES (1, 10), (2, 20)")
        }
        checkError(
          exception = error,
          condition = "CHECK_CONSTRAINT_VIOLATION",
          sqlState = "23001",
          parameters = Map("constraintName" -> "positive_id", "expression" -> constant,
            "values" -> "")
        )
      }
    }
  }

  private def withCheckConstraint(condition: String)(f: String => Unit): Unit = {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, s STRING) $defaultUsing")
      sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($condition)")
      f(t)
    }
  }

  // Turns ANSI mode off for the session and for a conf built without a stored ANSI value.
  private val nonAnsi = Seq(
    SQLConf.ANSI_ENABLED.key -> "false",
    SQLConf.ASSUME_ANSI_FALSE_IF_NOT_PERSISTED.key -> "true")

  test("SPARK-61893: the session of a writer does not change a constraint read from its text") {
    Seq(
      // The parser builds the first cast, and the analyzer builds the second one.
      (nonAnsi, "CAST(upper(s) AS INT) > 0", "'abc'", "CAST_INVALID_INPUT"),
      (nonAnsi, "upper(s) > 1", "'abc'", "CAST_INVALID_INPUT"),
      (Seq(SQLConf.ESCAPED_STRING_LITERALS.key -> "true"), "upper(s) <> 'A\\\\B'",
        "concat('A', chr(92), 'B')", "CHECK_CONSTRAINT_VIOLATION")
    ).foreach { case (writer, condition, value, error) =>
      withCheckConstraint(condition) { t =>
        withSQLConf(writer: _*) {
          val e = intercept[SparkThrowable] {
            sql(s"INSERT INTO $t SELECT 1, $value")
          }
          assert(e.getCondition == error, condition)
        }
        checkAnswer(spark.table(t), Nil)
      }
    }
  }

  test("SPARK-61893: reject a condition that means something else under the default configs") {
    // CREATE and REPLACE TABLE check the stored constraint, which has no position in the statement.
    def checkRejected(query: String, condition: String, context: ExpectedContext*): Unit = {
      checkError(
        exception = intercept[AnalysisException](sql(query)),
        condition = "SESSION_DEPENDENT_CHECK_CONSTRAINT",
        sqlState = Some("42621"),
        parameters = Map("checkCondition" -> condition),
        queryContext = context.toArray)
    }

    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      val condition = "s <> 'A\\\\B'"
      val columns = "id INT, s STRING"
      val constraint = s"CONSTRAINT c1 CHECK ($condition)"
      withSQLConf(SQLConf.ESCAPED_STRING_LITERALS.key -> "true") {
        checkRejected(s"CREATE TABLE $t ($columns, $constraint) $defaultUsing", condition)
        sql(s"CREATE TABLE $t ($columns) $defaultUsing")
        checkRejected(s"REPLACE TABLE $t ($columns, $constraint) $defaultUsing", condition)
        checkRejected(
          s"ALTER TABLE $t ADD $constraint", condition, ExpectedContext(fragment = condition))
      }
      assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)
    }

    // This condition does not parse under the default configs.
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, s STRUCT<f INT>) $defaultUsing")
      withSQLConf(SQLConf.DOUBLE_QUOTED_IDENTIFIERS.key -> "true") {
        val condition = "\"s\".\"f\" > 0"
        checkRejected(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($condition)", condition,
          ExpectedContext(fragment = condition))
      }
    }

    // Only the session parser replaces this placeholder, as a write does.
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id INT, s STRING) $defaultUsing")
      withSQLConf(SQLConf.VARIABLE_SUBSTITUTE_ENABLED.key -> "false") {
        val condition = "s <> '${spark.sql.session.timeZone}'"
        checkRejected(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK ($condition)", condition,
          ExpectedContext(fragment = condition))
      }
    }
  }

  test("SPARK-61893: accept a condition that means the same under the default configs") {
    Seq(
      // The comparison is about how the text reads, not about the ANSI value.
      nonAnsi -> "CAST(upper(s) AS INT) > 0",
      // Two parses of these differ in an expression id and in a function.
      Nil -> "struct(id AS x).x > 0",
      Nil -> "upper(IDENTIFIER('s' || '')) <> 'X'",
      // The parser reads the clock for a special datetime value.
      Nil -> "length(s) < year(TIMESTAMP 'now')"
    ).foreach { case (session, condition) =>
      withSQLConf(session: _*) {
        withCheckConstraint(condition)(_ => ())
      }
    }
  }

  test("SPARK-61893: the time zone and case sensitivity of a writer apply to a constraint") {
    def assertViolation(query: String): Unit = {
      val e = intercept[SparkRuntimeException] {
        sql(query)
      }
      assert(e.getCondition == "CHECK_CONSTRAINT_VIOLATION", query)
    }

    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Seoul") {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, ts TIMESTAMP) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 " +
          "CHECK (hour(ts) >= 0 AND ts > TIMESTAMP '2026-01-01 00:00:00')")
        sql(s"INSERT INTO $t SELECT 1, TIMESTAMP '2026-01-01 00:00:01'")
        assertViolation(s"INSERT INTO $t SELECT 2, TIMESTAMP '2026-01-01 00:00:00'")
      }
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (s STRING, S STRING) $defaultUsing")
        sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (upper(s) <> 'X')")
        sql(s"INSERT INTO $t SELECT 'a', 'x'")
        assertViolation(s"INSERT INTO $t SELECT 'x', 'a'")
      }
    }
    // A condition can call a function of a catalog that the session configures.
    val catalogKey = s"spark.sql.catalog.$catalog"
    assert(StoredExpressionText.fixedConf(SQLConf.get).getConfString(catalogKey) ==
      SQLConf.get.getConfString(catalogKey))
  }

  test("SPARK-62156: a constraint with case-sensitive OBJECT attributes is read in any session") {
    Seq("true", "false").foreach { useCurrentConfigs =>
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "false",
          SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_CHECK_CONSTRAINT.key -> useCurrentConfigs) {
        withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
          sql(s"CREATE TABLE $t (id INT) $defaultUsing")
          // The constraint has only the text of its condition, as in a catalog that stores no
          // connector expression.
          val check = Constraint.check("c1")
            .predicateSql("id > 0 AND CAST(NULL AS OBJECT<x: INT, X: INT>) IS NULL").build()
          spark.sessionState.catalogManager.catalog(nonPartitionCatalog).asInstanceOf[TableCatalog]
            .alterTable(Identifier.of(Array("ns"), "tbl"), TableChange.addConstraint(check, null))
          sql(s"INSERT INTO $t VALUES (1)")
          val e = intercept[SparkRuntimeException](sql(s"INSERT INTO $t VALUES (-1)"))
          assert(e.getCondition == "CHECK_CONSTRAINT_VIOLATION")
          checkAnswer(spark.table(t), Row(1))
        }
      }
    }
  }

  test("SPARK-62156: constraint mentioning object keeps session case sensitivity for regex") {
    withSQLConf(
        SQLConf.CASE_SENSITIVE.key -> "false",
        SQLConf.SUPPORT_QUOTED_REGEX_COLUMN_NAME.key -> "true",
        SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_CHECK_CONSTRAINT.key -> "true") {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT) $defaultUsing")
        val check = Constraint.check("c1")
          .predicateSql("size(array(`(ID)`)) = 1 OR 'object' = 'x'").build()
        spark.sessionState.catalogManager.catalog(nonPartitionCatalog).asInstanceOf[TableCatalog]
          .alterTable(Identifier.of(Array("ns"), "tbl"), TableChange.addConstraint(check, null))
        sql(s"INSERT INTO $t VALUES (1)")
        checkAnswer(spark.table(t), Row(1))
      }
    }
  }

  test("SPARK-61893: a writer with first-class CHAR/VARCHAR types reads a constraint") {
    for {
      config <- Seq(
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS)
      dataType <- Seq("CHAR(5)", "VARCHAR(5)")
    } {
      withSQLConf(config.key -> "true") {
        withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
          sql(s"CREATE TABLE $t (id INT, s $dataType) $defaultUsing")
          sql(s"ALTER TABLE $t ADD CONSTRAINT c1 CHECK (substring(s, 1, 1) <> 'x')")
          sql(s"INSERT INTO $t SELECT 1, 'a'")
          val e = intercept[SparkRuntimeException] {
            sql(s"INSERT INTO $t SELECT 2, 'x'")
          }
          assert(e.getCondition == "CHECK_CONSTRAINT_VIOLATION", s"${config.key} $dataType")
        }
      }
    }
  }

  test("SPARK-61893: a condition that cannot be resolved on a write names the constraint") {
    Seq(
      "upper(s) <>" -> "PARSE_SYNTAX_ERROR",
      "upper(no_such_column) <> 'X'" -> "UNRESOLVED_COLUMN.WITH_SUGGESTION"
    ).foreach { case (condition, cause) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id INT, s STRING) $defaultUsing")
        val constraint = Constraint.check("c1").predicateSql(condition).build()
        val ident = Identifier.of(Array("ns"), "tbl")
        spark.sessionState.catalogManager.catalog(nonPartitionCatalog).asInstanceOf[TableCatalog]
          .alterTable(ident, TableChange.addConstraint(constraint, null))
        val e = intercept[AnalysisException] {
          sql(s"INSERT INTO $t SELECT 1, 'a'")
        }
        assert(e.getCondition == "UNRESOLVABLE_CHECK_CONSTRAINT", condition)
        assert(e.getSqlState == "42621")
        assert(e.getMessageParameters.get("constraintName") == "c1")
        assert(e.getMessageParameters.get("checkCondition") == condition)
        assert(e.getMessage.contains("c1"), condition)
        assert(e.getMessage.contains(cause), condition)
        assert(e.getCause.asInstanceOf[SparkThrowable].getCondition == cause, condition)
      }
    }
  }

  test("SPARK-61893: the legacy config restores the settings of a writer on a constraint") {
    withSQLConf(SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_CHECK_CONSTRAINT.key -> "true") {
      withCheckConstraint("CAST(upper(s) AS INT) > 0") { t =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          sql(s"INSERT INTO $t SELECT 1, 'abc'")
        }
        checkAnswer(spark.table(t), Row(1, "abc"))
      }
      withSQLConf(SQLConf.ESCAPED_STRING_LITERALS.key -> "true") {
        withCheckConstraint("s <> 'A\\\\B'")(_ => ())
      }
    }
  }
}
