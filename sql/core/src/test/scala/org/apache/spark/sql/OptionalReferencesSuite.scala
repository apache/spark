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

import java.util.regex.Pattern

import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.errors.DataTypeErrors.toSQLId
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.metricview.serde.{
  Column => MetricViewColumn,
  DimensionExpression,
  MeasureExpression,
  MetricView,
  MetricViewFactory,
  SQLSource
}
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Tests of optional references (`x?`) that the golden file `optional-references.sql`, which covers
 * the queries, cannot express: a second analysis of the same unresolved plan, a query whose error
 * differs between the analyzers, errors whose context is relative to text that is parsed
 * apart from the statement, such as the parameter list of a SQL function and the source of a
 * metric view, names qualified with the current catalog, which differs between the test modes of
 * the golden file, and a session that does not set the config, which RESET cannot give over JDBC.
 */
class OptionalReferencesSuite extends QueryTest with SharedSparkSession {

  test("SPARK-61494: analyzing the same unresolved plan again resolves a column that appeared") {
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      withTempView("t") {
        val sqlText = "SELECT id, t.b? AS b FROM t ORDER BY id"
        val plan = spark.sessionState.sqlParser.parsePlan(sqlText)

        sql("CREATE OR REPLACE TEMPORARY VIEW t AS SELECT id FROM VALUES (1), (2) AS v(id)")
        checkAnswer(Dataset.ofRows(spark, plan), Seq(Row(1, null), Row(2, null)))

        // `t` gains `b`. The same unresolved plan reads it, like a newly parsed plan would: the
        // first analysis did not record its decision on the plan.
        sql("CREATE OR REPLACE TEMPORARY VIEW t AS SELECT id, 3 - id AS b " +
          "FROM VALUES (1), (2) AS v(id)")
        val reanalyzed = Dataset.ofRows(spark, plan)
        checkAnswer(reanalyzed, Seq(Row(1, 2), Row(2, 1)))
        assert(!reanalyzed.queryExecution.analyzed.expressions.exists(_.exists {
          case literal: Literal => literal.value == null
          case _ => false
        }))
        checkAnswer(reanalyzed, sql(sqlText).collect())
      }
    }
  }

  test("SPARK-61494: a plan parsed with optional references fails without them at analysis") {
    val plan = withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      spark.sessionState.sqlParser.parsePlan("SELECT missing? AS m FROM VALUES (1) AS t(a)")
    }
    Seq(true, false).foreach { singlePass =>
      withSQLConf(
          SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_OPTIONAL_REFERENCE_RESOLUTION.key ->
            "true") {
        val e = intercept[AnalysisException](Dataset.ofRows(spark, plan))
        assert(e.getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION", s"singlePass = $singlePass")
      }
    }
  }

  test("SPARK-61494: a HAVING name whose prefix is a column of the SELECT list is not optional") {
    // `s.y` first resolves to the column `y` of `s`, which is not grouped, so HAVING resolves the
    // name again against the SELECT list, where `s` is a struct without a field `y`. A field is
    // not optional, so the name fails as it does without `?`. The error itself differs between the
    // single-pass and fixed-point analyzers, with or without `?`, so this compares the two.
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      val query = "SELECT named_struct('x', 1) AS s FROM VALUES (1, 2) AS s(k, y) GROUP BY k " +
        "HAVING s.y%s IS NULL"
      val Seq(withMarker, withoutMarker) = Seq("?", "").map { marker =>
        intercept[AnalysisException](sql(query.format(marker)).collect())
      }
      assert(withMarker.getCondition == withoutMarker.getCondition, withMarker.getMessage)
      assert(withMarker.getMessageParameters == withoutMarker.getMessageParameters,
        withMarker.getMessage)
    }
  }

  test("SPARK-61494: the qualifier of an optional reference can include the namespace and " +
      "catalog") {
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      withTable("qualified_t") {
        sql("CREATE TABLE qualified_t (id INT) USING parquet")
        sql("INSERT INTO qualified_t VALUES (1)")
        val catalog = spark.sessionState.catalogManager.currentCatalog.name()
        checkAnswer(
          sql("SELECT qualified_t.missing? AS a, default.qualified_t.missing? AS b, " +
            s"$catalog.default.qualified_t.missing? AS c FROM qualified_t"),
          Row(null, null, null))
        // A qualifier that matches no relation, a namespace or catalog without the table, and a
        // catalog and table without the namespace are not qualifiers, so these names fail as they
        // do without `?`, whether or not the column exists.
        Seq(
          "other.qualified_t.missing",
          "default.id",
          "default.missing",
          s"$catalog.default.id",
          s"$catalog.qualified_t.missing").foreach { name =>
          Seq(s"$name?", name).foreach { reference =>
            val sqlText = s"SELECT $reference FROM qualified_t"
            checkError(
              exception = intercept[AnalysisException](sql(sqlText)),
              condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
              sqlState = Some("42703"),
              parameters = Map(
                "objectName" -> Pattern.quote(toSQLId(name)),
                "proposal" -> ".*"),
              matchPVals = true,
              queryContext = Array(ExpectedContext(
                fragment = reference, start = 7, stop = 7 + reference.length - 1)))
          }
        }
      }
    }
  }

  test("SPARK-61494: views and functions created with optional references follow the config " +
      "only where the session sets it") {
    // A view and a SQL function capture the config when they are created, but a session that sets
    // the config itself decides for them. The golden file cannot express either case in every test
    // mode: RESET over JDBC keeps the value, and the context of an error in the text of a view
    // depends on the catalog.
    withTempView("captured_v") {
      withUserDefinedFunction("captured_fn" -> true, "captured_table_fn" -> true) {
        withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
          sql("CREATE TEMPORARY VIEW captured_v AS SELECT 1 AS id, missing? AS m")
          sql("CREATE TEMPORARY FUNCTION captured_fn() RETURNS INT RETURN coalesce(missing?, 10)")
          sql("CREATE TEMPORARY FUNCTION captured_table_fn() RETURNS TABLE (m INT) " +
            "RETURN SELECT coalesce(missing?, 10)")
        }
        assert(!spark.sessionState.conf.contains(SQLConf.OPTIONAL_REFERENCES_ENABLED.key))
        checkError(
          exception = intercept[ParseException](sql("SELECT id? FROM captured_v")),
          condition = "PARSE_SYNTAX_ERROR",
          sqlState = "42601",
          parameters = Map("error" -> "'?'", "hint" -> ""))
        checkAnswer(sql("SELECT * FROM captured_v"), Row(1, null))
        checkAnswer(sql("SELECT captured_fn()"), Row(10))
        checkAnswer(sql("SELECT * FROM captured_table_fn()"), Row(10))

        val viewContext = ExpectedContext("VIEW", "captured_v", 14, 23, "captured_v")
        withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "false") {
          // The `?` of each body is a syntax error, which a view reports as such.
          checkError(
            exception = intercept[AnalysisException](sql("SELECT * FROM captured_v").collect()),
            condition = "PARSE_SYNTAX_ERROR",
            sqlState = Some("42601"),
            parameters = Map("error" -> "'?'", "hint" -> ""),
            queryContext = Array(viewContext))
          Seq(
            "SELECT captured_fn()" -> "captured_fn()",
            "SELECT * FROM captured_table_fn()" -> "captured_table_fn()"
          ).foreach { case (query, call) =>
            checkError(
              exception = intercept[AnalysisException](sql(query).collect()),
              condition = "PARSE_SYNTAX_ERROR",
              sqlState = Some("42601"),
              parameters = Map("error" -> "'?'", "hint" -> ""),
              queryContext = Array(ExpectedContext(fragment = call)))
          }
        }
      }
    }
  }

  test("SPARK-61494: the SQL source of a metric view rejects optional references") {
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      withTable("mv_source") {
        sql("CREATE TABLE mv_source USING parquet AS SELECT * FROM VALUES ('a', 1), ('a', 2) " +
          "AS t(region, count)")
        val yaml = MetricViewFactory.toYAML(MetricView(
          "0.1",
          SQLSource("SELECT region, count, missing? FROM mv_source"),
          None,
          Seq(
            MetricViewColumn("d", DimensionExpression("region"), 0),
            MetricViewColumn("m", MeasureExpression("sum(count)"), 1))))
        // The definition is resolved as a part of each query that reads the metric view, so a
        // missing reference could resolve differently for each reader.
        val e = intercept[AnalysisException] {
          sql(s"CREATE VIEW mv WITH METRICS LANGUAGE YAML AS $$$$\n$yaml\n$$$$")
        }
        checkError(
          exception = e,
          condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DDL",
          sqlState = Some("0A000"),
          parameters = Map("context" -> "METRIC VIEW"),
          queryContext = Array(ExpectedContext(fragment = "missing?", start = 22, stop = 29)))
        assert(!spark.catalog.tableExists("mv"))
      }
    }
  }

  test("SPARK-61494: optional references are not supported in the parameters of a SQL function") {
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      // The DEFAULT of a parameter is stored with the function, like the DEFAULT of a column. The
      // parameter list is parsed from its own text, so the context is relative to it.
      val sqlText = "CREATE TEMPORARY FUNCTION f(x INT DEFAULT a?) RETURNS INT RETURN x"
      checkError(
        exception = intercept[ParseException](sql(sqlText)),
        condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DDL",
        sqlState = "0A000",
        parameters = Map("context" -> "DEFAULT"),
        context = ExpectedContext(fragment = "a?", start = 14, stop = 15))
    }
  }
}
