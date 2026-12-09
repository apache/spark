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

import scala.collection.mutable.ArrayBuffer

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
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Tests of optional references (`x?`) that the golden file `optional-references.sql`, which covers
 * the queries, cannot express: a second analysis of the same unresolved plan, a query that only the
 * fixed-point analyzer resolves, errors whose context is relative to text that is parsed apart from
 * the statement, such as the parameter list of a SQL function and the source of a metric view,
 * names qualified with the session catalog, which the golden file runs against other catalogs in
 * some test modes, and a streaming query that runs twice.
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

  test("SPARK-61494: a HAVING name whose prefix is a column of the SELECT list is not optional") {
    // `s.y` first resolves to the column `y` of `s`, which is not grouped, so HAVING resolves the
    // name again against the SELECT list, where `s` is a struct without a field `y`. A field is
    // not optional, so the name fails with or without `?`. The single-pass resolver does not
    // resolve such a qualified name against the SELECT list, with or without `?`, so this runs
    // the fixed-point analyzer.
    withSQLConf(
      SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      val query = "SELECT named_struct('x', 1) AS s FROM VALUES (1, 2) AS s(k, y) GROUP BY k " +
        "HAVING s.y%s IS NULL"
      val conditions = Seq("?", "").map { marker =>
        intercept[AnalysisException](sql(query.format(marker)).collect()).getCondition
      }
      assert(conditions == Seq("FIELD_NOT_FOUND", "FIELD_NOT_FOUND"))
    }
  }

  test("SPARK-61494: the qualifier of an optional reference can include the namespace and " +
      "catalog") {
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      withTable("qualified_t") {
        sql("CREATE TABLE qualified_t (id INT) USING parquet")
        sql("INSERT INTO qualified_t VALUES (1)")
        checkAnswer(
          sql("SELECT qualified_t.missing? AS a, default.qualified_t.missing? AS b, " +
            "spark_catalog.default.qualified_t.missing? AS c FROM qualified_t"),
          Row(null, null, null))
        // A qualifier that matches no relation, a namespace or catalog without the table, and a
        // catalog and table without the namespace are not qualifiers, so these names fail as they
        // do without `?`, whether or not the column exists.
        Seq(
          "other.qualified_t.missing",
          "default.id",
          "default.missing",
          "spark_catalog.default.id",
          "spark_catalog.qualified_t.missing").foreach { name =>
          Seq(s"$name?", name).foreach { reference =>
            val e = intercept[AnalysisException](sql(s"SELECT $reference FROM qualified_t"))
            assert(e.getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION", e.getMessage)
            assert(e.getMessageParameters.get("objectName") == toSQLId(name), e.getMessage)
          }
        }
      }
    }
  }

  test("SPARK-61494: optional references in a streaming query") {
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      withTable("stream_source") {
        withTempDir { checkpoint =>
          sql("CREATE TABLE stream_source (id INT, value STRING) USING parquet")
          sql("INSERT INTO stream_source VALUES (1, 'one'), (2, 'two'), (3, 'three')")
          val written = ArrayBuffer.empty[Row]
          // The source has the columns `id` and `value`, but no column `deleted_at` or `archived`.
          // Each run analyzes the query again, and resumes from the checkpoint of the one before.
          def refresh(): Unit = {
            sql("SELECT id?, upper(value?) AS value, deleted_at? FROM STREAM(stream_source) " +
                "WHERE id? >= 2 AND archived? IS NULL")
              .writeStream
              .option("checkpointLocation", checkpoint.getCanonicalPath)
              .trigger(Trigger.AvailableNow())
              .foreachBatch((batch: DataFrame, _: Long) => {
                written ++= batch.collect()
                ()
              })
              .start()
              .awaitTermination()
          }
          refresh()
          assert(written.sortBy(_.getInt(0)).toSeq ==
            Seq(Row(2, "TWO", null), Row(3, "THREE", null)))
          sql("INSERT INTO stream_source VALUES (4, 'four')")
          refresh()
          assert(written.sortBy(_.getInt(0)).toSeq ==
            Seq(Row(2, "TWO", null), Row(3, "THREE", null), Row(4, "FOUR", null)))
        }
      }

      // An AUTO CDC flow modifies its target like a MERGE statement, so it rejects `?`.
      val autoCdc = "CREATE FLOW cdc_flow AS AUTO CDC INTO sink FROM STREAM(stream_source) " +
        "KEYS (id) APPLY AS DELETE WHEN deleted? = true SEQUENCE BY id"
      checkError(
        exception = intercept[ParseException](sql(autoCdc)),
        condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
        sqlState = "0A000",
        parameters = Map("context" -> "AUTO CDC"),
        context = ExpectedContext(
          fragment = "deleted?",
          start = autoCdc.indexOf("deleted?"),
          stop = autoCdc.indexOf("deleted?") + 7))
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
        assert(e.getCondition == "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DDL", e.getMessage)
        assert(e.getMessageParameters.get("context") == "METRIC VIEW", e.getMessage)
        assert(e.getQueryContext.map(_.fragment).toSeq == Seq("missing?"), e.getMessage)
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
