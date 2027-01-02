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

package org.apache.spark.sql.execution

import java.util.Locale

import org.apache.spark.SparkArithmeticException
import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.SchemaBinding
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.metricview.serde.{AssetSource, Column, DimensionExpression, MeasureExpression, MetricView, MetricViewFactory, SQLSource}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.LongType

class SimpleMetricViewSuite extends MetricViewSuite with SharedSparkSession

/**
 * A suite for testing metric view related functionality.
 */
abstract class MetricViewSuite extends QueryTest {
  import testImplicits._

  protected val testMetricViewName = "test_metric_view"
  protected val testTableName = "test_table"
  protected val testTableData = Seq(
    ("region_1", "product_1", 80, 5.0),
    ("region_1", "product_2", 70, 10.0),
    ("REGION_1", "product_3", 60, 15.0),
    ("REGION_1", "product_4", 50, 20.0),
    ("region_2", "product_1", 40, 25.0),
    ("region_2", "product_2", 30, 30.0),
    ("REGION_2", "product_3", 20, 35.0),
    ("REGION_2", "product_4", 10, 40.0)
  )
  protected val testMetricViewColumns = Seq(
    Column("region", DimensionExpression("region"), 0),
    Column("product", DimensionExpression("product"), 1),
    Column("region_upper", DimensionExpression("upper(region)"), 2),
    Column("count_sum", MeasureExpression("sum(count)"), 3),
    Column("price_avg", MeasureExpression("avg(price)"), 4)
  )

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    testTableData
      .toDF("region", "product", "count", "price")
      .write
      .saveAsTable(testTableName)
  }

  protected def createMetricView(
      metricViewName: String,
      metricViewDefinition: MetricView): Unit = {
    val yaml = MetricViewFactory.toYAML(metricViewDefinition)
    sql(s"""
        |CREATE VIEW $metricViewName
        |WITH METRICS
        |LANGUAGE YAML
        |AS
        |$$$$
        |$yaml
        |$$$$
        |""".stripMargin)
  }

  protected def withMetricView(
      viewName: String,
      metricViewDefinition: MetricView)(body: => Unit): Unit = {
    createMetricView(viewName, metricViewDefinition)
    withView(viewName) {
      body
    }
  }

  test("SPARK-60192: invalid metric view YAML version lists supported versions") {
    val exception = intercept[AnalysisException] {
      sql(
        """
          |CREATE VIEW invalid_version_metric_view
          |WITH METRICS
          |LANGUAGE YAML
          |AS $$ version: 1.1 $$
          |""".stripMargin)
    }

    checkError(
      exception = exception,
      condition = "INVALID_METRIC_VIEW_YAML",
      parameters = Map(
        "message" -> "Invalid YAML version: 1.1. Supported YAML versions: 0.1"))
  }

  test("metric view SQL source rejects a temporary variable read via an IDENTIFIER clause") {
    // A variable read via an IDENTIFIER clause in the metric-view SQL source is absent from the
    // analyzed plan, so it is captured during analysis and must be rejected for a persisted metric
    // view, unless `spark.sql.legacy.allowSessionVariableInPersistedView` is enabled.
    val metricView = MetricView(
      "0.1",
      SQLSource("SELECT region, count FROM IDENTIFIER(mv_ident_source)"),
      None,
      Seq(
        Column("region", DimensionExpression("region"), 0),
        Column("count_sum", MeasureExpression("sum(count)"), 1)))
    sql(s"DECLARE OR REPLACE VARIABLE mv_ident_source STRING DEFAULT '$testTableName'")
    try {
      val ex = intercept[AnalysisException] {
        createMetricView("mv_ident_metric_view", metricView)
      }
      assert(ex.getCondition == "INVALID_TEMP_OBJ_REFERENCE")

      // With the legacy flag enabled, creation is allowed (the flag does not persist the variable).
      withSQLConf(SQLConf.VARIABLES_UNDER_IDENTIFIER_IN_VIEW.key -> "true") {
        withView("mv_ident_metric_view") {
          createMetricView("mv_ident_metric_view", metricView)
        }
      }
    } finally {
      sql("DROP TEMPORARY VARIABLE mv_ident_source")
    }
  }

  test("metric view creation preserves configured analyzer routing under forced single-pass") {
    // `MetricViewPlaceholder` is explicitly unsupported by the single-pass resolver. Metric-view
    // creation analyzes the source through `executeAndCheckReferredTempVariablesUnderIdentifier`,
    // which must route through HybridAnalyzer when single-pass is forced on so that incompatibility
    // surfaces, rather than silently analyzing through fixed-point.
    val metricView = MetricView(
      "0.1",
      SQLSource("SELECT region, count FROM test_table"),
      None,
      Seq(
        Column("region", DimensionExpression("region"), 0),
        Column("count_sum", MeasureExpression("sum(count)"), 1)))
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
      intercept[Exception] {
        createMetricView("mv_single_pass_view", metricView)
      }
    }
  }

  test("test source type") {
    val sources = Seq(
      AssetSource(testTableName),
      SQLSource("SELECT * FROM test_table")
    )
    sources.foreach { source =>
      val metricView = MetricView("0.1", source, None, testMetricViewColumns)
      withMetricView(testMetricViewName, metricView) {
        checkAnswer(
          sql("SELECT measure(count_sum), measure(price_avg) FROM test_metric_view"),
          sql("SELECT sum(count), avg(price) FROM test_table")
        )
        checkAnswer(
          sql("SELECT measure(count_sum), measure(price_avg) " +
            "FROM test_metric_view WHERE region_upper = 'REGION_1'"),
          sql("SELECT sum(count), avg(price) FROM test_table WHERE upper(region) = 'REGION_1'")
        )
      }
    }
  }

  test("metric view resolves its source in the namespace it was created in") {
    val assetSource = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    val sqlSource = MetricView(
      "0.1", SQLSource(s"SELECT * FROM $testTableName"), None, testMetricViewColumns)
    withMetricView("mv_asset_source", assetSource) {
      withMetricView("mv_sql_source", sqlSource) {
        withDatabase("other_db", "empty_db") {
          sql("CREATE DATABASE other_db")
          sql("CREATE DATABASE empty_db")
          sql(s"CREATE TABLE other_db.$testTableName USING parquet AS " +
            "SELECT 'region_9' AS region, 'product_9' AS product, 1000 AS count, 1.0 AS price")
          val expected = sql(s"SELECT sum(count) FROM default.$testTableName")
          // A table with the same name in the current namespace, and no such table at all.
          Seq("other_db", "empty_db").foreach { db =>
            activateDatabase(db) {
              checkAnswer(sql("SELECT measure(count_sum) FROM default.mv_asset_source"), expected)
              checkAnswer(sql("SELECT measure(count_sum) FROM default.mv_sql_source"), expected)
            }
          }
        }
      }
    }
  }

  test("metric view source does not resolve to a temporary view") {
    val metricView = MetricView("0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      withTempView(testTableName) {
        sql(s"CREATE TEMPORARY VIEW $testTableName AS " +
          "SELECT 'region_9' AS region, 'product_9' AS product, 1000 AS count, 1.0 AS price")
        checkAnswer(
          sql(s"SELECT measure(count_sum) FROM $testMetricViewName"),
          sql(s"SELECT sum(count) FROM default.$testTableName"))
      }
    }
  }

  test("metric view source is analyzed with the configs captured at creation") {
    // `PRODUCT` only resolves case-insensitively, the default at creation, and the hour is 0 only
    // in the UTC session time zone captured at creation.
    val metricView = MetricView(
      "0.1", AssetSource(testTableName),
      Some("PRODUCT = 'product_1' AND hour(TIMESTAMP '2024-01-01 00:00:00 UTC') = 0"),
      testMetricViewColumns)
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      createMetricView(testMetricViewName, metricView)
    }
    withView(testMetricViewName) {
      val query = s"SELECT measure(count_sum) FROM $testMetricViewName"
      val expected = sql(s"SELECT sum(count) FROM $testTableName WHERE product = 'product_1'")
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          checkAnswer(sql(query), expected)
          withSQLConf(SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "true") {
            val e = intercept[AnalysisException](sql(query))
            assert(e.getCondition === "UNRESOLVED_COLUMN.WITH_SUGGESTION")
          }
        }
        withSQLConf(SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "true") {
          checkAnswer(sql(query), Row(null))
        }
      }
    }
  }

  gridTest("SPARK-63014: missing definition columns follow ordinary view resolution")(
    Seq("dimension", "dimension predicate", "filter", "measure", "SQL source")) { scenario =>
    withSQLConf(
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "true") {
      withTable("mv_schema_source") {
        withView("mv_schema_metrics", "mv_schema_ordinary") {
          sql("CREATE TABLE mv_schema_source USING parquet AS SELECT * FROM VALUES " +
            "(1, 10, 1), (1, 20, 1), (2, 40, 1) AS t(id, v, gate)")
          val source = if (scenario == "SQL source") {
            SQLSource("SELECT id, v, gate FROM mv_schema_source")
          } else {
            AssetSource("mv_schema_source")
          }
          val filter = if (scenario == "filter") Some("gate > 0") else None
          createMetricView("mv_schema_metrics", MetricView("0.1", source, filter, Seq(
            Column("id", DimensionExpression("id"), 0),
            Column("total", MeasureExpression("sum(v)"), 1))))
          val ordinarySource = if (scenario == "SQL source") {
            "(SELECT id, v, gate FROM mv_schema_source) s"
          } else {
            "mv_schema_source"
          }
          val ordinaryFilter = filter.map(" WHERE " + _).getOrElse("")
          sql("CREATE VIEW mv_schema_ordinary WITH SCHEMA BINDING AS SELECT id, v FROM " +
            ordinarySource + ordinaryFilter)
          val missing = scenario match {
            case "filter" => "gate"
            case "measure" => "v"
            case _ => "id"
          }
          sql("DROP TABLE mv_schema_source")
          val columns = Seq("id", "v", "gate").map { name =>
            if (name == missing) s"other_$name" else name
          }.mkString(", ")
          sql("CREATE TABLE mv_schema_source USING parquet AS SELECT * FROM VALUES " +
            s"(1, 10, 1), (1, 20, 1), (2, 40, 1) AS t($columns)")
          val predicate = if (scenario == "dimension predicate") " WHERE id = o.id" else ""
          val expected = intercept[AnalysisException] {
            sql(s"SELECT o.$missing, (SELECT sum(v) FROM mv_schema_ordinary$predicate) " +
              s"FROM VALUES (1), (2) AS o($missing)").collect()
          }
          assert(expected.getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION")
          val actual = intercept[AnalysisException] {
            sql(s"SELECT o.$missing, (SELECT MEASURE(total) " +
              s"FROM mv_schema_metrics$predicate) FROM VALUES (1), (2) AS o($missing)")
              .collect()
          }
          assert(actual.getCondition == expected.getCondition)
        }
      }
    }
  }

  gridTest("SPARK-63014: schema binding rejects unsafe output type changes")(
    for {
      ansi <- Seq(false, true)
      scenario <- Seq("dimension", "measure", "measure string", "dimension overflow",
        "measure overflow")
    } yield (ansi, scenario)) { case (ansi, scenario) =>
    withSQLConf(
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.LEGACY_LOOSE_UPCAST.key -> "false",
      SQLConf.ANSI_ENABLED.key -> ansi.toString) {
      withTable("mv_schema_source") {
        withView("mv_schema_metrics", "mv_schema_ordinary") {
          sql("CREATE TABLE mv_schema_source USING parquet AS SELECT * FROM VALUES " +
            "(1, 10), (1, 2), (2, 40) AS t(id, v)")
          createMetricView("mv_schema_metrics", MetricView(
            "0.1", AssetSource("mv_schema_source"), None, Seq(
              Column("id", DimensionExpression("id"), 0),
              Column("total", MeasureExpression("max(v)"), 1))))
          val metadata = spark.sessionState.catalog
            .getTableMetadata(TableIdentifier("mv_schema_metrics"))
          assert(metadata.viewSchemaMode == SchemaBinding)
          val dimensionChange = scenario == "dimension" || scenario == "dimension overflow"
          val definition = if (dimensionChange) {
            "SELECT id, v FROM mv_schema_source"
          } else {
            "SELECT id, max(v) AS total FROM mv_schema_source GROUP BY id"
          }
          sql("CREATE VIEW mv_schema_ordinary WITH SCHEMA BINDING AS " + definition)
          sql("DROP TABLE mv_schema_source")
          val values = scenario match {
            case "dimension" => "(1L, 10), (1L, 2), (2L, 40)"
            case "measure" => "(1, 10L), (1, 2L), (2, 40L)"
            case "measure string" => "(1, '10'), (1, '2'), (2, '40')"
            case "dimension overflow" => "(2147483648L, 10)"
            case "measure overflow" => "(1, 2147483648L)"
          }
          sql("CREATE TABLE mv_schema_source USING parquet AS SELECT * FROM VALUES " +
            values + " AS t(id, v)")
          val ordinaryQuery = if (dimensionChange) {
            "SELECT id, max(v) AS total FROM mv_schema_ordinary GROUP BY id"
          } else {
            "SELECT id, total FROM mv_schema_ordinary"
          }
          val expected = intercept[AnalysisException] {
            sql(ordinaryQuery).queryExecution.analyzed
          }
          assert(expected.getCondition == "CANNOT_UP_CAST_DATATYPE")
          val actual = intercept[AnalysisException] {
            sql("SELECT id, MEASURE(total) AS total FROM mv_schema_metrics GROUP BY id")
              .queryExecution.analyzed
          }
          assert(actual.getCondition == expected.getCondition)
          assert(actual.getMessageParameters.get("sourceType") ==
            expected.getMessageParameters.get("sourceType"))
          assert(actual.getMessageParameters.get("targetType") == "\"INT\"")
          assert(spark.sessionState.catalog
            .getTableMetadata(TableIdentifier("mv_schema_metrics")) == metadata)
        }
      }
    }
  }

  gridTest("SPARK-63014: schema binding accepts safe output type changes")(
    for {
      ansi <- Seq(false, true)
      scenario <- Seq("dimension", "measure")
    } yield (ansi, scenario)) { case (ansi, scenario) =>
    withSQLConf(
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "true",
      SQLConf.ANSI_ENABLED.key -> ansi.toString) {
      withTable("mv_schema_source") {
        withView("mv_schema_metrics", "mv_schema_ordinary") {
          sql("CREATE TABLE mv_schema_source USING parquet AS SELECT * FROM VALUES " +
            "(1L, 10L), (1L, 2L), (2L, 40L) AS t(id, v)")
          createMetricView("mv_schema_metrics", MetricView(
            "0.1", AssetSource("mv_schema_source"), None, Seq(
              Column("id", DimensionExpression("id"), 0),
              Column("total", MeasureExpression("max(v)"), 1))))
          val metadata = spark.sessionState.catalog
            .getTableMetadata(TableIdentifier("mv_schema_metrics"))
          assert(metadata.viewSchemaMode == SchemaBinding)
          val definition = if (scenario == "dimension") {
            "SELECT id, v FROM mv_schema_source"
          } else {
            "SELECT id, max(v) AS total FROM mv_schema_source GROUP BY id"
          }
          sql("CREATE VIEW mv_schema_ordinary WITH SCHEMA BINDING AS " + definition)
          val query = "SELECT id, MEASURE(total) AS total FROM mv_schema_metrics GROUP BY id"
          val storedSchema = sql(query).schema
          sql("DROP TABLE mv_schema_source")
          val values = if (scenario == "dimension") {
            "(1, 10L), (1, 2L), (2, 40L)"
          } else {
            "(1L, 10), (1L, 2), (2L, 40)"
          }
          sql("CREATE TABLE mv_schema_source USING parquet AS SELECT * FROM VALUES " +
            values + " AS t(id, v)")
          val expected = if (scenario == "dimension") {
            sql("SELECT id, max(v) AS total FROM mv_schema_ordinary GROUP BY id")
          } else {
            sql("SELECT id, total FROM mv_schema_ordinary")
          }
          val actual = sql(query)
          assert(actual.schema == storedSchema)
          assert(actual.schema.map(_.dataType) == Seq(LongType, LongType))
          assert(actual.schema.map(f => (f.name, f.dataType, f.nullable)) ==
            expected.schema.map(f => (f.name, f.dataType, f.nullable)))
          val rows = Seq(Row(1L, 10L), Row(2L, 40L))
          checkAnswer(expected, rows)
          checkAnswer(actual, rows)
          val correlated = "FROM VALUES (1L), (2L) AS o(id)"
          checkAnswer(
            sql("SELECT o.id, (SELECT MEASURE(total) FROM mv_schema_metrics metrics " +
              s"WHERE metrics.id = o.id) AS total $correlated"),
            sql("SELECT o.id, (SELECT max(v) FROM mv_schema_source source " +
              s"WHERE source.id = o.id) AS total $correlated"))
          assert(spark.sessionState.catalog
            .getTableMetadata(TableIdentifier("mv_schema_metrics")) == metadata)
        }
      }
    }
  }

  gridTest("SPARK-63014: safe binding casts use the ordinary view time zone")(
    for {
      useCurrent <- Seq(false, true)
      scenario <- Seq("dimension", "measure")
    } yield (useCurrent, scenario)) { case (useCurrent, scenario) =>
    withSQLConf(
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      withTable("mv_schema_source") {
        withView("mv_schema_metrics", "mv_schema_ordinary") {
          val initial = if (scenario == "dimension") {
            "TIMESTAMP '2020-01-01 00:00:00' AS id, 10 AS v"
          } else {
            "1 AS id, TIMESTAMP '2020-01-01 00:00:00' AS v"
          }
          sql("CREATE TABLE mv_schema_source USING parquet AS SELECT " + initial)
          createMetricView("mv_schema_metrics", MetricView(
            "0.1", AssetSource("mv_schema_source"), None, Seq(
              Column("key", DimensionExpression("id"), 0),
              Column("last", MeasureExpression("max(v)"), 1))))
          val definition = if (scenario == "measure") {
            "SELECT max(v) AS last FROM mv_schema_source"
          } else {
            "SELECT id AS key FROM mv_schema_source"
          }
          sql("CREATE VIEW mv_schema_ordinary WITH SCHEMA BINDING AS " + definition)
          sql("DROP TABLE mv_schema_source")
          withSQLConf(
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
            SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> useCurrent.toString) {
            val replacement = if (scenario == "dimension") {
              "DATE '2020-01-01' AS id, 10 AS v"
            } else {
              "1 AS id, DATE '2020-01-01' AS v"
            }
            sql("CREATE TABLE mv_schema_source USING parquet AS SELECT " + replacement)
            val (ordinaryQuery, metricQuery) = if (scenario == "measure") {
              "SELECT unix_timestamp(last) AS result FROM mv_schema_ordinary" ->
                "SELECT unix_timestamp(MEASURE(last)) AS result FROM mv_schema_metrics"
            } else {
              "SELECT unix_timestamp(key) AS result FROM mv_schema_ordinary GROUP BY key" ->
                "SELECT unix_timestamp(key) AS result FROM mv_schema_metrics GROUP BY key"
            }
            val expected = sql(ordinaryQuery)
            checkAnswer(expected, Row(if (useCurrent) 1577865600L else 1577836800L))
            checkAnswer(sql(metricQuery), expected)
          }
        }
      }
    }
  }

  gridTest("SPARK-63014: dimension expressions use the ordinary view time zone")(
    Seq(false, true)) { useCurrent =>
    withSQLConf(
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      withTable("mv_schema_source") {
        withView("mv_schema_metrics", "mv_schema_ordinary") {
          sql("CREATE TABLE mv_schema_source USING parquet AS SELECT * FROM VALUES " +
            "(TIMESTAMP '2020-01-01 00:00:00'), (TIMESTAMP '2020-01-02 00:00:00') AS t(ts)")
          createMetricView("mv_schema_metrics", MetricView(
            "0.1", AssetSource("mv_schema_source"), None, Seq(
              Column("h", DimensionExpression("hour(ts)"), 0),
              Column("total", MeasureExpression("count(*)"), 1))))
          sql("CREATE VIEW mv_schema_ordinary WITH SCHEMA BINDING AS " +
            "SELECT hour(ts) AS h, count(*) AS total FROM mv_schema_source GROUP BY hour(ts)")
          withSQLConf(
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
            SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> useCurrent.toString) {
            val expected = sql("SELECT h, total FROM mv_schema_ordinary")
            checkAnswer(expected, Row(if (useCurrent) 16 else 0, 2L))
            checkAnswer(
              sql("SELECT h, MEASURE(total) FROM mv_schema_metrics GROUP BY h"), expected)
          }
        }
      }
    }
  }

  gridTest("SPARK-63014: measure expressions use the ordinary view ANSI mode")(
    Seq(false, true)) { useCurrent =>
    withSQLConf(
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("mv_schema_source") {
        withView("mv_schema_metrics", "mv_schema_ordinary") {
          sql("CREATE TABLE mv_schema_source USING parquet AS SELECT * FROM VALUES " +
            "(9223372036854775807L), (1L) AS t(v)")
          createMetricView("mv_schema_metrics", MetricView(
            "0.1", AssetSource("mv_schema_source"), None,
            Seq(Column("total", MeasureExpression("sum(v)"), 0))))
          sql("CREATE VIEW mv_schema_ordinary WITH SCHEMA BINDING AS " +
            "SELECT sum(v) AS total FROM mv_schema_source")
          withSQLConf(
            SQLConf.ANSI_ENABLED.key -> "false",
            SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> useCurrent.toString) {
            Seq("SELECT total FROM mv_schema_ordinary",
              "SELECT MEASURE(total) FROM mv_schema_metrics").foreach { query =>
              if (useCurrent) {
                checkAnswer(sql(query), Row(Long.MinValue))
              } else {
                val e = intercept[SparkArithmeticException] {
                  sql(query).collect()
                }
                assert(e.getCondition == "ARITHMETIC_OVERFLOW")
              }
            }
          }
        }
      }
    }
  }

  gridTest("SPARK-63014: definition and reader arithmetic keep separate ANSI modes")(
    Seq(false, true)) { storedAnsi =>
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.ANSI_ENABLED.key -> storedAnsi.toString) {
      withTable("mv_scope_source") {
        withView("mv_scope_metrics") {
          sql("CREATE TABLE mv_scope_source USING parquet AS SELECT * FROM VALUES " +
            "(1, 9223372036854775807L), (2, 1L) AS t(k, v)")
          createMetricView("mv_scope_metrics", MetricView(
            "0.1", AssetSource("mv_scope_source"), None, Seq(
              Column("key", DimensionExpression("k"), 0),
              Column("total", MeasureExpression("sum(v)"), 1))))
          withSQLConf(SQLConf.ANSI_ENABLED.key -> (!storedAnsi).toString) {
            Seq(
              "SELECT MEASURE(total) FROM mv_scope_metrics" -> storedAnsi,
              "SELECT MEASURE(total) + 1L FROM mv_scope_metrics WHERE key = 1" ->
                !storedAnsi).foreach { case (query, shouldOverflow) =>
              if (shouldOverflow) {
                val e = intercept[SparkArithmeticException](sql(query).collect())
                assert(e.getCondition == "ARITHMETIC_OVERFLOW")
              } else {
                checkAnswer(sql(query), Row(Long.MinValue))
              }
            }
          }
        }
      }
    }
  }

  gridTest("SPARK-63014: missing definitions cannot capture reader variables")(
    Seq("dimension", "measure")) { scenario =>
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "true",
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("mv_scope_source") {
        withView("mv_scope_metrics", "mv_scope_wrapper") {
          sql("CREATE TABLE mv_scope_source USING parquet AS SELECT * FROM VALUES " +
            "(1L, 10L), (2L, 20L) AS t(k, mv_scope_missing)")
          val dimension = if (scenario == "dimension") "mv_scope_missing" else "k"
          val measure = if (scenario == "measure") "sum(mv_scope_missing)" else "sum(k)"
          createMetricView("mv_scope_metrics", MetricView(
            "0.1", AssetSource("mv_scope_source"), None, Seq(
              Column("key", DimensionExpression(dimension), 0),
              Column("total", MeasureExpression(measure), 1))))
          sql("CREATE VIEW mv_scope_wrapper AS " +
            "SELECT key, MEASURE(total) AS total FROM mv_scope_metrics GROUP BY key")
          sql("DROP TABLE mv_scope_source")
          sql("CREATE TABLE mv_scope_source USING parquet AS SELECT * FROM VALUES " +
            "(1L, 10L), (2L, 20L) AS t(k, other_v)")
          sql("DECLARE VARIABLE mv_scope_missing BIGINT DEFAULT 7")
          try {
            val outer = "VALUES (1L), (2L) AS o(mv_scope_missing)"
            val read = "SELECT MEASURE(total) AS total FROM mv_scope_metrics"
            Seq(
              read,
              "SELECT * FROM mv_scope_wrapper",
              s"SELECT o.mv_scope_missing, ($read) FROM $outer",
              s"SELECT * FROM $outer, LATERAL ($read)",
              s"SELECT * FROM $outer WHERE EXISTS ($read)",
              s"SELECT * FROM $outer WHERE o.mv_scope_missing IN ($read)").foreach { query =>
              val e = intercept[AnalysisException](sql(query).collect())
              assert(e.getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION")
              assert(e.getMessageParameters.get("objectName") == "`mv_scope_missing`")
            }
          } finally {
            sql("DROP TEMPORARY VARIABLE mv_scope_missing")
          }
        }
      }
    }
  }

  gridTest("SPARK-63014: wrapper views retain temporary dependency and variable rules")(
    Seq("dimension", "measure")) { scenario =>
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.VARIABLES_UNDER_IDENTIFIER_IN_VIEW.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("mv_scope_source") {
        withView("mv_scope_metrics", "mv_scope_wrapper") {
          withUserDefinedFunction("mv_scope_identity" -> true) {
            spark.udf.register("mv_scope_identity", (x: Long) => x)
            sql("CREATE TABLE mv_scope_source USING parquet AS SELECT * FROM VALUES " +
              "(1L, 10L), (2L, 20L) AS t(k, v)")
            val dimension = if (scenario == "dimension") "mv_scope_identity(k)" else "k"
            val measure = if (scenario == "measure") "sum(mv_scope_identity(v))" else "sum(v)"
            createMetricView("mv_scope_metrics", MetricView(
              "0.1", AssetSource("mv_scope_source"), None, Seq(
                Column("key", DimensionExpression(dimension), 0),
                Column("total", MeasureExpression(measure), 1))))
            checkError(
              exception = intercept[AnalysisException] {
                sql("CREATE VIEW mv_scope_wrapper AS " +
                  "SELECT key, MEASURE(total) AS total " +
                  "FROM mv_scope_metrics GROUP BY key")
              },
              condition = "INVALID_TEMP_OBJ_REFERENCE",
              parameters = Map(
                "obj" -> "VIEW",
                "objName" -> s"`$SESSION_CATALOG_NAME`.`default`.`mv_scope_wrapper`",
                "tempObj" -> "FUNCTION",
                "tempObjName" -> "`mv_scope_identity`"))
            sql("DECLARE VARIABLE mv_scope_increment BIGINT DEFAULT 7")
            try {
              withTempView("mv_scope_temp_wrapper") {
                sql("CREATE TEMPORARY VIEW mv_scope_temp_wrapper AS " +
                  "SELECT key, MEASURE(total) + mv_scope_increment AS total " +
                  "FROM mv_scope_metrics WHERE key = 2 GROUP BY key")
                checkAnswer(sql("SELECT * FROM mv_scope_temp_wrapper"), Row(2L, 27L))
              }
            } finally {
              sql("DROP TEMPORARY VARIABLE mv_scope_increment")
            }
          }
        }
      }
    }
  }

  gridTest("SPARK-63014: SQL functions retain definition scope across aggregate expansion")(
    Seq("mv_scope_step(sum(v))", "sum(mv_scope_step(v))")) { measure =>
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.APPLY_SESSION_CONF_OVERRIDES_TO_FUNCTION_RESOLUTION.key -> "true",
      SQLConf.ANSI_ENABLED.key -> "false") {
      withTable("mv_scope_source") {
        withView("mv_scope_metrics") {
          withUserDefinedFunction("mv_scope_step" -> true) {
            sql("CREATE TEMPORARY FUNCTION mv_scope_step(x BIGINT) " +
              "RETURNS BIGINT RETURN x + 1L")
            sql("CREATE TABLE mv_scope_source USING parquet AS SELECT * FROM VALUES " +
              "(1L, 9223372036854775807L), (2L, 1L) AS t(k, v)")
            createMetricView("mv_scope_metrics", MetricView(
              "0.1", AssetSource("mv_scope_source"), None, Seq(
                Column("key", DimensionExpression("mv_scope_step(k)"), 0),
                Column("total", MeasureExpression(measure), 1))))
            withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
              val expected = if (measure.startsWith("mv_scope_step")) {
                Long.MinValue + 1
              } else {
                Long.MinValue + 2
              }
              checkAnswer(sql("SELECT MEASURE(total) FROM mv_scope_metrics"), Row(expected))
              checkAnswer(
                sql("SELECT key, MEASURE(total) FROM mv_scope_metrics GROUP BY key"),
                Seq(Row(2L, Long.MinValue), Row(3L, 2L)))
            }
          }
        }
      }
    }
  }

  gridTest("SPARK-63014: deferred SQL functions retain definition configuration overrides")(
    Seq(false, true)) { applyOverrides =>
    val shadow = SQLConf.LEGACY_ALLOW_UDF_PARAMETER_TO_SHADOW_PARAMETERLESS_FUNCTION.key
    val overrides = SQLConf.APPLY_SESSION_CONF_OVERRIDES_TO_FUNCTION_RESOLUTION.key
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
      SQLConf.ANSI_ENABLED.key -> "true",
      shadow -> "false",
      overrides -> "true") {
      withView("mv_scope_metrics") {
        withUserDefinedFunction("mv_scope_date" -> true) {
          sql("CREATE TEMPORARY FUNCTION mv_scope_date(`current_date` DATE) " +
            "RETURNS DATE RETURN `current_date`")
          withSQLConf(shadow -> "true", overrides -> applyOverrides.toString) {
            createMetricView("mv_scope_metrics", MetricView(
              "0.1", AssetSource(testTableName), None, Seq(
                Column("key", DimensionExpression("region"), 0),
                Column("total", MeasureExpression(
                  "max(mv_scope_date(DATE '2000-01-01'))"), 1))))
            spark.conf.unset(shadow)
            spark.conf.unset(overrides)
            val expected = if (applyOverrides) "DATE '2000-01-01'" else "current_date()"
            checkAnswer(
              sql("SELECT MEASURE(total) FROM mv_scope_metrics"), sql(s"SELECT $expected"))
          }
        }
      }
    }
  }

  test("SPARK-63014: reader grouping SQL functions retain their invocation context") {
    val shadow = SQLConf.LEGACY_ALLOW_UDF_PARAMETER_TO_SHADOW_PARAMETERLESS_FUNCTION.key
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.APPLY_SESSION_CONF_OVERRIDES_TO_FUNCTION_RESOLUTION.key -> "true",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
      SQLConf.ANSI_ENABLED.key -> "true",
      shadow -> "false") {
      withTable("mv_group_source") {
        withView("mv_group_metrics") {
          withUserDefinedFunction("mv_group_date" -> true) {
            sql("CREATE TEMPORARY FUNCTION mv_group_date(`current_date` DATE) " +
              "RETURNS DATE RETURN `current_date`")
            sql("CREATE TABLE mv_group_source USING parquet AS SELECT * FROM VALUES " +
              "(DATE '2000-01-01', 1L), (DATE '2001-01-01', 2L) AS t(k, v)")
            withSQLConf(shadow -> "true") {
              createMetricView("mv_group_metrics", MetricView(
                "0.1", AssetSource("mv_group_source"), None, Seq(
                  Column("key", DimensionExpression("k"), 0),
                  Column("total", MeasureExpression("sum(v)"), 1))))
              spark.conf.unset(shadow)
              val expected = sql("SELECT mv_group_date(k), sum(v) FROM mv_group_source " +
                "GROUP BY mv_group_date(k)")
              checkAnswer(expected, sql("SELECT current_date(), 3L"))
              checkAnswer(
                sql("SELECT mv_group_date(key), MEASURE(total) AS total FROM mv_group_metrics " +
                  "GROUP BY mv_group_date(key)"), expected)
            }
          }
        }
      }
    }
  }

  gridTest("SPARK-63014: nondeterministic reader grouping shares selected expressions")(
    Seq(false, true)) { groupByOrdinal =>
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.GROUP_BY_ORDINAL.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("mv_group_source") {
        withView("mv_group_metrics") {
          // A single input partition keeps the seeded random buckets stable.
          sql("CREATE TABLE mv_group_source USING parquet AS " +
            "SELECT id AS k, id AS v FROM range(0, 100, 1, 1)")
          createMetricView("mv_group_metrics", MetricView(
            "0.1", AssetSource("mv_group_source"), None, Seq(
              Column("key", DimensionExpression("k"), 0),
              Column("total", MeasureExpression("sum(v)"), 1))))
          val bucket = "CAST(rand(7) * 2 AS INT)"
          val grouping = if (groupByOrdinal) "1" else bucket
          val ordinary = sql(s"SELECT $bucket AS bucket, $bucket AS duplicate_bucket, " +
            s"sum(v) AS total FROM mv_group_source GROUP BY $grouping")
          checkAnswer(ordinary, Seq(Row(0, 0, 2249L), Row(1, 1, 2701L)))
          checkAnswer(
            sql(s"SELECT $bucket AS bucket, $bucket AS duplicate_bucket, " +
              s"MEASURE(total) AS total FROM mv_group_metrics GROUP BY $grouping"),
            ordinary)
        }
      }
    }
  }

  gridTest("SPARK-63014: definition expansion retains time-window child plans")(
    Seq("dimension", "measure")) { scenario =>
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
      SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("mv_scope_source") {
        withView("mv_scope_metrics") {
          sql("CREATE TABLE mv_scope_source USING parquet AS SELECT * FROM VALUES " +
            "(TIMESTAMP '2020-01-01 00:10:00', 1L), " +
            "(TIMESTAMP '2020-01-01 00:20:00', 2L) AS t(ts, v)")
          val dimension = if (scenario == "dimension") "window(ts, '1 hour')" else "hour(ts)"
          val measure = if (scenario == "measure") "max(window(ts, '1 hour').start)" else "sum(v)"
          createMetricView("mv_scope_metrics", MetricView(
            "0.1", AssetSource("mv_scope_source"), None, Seq(
              Column("key", DimensionExpression(dimension), 0),
              Column("total", MeasureExpression(measure), 1))))
          if (scenario == "dimension") {
            checkAnswer(
              sql("SELECT key, MEASURE(total) FROM mv_scope_metrics GROUP BY key"),
              sql("SELECT window(ts, '1 hour'), sum(v) FROM mv_scope_source " +
                "GROUP BY window(ts, '1 hour')"))
          } else {
            checkAnswer(
              sql("SELECT MEASURE(total) FROM mv_scope_metrics"),
              sql("SELECT TIMESTAMP '2020-01-01 00:00:00'"))
          }
        }
      }
    }
  }

  gridTest("SPARK-63014: definition functions resolve in the enclosing view's namespace")(
    Seq("dimension", "measure")) { scenario =>
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true") {
      withDatabase("mv_scope_db1", "mv_scope_db2") {
        Seq("mv_scope_db1" -> 100, "mv_scope_db2" -> 200).foreach { case (db, increment) =>
          sql(s"CREATE DATABASE $db")
          sql(s"CREATE FUNCTION $db.mv_scope_add(x BIGINT) RETURNS BIGINT RETURN x + $increment")
        }
        sql("CREATE TABLE mv_scope_db1.source USING parquet AS " +
          "SELECT * FROM VALUES (1L, 10L), (2L, 20L) AS t(k, v)")
        val dimension = if (scenario == "dimension") "mv_scope_add(k)" else "k"
        val measure = if (scenario == "measure") "mv_scope_add(sum(v))" else "sum(v)"
        try {
          sql("USE mv_scope_db1")
          createMetricView("metrics", MetricView("0.1", AssetSource("source"), None, Seq(
            Column("key", DimensionExpression(dimension), 0),
            Column("total", MeasureExpression(measure), 1))))
          sql("CREATE VIEW wrapper AS " +
            "SELECT key, MEASURE(total) AS total FROM metrics GROUP BY key")
          sql("USE mv_scope_db2")
          val expected = if (scenario == "dimension") {
            Seq(Row(101L, 10L), Row(102L, 20L))
          } else {
            Seq(Row(1L, 110L), Row(2L, 120L))
          }
          checkAnswer(sql("SELECT * FROM mv_scope_db1.wrapper"), expected)
        } finally {
          sql("USE default")
        }
      }
    }
  }

  gridTest("SPARK-63014: analytic measures keep their window operators")(
    Seq(
      "sum(sum(v)) OVER ()",
      "sum(sum(v)) OVER (ORDER BY sum(v) ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
      "sum(v) / sum(sum(v)) OVER ()",
      "sum(sum(v)) OVER () + row_number() OVER (ORDER BY sum(v) DESC)")) { measure =>
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("mv_scope_source") {
        withView("mv_scope_metrics") {
          sql("CREATE TABLE mv_scope_source USING parquet AS SELECT * FROM VALUES " +
            "(1L, 10L), (2L, 20L), (2L, 30L) AS t(k, v)")
          createMetricView("mv_scope_metrics", MetricView(
            "0.1", AssetSource("mv_scope_source"), None, Seq(
              Column("key", DimensionExpression("k"), 0),
              Column("total", MeasureExpression(measure), 1),
              Column("plain", MeasureExpression("sum(v)"), 2))))
          Seq("k", "k + 1").foreach { grouping =>
            val metricGrouping = grouping.replace("k", "key")
            checkAnswer(
              sql(s"SELECT $metricGrouping, MEASURE(total), MEASURE(total) + 1, MEASURE(plain) " +
                s"FROM mv_scope_metrics GROUP BY $metricGrouping"),
              sql(s"SELECT $grouping, $measure, $measure + 1, sum(v) " +
                s"FROM mv_scope_source GROUP BY $grouping"))
          }
          checkAnswer(
            sql("SELECT MEASURE(total) FROM mv_scope_metrics"),
            sql(s"SELECT $measure FROM mv_scope_source"))
        }
      }
    }
  }

  gridTest("SPARK-63014: unrelated source columns preserve the stored output")(
    for {
      sqlSource <- Seq(false, true)
      addColumn <- Seq(false, true)
    } yield (sqlSource, addColumn)) { case (sqlSource, addColumn) =>
    withSQLConf(
      SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
      SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true") {
      withTable("mv_schema_source") {
        withView("mv_schema_metrics", "mv_schema_ordinary") {
          sql("CREATE TABLE mv_schema_source USING parquet AS SELECT * FROM VALUES " +
            "(1, 10, 1), (1, 2, 1), (2, 40, 1) AS t(id, v, gate)")
          val source = if (sqlSource) {
            SQLSource("SELECT * FROM mv_schema_source")
          } else {
            AssetSource("mv_schema_source")
          }
          createMetricView("mv_schema_metrics", MetricView("0.1", source, None, Seq(
            Column("id", DimensionExpression("id"), 0),
            Column("total", MeasureExpression("max(v)"), 1))))
          val ordinarySource = if (sqlSource) {
            "(SELECT * FROM mv_schema_source) s"
          } else {
            "mv_schema_source"
          }
          sql("CREATE VIEW mv_schema_ordinary WITH SCHEMA BINDING AS SELECT id, v FROM " +
            ordinarySource)
          sql("DROP TABLE mv_schema_source")
          val query = if (addColumn) {
            "SELECT * FROM VALUES (1, 10, 1, 99), (1, 2, 1, 99), (2, 40, 1, 99) " +
              "AS t(id, v, gate, extra)"
          } else {
            "SELECT * FROM VALUES (1, 10), (1, 2), (2, 40) AS t(id, v)"
          }
          sql("CREATE TABLE mv_schema_source USING parquet AS " + query)
          val expected = sql("SELECT id, max(v) AS total FROM mv_schema_ordinary GROUP BY id")
          val actual = sql("SELECT id, MEASURE(total) AS total " +
            "FROM mv_schema_metrics GROUP BY id")
          assert(actual.schema.map(f => (f.name, f.dataType, f.nullable)) ==
            expected.schema.map(f => (f.name, f.dataType, f.nullable)))
          checkAnswer(expected, Seq(Row(1, 10), Row(2, 40)))
          checkAnswer(actual, expected)
        }
      }
    }
  }

  test("metric view source cannot reference a temporary function") {
    withUserDefinedFunction("norm" -> true) {
      spark.udf.register("norm", (s: String) => s.toLowerCase(Locale.ROOT))
      Seq(
        MetricView("0.1", AssetSource(testTableName),
          Some("norm(product) = 'product_1'"), testMetricViewColumns),
        MetricView("0.1", AssetSource(testTableName),
          Some(s"product IN (SELECT norm(product) FROM $testTableName)"), testMetricViewColumns),
        MetricView("0.1",
          SQLSource(s"SELECT * FROM $testTableName WHERE norm(product) = 'product_1'"),
          None, testMetricViewColumns)
      ).foreach { metricView =>
        checkError(
          exception = intercept[AnalysisException] {
            createMetricView(testMetricViewName, metricView)
          },
          condition = "INVALID_TEMP_OBJ_REFERENCE",
          parameters = Map(
            "obj" -> "VIEW",
            "objName" -> s"`default`.`$testMetricViewName`",
            "tempObj" -> "FUNCTION",
            "tempObjName" -> "`norm`"))
      }
    }
  }

  test("metric view dimensions and measures can use a temporary function") {
    withUserDefinedFunction("norm" -> true) {
      spark.udf.register("norm", (s: String) => s.toUpperCase(Locale.ROOT))
      val metricView = MetricView("0.1", AssetSource(testTableName), None, Seq(
        Column("region_norm", DimensionExpression("norm(region)"), 0),
        Column("product_len", MeasureExpression("sum(length(norm(product)))"), 1)))
      withMetricView(testMetricViewName, metricView) {
        checkAnswer(
          sql(s"SELECT region_norm, measure(product_len) FROM $testMetricViewName " +
            "GROUP BY region_norm"),
          sql(s"SELECT upper(region), sum(length(product)) FROM $testTableName " +
            "GROUP BY upper(region)"))
      }
    }
  }

  test("metric view counts toward the nested view depth") {
    withView("v") {
      sql(s"CREATE VIEW v AS SELECT * FROM $testTableName")
      val metricView = MetricView("0.1", AssetSource("v"), None, testMetricViewColumns)
      withMetricView(testMetricViewName, metricView) {
        withSQLConf(SQLConf.MAX_NESTED_VIEW_DEPTH.key -> "1") {
          checkAnswer(sql("SELECT count(*) FROM v"), Row(testTableData.length))
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"SELECT measure(count_sum) FROM $testMetricViewName")
            },
            condition = "VIEW_EXCEED_MAX_NESTED_DEPTH",
            parameters = Map(
              "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`v`",
              "maxNestedDepth" -> "1"),
            context = ExpectedContext(
              "METRIC VIEW",
              s"$SESSION_CATALOG_NAME.default.$testMetricViewName",
              31,
              30 + testMetricViewName.length,
              testMetricViewName))
        }
      }
    }
  }

  test("CREATE OR REPLACE VIEW ... WITH METRICS replaces an existing metric view") {
    val original = MetricView("0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, original) {
      val replacement = MetricView(
        "0.1", AssetSource(testTableName),
        Some("product = 'product_1'"), testMetricViewColumns)
      sql(s"""
          |CREATE OR REPLACE VIEW $testMetricViewName
          |WITH METRICS
          |LANGUAGE YAML
          |AS
          |$$$$
          |${MetricViewFactory.toYAML(replacement)}
          |$$$$
          |""".stripMargin)
      checkAnswer(
        sql(s"SELECT measure(count_sum) FROM $testMetricViewName"),
        sql(s"SELECT sum(count) FROM $testTableName WHERE product = 'product_1'"))
    }
  }

  test("CREATE OR REPLACE VIEW ... WITH METRICS does not replace a table") {
    val metricView = MetricView("0.1", AssetSource(testTableName), None, testMetricViewColumns)
    checkError(
      exception = intercept[AnalysisException] {
        sql(s"""
            |CREATE OR REPLACE VIEW $testTableName
            |WITH METRICS
            |LANGUAGE YAML
            |AS
            |$$$$
            |${MetricViewFactory.toYAML(metricView)}
            |$$$$
            |""".stripMargin)
      },
      condition = "EXPECT_VIEW_NOT_TABLE.NO_ALTERNATIVE",
      parameters = Map(
        "tableName" -> s"`default`.`$testTableName`",
        "operation" -> "CREATE OR REPLACE VIEW"))
    checkAnswer(sql(s"SELECT count(*) FROM $testTableName"), Row(testTableData.length))
  }

  test("CREATE OR REPLACE VIEW ... WITH METRICS keeps the existing metric view if rejected") {
    val metricView = MetricView("0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"""
              |CREATE OR REPLACE VIEW $testMetricViewName (a, a, b, c, d)
              |WITH METRICS
              |LANGUAGE YAML
              |AS
              |$$$$
              |${MetricViewFactory.toYAML(metricView)}
              |$$$$
              |""".stripMargin)
        },
        condition = "COLUMN_ALREADY_EXISTS",
        parameters = Map("columnName" -> "`a`"))
      checkAnswer(
        sql(s"SELECT measure(count_sum) FROM $testMetricViewName"),
        sql(s"SELECT sum(count) FROM $testTableName"))
    }
  }

  test("CREATE OR REPLACE VIEW ... WITH METRICS detects a metric view referencing itself") {
    def replaceMetricView(name: String, metricView: MetricView): Unit = {
      sql(s"""
          |CREATE OR REPLACE VIEW $name
          |WITH METRICS
          |LANGUAGE YAML
          |AS
          |$$$$
          |${MetricViewFactory.toYAML(metricView)}
          |$$$$
          |""".stripMargin)
    }
    val original = MetricView("0.1", AssetSource(testTableName), None, testMetricViewColumns)
    val onOriginal = MetricView("0.1", AssetSource(testMetricViewName), None,
      Seq(Column("region", DimensionExpression("region"), 0),
        Column("row_count", MeasureExpression("count(1)"), 1)))
    val viewIdent = s"`$SESSION_CATALOG_NAME`.`default`.`$testMetricViewName`"
    withMetricView(testMetricViewName, original) {
      // A metric view whose source is a metric view with the same name.
      checkError(
        exception = intercept[AnalysisException] {
          replaceMetricView(testMetricViewName, onOriginal)
        },
        condition = "RECURSIVE_VIEW",
        parameters = Map(
          "viewIdent" -> viewIdent,
          "newPath" -> s"$viewIdent -> $viewIdent"))

      // A cycle through another metric view.
      withMetricView("other_metric_view", onOriginal) {
        val otherIdent = s"`$SESSION_CATALOG_NAME`.`default`.`other_metric_view`"
        checkError(
          exception = intercept[AnalysisException] {
            replaceMetricView(testMetricViewName,
              MetricView("0.1", AssetSource("other_metric_view"), None, onOriginal.select))
          },
          condition = "RECURSIVE_VIEW",
          parameters = Map(
            "viewIdent" -> viewIdent,
            "newPath" -> s"$viewIdent -> $otherIdent -> $viewIdent"))
      }

      // The original definition is untouched.
      checkAnswer(
        sql(s"SELECT measure(count_sum) FROM $testMetricViewName"),
        sql(s"SELECT sum(count) FROM $testTableName"))
    }
  }

  test("test where clause") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName),
      Some("product = 'product_1'"), testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT measure(count_sum), measure(price_avg) FROM test_metric_view"),
        sql("SELECT sum(count), avg(price) FROM test_table WHERE product = 'product_1'")
      )
      checkAnswer(
        sql("SELECT measure(count_sum), measure(price_avg) " +
          "FROM test_metric_view WHERE region_upper = 'REGION_1'"),
        sql("SELECT sum(count), avg(price) FROM test_table WHERE " +
          "product = 'product_1' AND upper(region) = 'REGION_1'")
      )
    }
  }

  test("test dimensions and measures") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      // dimension and measure
      checkAnswer(
        sql("SELECT region, product, measure(count_sum), measure(price_avg) " +
          "FROM test_metric_view GROUP BY region, product"),
        sql("SELECT region, product, sum(count), avg(price) " +
          "FROM test_table GROUP BY region, product")
      )
      // dimension only
      checkAnswer(
        sql("SELECT region_upper FROM test_metric_view GROUP BY 1"),
        sql("SELECT upper(region) FROM test_table GROUP BY 1")
      )
      // measure only
      checkAnswer(
        sql("SELECT measure(count_sum) FROM test_metric_view"),
        sql("SELECT sum(count) FROM test_table")
      )
    }
  }

  test("column from source cannot be used when query metric view") {
    val metricView = MetricView("0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT sum(count) FROM test_metric_view").collect()
        },
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map(
          "objectName" -> "`count`",
          "proposal" -> "`count_sum`, `product`, `region`, `price_avg`, `region_upper`"
        ),
        queryContext = Array(ExpectedContext(
          fragment = "count",
          start = 11,
          stop = 15
        ))
      )
    }
  }

  test("test ORDER BY and LIMIT clauses") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT region, measure(count_sum) " +
          "FROM test_metric_view GROUP BY region ORDER BY 2 DESC"),
        sql("SELECT region, sum(count) " +
          "FROM test_table GROUP BY region ORDER BY 2 DESC")
      )
      checkAnswer(
        sql("SELECT product, measure(price_avg) " +
          "FROM test_metric_view GROUP BY product ORDER BY 2 ASC LIMIT 2"),
        sql("SELECT product, avg(price) " +
          "FROM test_table GROUP BY product ORDER BY 2 ASC LIMIT 2")
      )
    }
  }

  test("test complex WHERE conditions with dimensions") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT region, product, measure(count_sum) " +
          "FROM test_metric_view WHERE region_upper = 'REGION_1' " +
          "AND product IN ('product_1', 'product_2') " +
          "GROUP BY region, product"),
        sql("SELECT region, product, sum(count) " +
          "FROM test_table WHERE upper(region) = 'REGION_1' " +
          "AND product IN ('product_1', 'product_2') " +
          "GROUP BY region, product")
      )
      checkAnswer(
        sql("SELECT measure(count_sum), measure(price_avg) " +
          "FROM test_metric_view WHERE region_upper LIKE 'REGION_%' AND product <> 'product_4'"),
        sql("SELECT sum(count), avg(price) " +
          "FROM test_table WHERE upper(region) LIKE 'REGION_%' AND product <> 'product_4'")
      )
    }
  }

  test("test metric view with where clause and additional query filters") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName),
      Some("product IN ('product_1', 'product_2')"), testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT region, measure(count_sum) " +
          "FROM test_metric_view WHERE region_upper = 'REGION_1' GROUP BY region"),
        sql("SELECT region, sum(count) " +
          "FROM test_table WHERE product IN ('product_1', 'product_2') " +
          "AND upper(region) = 'REGION_1' GROUP BY region")
      )
    }
  }

  test("test multiple measures with different aggregations") {
    val columns = Seq(
      Column("region", DimensionExpression("region"), 0),
      Column("count_sum", MeasureExpression("sum(count)"), 1),
      Column("count_avg", MeasureExpression("avg(count)"), 2),
      Column("count_max", MeasureExpression("max(count)"), 3),
      Column("count_min", MeasureExpression("min(count)"), 4),
      Column("price_sum", MeasureExpression("sum(price)"), 5)
    )
    val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT measure(count_sum), measure(count_avg), measure(count_max), " +
          "measure(count_min), measure(price_sum) FROM test_metric_view"),
        sql("SELECT sum(count), avg(count), max(count), min(count), sum(price) FROM test_table")
      )
      checkAnswer(
        sql("SELECT region, measure(count_sum), measure(count_max), measure(price_sum) " +
          "FROM test_metric_view GROUP BY region"),
        sql("SELECT region, sum(count), max(count), sum(price) FROM test_table GROUP BY region")
      )
    }
  }

  test("test dimension expressions with case statements") {
    val columns = Seq(
      Column("region", DimensionExpression("region"), 0),
      Column("region_category", DimensionExpression(
        "CASE WHEN region = 'region_1' THEN 'Group A' ELSE 'Group B' END"), 1),
      Column("count_sum", MeasureExpression("sum(count)"), 2)
    )
    val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT region_category, measure(count_sum) " +
          "FROM test_metric_view GROUP BY region_category"),
        sql("SELECT CASE WHEN region = 'region_1' THEN 'Group A' ELSE 'Group B' END, " +
          "sum(count) FROM test_table " +
          "GROUP BY CASE WHEN region = 'region_1' THEN 'Group A' ELSE 'Group B' END")
      )
    }
  }

  test("test measure expressions with arithmetic operations") {
    val columns = Seq(
      Column("region", DimensionExpression("region"), 0),
      Column("total_revenue", MeasureExpression("sum(count * price)"), 1),
      Column("avg_revenue", MeasureExpression("avg(count * price)"), 2)
    )
    val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT measure(total_revenue), measure(avg_revenue) FROM test_metric_view"),
        sql("SELECT sum(count * price), avg(count * price) FROM test_table")
      )
      checkAnswer(
        sql("SELECT region, measure(total_revenue) " +
          "FROM test_metric_view GROUP BY region ORDER BY 2 DESC"),
        sql("SELECT region, sum(count * price) " +
          "FROM test_table GROUP BY region ORDER BY 2 DESC")
      )
    }
  }

  test("test dimensions with aggregate functions in GROUP BY") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT region_upper, product, measure(count_sum) " +
          "FROM test_metric_view GROUP BY region_upper, product ORDER BY region_upper, product"),
        sql("SELECT upper(region), product, sum(count) " +
          "FROM test_table GROUP BY upper(region), product ORDER BY upper(region), product")
      )
    }
  }

  test("test WHERE clause with OR conditions") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT measure(count_sum), measure(price_avg) " +
          "FROM test_metric_view WHERE region = 'region_1' OR product = 'product_1'"),
        sql("SELECT sum(count), avg(price) " +
          "FROM test_table WHERE region = 'region_1' OR product = 'product_1'")
      )
    }
  }

  test("test dimension-only query with multiple dimensions") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT region_upper, product " +
          "FROM test_metric_view GROUP BY region_upper, product"),
        sql("SELECT upper(region), product FROM test_table GROUP BY upper(region), product")
      )
    }
  }

  test("test query with SELECT * should fail") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      intercept[Exception] {
        sql("SELECT * FROM test_metric_view").collect()
      }
    }
  }

  test("test SQLSource with complex query") {
    val sqlSource = SQLSource(
      "SELECT region, product, count, price FROM test_table WHERE count > 20")
    val metricView = MetricView("0.1", sqlSource, None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT measure(count_sum), measure(price_avg) FROM test_metric_view"),
        sql("SELECT sum(count), avg(price) FROM test_table WHERE count > 20")
      )
      checkAnswer(
        sql("SELECT region, measure(count_sum) FROM test_metric_view GROUP BY region"),
        sql("SELECT region, sum(count) FROM test_table WHERE count > 20 GROUP BY region")
      )
    }
  }

  test("test measure function without GROUP BY") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT measure(count_sum) FROM test_metric_view"),
        sql("SELECT sum(count) FROM test_table")
      )
      checkAnswer(
        sql("SELECT measure(count_sum), measure(price_avg) FROM test_metric_view"),
        sql("SELECT sum(count), avg(price) FROM test_table")
      )
    }
  }

  test("test combining multiple dimension expressions in WHERE") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT product, measure(count_sum) " +
          "FROM test_metric_view WHERE region = 'region_1' AND region_upper = 'REGION_1' " +
          "GROUP BY product"),
        sql("SELECT product, sum(count) " +
          "FROM test_table WHERE region = 'region_1' AND upper(region) = 'REGION_1' " +
          "GROUP BY product")
      )
    }
  }

  test("test measure with COUNT DISTINCT") {
    val columns = Seq(
      Column("region", DimensionExpression("region"), 0),
      Column("product_count", MeasureExpression("count(distinct product)"), 1),
      Column("count_sum", MeasureExpression("sum(count)"), 2)
    )
    val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT region, measure(product_count), measure(count_sum) " +
          "FROM test_metric_view GROUP BY region"),
        sql("SELECT region, count(distinct product), sum(count) " +
          "FROM test_table GROUP BY region")
      )
    }
  }

  test("SPARK-62597: reject DISTINCT and FILTER of measure() instead of ignoring them") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT measure(DISTINCT count_sum) FROM test_metric_view").collect()
        },
        condition = "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX",
        parameters = Map("prettyName" -> "`measure`", "syntax" -> "DISTINCT"),
        queryContext = Array(ExpectedContext(
          fragment = "measure(DISTINCT count_sum)", start = 7, stop = 33)))
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT measure(count_sum) FILTER (WHERE region = 'region_1') " +
            "FROM test_metric_view").collect()
        },
        condition = "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX",
        parameters = Map("prettyName" -> "`measure`", "syntax" -> "FILTER CLAUSE"),
        queryContext = Array(ExpectedContext(
          fragment = "measure(count_sum) FILTER (WHERE region = 'region_1')",
          start = 7,
          stop = 59)))
    }
  }

  test("test union of same aggregated metric view dataframe") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      // Create a DataFrame with aggregation and groupBy from metric view
      val df = sql(
        s"""SELECT region, measure(count_sum) as total_count, measure(price_avg) as avg_price
           |FROM $testMetricViewName
           |GROUP BY region
           |""".stripMargin)

      // Union the same DataFrame with itself - tests DeduplicateRelations
      val unionDf = df.union(df)

      // Expected result: each region should appear twice with identical values
      val expectedDf = sql(
        """
          |SELECT region, sum(count) as total_count, avg(price) as avg_price
          |FROM test_table
          |GROUP BY region
          |UNION ALL
          |SELECT region, sum(count) as total_count, avg(price) as avg_price
          |FROM test_table
          |GROUP BY region
          |""".stripMargin)

      checkAnswer(unionDf, expectedDf)

      // Verify the result has duplicate rows
      assert(unionDf.count() == df.count() * 2,
        "Union should double the row count")

      // Verify that distinct values are the same as the original
      checkAnswer(unionDf.distinct(), df)
    }
  }

  test("SPARK-62595: measure() fails analysis unless it reads a measure of a metric view") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT measure(count) FROM $testTableName").collect()
        },
        condition = "INVALID_MEASURE_FUNCTION_USAGE",
        parameters = Map("sqlExpr" -> "\"measure(count)\""),
        queryContext = Array(ExpectedContext(fragment = "measure(count)", start = 7, stop = 20)))
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT measure(count_sum + 1) FROM $testMetricViewName").collect()
        },
        condition = "INVALID_MEASURE_FUNCTION_USAGE",
        parameters = Map("sqlExpr" -> "\"measure((count_sum + 1))\""),
        queryContext = Array(
          ExpectedContext(fragment = "measure(count_sum + 1)", start = 7, stop = 28)))
    }
  }

  test("SPARK-62649: measure() of a dimension column of a metric view fails analysis") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT measure(region) FROM $testMetricViewName").collect()
        },
        condition = "INVALID_MEASURE_FUNCTION_USAGE",
        parameters = Map("sqlExpr" -> "\"measure(region)\""),
        queryContext = Array(ExpectedContext(fragment = "measure(region)", start = 7, stop = 21)))
    }
  }
}
