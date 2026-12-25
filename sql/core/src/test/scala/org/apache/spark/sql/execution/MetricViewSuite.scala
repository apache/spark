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

import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser.{parseExpression, parsePlan}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project}
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.metricview.serde.{AssetSource, Column, DimensionExpression, MeasureExpression, MetricView, MetricViewFactory, SQLSource}
import org.apache.spark.sql.test.SharedSparkSession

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

  test("SPARK-62921: WHERE, HAVING and ORDER BY report a name that a metric view does not have") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT region, measure(count_sum) FROM test_metric_view WHERE count > 75 " +
            "GROUP BY region")
        },
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map(
          "objectName" -> "`count`",
          "proposal" -> "`count_sum`, `product`, `region`, `price_avg`, `region_upper`"),
        queryContext = Array(ExpectedContext(fragment = "count", start = 62, stop = 66)))
      // The aggregate keeps waiting for a clause that fails to resolve, which reports the error.
      val read = "SELECT region, measure(count_sum) FROM test_metric_view GROUP BY region"
      Seq(
        "ORDER BY count" -> "count",
        "ORDER BY max(count)" -> "count",
        "ORDER BY typo" -> "typo",
        "HAVING sum(count) > 100" -> "count",
        "HAVING typo > 1" -> "typo",
        "HAVING measure(count_sum) > 100 ORDER BY typo" -> "typo",
        s"UNION ALL $read HAVING typo > 1" -> "typo"
      ).foreach { case (clause, name) =>
        val query = s"$read $clause"
        val start = query.lastIndexOf(name)
        checkError(
          exception = intercept[AnalysisException](sql(query)),
          condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          parameters = Map(
            "objectName" -> s"`$name`",
            "proposal" -> "`region`, `measure(count_sum)`"),
          queryContext = Array(
            ExpectedContext(fragment = name, start = start, stop = start + name.length - 1)))
      }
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

  test("SPARK-62921: measure() in the HAVING and ORDER BY clauses over a metric view") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      Seq(
        "SELECT region FROM test_metric_view GROUP BY region HAVING measure(count_sum) > 100",
        "SELECT region FROM test_metric_view GROUP BY region ORDER BY measure(count_sum) + 1",
        "SELECT region, measure(count_sum) FROM test_metric_view GROUP BY region " +
          "HAVING measure(count_sum) > 100 ORDER BY measure(price_avg)",
        "SELECT region, measure(count_sum), rank() OVER (ORDER BY region) " +
          "FROM test_metric_view GROUP BY region HAVING measure(count_sum) > 100"
      ).foreach { query =>
        checkAnswer(
          sql(query),
          sql(query.replace("measure(count_sum)", "sum(count)")
            .replace("measure(price_avg)", "avg(price)")
            .replace("test_metric_view", "test_table")))
      }
    }
  }

  test("SPARK-62921: measure() over a join of a metric view fails analysis") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT measure(count_sum) FROM test_metric_view, test_table").collect()
        },
        condition = "INVALID_MEASURE_FUNCTION_USAGE",
        parameters = Map("sqlExpr" -> "\"measure(count_sum)\""),
        queryContext = Array(
          ExpectedContext(fragment = "measure(count_sum)", start = 7, stop = 24)))
    }
  }

  test("SPARK-62921: HAVING and ORDER BY over a metric view read the current type of a measure") {
    val columns = Seq(
      Column("region", DimensionExpression("region"), 0),
      Column("day", DimensionExpression("date_trunc('MONTH', day)"), 1),
      Column("day_max", MeasureExpression("max(day)"), 2),
      Column("v_max", MeasureExpression("max(v)"), 3),
      Column("end_max", MeasureExpression("max(window(ts, '1 day').end)"), 4),
      Column("field_max", MeasureExpression("max(s.a)"), 5))
    val metricView = MetricView("0.1", AssetSource("typed_source"), None, columns)
    withTable("typed_source") {
      sql("CREATE TABLE typed_source(" +
        "region STRING, day DATE, v INT, ts TIMESTAMP, s STRUCT<a: INT>) USING parquet")
      withMetricView(testMetricViewName, metricView) {
        // `max(day)` reads the dimension, which is a TIMESTAMP. The types of `v` and `ts` change,
        // and `s`, which the queries below do not read, loses its field.
        sql("DROP TABLE typed_source")
        sql("CREATE TABLE typed_source(" +
          "region STRING, day DATE, v BIGINT, ts TIMESTAMP_NTZ, s STRUCT<b: INT>) USING parquet")
        sql("INSERT INTO typed_source VALUES " +
          "('a', DATE'2026-03-14', 4294967297, TIMESTAMP_NTZ'2026-03-14 10:00:00', null), " +
          "('b', DATE'2026-04-14', 2, TIMESTAMP_NTZ'2026-04-14 10:00:00', null)")
        Seq("HAVING count(*) > 0", "ORDER BY max(day)").foreach { clause =>
          checkAnswer(
            sql("SELECT region, measure(day_max), measure(v_max), measure(end_max) " +
              s"FROM test_metric_view GROUP BY region $clause"),
            sql("SELECT region, max(date_trunc('MONTH', day)), max(v), " +
              s"max(window(ts, '1 day').end) FROM typed_source GROUP BY region $clause"))
        }
        checkAnswer(
          sql("SELECT region, measure(v_max) FROM test_metric_view GROUP BY region " +
            "HAVING measure(v_max) > 2 ORDER BY measure(v_max)"),
          Row("a", 4294967297L))
      }
    }
  }

  test("SPARK-62921: a measure that a query over a metric view does not read") {
    withUserDefinedFunction("norm" -> true) {
      spark.udf.register("norm", (s: String) => s.toUpperCase(Locale.ROOT))
      val columns = testMetricViewColumns :+
        Column("product_norm", MeasureExpression("max(norm(product))"), 5)
      val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
      withMetricView(testMetricViewName, metricView) {
        withView("v") {
          sql("CREATE VIEW v AS SELECT region, measure(count_sum) AS s FROM test_metric_view " +
            "GROUP BY region")
          val query = "SELECT measure(product_norm) AS p FROM test_metric_view"
          Seq(
            ("VIEW", s"`$SESSION_CATALOG_NAME`.`default`.`v2`", s"CREATE VIEW v2 AS $query"),
            ("FUNCTION", "`default`.`f`", s"CREATE FUNCTION f() RETURNS STRING RETURN ($query)")
          ).foreach { case (obj, name, ddl) =>
            checkError(
              exception = intercept[AnalysisException](sql(ddl)),
              condition = "INVALID_TEMP_OBJ_REFERENCE",
              parameters = Map(
                "obj" -> obj,
                "objName" -> name,
                "tempObj" -> "FUNCTION",
                "tempObjName" -> "`norm`"))
          }
          sql("DROP TEMPORARY FUNCTION norm")
          checkAnswer(
            sql("SELECT * FROM v"),
            sql("SELECT region, sum(count) FROM test_table GROUP BY region"))
          val e = intercept[AnalysisException] {
            sql("SELECT measure(product_norm) FROM test_metric_view")
          }
          assert(e.getCondition === "UNRESOLVED_ROUTINE")
        }
      }
    }
  }

  test("SPARK-62921: HAVING over a metric view with a window function in a measure") {
    val share = "sum(count) / sum(sum(count)) OVER ()"
    val rnk = "rank() OVER (ORDER BY sum(count) DESC)"
    val columns = Seq(
      Column("region", DimensionExpression("region"), 0),
      Column("share", MeasureExpression(share), 1),
      Column("rnk", MeasureExpression(rnk), 2))
    val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
    withMetricView(testMetricViewName, metricView) {
      Seq(
        "",
        "QUALIFY r = 1",
        "QUALIFY share > 0.3",
        "QUALIFY EXISTS (SELECT * FROM range(1) WHERE share > 0.3)",
        "ORDER BY measure(rnk)"
      ).foreach { clause =>
        checkAnswer(
          sql("SELECT region, measure(share) AS share, measure(rnk) AS r FROM test_metric_view " +
            s"GROUP BY region HAVING region <> 'region_1' $clause"),
          sql(s"SELECT region, $share AS share, $rnk AS r FROM test_table " +
            s"GROUP BY region HAVING region <> 'region_1' " +
            clause.replace("measure(rnk)", "r")))
      }
      Seq("measure(share) > 0.5", "s > 0.5").foreach { condition =>
        checkError(
          exception = intercept[AnalysisException] {
            sql("SELECT region, measure(share) AS s FROM test_metric_view GROUP BY region " +
              s"HAVING $condition")
          },
          condition = "WINDOW_FUNCTION_NOT_ALLOWED_IN_CLAUSE",
          parameters = Map("clauseName" -> "HAVING"))
      }
      // Spark Connect analyzes a filter of a DataFrame together with the query below it.
      val query = "SELECT region, measure(share) AS s FROM test_metric_view GROUP BY region"
      checkAnswer(
        Filter(parseExpression("region <> 'region_1'"), parsePlan(query)),
        sql(s"SELECT * FROM ($query) WHERE region <> 'region_1'"))
    }
  }

  test("SPARK-62921: HAVING with a window function in a measure and other clauses") {
    withUserDefinedFunction("plus_one" -> true, "plus_two" -> true) {
      sql("CREATE TEMPORARY FUNCTION plus_one(x DOUBLE) RETURNS DOUBLE RETURN x + 1")
      sql("CREATE TEMPORARY FUNCTION plus_two(x DOUBLE) RETURNS DOUBLE RETURN plus_one(x) + 1")
      val columns = Seq(
        Column("region", DimensionExpression("region"), 0),
        Column("count_sum", MeasureExpression("sum(count)"), 1),
        Column("share", MeasureExpression("sum(count) / sum(sum(count)) OVER ()"), 2))
      val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
      withMetricView(testMetricViewName, metricView) {
        Seq(
          ("region HAVING region <> 'region_1'", "count(*) OVER ()", "count(*) OVER ()"),
          ("region HAVING measure(count_sum) < 150", "count(*) OVER ()", "count(*) OVER ()"),
          ("region HAVING measure(count_sum) < 150", "s + 1", "c / sum(c) OVER () + 1"),
          ("region HAVING d < 150", "measure(count_sum) AS c, c + 1 AS d", "c, d"),
          ("region HAVING plus_one(length(region)) > 1 AND region <> 'region_1'", "1", "1"),
          ("ROLLUP(region) HAVING region <> 'region_1'", "1", "1"),
          ("ROLLUP(region) HAVING grouping(region) = 0", "s + 1", "c / sum(c) OVER () + 1"),
          ("ROLLUP(region) HAVING grouping(region) = 0", "plus_one(measure(count_sum))", "c + 1")
        ).foreach { case (groupBy, column, expected) =>
          Seq("", "ORDER BY region").foreach { orderBy =>
            checkAnswer(
              sql(s"SELECT region, measure(share) AS s, $column FROM test_metric_view " +
                s"WHERE plus_two(length(region)) > 2 GROUP BY $groupBy $orderBy"),
              // The inner query returns the groups that the window functions read.
              sql(s"SELECT region, c / sum(c) OVER (), $expected FROM (" +
                "SELECT region, sum(count) AS c, sum(count) + 1 AS d FROM test_table GROUP BY " +
                groupBy.replace("measure(count_sum)", "sum(count)") + s") $orderBy"))
          }
        }
        Seq(
          "rand()" -> "r > 0.5",
          "length(region)" -> "EXISTS (SELECT * FROM range(1) WHERE r > 0)"
        ).foreach { case (column, having) =>
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"SELECT region, $column AS r, r + 1, measure(share) FROM test_metric_view " +
                s"GROUP BY region HAVING $having")
            },
            condition =
              "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_WITH_WINDOW_AND_HAVING",
            parameters = Map("lca" -> "`r`"))
        }
      }
    }
  }

  test("SPARK-62921: a measure of a metric view with a window function only in a subquery") {
    val measure = "max(count) + (SELECT max(r) FROM " +
      "(SELECT rank() OVER (ORDER BY id) AS r FROM range(3)))"
    val columns = Seq(
      Column("region", DimensionExpression("region"), 0),
      Column("m", MeasureExpression(measure), 1))
    val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT region FROM test_metric_view GROUP BY region HAVING measure(m) > 50"),
        sql(s"SELECT region FROM test_table GROUP BY region HAVING $measure > 50"))
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT measure(m) AS m FROM test_metric_view GROUP BY region QUALIFY m > 50")
        },
        condition = "QUALIFY_REQUIRES_WINDOW_FUNCTION")
    }
  }

  test("SPARK-62921: a column of a query with a HAVING clause resolves by its plan id") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      // Spark Connect puts the plan id of a DataFrame on its parsed plan and on its columns.
      val plan = parsePlan("SELECT region, measure(count_sum) AS s FROM test_metric_view " +
        "GROUP BY region HAVING region <> 'region_1'")
      plan.setTagValue(LogicalPlan.PLAN_ID_TAG, 0L)
      val column = UnresolvedAttribute("s")
      column.setTagValue(LogicalPlan.PLAN_ID_TAG, 0L)
      checkAnswer(Project(Seq(column), plan), Seq(Row(110), Row(70), Row(30)))
    }
  }

  test("SPARK-62921: a metric view whose source does not read a table") {
    val columns = Seq(
      Column("k", DimensionExpression("k"), 0),
      Column("n_sum", MeasureExpression("sum(n)"), 1))
    val metricView = MetricView("0.1", SQLSource("SELECT 1 AS k, 2 AS n"), None, columns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(sql("SELECT k, measure(n_sum) FROM test_metric_view GROUP BY k"), Row(1, 2))
    }
  }

  test("SPARK-62921: a measure that reads file metadata or a time window") {
    withTable("events") {
      sql("CREATE TABLE events(k STRING, ts TIMESTAMP) USING parquet")
      sql("INSERT INTO events VALUES ('a', TIMESTAMP'2026-01-05 10:00:00'), " +
        "('a', TIMESTAMP'2026-01-06 10:00:00'), ('b', TIMESTAMP'2026-01-06 10:00:00')")
      Seq(
        "max(_metadata.file_name)" -> "k",
        "count(DISTINCT k, window(ts, '1 day'))" -> "ROLLUP(k)"
      ).foreach { case (measure, groupBy) =>
        val columns = Seq(
          Column("k", DimensionExpression("k"), 0),
          Column("m", MeasureExpression(measure), 1))
        val metricView = MetricView("0.1", AssetSource("events"), None, columns)
        withMetricView(testMetricViewName, metricView) {
          checkAnswer(
            sql("SELECT k, measure(m) FROM test_metric_view " +
              s"GROUP BY $groupBy HAVING count(*) > 1"),
            sql(s"SELECT k, $measure FROM events GROUP BY $groupBy HAVING count(*) > 1"))
        }
      }
    }
  }

  test("SPARK-62921: ORDER BY a dimension renamed to a source column that a metric view hides") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT measure(count_sum), rank() OVER (ORDER BY measure(count_sum)) " +
          "FROM (SELECT region AS count, count_sum FROM test_metric_view) " +
          "GROUP BY count ORDER BY count"),
        sql("SELECT sum(c), rank() OVER (ORDER BY sum(c)) " +
          "FROM (SELECT region AS count, count AS c FROM test_table) " +
          "GROUP BY count ORDER BY count"))
    }
  }

  test("SPARK-62921: a query that reads a metric view twice") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      Seq("region", "ROLLUP(region)").foreach { groupBy =>
        val query = "SELECT region, measure(count_sum) AS s FROM test_metric_view " +
          s"GROUP BY $groupBy HAVING measure(count_sum) > 100"
        val expected = query.replace("measure(count_sum)", "sum(count)")
          .replace("test_metric_view", "test_table")
        checkAnswer(sql(s"$query UNION ALL $query"), sql(s"$expected UNION ALL $expected"))
      }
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

  test("SPARK-62921: GROUP BY ROLLUP over a metric view") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT region, measure(count_sum) FROM test_metric_view GROUP BY ROLLUP(region)"),
        sql("SELECT region, sum(count) FROM test_table GROUP BY ROLLUP(region)"))
    }
  }

  test("SPARK-62921: GROUP BY ROLLUP over a metric view whose measures read its dimensions") {
    val columns = Seq(
      Column("region", DimensionExpression("region"), 0),
      Column("product", DimensionExpression("product"), 1),
      Column("product_cnt", MeasureExpression("count(distinct product)"), 2),
      Column("product_max", MeasureExpression("max(product)"), 3))
    val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT region, product, measure(product_cnt) FROM test_metric_view " +
          "GROUP BY ROLLUP(region, product)"),
        sql("SELECT region, product, count(distinct product) FROM test_table " +
          "GROUP BY ROLLUP(region, product)"))
      checkAnswer(
        sql("SELECT r, measure(product_max) FROM " +
          "(SELECT region AS r, product_max FROM test_metric_view) GROUP BY ROLLUP(r)"),
        sql("SELECT region, max(product) FROM test_table GROUP BY ROLLUP(region)"))
    }
  }

  test("SPARK-62921: GROUP BY ROLLUP reads the dimensions in a star, lambda or subquery") {
    val measures = Seq(
      "count(DISTINCT *)",
      "count(DISTINCT *) / sum(count(*)) OVER ()",
      "count_if(exists(array('product_1', 'product_2'), p -> p = product))",
      "sum((SELECT max(id) FROM range(10) WHERE id = length(product)))")
    val columns = Column("product", DimensionExpression("product"), 0) +:
      measures.zipWithIndex.map { case (e, i) => Column(s"m$i", MeasureExpression(e), i + 1) }
    val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql(s"SELECT product, ${measures.indices.map(i => s"measure(m$i)").mkString(", ")} " +
          "FROM test_metric_view GROUP BY ROLLUP(product)"),
        sql(s"SELECT product, ${measures.mkString(", ")} " +
          "FROM test_table GROUP BY ROLLUP(product)"))
    }
  }

  test("SPARK-62921: GROUP BY ROLLUP over a metric view whose measure reads a grouping column") {
    val exists = "EXISTS (SELECT 1 FROM range(1) WHERE region = 'region_1')"
    val columns = Seq(
      Column("region", DimensionExpression("region"), 0),
      Column("label", MeasureExpression("concat(region, ':', sum(count))"), 1),
      Column("count_1", MeasureExpression(s"CASE WHEN $exists THEN sum(count) END"), 2))
    val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
    withMetricView(testMetricViewName, metricView) {
      val expected = Seq(
        Row("region_1", "region_1:150", 150), Row("REGION_1", "REGION_1:110", null),
        Row("region_2", "region_2:70", null), Row("REGION_2", "REGION_2:30", null),
        Row(null, null, null))
      checkAnswer(
        sql("SELECT region, measure(label), measure(count_1) FROM test_metric_view " +
          "GROUP BY ROLLUP(region)"),
        expected)
      checkAnswer(
        sql("SELECT r, measure(label), measure(count_1) " +
          "FROM (SELECT region AS r, label, count_1 FROM test_metric_view) GROUP BY ROLLUP(r)"),
        expected)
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

  test("SPARK-62921: a metric view can only be read in an aggregation over it") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT region FROM test_metric_view").collect()
        },
        condition = "METRIC_VIEW_WITHOUT_AGGREGATION",
        parameters = Map("viewName" -> "`spark_catalog`.`default`.`test_metric_view`"))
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
