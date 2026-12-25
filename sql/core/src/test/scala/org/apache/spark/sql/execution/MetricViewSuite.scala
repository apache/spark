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
import org.apache.spark.sql.catalyst.QueryPlanningTracker
import org.apache.spark.sql.catalyst.analysis.{LowerMetricViewMeasures, TempResolvedColumn}
import org.apache.spark.sql.catalyst.expressions.{Alias, EqualTo, Literal, ScalarSubquery}
import org.apache.spark.sql.catalyst.expressions.aggregate.Measure
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, OneRowRelation, Project}
import org.apache.spark.sql.catalyst.trees.TreePattern.TEMP_RESOLVED_COLUMN
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.functions.{col, expr, sum}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.metricview.logical.MetricViewPlaceholder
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

  test("SPARK-63039: later DataFrame operations cannot read hidden source columns") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      val totals = Seq(
        sql("SELECT region, measure(count_sum) AS total FROM test_metric_view GROUP BY region"),
        spark.table(testMetricViewName).groupBy("region").agg(expr("measure(count_sum) AS total")))
      totals.foreach { df =>
        assert(df.queryExecution.analyzed.resolved)
        checkAnswer(df.orderBy("total"), Seq(
          Row("REGION_2", 30L), Row("region_2", 70L),
          Row("REGION_1", 110L), Row("region_1", 150L)))
        checkAnswer(df.filter("total > 100"), Seq(Row("region_1", 150L), Row("REGION_1", 110L)))
        val sortError = intercept[AnalysisException] { df.orderBy(sum(col("count"))).collect() }
        assert(sortError.getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION")
        val filterError = intercept[AnalysisException] { df.filter("sum(count) > 100").collect() }
        assert(filterError.getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      }
    }
  }


  test("SPARK-63039: bind HAVING and ORDER BY before lowering measures") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), Some("price >= 10"), testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      Seq("true", "false").foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          val source = s"(SELECT * FROM $testTableName WHERE price >= 10)"
          Seq(
            "SELECT region FROM test_metric_view GROUP BY region " +
              "HAVING measure(count_sum) > 50 ORDER BY measure(count_sum) DESC, region",
            "SELECT region, measure(count_sum) AS total FROM test_metric_view GROUP BY region " +
              "HAVING measure(count_sum) > 50 ORDER BY measure(count_sum) DESC, region",
            "SELECT region FROM test_metric_view GROUP BY region " +
              "ORDER BY measure(count_sum) + 0.5 DESC, region"
          ).foreach { query =>
            val expected = query.replace("test_metric_view", source)
              .replace("measure(count_sum)", "sum(count)")
            val expectedRows = sql(expected).collect().toSeq
            assert(sql(query).collect().toSeq == expectedRows)
          }
          checkAnswer(
            sql("SELECT (SELECT measure(count_sum) FROM test_metric_view " +
              "HAVING measure(count_sum) > 50 ORDER BY measure(price_avg))"),
            Row(280L))
        }
      }
    }
  }

  test("SPARK-63039: intermediate measure aliases and grouping sets retain ownership") {
    val columns = testMetricViewColumns :+
      Column("products", MeasureExpression("count(distinct product)"), 5)
    val metricView = MetricView("0.1", AssetSource(testTableName), None, columns)
    withMetricView(testMetricViewName, metricView) {
      Seq("r", "ROLLUP(r)", "GROUPING SETS ((r), ())").foreach { grouping =>
        checkAnswer(
          sql("SELECT r, measure(revenue), measure(items) FROM " +
            "(SELECT r, revenue, items, unused FROM " +
            "(SELECT region AS r, count_sum AS revenue, products AS items, " +
            "price_avg AS unused FROM test_metric_view)) GROUP BY " + grouping),
          sql("SELECT r, sum(count), count(distinct product) FROM " +
            "(SELECT region AS r, count, product FROM test_table) GROUP BY " + grouping))
      }
      checkAnswer(
        spark.table(testMetricViewName).selectExpr("region AS r", "count_sum AS revenue")
          .groupBy("r").agg(expr("measure(revenue)")),
        sql("SELECT region, sum(count) FROM test_table GROUP BY region"))
      checkAnswer(
        sql("SELECT r, measure(count_sum) FROM " +
          "(SELECT region AS r, count_sum, count_sum AS unused FROM test_metric_view) " +
          "GROUP BY r"),
        sql("SELECT region, sum(count) FROM test_table GROUP BY region"))
    }
  }

  test("SPARK-63039: empty standalone reads preserve SUM and COUNT defaults") {
    val metricView = MetricView("0.1", AssetSource(testTableName), None,
      testMetricViewColumns :+ Column("rows", MeasureExpression("count(*)"), 5))
    withMetricView(testMetricViewName, metricView) {
      checkAnswer(
        sql("SELECT measure(count_sum), measure(rows) FROM test_metric_view WHERE false"),
        Row(null, 0L))
      checkAnswer(
        sql("SELECT region, measure(count_sum), measure(rows) " +
          "FROM test_metric_view WHERE false GROUP BY region"),
        Seq.empty)
    }
  }

  test("SPARK-63039: dimension-only standalone reads lower completely") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), Some("price >= 10"), testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      val df = sql("SELECT region_upper AS r FROM test_metric_view WHERE product <> 'product_1'")
      checkAnswer(df, sql("SELECT upper(region) FROM test_table " +
        "WHERE price >= 10 AND product <> 'product_1'"))
      checkAnswer(df.distinct(), sql("SELECT DISTINCT upper(region) FROM test_table " +
        "WHERE price >= 10 AND product <> 'product_1'"))
      assert(!df.queryExecution.optimizedPlan.exists(_.isInstanceOf[MetricViewPlaceholder]))
    }
    val dimensions = MetricView("0.1", AssetSource(testTableName), None,
      Seq(Column("region", DimensionExpression("upper(region)"), 0)))
    withMetricView(testMetricViewName, dimensions) {
      checkAnswer(spark.table(testMetricViewName), sql("SELECT upper(region) FROM test_table"))
    }
  }

  test("SPARK-63039: standalone lowering preserves public output identity") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      val bound = spark.table(testMetricViewName).queryExecution.analyzed
      val region = bound.output.find(_.name == "region").get
      val measure = bound.output.find(_.name == "count_sum").get
      val total = Alias(
        Measure(measure).toAggregateExpression(), "total")()
      val aggregate = Aggregate(
        Seq(region), Seq(region, total), bound)
      val pending = TempResolvedColumn(Literal(1), Seq("pending"))
      val withPendingFilter = Filter(EqualTo(pending, Literal(1)), aggregate)
      val withPendingSubquery = Project(Seq(Alias(ScalarSubquery(
        Project(Seq(Alias(pending, "pending")()), OneRowRelation())), "scalar")()), aggregate)
      Seq(withPendingFilter, withPendingSubquery).foreach { plan =>
        assert(plan.resolved)
        assert(LowerMetricViewMeasures(spark)(plan).fastEquals(plan))
      }
      assert(withPendingSubquery.subqueriesAll.exists(_.containsPattern(TEMP_RESOLVED_COLUMN)))
      val lowered = spark.sessionState.analyzer.executeAndCheck(
        aggregate, new QueryPlanningTracker)
      assert(lowered.output == aggregate.output)
      assert(!lowered.exists(_.isInstanceOf[MetricViewPlaceholder]))
      assert(!lowered.exists(_.expressions.exists(_.exists(_.isInstanceOf[Measure]))))
    }
  }

  test("SPARK-63039: definition expressions retain the view creation context") {
    val metricView = MetricView("0.1", AssetSource(testTableName), None, Seq(
      Column("region", DimensionExpression("upper(REGION)"), 0),
      Column("created_hour", DimensionExpression(
        "hour(TIMESTAMP '2024-01-01 00:00:00 UTC')"), 1),
      Column("total", MeasureExpression("sum(COUNT)"), 2)))
    withSQLConf(
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      createMetricView(testMetricViewName, metricView)
    }
    withView(testMetricViewName) {
      withSQLConf(
        SQLConf.CASE_SENSITIVE.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
        SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false") {
        checkAnswer(
          sql("SELECT region, created_hour, measure(total) FROM test_metric_view " +
            "GROUP BY region, created_hour"),
          Seq(Row("REGION_1", 0, 260L), Row("REGION_2", 0, 100L)))
      }
    }
  }

  test("SPARK-63039: lowering preserves a correlated standalone scalar read") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withSQLConf(SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "true") {
      withMetricView(testMetricViewName, metricView) {
        checkAnswer(
          sql("SELECT t.region, (SELECT measure(count_sum) FROM test_metric_view m " +
            "WHERE m.region = t.region) FROM (SELECT DISTINCT region FROM test_table) t"),
          sql("SELECT region, sum(count) FROM test_table GROUP BY region"))
      }
    }
  }

  test("SPARK-63039: V1 writes lower a bound metric-view query") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      withMetricView(testMetricViewName, metricView) {
        withTable("mv_totals") {
          val query = "SELECT region, measure(count_sum) AS total " +
            "FROM test_metric_view GROUP BY region"
          sql(s"CREATE TABLE mv_totals USING parquet AS $query")
          checkAnswer(spark.table("mv_totals"),
            sql("SELECT region, sum(count) FROM test_table GROUP BY region"))
          sql(s"INSERT OVERWRITE TABLE mv_totals $query")
          checkAnswer(spark.table("mv_totals"),
            sql("SELECT region, sum(count) FROM test_table GROUP BY region"))
          withTempDir { directory =>
            sql(s"INSERT OVERWRITE DIRECTORY '${directory.toURI}' USING parquet $query")
            checkAnswer(spark.read.parquet(directory.toString),
              sql("SELECT region, sum(count) FROM test_table GROUP BY region"))
          }
        }
      }
    }
  }

  test("SPARK-63039: unsupported measure reads fail analysis") {
    val metricView = MetricView(
      "0.1", AssetSource(testTableName), None, testMetricViewColumns)
    withMetricView(testMetricViewName, metricView) {
      Seq(
        "SELECT measure(count_sum) FROM test_metric_view CROSS JOIN test_table",
        "SELECT sum(count_sum) FROM test_metric_view",
        "SELECT region FROM test_metric_view GROUP BY region, count_sum",
        "SELECT region FROM test_metric_view GROUP BY region HAVING measure(region) > 'a'"
      ).foreach { query =>
        val e = intercept[AnalysisException] { sql(query).collect() }
        assert(e.getCondition == "INVALID_MEASURE_FUNCTION_USAGE")
      }
      Seq(
        "SELECT region FROM test_metric_view WHERE count > 0",
        "SELECT region FROM test_metric_view GROUP BY region ORDER BY sum(count)",
        "SELECT region FROM test_metric_view GROUP BY region HAVING sum(count) > 0",
        "SELECT region, measure(count_sum) FROM test_metric_view " +
          "GROUP BY region HAVING typo > 1",
        "SELECT region, measure(count_sum) FROM test_metric_view " +
          "GROUP BY region ORDER BY typo",
        "SELECT region, measure(count_sum) FROM test_metric_view GROUP BY region UNION ALL " +
          "SELECT region, measure(count_sum) FROM test_metric_view " +
          "GROUP BY region HAVING typo > 1"
      ).foreach { query =>
        val e = intercept[AnalysisException] { sql(query).collect() }
        assert(e.getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION")
      }
    }
  }

}
