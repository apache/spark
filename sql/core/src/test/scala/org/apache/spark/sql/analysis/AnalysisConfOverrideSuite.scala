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

package org.apache.spark.sql.analysis

import org.apache.spark.SparkConf
import org.apache.spark.SparkNoSuchElementException
import org.apache.spark.internal.config.ConfigBindingPolicy
import org.apache.spark.sql.{Row, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.analysis.Analyzer
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class AnalysisConfOverrideSuite extends SharedSparkSession {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.sql.extensions", classOf[ConfOverrideValidationExtensions].getName)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sql("SELECT id as a FROM range(10)").createTempView("table")
    spark.sql("SELECT id as a, (id + 1) as b FROM range(10)").createTempView("table2")
  }

  override def afterAll(): Unit = {
    spark.catalog.dropTempView("table")
    spark.catalog.dropTempView("table2")
    super.afterAll()
  }

  private def testOverride(testName: String)(f: (String, String) => Unit): Unit = {
    test(testName) {
      val key = "spark.sql.catalog.x.y"
      val value = "true"
      // Injected resolution rules only run in the fixed-point analyzer.
      withSQLConf(
        key -> value,
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
        f(key, value)
      }
    }
  }

  test("resolution config retention follows binding policies") {
    val sessionKey = SQLConf.ALLOW_CREATING_UDT_FROM_STRING.key
    val notApplicableKey = SQLConf.INSERT_MAP_SORT_IN_DISTINCT_AGGREGATES_ENABLED.key
    val persistedKey = SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key
    val catalogKey = "spark.sql.catalog.analysisConfOverrideSuite.option"
    val unknownKey = "spark.sql.analysisConfOverrideSuite.unknown." +
      java.util.UUID.randomUUID().toString.replace("-", "")

    val existingConf = new SQLConf()
    existingConf.setConfString(sessionKey, "false")
    existingConf.setConfString(notApplicableKey, "false")
    existingConf.setConfString(persistedKey, "false")
    existingConf.setConfString(catalogKey, "session-catalog")
    existingConf.setConfString(unknownKey, "session")

    val newConf = new SQLConf()
    newConf.setConfString(sessionKey, "true")
    newConf.setConfString(notApplicableKey, "true")
    newConf.setConfString(persistedKey, "true")
    newConf.setConfString(catalogKey, "captured-catalog")
    newConf.setConfString(unknownKey, "captured")

    withSQLConf(SQLConf.ASSUME_ANSI_FALSE_IF_NOT_PERSISTED.key -> "true") {
      Analyzer.retainResolutionConfigsForAnalysis(
        newConf, existingConf, createSparkVersion = "4.0.0")
    }

    assert(newConf.getConfString(sessionKey) == "false")
    assert(newConf.getConfString(notApplicableKey) == "false")
    assert(newConf.getConfString(persistedKey) == "true")
    assert(newConf.getConfString(catalogKey) == "session-catalog")
    assert(newConf.getConfString(unknownKey) == "captured")
    assert(newConf.getConfString(SQLConf.ANSI_ENABLED.key) == "true")

    val dynamicEntry = SQLConf.buildConf(unknownKey)
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .stringConf
      .createWithDefault("default")
    try {
      Analyzer.retainResolutionConfigsForAnalysis(newConf, existingConf)
      assert(newConf.getConfString(unknownKey) == "session")

      SQLConf.unregister(dynamicEntry)
      newConf.setConfString(unknownKey, "captured after unregistration")
      Analyzer.retainResolutionConfigsForAnalysis(newConf, existingConf)
      assert(newConf.getConfString(unknownKey) == "captured after unregistration")
    } finally {
      SQLConf.unregister(dynamicEntry)
    }
  }

  gridTest("view and SQL function bodies follow a SESSION-bound config changed between queries")(
      Seq(true, false)) { memoize =>
    val key = SQLConf.LOWER_EMPTY_GROUPING_SET_TO_GLOBAL_AGGREGATE.key
    // Over empty input, this grand total returns one row when the config is on and none when off.
    val grandTotal =
      "SELECT count(*) AS c FROM VALUES (1) AS t(k) WHERE k > 1 GROUP BY GROUPING SETS (())"
    def checkBodies(enabled: Boolean): Unit = {
      val viewRows = if (enabled) Seq(Row(0L)) else Seq.empty
      checkAnswer(spark.table("grand_total_temp_view"), viewRows)
      checkAnswer(spark.table("grand_total_view"), viewRows)
      // A scalar subquery that returns no rows evaluates to NULL.
      checkAnswer(spark.sql("SELECT grand_total_func()"), Row(if (enabled) 0L else null))
    }

    withSQLConf(
        key -> "true",
        SQLConf.ANALYZER_MEMOIZE_RETAINED_RESOLUTION_CONFIGS.key -> memoize.toString) {
      withTempView("grand_total_temp_view") {
        withView("grand_total_view") {
          withUserDefinedFunction("grand_total_func" -> true) {
            spark.sql(s"CREATE TEMPORARY VIEW grand_total_temp_view AS $grandTotal")
            spark.sql(s"CREATE VIEW grand_total_view AS $grandTotal")
            spark.sql(
              s"CREATE TEMPORARY FUNCTION grand_total_func() RETURNS BIGINT RETURN ($grandTotal)")
            checkBodies(enabled = true)

            spark.sql(s"SET $key=false")
            checkBodies(enabled = false)

            spark.sql(s"SET $key=true")
            checkBodies(enabled = true)
          }
        }
      }
    }
  }

  // A config that view and SQL function bodies read, its value at the start, the views' name, the
  // body, the statements before it, the functions to drop (the last one runs an aggregate over the
  // body), and, by the value of the config, the rows of the views and the function's result.
  private case class BodyConfig(key: String, start: Boolean, name: String, body: String,
      setup: Seq[String], functions: Seq[(String, Boolean)], aggregate: String,
      rows: Boolean => Seq[Row], result: Boolean => Long) {
    override def toString: String = key
  }

  private val bodyConfigs = Seq(
    // On, HAVING removes the grand total of the ROLLUP before RANK() and COUNT(*) OVER () see the
    // groups; off, they also see it. The function returns what COUNT(*) OVER () counts.
    BodyConfig(SQLConf.HAVING_BEFORE_WINDOW_FUNCTIONS.key, start = true, name = "ranked_regions",
      body = "SELECT region, SUM(amount) AS revenue, RANK() OVER (ORDER BY SUM(amount) DESC) AS " +
        "rnk, COUNT(*) OVER () AS cnt FROM VALUES ('east', 100), ('east', 50), ('west', 80), " +
        "('north', 60) AS t(region, amount) GROUP BY ROLLUP(region) HAVING region IS NOT NULL",
      setup = Nil, functions = Seq("ranked_regions_func" -> true), aggregate = "MAX(cnt)",
      rows = enabled => if (enabled) {
        Seq(Row("east", 150L, 1, 3L), Row("west", 80L, 2, 3L), Row("north", 60L, 3, 3L))
      } else {
        Seq(Row("east", 150L, 2, 4L), Row("west", 80L, 3, 4L), Row("north", 60L, 4, 4L))
      }, result = enabled => if (enabled) 3L else 4L),
    // Off, this aggregation without grouping expressions returns one row; on, it is replaced by
    // its three input rows. A persisted view can call only a persisted function.
    BodyConfig(SQLConf.LEGACY_SQL_FUNCTIONS_DROP_EMPTY_GLOBAL_AGGREGATE.key, start = false,
      name = "one_value", body = "SELECT one_value() AS x FROM VALUES (1), (2), (3) AS t(c) " +
        "HAVING true", setup = Seq("CREATE FUNCTION one_value() RETURNS INT RETURN 1"),
      functions = Seq("one_value" -> false, "one_value_rows" -> true), aggregate = "COUNT(*)",
      rows = legacy => if (legacy) Seq(Row(1), Row(1), Row(1)) else Seq(Row(1)),
      result = legacy => if (legacy) 3L else 1L))

  gridTest("view and SQL function bodies follow the session value of the configs that evaluate " +
      "HAVING before window functions and drop an empty global aggregate of SQL functions")(
      for (c <- bodyConfigs; memoize <- Seq(true, false)) yield (c, memoize)) { case (c, memoize) =>
    val function = c.functions.last._1
    withSQLConf(
        c.key -> c.start.toString,
        SQLConf.ANALYZER_MEMOIZE_RETAINED_RESOLUTION_CONFIGS.key -> memoize.toString) {
      withTempView(s"${c.name}_temp_view") {
        withView(s"${c.name}_view") {
          withUserDefinedFunction(c.functions: _*) {
            c.setup.foreach(spark.sql)
            spark.sql(s"CREATE TEMPORARY VIEW ${c.name}_temp_view AS ${c.body}")
            spark.sql(s"CREATE VIEW ${c.name}_view AS ${c.body}")
            spark.sql(s"CREATE TEMPORARY FUNCTION $function() RETURNS BIGINT " +
              s"RETURN (SELECT ${c.aggregate} FROM (${c.body}))")
            // At the start value, after a SET to the other value, and after a SET back.
            Seq(None, Some(!c.start), Some(c.start)).foreach { set =>
              set.foreach(v => spark.sql(s"SET ${c.key}=$v"))
              val value = set.getOrElse(c.start)
              checkAnswer(spark.table(s"${c.name}_temp_view"), c.rows(value))
              checkAnswer(spark.table(s"${c.name}_view"), c.rows(value))
              checkAnswer(spark.sql(s"SELECT $function()"), Row(c.result(value)))
            }
          }
        }
      }
    }
  }

  testOverride("simple plan") { case (key, value) =>
    ValidateConfOverrideRule.withConfValidationEnabled(key, value) {
      spark.sql("SELECT * FROM TaBlE")
    }
  }

  testOverride("CTE") { case (key, value) =>
    ValidateConfOverrideRule.withConfValidationEnabled(key, value) {
      spark.sql(
        """WITH cte AS (SELECT * FROM TaBlE)
          |SELECT * FROM cte
          |""".stripMargin)
    }
  }

  testOverride("Subquery") { case (key, value) =>
    ValidateConfOverrideRule.withConfValidationEnabled(key, value) {
      spark.sql(
        """
          |SELECT * FROM TaBlE WHERE a in (SELECT a FROM table2)
          |""".stripMargin)
    }
  }

  testOverride("View") { case (key, value) =>
    withTable("test_table", "test_table2") {
      spark.sql("CREATE TABLE test_table AS SELECT id as a FROM range(10)")
      spark.sql("CREATE TABLE test_table2 AS SELECT id as a, (id + 1) as b FROM range(10)")
      withView("test_view") {
        spark.sql("CREATE VIEW test_view AS " +
          "SELECT * FROM test_table WHERE a in (SELECT a FROM test_table2)")

        ValidateConfOverrideRule.withConfValidationEnabled(key, value) {
          spark.sql("SELECT * FROM test_view")
        }
      }
    }
  }

  testOverride("user defined SQL functions") { case (key, value) =>
    withTable("test_table", "test_table2") {
      spark.sql("CREATE TABLE test_table AS SELECT id as a FROM range(10)")
      spark.sql("CREATE TABLE test_table2 AS SELECT id as a, (id + 1) as b FROM range(10)")
      withUserDefinedFunction("f1" -> true, "f2" -> false, "f3" -> false) {
        spark.sql(
          """CREATE OR REPLACE TEMPORARY FUNCTION f1() RETURNS TABLE (a bigint)
            |RETURN SELECT * FROM test_table WHERE a in (SELECT a FROM test_table2)
            |""".stripMargin
        )
        spark.sql(
          """CREATE OR REPLACE FUNCTION f2() RETURNS TABLE (a bigint)
            |RETURN SELECT * FROM test_table WHERE a in (SELECT a FROM test_table2)
            |""".stripMargin
        )
        spark.sql(
          """CREATE OR REPLACE FUNCTION f3(in bigint) RETURNS bigint
            |RETURN in + 1
            |""".stripMargin
        )

        ("SELECT * FROM f1()" :: "SELECT * FROM f2()" :: "SELECT f3(1)" :: Nil).foreach { query =>
          ValidateConfOverrideRule.withConfValidationEnabled(key, value) {
            spark.sql(query)
          }
        }
      }
    }
  }

  testOverride("user defined SQL functions - test conf disabled") { case (key, value) =>
    withTable("test_table", "test_table2") {
      spark.sql("CREATE TABLE test_table AS SELECT id as a FROM range(10)")
      spark.sql("CREATE TABLE test_table2 AS SELECT id as a, (id + 1) as b FROM range(10)")
      // turn the flag off to maintain former behavior
      withSQLConf("spark.sql.analyzer.sqlFunctionResolution.applyConfOverrides" -> "false") {
        withUserDefinedFunction("f1" -> true, "f2" -> false, "f3" -> false) {
          spark.sql(
            """CREATE OR REPLACE TEMPORARY FUNCTION f1() RETURNS TABLE (a bigint)
              |RETURN SELECT * FROM test_table WHERE a in (SELECT a FROM test_table2)
              |""".stripMargin
          )
          spark.sql(
            """CREATE OR REPLACE FUNCTION f2() RETURNS TABLE (a bigint)
              |RETURN SELECT * FROM test_table WHERE a in (SELECT a FROM test_table2)
              |""".stripMargin
          )
          spark.sql(
            """CREATE OR REPLACE FUNCTION f3(in bigint) RETURNS bigint
              |RETURN in + 1
              |""".stripMargin
          )

          ("SELECT * FROM f1()" :: "SELECT * FROM f2()" :: "SELECT f3(1)" :: Nil).foreach { query =>
            checkError(
              exception = intercept[SparkNoSuchElementException] {
                ValidateConfOverrideRule.withConfValidationEnabled(key, value) {
                  spark.sql(query)
                }
              },
              condition = "SQL_CONF_NOT_FOUND",
              parameters = Map("sqlConf" -> "\"spark.sql.catalog.x.y\""))
          }
        }
      }
    }
  }
}

/** Utility singleton object to orchestrate the test. */
object ValidateConfOverrideRule {
  private var confToCheck: Option[(String, String)] = None
  private var isCalled: Boolean = false

  def withConfValidationEnabled(key: String, value: String)(f: => Unit): Unit = {
    try {
      confToCheck = Some(key -> value)
      f
      assert(isCalled, "The rule was enabled, but not called. This is a test setup error.")
    } finally {
      isCalled = false
      confToCheck = None
    }
  }
}

class ValidateConfOverrideRule extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    ValidateConfOverrideRule.confToCheck.foreach { case (k, v) =>
      assert(conf.getConfString(k) == v,
        s"The feature wasn't enabled within plan:\n$plan")
      ValidateConfOverrideRule.isCalled = true
    }
    plan
  }
}

class ConfOverrideValidationExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectResolutionRule(_ => new ValidateConfOverrideRule)
  }
}
