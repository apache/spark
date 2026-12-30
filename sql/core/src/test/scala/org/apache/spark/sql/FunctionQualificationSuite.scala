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

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.expressions.{Expression, ExpressionInfo, Literal}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.Range
import org.apache.spark.sql.connector.catalog.{InMemoryCatalog, InMemoryTableCatalog}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.IntegerType

/**
 * Comprehensive test suite for function qualification and resolution.
 * Tests builtin/temp/persistent function name disambiguation with qualified names.
 * This tests the system.builtin, system.session, and system.extension namespaces.
 *
 */
class FunctionQualificationSuite extends SharedSparkSession {

  override protected def sparkConf = {
    super.sparkConf.set("spark.sql.extensions", classOf[TestExtensions].getName)
  }

  test("SPARK-62157: disabled OBJECT preserves user function resolution") {
    Seq(false, true).foreach { tentative =>
      Seq("first", "second", "last").foreach { order =>
        withSQLConf(
            SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
            SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> order,
            SQLConf.PATH_ENABLED.key -> "false",
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key ->
              tentative.toString) {
          try {
            sql("CREATE FUNCTION default.object(a INT, b INT) RETURNS INT RETURN a + b + 100")
            sql("CREATE TEMPORARY FUNCTION object(a INT, b INT) RETURNS INT RETURN a + b + 10")
            sql("CREATE TEMPORARY FUNCTION object_control(a INT, b INT) RETURNS INT " +
              "RETURN a + b + 10")
            val expected = if (order == "last") 107 else 17
            checkAnswer(sql("SELECT object(3, 4)"), Row(expected))
            checkAnswer(sql("SELECT `object`(3, 4)"), Row(expected))
            checkAnswer(sql("SELECT default.object(3, 4)"), Row(107))
            checkAnswer(sql("SELECT system.session.object(3, 4)"), Row(17))
            checkAnswer(sql("SELECT object_control(*) FROM VALUES (3, 4) AS t(a, b)"), Row(17))
            checkAnswer(sql("SELECT object(*) FROM VALUES (3, 4) AS t(a, b)"), Row(expected))
            checkAnswer(sql("SELECT object(t.*) FROM VALUES (3, 4) AS t(a, b)"), Row(expected))
            checkAnswer(sql("SELECT `object`(*) FROM VALUES (3, 4) AS t(a, b)"), Row(expected))
            checkAnswer(sql("SELECT abs(-3), struct(1 AS a)"), Row(3, Row(1)))
            assert(intercept[SparkException](sql("SELECT object(1 AS a)"))
              .getCondition == "FEATURE_NOT_ENABLED")
            sql("DROP FUNCTION default.object")
            checkAnswer(sql("SELECT object(*) FROM VALUES (3, 4) AS t(a, b)"), Row(17))
          } finally {
            sql("DROP TEMPORARY FUNCTION IF EXISTS object_control")
            sql("DROP TEMPORARY FUNCTION IF EXISTS object")
            sql("DROP FUNCTION IF EXISTS default.object")
          }
        }
      }
    }
  }

  test("SPARK-62157: disabled OBJECT preserves unqualified function DDL") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
        SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
        SQLConf.PATH_ENABLED.key -> "false") {
      val className = "test.org.apache.spark.sql.MyDoubleAvg"
      try {
        sql(s"CREATE FUNCTION object AS '$className'")
        sql("REFRESH FUNCTION object")
        sql("DROP FUNCTION object")
        assert(!spark.catalog.functionExists("default.object"))
        sql(s"CREATE TEMPORARY FUNCTION object AS '$className'")
        sql("DROP TEMPORARY FUNCTION object")
        val e = intercept[AnalysisException] { sql("DROP TEMPORARY FUNCTION object") }
        assert(e.getCondition == "ROUTINE_NOT_FOUND")
        withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
          val exists = intercept[AnalysisException] {
            sql(s"CREATE TEMPORARY FUNCTION object AS '$className'")
          }
          assert(exists.getCondition == "ROUTINE_ALREADY_EXISTS")
        }
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS object")
        sql("DROP FUNCTION IF EXISTS default.object")
      }
    }
  }

  test("SPARK-62157: disabled OBJECT preserves user table functions") {
    Seq("true", "false").foreach { pathEnabled =>
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
          SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
          SQLConf.PATH_ENABLED.key -> pathEnabled) {
        try {
          sql("CREATE FUNCTION default.object(n INT) RETURNS TABLE(x INT) RETURN SELECT n + 100")
          checkAnswer(sql("SELECT * FROM object(3)"), Row(103))
          sql("CREATE TEMPORARY FUNCTION object(n INT) RETURNS TABLE(x INT) RETURN SELECT n")
          checkAnswer(sql("SELECT * FROM object(3)"), Row(3))
        } finally {
          sql("DROP TEMPORARY FUNCTION IF EXISTS object")
          sql("DROP FUNCTION IF EXISTS default.object")
        }
      }
    }
  }

  test("SPARK-62157: disabled OBJECT preserves Scala UDF calls") {
    Seq(false, true).foreach { tentative =>
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
          SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
          SQLConf.PATH_ENABLED.key -> "false",
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> tentative.toString,
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        spark.udf.register("object", (a: Int, b: Int) => a + b)
        spark.udf.register("object_control", (a: Int, b: Int) => a + b)
        try {
          checkAnswer(sql("SELECT object(3, 4)"), Row(7))
          checkAnswer(sql("SELECT object_control(*) FROM VALUES (3, 4) AS t(a, b)"), Row(7))
          checkAnswer(sql("SELECT object(*) FROM VALUES (3, 4) AS t(a, b)"), Row(7))
        } finally {
          sql("DROP TEMPORARY FUNCTION IF EXISTS object")
          sql("DROP TEMPORARY FUNCTION IF EXISTS object_control")
        }
      }
    }
  }

  test("SPARK-62157: disabled OBJECT follows the user routine PATH") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
        SQLConf.PATH_ENABLED.key -> "true",
        SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      try {
        sql("CREATE FUNCTION default.object(a INT) RETURNS INT RETURN a + 100")
        sql("CREATE TEMPORARY FUNCTION object(a INT) RETURNS INT RETURN a + 10")
        sql("SET PATH = system.builtin, spark_catalog.default, system.session")
        checkAnswer(sql("SELECT object(1)"), Row(101))
        sql("SET PATH = system.builtin, system.session, spark_catalog.default")
        checkAnswer(sql("SELECT object(1)"), Row(11))
        sql("SET PATH = system.builtin")
        assert(intercept[SparkException](sql("SELECT object('a', 1)"))
          .getCondition == "FEATURE_NOT_ENABLED")
      } finally {
        sql("SET PATH = DEFAULT_PATH")
        sql("DROP TEMPORARY FUNCTION IF EXISTS object")
        sql("DROP FUNCTION IF EXISTS default.object")
      }
    }
  }

  test("SPARK-62157: disabled OBJECT resolves like any other name of a user function") {
    // Creates a persistent scalar function and a temporary table function called `name`, and
    // returns what calling and describing it gives for several PATHs.
    def outcomes(name: String): Seq[Either[String, Seq[String]]] = {
      def run(query: String): Either[String, Seq[String]] = try {
        Right(sql(query).collect().toSeq.map(_.toString.replace(name, "f")))
      } catch {
        case e: AnalysisException => Left(e.getCondition)
      }
      try {
        sql(s"CREATE FUNCTION object_path_db.$name(a INT) RETURNS INT RETURN a + 100")
        sql(s"CREATE TEMPORARY FUNCTION $name() RETURNS TABLE(x INT) RETURN SELECT 1")
        Seq(
          "system.builtin, spark_catalog.object_path_db, system.session",
          "system.builtin, system.session, spark_catalog.object_path_db",
          "system.session, spark_catalog.object_path_db, system.builtin",
          "spark_catalog.object_path_db",
          "spark_catalog.default").flatMap { path =>
          sql(s"SET PATH = $path")
          Seq(s"SELECT $name(1) AS c", s"SELECT * FROM $name()", s"DESCRIBE FUNCTION $name")
            .map(run)
        }
      } finally {
        sql("SET PATH = DEFAULT_PATH")
        sql(s"DROP TEMPORARY FUNCTION IF EXISTS $name")
        sql(s"DROP FUNCTION IF EXISTS object_path_db.$name")
      }
    }
    withDisabledObject {
      withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
        withDatabase("object_path_db") {
          sql("CREATE DATABASE object_path_db")
          val expected = outcomes("control")
          assert(expected.exists(_.isRight) && expected.exists(_.isLeft))
          assert(outcomes("object") == expected)
        }
      }
    }
  }

  test("SPARK-62157: current namespace OBJECT with PATH disabled") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      withDatabase("object_current") {
        sql("CREATE DATABASE object_current")
        sql("USE object_current")
        try {
          sql("CREATE FUNCTION object(a INT) RETURNS INT RETURN a + 100")
          checkAnswer(sql("SELECT object(1)"), Row(101))
          val expected = sql("DESCRIBE FUNCTION object_current.object").collect().toSeq
          assert(expected.exists(_.getString(0).contains("object_current.object")))
          checkAnswer(sql("DESCRIBE FUNCTION object"), expected)
        } finally {
          sql("DROP FUNCTION IF EXISTS object_current.object")
          sql("USE default")
        }
      }
    }
  }

  test("SPARK-62157: OBJECT builtin gating and enabled shadowing") {
    Seq(false, true).foreach { singlePass =>
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
          SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
          SQLConf.PATH_ENABLED.key -> "false",
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
        val e = intercept[SparkException](sql("SELECT object('a', 1)"))
        assert(e.getCondition == "FEATURE_NOT_ENABLED")
        val qualified = intercept[SparkException] {
          sql("SELECT system.builtin.object('a', 1)")
        }
        assert(qualified.getCondition == "FEATURE_NOT_ENABLED")
        val star = intercept[SparkException] {
          sql("SELECT object(*) FROM VALUES (1, 2) AS t(a, b)")
        }
        assert(star.getCondition == "FEATURE_NOT_ENABLED")
        assert(intercept[SparkException](sql("SELECT object(1 AS a)"))
          .getCondition == "FEATURE_NOT_ENABLED")
      }
    }
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
        SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      try {
        sql("CREATE TEMPORARY FUNCTION object(a STRING, b INT) RETURNS STRING RETURN a")
        withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
          checkAnswer(
            sql("SELECT typeof(object('a', 1)), typeof(object(2 AS b)), typeof(object())"),
            Row("object<a:int>", "object<b:int>", "object<>"))
          Seq("`object`", "system.builtin.object").foreach { name =>
            val e = intercept[AnalysisException] {
              sql(s"SELECT $name(*) FROM VALUES ('a', 1) AS t(a, b)")
            }
            assert(e.getCondition == "INVALID_USAGE_OF_STAR_OR_REGEX")
          }
          checkAnswer(sql("SELECT system.session.object(*) FROM VALUES ('a', 1) AS t(a, b)"),
            Row("a"))
          withSQLConf(SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "first") {
            checkAnswer(sql("SELECT object('a', 1), typeof(object(2 AS b))"),
              Row("a", "object<b:int>"))
          }
        }
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS object")
      }
    }
  }

  private def withDisabledObject(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
        SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      try f finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS object")
        sql("DROP FUNCTION IF EXISTS default.object")
      }
    }
  }

  test("SPARK-62157: disabled OBJECT does not affect replacing user functions") {
    withDisabledObject {
      sql("CREATE FUNCTION default.object(a INT) RETURNS INT RETURN a + 100")
      withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true") {
        checkAnswer(sql("SELECT object(1)"), Row(101))
      }
      val cyclic = intercept[AnalysisException] {
        sql("CREATE OR REPLACE FUNCTION default.object(a INT) RETURNS INT RETURN object(a) + 1")
      }
      assert(cyclic.getCondition == "CYCLIC_FUNCTION_REFERENCE")
      sql("CREATE OR REPLACE TEMPORARY FUNCTION object(a INT) RETURNS INT RETURN a + 10")
      checkAnswer(sql("SELECT object(1)"), Row(11))
      sql("CREATE OR REPLACE TEMPORARY FUNCTION object(a INT) RETURNS INT RETURN a + 20")
      checkAnswer(sql("SELECT object(1)"), Row(21))
    }
  }

  test("SPARK-62157: disabled OBJECT in LATERAL VIEW") {
    withDisabledObject {
      val e = intercept[SparkException] {
        sql("SELECT * FROM VALUES (1) AS t(a) LATERAL VIEW object('a', 1) v AS x")
      }
      assert(e.getCondition == "FEATURE_NOT_ENABLED")
    }
  }

  test("SPARK-62157: disabled OBJECT is not listed or described") {
    def listed: Seq[(String, Boolean)] = spark.catalog.listFunctions().collect().toSeq
      .filter(_.name == "object").map(f => (f.database, f.isTemporary))
    val show = "SHOW FUNCTIONS LIKE 'object'"
    val showSystem = "SHOW SYSTEM FUNCTIONS LIKE 'object'"
    withSQLConf("spark.sql.catalog.object_cat" -> classOf[InMemoryCatalog].getName) {
      withDisabledObject {
        sql("CREATE NAMESPACE object_cat.ns")
        assert(listed.isEmpty)
        checkAnswer(sql(show), Nil)
        checkAnswer(sql("SHOW FUNCTIONS IN object_cat.ns LIKE 'object'"), Nil)
        assert(!spark.catalog.functionExists("object"))
        assert(intercept[AnalysisException](sql("DESCRIBE FUNCTION object"))
          .getCondition == "UNRESOLVED_ROUTINE")

        sql("CREATE TEMPORARY FUNCTION object(a INT) RETURNS INT RETURN a")
        assert(listed == Seq((null, true)))
        checkAnswer(sql(show), Row("object"))
        checkAnswer(sql(showSystem), Nil)
        assert(spark.catalog.functionExists("object"))
        sql("DROP TEMPORARY FUNCTION object")

        sql("CREATE FUNCTION default.object(a INT) RETURNS INT RETURN a")
        assert(listed == Seq(("default", false)))
        checkAnswer(sql(show), Row("spark_catalog.default.object"))
        assert(spark.catalog.functionExists("object"))
        sql("DROP FUNCTION default.object")

        withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
          assert(listed.size == 1)
          checkAnswer(sql(showSystem), Row("object"))
          checkAnswer(sql("SHOW FUNCTIONS IN object_cat.ns LIKE 'object'"), Row("object"))
        }
      }
    }
  }

  test("SPARK-62157: disabled OBJECT in a view uses the view's namespace") {
    withDisabledObject {
      withDatabase("object_view_db") {
        sql("CREATE DATABASE object_view_db")
        sql("CREATE FUNCTION default.object(a INT) RETURNS INT RETURN a + 100")
        sql("CREATE FUNCTION object_view_db.object(a INT) RETURNS INT RETURN a + 200")
        try {
          sql("USE object_view_db")
          sql("CREATE VIEW object_view_db.v AS SELECT object(1) AS x")
          sql("USE default")
          checkAnswer(sql("SELECT object(1), x, object(2) FROM object_view_db.v"),
            Row(101, 201, 102))
        } finally {
          sql("USE default")
          sql("DROP VIEW IF EXISTS object_view_db.v")
          sql("DROP FUNCTION IF EXISTS object_view_db.object")
        }
      }
    }
  }

  test("SPARK-62157: disabled OBJECT is not reported if the PATH leaves out builtins") {
    withDisabledObject {
      withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
        try {
          sql("SET PATH = spark_catalog.default")
          assert(intercept[AnalysisException](sql("SELECT object('a', 1)"))
            .getCondition == "UNRESOLVED_ROUTINE")
          Seq("false", "true").foreach { enabled =>
            withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> enabled) {
              val e = intercept[AnalysisException] {
                sql("SELECT * FROM VALUES (1) AS t(a) LATERAL VIEW object('a', 1) v AS x")
              }
              assert(e.getCondition == "ROUTINE_NOT_FOUND")
            }
          }
        } finally {
          sql("SET PATH = DEFAULT_PATH")
        }
      }
    }
  }

  test("SPARK-62157: OBJECT function flag is session local") {
    val disabled = spark.newSession()
    val enabled = spark.newSession()
    Seq(disabled, enabled).foreach { session =>
      session.conf.set(SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key, "second")
      session.conf.set(SQLConf.PATH_ENABLED.key, "false")
      session.conf.set(SQLConf.ANSI_ENABLED.key, "true")
    }
    disabled.conf.set(SQLConf.OBJECT_TYPE_ENABLED.key, "false")
    enabled.conf.set(SQLConf.OBJECT_TYPE_ENABLED.key, "true")
    disabled.sql("CREATE TEMPORARY FUNCTION object(a INT) RETURNS INT RETURN a + 1")
    try {
      checkAnswer(disabled.sql("SELECT object(3)"), Row(4))
      checkAnswer(enabled.sql("SELECT typeof(object('a', 3))"), Row("object<a:int>"))
      checkAnswer(disabled.sql("SELECT object(3)"), Row(4))
      enabled.conf.set(SQLConf.OBJECT_TYPE_ENABLED.key, "false")
      assert(intercept[SparkException](enabled.sql("SELECT object('a', 3)"))
        .getCondition == "FEATURE_NOT_ENABLED")
      checkAnswer(disabled.sql("SELECT object(3)"), Row(4))
    } finally {
      disabled.sql("DROP TEMPORARY FUNCTION IF EXISTS object")
    }
  }

  test("SPARK-62180: disabled OBJECT_APPEND does not hide a user function") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      sql("CREATE TEMPORARY FUNCTION object_append(a INT, b INT, c INT) " +
        "RETURNS INT RETURN a + b + c")
      try {
        checkAnswer(sql("SELECT object_append(1, 2, 3)"), Row(6))
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS object_append")
      }
    }
  }

  test("SECTION 1: Basic Qualification Tests") {
    // Test builtin function with explicit qualification
    checkAnswer(sql("SELECT system.builtin.abs(-5)"), Row(5))
    checkAnswer(sql("SELECT builtin.abs(-5)"), Row(5))

    // Test builtin with case-insensitive qualification
    checkAnswer(sql("SELECT BUILTIN.abs(-5)"), Row(5))
    checkAnswer(sql("SELECT System.Builtin.ABS(-5)"), Row(5))
  }

  test("SECTION 2: Temporary Function Creation and Qualification") {
    // Create temporary function with unqualified name
    sql("CREATE TEMPORARY FUNCTION my_func() RETURNS INT RETURN 42")
    checkAnswer(sql("SELECT my_func()"), Row(42))

    // Create with session qualification
    sql("CREATE TEMPORARY FUNCTION session.my_func2() RETURNS STRING RETURN 'temp'")
    checkAnswer(sql("SELECT my_func2()"), Row("temp"))
    checkAnswer(sql("SELECT session.my_func2()"), Row("temp"))

    // Create with system.session qualification
    sql("CREATE TEMPORARY FUNCTION system.session.my_func3() RETURNS INT RETURN 100")
    checkAnswer(sql("SELECT my_func3()"), Row(100))
    checkAnswer(sql("SELECT system.session.my_func3()"), Row(100))

    // Test case insensitivity with temp functions
    checkAnswer(sql("SELECT SESSION.my_func()"), Row(42))
    checkAnswer(sql("SELECT SYSTEM.SESSION.my_func2()"), Row("temp"))

    // Clean up
    sql("DROP TEMPORARY FUNCTION my_func")
    sql("DROP TEMPORARY FUNCTION session.my_func2")
    sql("DROP TEMPORARY FUNCTION system.session.my_func3")
  }

  test("SECTION 3: Shadowing Behavior (Post-Security Fix)") {
    // Create temp function with same name as builtin
    sql("CREATE TEMPORARY FUNCTION abs() RETURNS INT RETURN 999")

    // Unqualified abs now resolves to BUILTIN (not temp!), due to security-focused order
    checkAnswer(sql("SELECT abs(-5)"), Row(5))

    // Temp function only accessible with explicit qualification
    checkAnswer(sql("SELECT session.abs()"), Row(999))

    // Builtin still accessible with qualification
    checkAnswer(sql("SELECT builtin.abs(-10)"), Row(10))
    checkAnswer(sql("SELECT system.builtin.abs(-10)"), Row(10))
    sql("DROP TEMPORARY FUNCTION abs")

    // After drop, builtin still works unqualified
    checkAnswer(sql("SELECT abs(-5)"), Row(5))
  }

  test("SECTION 4: Cross-Type Shadowing - temp table + builtin scalar") {
    // Intent: when builtin has only a scalar and temp has a table with the same name, resolution
    // follows "first match in path" (consistent with scalar context). Builtin scalar abs is first,
    // so unqualified table context yields NOT_A_TABLE_FUNCTION; we do not skip to the temp table.
    withSQLConf("spark.sql.functionResolution.sessionOrder" -> "second") {
      sql("CREATE TEMPORARY FUNCTION abs() RETURNS TABLE(val INT) RETURN SELECT 42")
    }
    try {
      checkAnswer(sql("SELECT abs(-5)"), Row(5))
      checkError(
        exception = intercept[AnalysisException] { sql("SELECT * FROM abs()") },
        condition = "NOT_A_TABLE_FUNCTION",
        parameters = Map("functionName" -> "`abs`"),
        context = ExpectedContext(
          fragment = "abs()",
          start = 14,
          stop = 18))
      checkAnswer(sql("SELECT builtin.abs(-5)"), Row(5))
      checkAnswer(sql("SELECT * FROM session.abs()"), Row(42))
    } finally {
      sql("DROP TEMPORARY FUNCTION abs")
    }
  }

  test("SECTION 4b: Cross-Type Shadowing - temp scalar + builtin table") {
    // Temp scalar function + builtin table function
    // Note: creating 'range' as temp scalar function works, but resolution prefers the
    // built-in table function 'range' for the name 'range' and checks if it's a scalar,
    // failing with NOT_A_SCALAR_FUNCTION before checking temp scalar functions.
    sql("CREATE TEMPORARY FUNCTION range() RETURNS INT RETURN 999")

    try {
      // Builtin table range still works unqualified in table context
      checkAnswer(
        sql("SELECT * FROM range(5)"),
        Seq(Row(0), Row(1), Row(2), Row(3), Row(4)))

      // Temp scalar function 'range' is shadowed/blocked by builtin table 'range' in scalar context
      // in the current resolution logic.
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT range()")
        },
        condition = "NOT_A_SCALAR_FUNCTION",
        parameters = Map("functionName" -> "`range`"),
        context = ExpectedContext(fragment = "range()", start = 7, stop = 13)
      )

      // Both accessible with explicit qualification (if we could qualify temp function as 'range'?)
      // session.range() maps to temp function
      checkAnswer(sql("SELECT session.range()"), Row(999))

      // Builtin range accessible via builtin.range
      checkAnswer(
        sql("SELECT * FROM builtin.range(5)"),
        Seq(Row(0), Row(1), Row(2), Row(3), Row(4)))
    } finally {
      sql("DROP TEMPORARY FUNCTION range")
    }
  }

  test("SECTION 5a: Cross-Type Error Detection - scalar in table context") {
    // Scalar function cannot be used in table context
    sql("CREATE TEMPORARY FUNCTION scalar_only() RETURNS INT RETURN 42")
    checkAnswer(sql("SELECT scalar_only()"), Row(42))

    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT * FROM scalar_only()")
      },
      condition = "NOT_A_TABLE_FUNCTION",
      parameters = Map("functionName" -> "`scalar_only`"),
      context = ExpectedContext(
        fragment = "scalar_only()",
        start = 14,
        stop = 26
      )
    )

    sql("DROP TEMPORARY FUNCTION scalar_only")
  }

  test("SECTION 5b: Cross-Type Error Detection - table in scalar context") {
    // Scalar resolution only looks in scalar registry. If we use a name that exists only as a
    // table function (table first / only in path), we get NOT_A_SCALAR_FUNCTION.
    sql("CREATE TEMPORARY FUNCTION table_only() RETURNS TABLE(val INT) RETURN SELECT 42")
    checkAnswer(sql("SELECT * FROM table_only()"), Row(42))

    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT table_only()")
      },
      condition = "NOT_A_SCALAR_FUNCTION",
      parameters = Map("functionName" -> "`table_only`"),
      context = ExpectedContext(
        fragment = "table_only()",
        start = 7,
        stop = 18
      )
    )

    sql("DROP TEMPORARY FUNCTION table_only")
  }

  test("SECTION 5c: Cross-Type Error Detection - generator functions") {
    // Generator functions work in both contexts
    checkAnswer(sql("SELECT explode(array(1, 2, 3))"), Seq(Row(1), Row(2), Row(3)))
    checkAnswer(sql("SELECT * FROM explode(array(1, 2, 3))"), Seq(Row(1), Row(2), Row(3)))
  }

  test("SECTION 5d: Table resolution - scalar first in path yields NOT_A_TABLE_FUNCTION") {
    // First match in path wins (consistent with scalar context). Builtin has scalar "abs", so
    // in table context we get NOT_A_TABLE_FUNCTION; we do not skip to the temp table function.
    // Use sessionOrder "second" so we can create a temp function that shadows builtin.
    withSQLConf("spark.sql.functionResolution.sessionOrder" -> "second") {
      sql("CREATE TEMPORARY FUNCTION abs() RETURNS TABLE(val INT) RETURN SELECT 99")
      try {
        checkError(
          exception = intercept[AnalysisException] { sql("SELECT * FROM abs()") },
          condition = "NOT_A_TABLE_FUNCTION",
          parameters = Map("functionName" -> "`abs`"),
          context = ExpectedContext(
            fragment = "abs()",
            start = 14,
            stop = 18))
        checkAnswer(sql("SELECT abs(-5)"), Row(5))
      } finally {
        sql("DROP TEMPORARY FUNCTION abs")
      }
    }
  }

  test("SECTION 5e: Cannot have temp scalar and temp table function with same name") {
    // SessionCatalog prevents registering both types with the same name so DROP is unambiguous.
    sql("CREATE TEMPORARY FUNCTION same_name() RETURNS INT RETURN 1")
    checkError(
      exception = intercept[AnalysisException] {
        sql("CREATE TEMPORARY FUNCTION same_name() RETURNS TABLE(x INT) RETURN SELECT 2")
      },
      condition = "ROUTINE_ALREADY_EXISTS",
      parameters = Map(
        "routineName" -> "`same_name`",
        "newRoutineType" -> "routine",
        "existingRoutineType" -> "routine"))
    sql("DROP TEMPORARY FUNCTION same_name")
    // Other order: table first, then scalar
    sql("CREATE TEMPORARY FUNCTION same_name() RETURNS TABLE(x INT) RETURN SELECT 2")
    checkError(
      exception = intercept[AnalysisException] {
        sql("CREATE TEMPORARY FUNCTION same_name() RETURNS INT RETURN 1")
      },
      condition = "ROUTINE_ALREADY_EXISTS",
      parameters = Map(
        "routineName" -> "`same_name`",
        "newRoutineType" -> "routine",
        "existingRoutineType" -> "routine"))
    sql("DROP TEMPORARY FUNCTION same_name")
  }

  test("SECTION 6a: DDL Operations - DESCRIBE") {
    // DESCRIBE builtin functions with qualification
    val desc1 = sql("DESCRIBE FUNCTION builtin.abs")
    assert(desc1.count() > 0)

    val desc2 = sql("DESCRIBE FUNCTION system.builtin.abs")
    assert(desc2.count() > 0)
  }

  test("SECTION 6b: DDL Operations - DROP with qualified names") {
    sql("CREATE TEMPORARY FUNCTION drop_test() RETURNS INT RETURN 1")
    sql("DROP TEMPORARY FUNCTION session.drop_test")
  }

  test("SECTION 6c: DDL Operations - CREATE OR REPLACE") {
    sql("CREATE TEMPORARY FUNCTION replace_test() RETURNS INT RETURN 1")
    checkAnswer(sql("SELECT replace_test()"), Row(1))
    sql("CREATE OR REPLACE TEMPORARY FUNCTION session.replace_test() RETURNS INT RETURN 2")
    checkAnswer(sql("SELECT replace_test()"), Row(2))
    sql("DROP TEMPORARY FUNCTION replace_test")
  }

  test("SECTION 6d: DDL Operations - CREATE OR REPLACE changes type") {
    sql("CREATE TEMPORARY FUNCTION type_change() RETURNS INT RETURN 42")
    checkAnswer(sql("SELECT type_change()"), Row(42))
    sql(
      "CREATE OR REPLACE TEMPORARY FUNCTION type_change() " +
      "RETURNS TABLE(val INT) RETURN SELECT 99")
    checkAnswer(sql("SELECT * FROM type_change()"), Row(99))
    sql("DROP TEMPORARY FUNCTION type_change")
  }

  test("SECTION 6e: DDL Operations - IF NOT EXISTS not supported") {
    // IF NOT EXISTS is not supported for temporary functions
    checkError(
      exception = intercept[ParseException] {
        sql("CREATE TEMPORARY FUNCTION IF NOT EXISTS exists_test() RETURNS INT RETURN 1")
      },
      condition = "INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS",
      parameters = Map.empty[String, String],
      context = ExpectedContext(
        fragment = "CREATE TEMPORARY FUNCTION IF NOT EXISTS exists_test() RETURNS INT RETURN 1",
        start = 0,
        stop = 73
      )
    )

    // SELECT on non-existent function should fail
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT exists_test()")
      },
      condition = "UNRESOLVED_ROUTINE",
      parameters = Map(
        "routineName" -> "`exists_test`",
        "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"
      ),
      context = ExpectedContext(
        fragment = "exists_test()",
        start = 7,
        stop = 19
      )
    )

    checkError(
      exception = intercept[ParseException] {
        sql(
          "CREATE TEMPORARY FUNCTION IF NOT EXISTS system.session.exists_test() " +
          "RETURNS INT RETURN 2")
      },
      condition = "INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS",
      parameters = Map.empty[String, String],
      context = ExpectedContext(
        fragment = "CREATE TEMPORARY FUNCTION IF NOT EXISTS system.session.exists_test() " +
          "RETURNS INT RETURN 2",
        start = 0,
        stop = 88
      )
    )

    // SELECT on non-existent function should still fail
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT exists_test()")
      },
      condition = "UNRESOLVED_ROUTINE",
      parameters = Map(
        "routineName" -> "`exists_test`",
        "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"
      ),
      context = ExpectedContext(
        fragment = "exists_test()",
        start = 7,
        stop = 19
      )
    )
  }

  test("SECTION 6f: DDL Operations - SHOW FUNCTIONS") {
    sql("CREATE TEMPORARY FUNCTION show_test() RETURNS INT RETURN 1")

    val showTest = sql("SHOW FUNCTIONS LIKE 'show_test'").collect()
    assert(showTest.length > 0)

    val showAbs = sql("SHOW FUNCTIONS LIKE 'abs'").collect()
    assert(showAbs.length > 0)

    sql("DROP TEMPORARY FUNCTION show_test")
  }

  test("SECTION 7a: Error Cases - cannot create temp function with builtin namespace") {
    val sqlText = "CREATE TEMPORARY FUNCTION system.builtin.my_builtin() RETURNS INT RETURN 1"
    checkError(
      exception = intercept[ParseException] {
        sql(sqlText)
      },
      condition = "INVALID_TEMP_OBJ_QUALIFIER",
      sqlState = "42602",
      parameters = Map(
        "objectName" -> "`my_builtin`",
        "objectType" -> "FUNCTION",
        "qualifier" -> "`system`.`builtin`"
      ),
      context = ExpectedContext(
        fragment = sqlText,
        start = 0,
        stop = sqlText.length - 1
      )
    )
  }

  test("SECTION 7b: Error Cases - cannot create temp function with invalid database") {
    val sqlText = "CREATE TEMPORARY FUNCTION mydb.my_func() RETURNS INT RETURN 1"
    checkError(
      exception = intercept[ParseException] {
        sql(sqlText)
      },
      condition = "INVALID_TEMP_OBJ_QUALIFIER",
      sqlState = "42602",
      parameters = Map(
        "objectName" -> "`my_func`",
        "objectType" -> "FUNCTION",
        "qualifier" -> "`mydb`"
      ),
      context = ExpectedContext(
        fragment = sqlText,
        start = 0,
        stop = sqlText.length - 1
      )
    )
  }

  test("SECTION 7c: Error Cases - cannot drop builtin function (DROP FUNCTION)") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("DROP FUNCTION system.builtin.abs")
      },
      condition = "FORBIDDEN_OPERATION",
      sqlState = "42809",
      parameters = Map(
        "statement" -> "DROP",
        "objectType" -> "FUNCTION",
        "objectName" -> "`abs`"
      )
    )
  }

  test("SPARK-44800: Error Cases - DROP FUNCTION expects a persistent function") {
    sql("CREATE TEMPORARY FUNCTION drop_persistent_test() RETURNS INT RETURN 1")
    val sqlText = "DROP FUNCTION drop_persistent_test"
    try {
      checkError(
        exception = intercept[AnalysisException] {
          sql(sqlText)
        },
        condition = "EXPECT_PERSISTENT_FUNCTION_NOT_TEMP",
        sqlState = "42809",
        parameters = Map(
          "functionName" -> "`drop_persistent_test`",
          "operation" -> "DROP FUNCTION",
          "alternative" -> " Please use DROP TEMPORARY FUNCTION to drop a temporary function."
        ),
        context = ExpectedContext(
          fragment = sqlText,
          start = 0,
          stop = sqlText.length - 1
        )
      )
    } finally {
      sql("DROP TEMPORARY FUNCTION IF EXISTS drop_persistent_test")
    }
  }

  test("SECTION 7d: Error Cases - cannot create function in builtin namespace (CREATE FUNCTION)") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("CREATE FUNCTION system.builtin.my_func() RETURNS INT RETURN 1")
      },
      condition = "FORBIDDEN_OPERATION",
      sqlState = "42809",
      parameters = Map(
        "statement" -> "CREATE",
        "objectType" -> "FUNCTION",
        "objectName" -> "`my_func`"
      )
    )
  }

  test("SECTION 7d2: 2-part names with 'builtin' schema are not system namespace references") {
    // `builtin.name` in DDL should be treated as `current_catalog.builtin.name`,
    // not as a reference to the system builtin namespace.
    withDatabase("builtin") {
      sql("CREATE DATABASE IF NOT EXISTS builtin")
      sql("CREATE FUNCTION builtin.my_test_func AS 'test.org.apache.spark.sql.MyDoubleAvg'")
      // REFRESH should resolve against the schema, not the system builtin namespace
      sql("REFRESH FUNCTION builtin.my_test_func")
      sql("DROP FUNCTION builtin.my_test_func")
    }
  }

  // COMMENT ON FUNCTION is not yet supported in the parser; when added, we should reject
  // COMMENT ON FUNCTION system.builtin.<name> with FORBIDDEN_OPERATION (statement="COMMENT ON",
  // objectType="FUNCTION", objectName=...).

  test("SECTION 7e: Error Cases - cannot create duplicate functions") {
    sql("CREATE TEMPORARY FUNCTION dup_test() RETURNS INT RETURN 42")

    checkError(
      exception = intercept[AnalysisException] {
        sql("CREATE TEMPORARY FUNCTION dup_test() RETURNS TABLE(val INT) RETURN SELECT 99")
      },
      condition = "ROUTINE_ALREADY_EXISTS",
      sqlState = "42723",
      parameters = Map(
        "existingRoutineType" -> "routine",
        "newRoutineType" -> "routine",
        "routineName" -> "`dup_test`"
      )
    )

    sql("DROP TEMPORARY FUNCTION dup_test")
  }

  test("SECTION 7f: Error Cases - non-existent function error") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT non_existent_func()")
      },
      condition = "UNRESOLVED_ROUTINE",
      parameters = Map(
        "routineName" -> "`non_existent_func`",
        "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"
      ),
      context = ExpectedContext(
        fragment = "non_existent_func()",
        start = 7,
        stop = 25
      )
    )
  }

  test("SECTION 8a: Views - temp view can reference temp function") {
    sql("CREATE TEMPORARY FUNCTION view_func() RETURNS STRING RETURN 'from_temp'")
    sql("CREATE TEMPORARY VIEW temp_view AS SELECT view_func() as result")
    checkAnswer(sql("SELECT * FROM temp_view"), Row("from_temp"))
    sql("DROP VIEW temp_view")
    sql("DROP TEMPORARY FUNCTION view_func")
  }

  test("SECTION 8b: Views - view with shadowing temp function") {
    // Intent: views can reference temp functions via qualified names (session.abs) and builtin
    // via builtin.abs. withSQLConf allows creating temp abs when sessionOrder is "first" in CI.
    withSQLConf("spark.sql.functionResolution.sessionOrder" -> "second") {
      sql("CREATE TEMPORARY FUNCTION abs() RETURNS INT RETURN 777")
    }

    try {
      // View must use qualified name to access temp function
      sql("CREATE TEMPORARY VIEW shadow_view AS SELECT session.abs() as result")
      checkAnswer(sql("SELECT * FROM shadow_view"), Row(777))

      // Builtin accessible with qualification in view
      sql("CREATE TEMPORARY VIEW builtin_view AS SELECT builtin.abs(-10) as result")
      checkAnswer(sql("SELECT * FROM builtin_view"), Row(10))
    } finally {
      sql("DROP VIEW IF EXISTS shadow_view")
      sql("DROP VIEW IF EXISTS builtin_view")
      sql("DROP TEMPORARY FUNCTION IF EXISTS abs")
    }
  }

  test("SECTION 8c: Views - multiple temp functions in same view") {
    sql("CREATE TEMPORARY FUNCTION func1() RETURNS INT RETURN 1")
    sql("CREATE TEMPORARY FUNCTION func2() RETURNS INT RETURN 2")
    sql("CREATE TEMPORARY VIEW multi_func_view AS SELECT func1() + func2() as sum")
    checkAnswer(sql("SELECT * FROM multi_func_view"), Row(3))
    sql("DROP VIEW multi_func_view")
    sql("DROP TEMPORARY FUNCTION func1")
    sql("DROP TEMPORARY FUNCTION func2")
  }

  test("SECTION 8d: Views - nested views with temp functions") {
    sql("CREATE TEMPORARY FUNCTION nested_func() RETURNS INT RETURN 100")
    sql("CREATE TEMPORARY VIEW inner_view AS SELECT nested_func() as val")
    sql("CREATE TEMPORARY VIEW outer_view AS SELECT val * 2 FROM inner_view")
    checkAnswer(sql("SELECT * FROM outer_view"), Row(200))
    sql("DROP VIEW outer_view")
    sql("DROP VIEW inner_view")
    sql("DROP TEMPORARY FUNCTION nested_func")
  }

  test("SECTION 9a: Multiple Functions - multiple qualified functions together") {
    sql("CREATE TEMPORARY FUNCTION add10(x INT) RETURNS INT RETURN x + 10")
    checkAnswer(
      sql("SELECT builtin.abs(-5), session.add10(5), system.builtin.upper('hello')"),
      Row(5, 15, "HELLO"))
    sql("DROP TEMPORARY FUNCTION add10")
  }

  test("SECTION 9b: Multiple Functions - qualified aggregate function") {
    // SQL functions cannot contain aggregate functions - this should error
    checkError(
      exception = intercept[AnalysisException] {
        sql("CREATE TEMPORARY FUNCTION my_avg(x DOUBLE) RETURNS DOUBLE RETURN avg(x)")
      },
      condition = "USER_DEFINED_FUNCTIONS.CANNOT_CONTAIN_COMPLEX_FUNCTIONS",
      sqlState = "42601",
      parameters = Map("queryText" -> "avg(x)")
    )
  }

  test("SECTION 9c: Multiple Functions - table function with qualified names") {
    sql("CREATE TEMPORARY FUNCTION my_range() RETURNS TABLE(id INT) RETURN SELECT * FROM range(3)")
    try {
      checkAnswer(sql("SELECT * FROM my_range()"), Seq(Row(0), Row(1), Row(2)))
      checkAnswer(sql("SELECT * FROM session.my_range()"), Seq(Row(0), Row(1), Row(2)))
      checkAnswer(sql("SELECT * FROM system.session.my_range()"), Seq(Row(0), Row(1), Row(2)))
    } finally {
      sql("DROP TEMPORARY FUNCTION my_range")
    }
  }

  test("SECTION 10a: COUNT(*) - unqualified and qualified") {
    // Unqualified count(*)
    checkAnswer(sql("SELECT count(*) FROM VALUES (1), (2), (3) AS t(a)"), Row(3))

    // Qualified as builtin.count(*)
    checkAnswer(sql("SELECT builtin.count(*) FROM VALUES (1), (2), (3) AS t(a)"), Row(3))

    // Qualified as system.builtin.count(*)
    checkAnswer(sql("SELECT system.builtin.count(*) FROM VALUES (1), (2), (3) AS t(a)"), Row(3))

    // Case insensitive qualified count(*)
    checkAnswer(sql("SELECT BUILTIN.COUNT(*) FROM VALUES (1), (2), (3) AS t(a)"), Row(3))
    checkAnswer(sql("SELECT System.Builtin.Count(*) FROM VALUES (1), (2), (3) AS t(a)"), Row(3))
  }

  test("SECTION 10b: COUNT(*) - non-builtin qualified names") {
    // spark_catalog.default.count is not recognized as the builtin count,
    // so the COUNT(*)->COUNT(1) rewrite does not apply.
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT spark_catalog.default.count(*) FROM VALUES (1), (2), (3) AS t(a)")
      },
      condition = "UNRESOLVED_ROUTINE",
      parameters = Map(
        "routineName" -> "`spark_catalog`.`default`.`count`",
        "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"
      ),
      context = ExpectedContext(
        fragment = "spark_catalog.default.count(*)",
        start = 7,
        stop = 36
      )
    )

    // 2-part name spark_catalog.count is rejected as invalid (empty namespace on session catalog)
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT spark_catalog.count(*) FROM VALUES (1), (2), (3) AS t(a)")
      },
      condition = "REQUIRES_SINGLE_PART_NAMESPACE",
      parameters = Map(
        "sessionCatalog" -> "spark_catalog",
        "identifier" -> "`count`"
      )
    )
  }

  test("SECTION 10c: COUNT(*) - count(tbl.*) blocking") {
    sql("CREATE TEMPORARY VIEW count_test_view AS SELECT 1 AS a, 2 AS b")

    // Unqualified count with table.*
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT count(count_test_view.*) FROM count_test_view")
      },
      condition = "INVALID_USAGE_OF_STAR_WITH_TABLE_IDENTIFIER_IN_COUNT",
      sqlState = "42000",
      parameters = Map("tableName" -> "`count_test_view`")
    )

    // Qualified count with table.*
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT builtin.count(count_test_view.*) FROM count_test_view")
      },
      condition = "INVALID_USAGE_OF_STAR_WITH_TABLE_IDENTIFIER_IN_COUNT",
      sqlState = "42000",
      parameters = Map("tableName" -> "`count_test_view`")
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT system.builtin.count(count_test_view.*) FROM count_test_view")
      },
      condition = "INVALID_USAGE_OF_STAR_WITH_TABLE_IDENTIFIER_IN_COUNT",
      sqlState = "42000",
      parameters = Map("tableName" -> "`count_test_view`")
    )

    sql("DROP VIEW count_test_view")
  }

  test("SECTION 11a: Security - user cannot shadow current_user") {
    // Baseline: current_user() works
    val actualUser = sql("SELECT current_user()").collect().head.getString(0)
    assert(actualUser != null)
    checkAnswer(sql("SELECT current_user() IS NOT NULL"), Row(true))

    // User creates temp function trying to shadow current_user
    sql("CREATE TEMPORARY FUNCTION current_user() RETURNS STRING RETURN 'hacker'")

    // CRITICAL: Unqualified name still resolves to builtin (NOT the temp function)
    val result = sql("SELECT current_user()").collect().head.getString(0)
    assert(result == actualUser, s"Builtin was shadowed! Got $result, expected $actualUser")
    checkAnswer(sql("SELECT current_user() IS NOT NULL"), Row(true))

    // User's shadowed function only accessible via explicit qualification
    checkAnswer(sql("SELECT session.current_user()"), Row("hacker"))

    sql("DROP TEMPORARY FUNCTION current_user")
  }

  test("SECTION 11b: Security - user cannot shadow abs") {
    // Intent: unqualified abs resolves to builtin; temp only via session.abs. withSQLConf allows
    // creating temp abs when sessionOrder is "first" in CI.
    checkAnswer(sql("SELECT builtin.abs(-5)"), Row(5))

    withSQLConf("spark.sql.functionResolution.sessionOrder" -> "second") {
      sql("CREATE TEMPORARY FUNCTION abs() RETURNS INT RETURN 999")
    }

    try {
      // Unqualified abs still resolves to builtin (security-focused order)
      checkAnswer(sql("SELECT abs(-5)"), Row(5))

      // Temp abs only accessible with qualification
      checkAnswer(sql("SELECT session.abs()"), Row(999))
    } finally {
      sql("DROP TEMPORARY FUNCTION IF EXISTS abs")
    }
  }

  test("SECTION 11c: Security - session_user and current_database") {
    // Test session_user
    sql("CREATE TEMPORARY FUNCTION session_user() RETURNS STRING RETURN 'fake_user'")
    // Should be builtin, not temp
    checkAnswer(sql("SELECT session_user() IS NOT NULL"), Row(true))
    sql("DROP TEMPORARY FUNCTION session_user")

    // Test current_database
    sql("CREATE TEMPORARY FUNCTION current_database() RETURNS STRING RETURN 'fake_db'")
    // Should be builtin, not temp
    checkAnswer(sql("SELECT current_database() IS NOT NULL"), Row(true))
    sql("DROP TEMPORARY FUNCTION current_database")
  }

  test("SECTION 11d: Parameterless functions - qualified names require explicit parentheses") {
    // Parameterless functions like current_user, current_schema are functions and should
    // be callable via qualified names WITH explicit parentheses.
    // - Qualified WITH parens: "system.builtin.current_user()" works as function call
    // - Qualified WITHOUT parens: "system.builtin.current_user" is treated as column
    //   reference (NOT auto-converted to function call) to avoid attribute resolution
    //   complexity

    // Qualified WITH parentheses should work as function calls
    checkAnswer(
      sql("SELECT system.builtin.current_user()"),
      Row(sql("SELECT current_user()").collect().head.getString(0)))
    checkAnswer(
      sql("SELECT builtin.current_user()"),
      Row(sql("SELECT current_user()").collect().head.getString(0)))
    checkAnswer(
      sql("SELECT system.builtin.current_schema()"),
      Row(sql("SELECT current_schema()").collect().head.getString(0)))
    checkAnswer(
      sql("SELECT builtin.current_schema()"),
      Row(sql("SELECT current_schema()").collect().head.getString(0)))

    // Qualified WITHOUT parentheses should fail as unresolved column
    // (NOT auto-converted to function call)
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT system.builtin.current_user")
      },
      condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
      parameters = Map(
        "objectName" -> "`system`.`builtin`.`current_user`"
      ),
      context = ExpectedContext(
        fragment = "system.builtin.current_user",
        start = 7,
        stop = 33)
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT builtin.current_user")
      },
      condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
      parameters = Map(
        "objectName" -> "`builtin`.`current_user`"
      ),
      context = ExpectedContext(
        fragment = "builtin.current_user",
        start = 7,
        stop = 26)
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT system.builtin.current_schema")
      },
      condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
      parameters = Map(
        "objectName" -> "`system`.`builtin`.`current_schema`"
      ),
      context = ExpectedContext(
        fragment = "system.builtin.current_schema",
        start = 7,
        stop = 35)
    )
  }

  // ============================================================================
  // SECTION 12: Extension Function Tests
  // ============================================================================
  // These tests verify the system.extension namespace and extension function behavior.
  // Extension functions are registered programmatically via SparkSessionExtensions
  // (e.g., Apache Sedona, Delta Lake) and cannot be tested via SQL golden files.

  test("SECTION 12a: Extension - function can be called unqualified") {
    // Extension function registered in TestExtensions
    checkAnswer(sql("SELECT test_ext_func()"), Row(9999))
  }

  test("SECTION 12b: Extension - session function resolves when no builtin conflict") {
    // Test the critical security property: extension comes before builtin before session
    sql("CREATE TEMPORARY FUNCTION session_func() RETURNS INT RETURN 1111")

    // Unqualified: resolves to session (no extension or builtin with this name)
    checkAnswer(sql("SELECT session_func()"), Row(1111))

    // Qualified
    checkAnswer(sql("SELECT session.session_func()"), Row(1111))

    // Cleanup
    sql("DROP TEMPORARY FUNCTION session_func")
  }

  test("SECTION 12c: Extension - security property: temp cannot shadow current_user") {
    // This test is already covered in SECTION 11, but we verify it works with extensions loaded
    val actualUser = sql("SELECT current_user()").collect().head.getString(0)

    sql("CREATE TEMPORARY FUNCTION current_user() RETURNS STRING RETURN 'hacker'")

    // Unqualified call should still resolve to builtin (security!)
    val unqualifiedResult = sql("SELECT current_user()").collect().head.getString(0)
    assert(unqualifiedResult == actualUser,
      s"Built-in current_user() was shadowed! Got '$unqualifiedResult', expected '$actualUser'")

    // But we can access the temp function via qualification
    checkAnswer(sql("SELECT session.current_user()"), Row("hacker"))

    sql("DROP TEMPORARY FUNCTION current_user")
  }

  test("SECTION 11e: current_path() is a builtin and returns path string") {
    val pathStr = sql("SELECT current_path()").collect().head.getString(0)
    assert(pathStr.nonEmpty && pathStr.contains("."),
      s"current_path() should return a non-empty path with qualified schemas, got: $pathStr")

    // Without-parens syntax works in ANSI mode
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val ansiPath = sql("SELECT CURRENT_PATH").collect().head.getString(0)
      assert(ansiPath == pathStr,
        s"CURRENT_PATH (no parens) should match current_path(), got: $ansiPath")
    }

    // Path reflects the current schema context
    withDatabase("current_path_test_db") {
      sql("CREATE DATABASE current_path_test_db")
      sql("USE current_path_test_db")
      try {
        val newPath = sql("SELECT current_path()").collect().head.getString(0)
        assert(newPath.contains("current_path_test_db"),
          s"current_path() should reflect USE SCHEMA, got: $newPath")
      } finally {
        sql("USE default")
      }
    }
  }

  test("SECTION 12d: Extension - SHOW FUNCTIONS includes extension functions") {
    val functions = sql("SHOW FUNCTIONS").collect().map(_.getString(0))
    assert(functions.contains("test_ext_func"),
      s"Extension function test_ext_func not found in SHOW FUNCTIONS output")
  }

  test("SECTION 12e: Extension - DESCRIBE FUNCTION works") {
    // Unqualified - extension functions should be describable
    val desc = sql("DESCRIBE FUNCTION test_ext_func").collect()
    assert(desc.nonEmpty, "DESCRIBE FUNCTION should return results for extension functions")
  }

  test("SECTION 12f: Extension - table function can be called unqualified") {
    // Extension table function registered in TestExtensions (3-part key: system.builtin)
    checkAnswer(
      sql("SELECT * FROM test_ext_table_func()"),
      Seq(Row(0L), Row(1L), Row(2L)))
  }

  test("SECTION 12g: Extension - table function with builtin qualification") {
    checkAnswer(
      sql("SELECT * FROM builtin.test_ext_table_func()"),
      Seq(Row(0L), Row(1L), Row(2L)))
    checkAnswer(
      sql("SELECT * FROM system.builtin.test_ext_table_func()"),
      Seq(Row(0L), Row(1L), Row(2L)))
  }

  test("SECTION 13a: Legacy mode - CREATE TEMPORARY FUNCTION blocked when config is true") {
    withSQLConf("spark.sql.functionResolution.sessionOrder" -> "first") {
      // Try to create a SQL temp function that shadows a builtin
      // SQL temp functions are blocked in legacy mode to preserve master behavior
      checkError(
        exception = intercept[AnalysisException] {
          sql("CREATE TEMPORARY FUNCTION abs() RETURNS INT RETURN 999")
        },
        condition = "ROUTINE_ALREADY_EXISTS",
        parameters = Map(
          "routineName" -> "`abs`",
          "newRoutineType" -> "routine",
          "existingRoutineType" -> "routine"
        )
      )

      // Try to create a temp function that shadows an extension function
      // (Extensions are stored as builtins, so same error)
      checkError(
        exception = intercept[AnalysisException] {
          sql("CREATE TEMPORARY FUNCTION test_ext_func() RETURNS INT RETURN 999")
        },
        condition = "ROUTINE_ALREADY_EXISTS",
        parameters = Map(
          "routineName" -> "`test_ext_func`",
          "newRoutineType" -> "routine",
          "existingRoutineType" -> "routine"
        )
      )
    }
  }

  test("SECTION 13b: Legacy mode - Scala UDF allowed and shadows builtin when config is true") {
    withSQLConf("spark.sql.functionResolution.sessionOrder" -> "first") {
      withTempView("test_data") {
        sql("CREATE TEMPORARY VIEW test_data AS SELECT 1 as id")

        // Create a Scala UDF that shadows abs (should be allowed in legacy mode)
        spark.udf.register("abs", (x: Int) => x + 100)

        try {
          // Unqualified abs should resolve to Scala UDF (NOT builtin)
          checkAnswer(
            sql("SELECT abs(5) FROM test_data"),
            Row(105)
          )

          // Qualified builtin.abs should still work (returns absolute value)
          checkAnswer(
            sql("SELECT builtin.abs(-5) FROM test_data"),
            Row(5)
          )

          // system.builtin.abs should also work
          checkAnswer(
            sql("SELECT system.builtin.abs(-5) FROM test_data"),
            Row(5)
          )
        } finally {
          spark.sessionState.catalog.dropTempFunction("abs", ignoreIfNotExists = true)
        }
      }
    }
  }

  test("SECTION 13c: Legacy mode - resolution order changes when config is true") {
    withSQLConf("spark.sql.functionResolution.sessionOrder" -> "first") {
      withTempView("test_data") {
        sql("CREATE TEMPORARY VIEW test_data AS SELECT 1 as id")

        // Register a Scala UDF with the same name as a builtin
        spark.udf.register("upper", (s: String) => "TEMP_" + s)

        try {
          // With legacy mode, Scala UDF should shadow builtin
          // Resolution order: session (temp) -> builtin
          checkAnswer(
            sql("SELECT upper('test') FROM test_data"),
            Row("TEMP_test")
          )

          // Explicit builtin qualification should still work
          checkAnswer(
            sql("SELECT builtin.upper('test') FROM test_data"),
            Row("TEST")
          )
        } finally {
          spark.sessionState.catalog.dropTempFunction("upper", ignoreIfNotExists = true)
        }
      }
    }
  }

  test("SECTION 13d: Session last - builtin and persistent take precedence over session") {
    withSQLConf("spark.sql.functionResolution.sessionOrder" -> "last") {
      withTempView("test_data") {
        sql("CREATE TEMPORARY VIEW test_data AS SELECT 1 as id")
        spark.udf.register("upper", (s: String) => "TEMP_" + s)
        try {
          // Unqualified upper resolves to builtin first (session is last)
          checkAnswer(
            sql("SELECT upper('test') FROM test_data"),
            Row("TEST")
          )
          checkAnswer(
            sql("SELECT session.upper('test') FROM test_data"),
            Row("TEMP_test")
          )
        } finally {
          spark.sessionState.catalog.dropTempFunction("upper", ignoreIfNotExists = true)
        }
      }
    }
  }

  test("SECTION 13e: Session last - persistent takes precedence over session when both exist") {
    withUserDefinedFunction("default.session_last_foo" -> false, "session_last_foo" -> true) {
      withSQLConf("spark.sql.functionResolution.sessionOrder" -> "last") {
        sql("CREATE FUNCTION session_last_foo() RETURNS INT RETURN 42")
        spark.udf.register("session_last_foo", () => 100)
        withTempView("t") {
          sql("CREATE TEMPORARY VIEW t AS SELECT 1")
          // Unqualified: should resolve to persistent first (session is last)
          checkAnswer(sql("SELECT session_last_foo() FROM t"), Row(42))
          // Qualified session: should resolve to temp
          checkAnswer(sql("SELECT session.session_last_foo() FROM t"), Row(100))
        }
      }
    }
  }

  test("SECTION 13f: Unresolved routine error search path reflects sessionOrder config") {
    withSQLConf("spark.sql.functionResolution.sessionOrder" -> "first") {
      checkError(
        exception = intercept[AnalysisException] { sql("SELECT no_such_func_xyz()") },
        condition = "UNRESOLVED_ROUTINE",
        parameters = Map(
          "routineName" -> "`no_such_func_xyz`",
          "searchPath" -> "[`system`.`session`, `system`.`builtin`, `spark_catalog`.`default`]"
        ),
        context = ExpectedContext(
          fragment = "no_such_func_xyz()",
          start = 7,
          stop = 24))
    }
    withSQLConf("spark.sql.functionResolution.sessionOrder" -> "last") {
      checkError(
        exception = intercept[AnalysisException] { sql("SELECT no_such_func_xyz()") },
        condition = "UNRESOLVED_ROUTINE",
        parameters = Map(
          "routineName" -> "`no_such_func_xyz`",
          "searchPath" -> "[`system`.`builtin`, `spark_catalog`.`default`, `system`.`session`]"
        ),
        context = ExpectedContext(
          fragment = "no_such_func_xyz()",
          start = 7,
          stop = 24))
    }
  }

  test("SECTION 13g: Multi-part name with invalid namespace yields " +
    "REQUIRES_SINGLE_PART_NAMESPACE") {
    // A 3-part name like x.y.func where x is not a known catalog falls back to the session
    // catalog with a multi-part namespace, which the session catalog does not support.
    checkError(
      exception = intercept[AnalysisException] { sql("SELECT x.y.no_such_xyz()") },
      condition = "REQUIRES_SINGLE_PART_NAMESPACE",
      parameters = Map(
        "sessionCatalog" -> "spark_catalog",
        "identifier" -> "`x`.`y`.`no_such_xyz`"
      ))
  }

  test("SECTION 13h: Legacy mode - default behavior allows registration but builtin wins") {
    // Without setting the config (default is second), registration is allowed
    // but resolution order ensures builtins take precedence
    spark.udf.register("length", (s: String) => 999)

    try {
      withTempView("test_data") {
        sql("CREATE TEMPORARY VIEW test_data AS SELECT 'test' as str")

        // Unqualified length should resolve to builtin (NOT temp function)
        checkAnswer(
          sql("SELECT length(str) FROM test_data"),
          Row(4)  // builtin length of "test"
        )

        // session.length should resolve to temp function
        checkAnswer(
          sql("SELECT session.length(str) FROM test_data"),
          Row(999)
        )
      }
    } finally {
      spark.sessionState.catalog.dropTempFunction("length", ignoreIfNotExists = true)
    }
  }

  test("SECTION 14: FunctionIdentifier structure for system namespaces") {
    withTempView("test_data") {
      sql("CREATE TEMPORARY VIEW test_data AS SELECT 1 as id")

      // Register a temporary function
      spark.udf.register("test_temp_func", (x: Int) => x + 1)

      try {
        // Verify the function works
        checkAnswer(
          sql("SELECT test_temp_func(5) FROM test_data"),
          Row(6)
        )

        // Check internal structure - temporary functions should have both database and catalog set
        val catalog = spark.sessionState.catalog
        val tempFuncIdent = catalog.listFunctions("default", "test_temp_func")
          .find(_._1.funcName == "test_temp_func")

        assert(tempFuncIdent.isDefined, "Temporary function should be found")
        // The function is stored internally with system catalog qualification
        // This is an implementation detail but important for disambiguation

        // Verify extension functions work - they are treated as builtins
        checkAnswer(
          sql("SELECT test_ext_func() FROM test_data"),
          Row(9999)
        )

        // Builtin qualification works for extensions too
        checkAnswer(
          sql("SELECT builtin.test_ext_func() FROM test_data"),
          Row(9999)
        )
      } finally {
        spark.sessionState.catalog.dropTempFunction("test_temp_func", ignoreIfNotExists = true)
      }
    }
  }
  test("SECTION 15a: Persistent Shadowing - 'custom_builtin' database shadows session builtin") {
    withDatabase("custom_builtin") {
      sql("CREATE DATABASE custom_builtin")
      // Create a persistent SQL function 'custom_builtin.abs'
      sql("CREATE FUNCTION custom_builtin.abs(x INT) RETURNS INT RETURN x * 10")

      // 'custom_builtin.abs' should resolve to our persistent function
      checkAnswer(sql("SELECT custom_builtin.abs(5)"), Row(50))

      // 'system.builtin.abs' should still resolve to the true system builtin
      checkAnswer(sql("SELECT system.builtin.abs(-5)"), Row(5))
      // Drop function before dropping DB so registry cache stays clean
      sql("DROP FUNCTION IF EXISTS custom_builtin.abs")
    }
  }

  test("SECTION 15b: Persistent Shadowing - 'custom_session' database shadows session temp") {
    withDatabase("custom_session") {
      sql("CREATE DATABASE custom_session")
      // Create a persistent SQL function 'custom_session.my_func'
      sql("CREATE FUNCTION custom_session.my_func() RETURNS STRING RETURN 'persistent'")

      // Create a temp function with the same name
      sql("CREATE TEMPORARY FUNCTION my_func() RETURNS STRING RETURN 'temp'")

      try {
        // 'custom_session.my_func' should resolve to persistent function
        checkAnswer(sql("SELECT custom_session.my_func()"), Row("persistent"))

        // Unqualified 'my_func' resolves to temp
        checkAnswer(sql("SELECT my_func()"), Row("temp"))

        // 'system.session.my_func' should resolve to the temp function
        checkAnswer(sql("SELECT system.session.my_func()"), Row("temp"))
      } finally {
        sql("DROP TEMPORARY FUNCTION my_func")
      }
      // Drop persistent function before dropping DB so registry cache stays clean
      sql("DROP FUNCTION IF EXISTS custom_session.my_func")
    }
  }

  test("SECTION 15c: Fallback to Session Catalog - missing persistent func in 'builtin'") {
    withDatabase("builtin") {
      sql("CREATE DATABASE builtin")
      // builtin.abs does NOT exist in the persistent 'builtin' database.
      // The persistent 'builtin' schema has no abs, so builtin.abs falls back to system builtin.
      checkAnswer(sql("SELECT builtin.abs(-5)"), Row(5))
    }
  }

  test("SECTION 16: Default persistentCatalogFirst is true - current catalog wins without config") {
    withDatabase("builtin") {
      sql("CREATE DATABASE builtin")
      sql("CREATE FUNCTION builtin.abs(x INT) RETURNS INT RETURN x * 100")
      checkAnswer(sql("SELECT builtin.abs(-5)"), Row(-500))
      checkAnswer(sql("SELECT system.builtin.abs(-5)"), Row(5))
      sql("DROP FUNCTION IF EXISTS builtin.abs")
    }
  }

  test("SECTION 16a: persistentCatalogFirst=false (explicit) - system catalog wins") {
    withSQLConf("spark.sql.legacy.persistentCatalogFirst" -> "false") {
      withDatabase("builtin") {
        sql("CREATE DATABASE builtin")
        sql("CREATE FUNCTION builtin.abs(x INT) RETURNS INT RETURN x * 100")
        checkAnswer(sql("SELECT builtin.abs(-5)"), Row(5))
        checkAnswer(sql("SELECT system.builtin.abs(-5)"), Row(5))
        sql("DROP FUNCTION IF EXISTS builtin.abs")
      }
    }
  }

  test("SECTION 16b: persistentCatalogFirst=true (legacy) - persistent catalog wins") {
    withSQLConf("spark.sql.legacy.persistentCatalogFirst" -> "true") {
      withDatabase("builtin") {
        sql("CREATE DATABASE builtin")
        sql("CREATE FUNCTION builtin.abs(x INT) RETURNS INT RETURN x * 100")
        checkAnswer(sql("SELECT builtin.abs(5)"), Row(500))
        checkAnswer(sql("SELECT system.builtin.abs(-5)"), Row(5))
        sql("DROP FUNCTION IF EXISTS builtin.abs")
      }
    }
  }

  test("SECTION 16c: persistentCatalogFirst=false - session namespace prioritization") {
    withSQLConf("spark.sql.legacy.persistentCatalogFirst" -> "false") {
      withDatabase("session") {
        sql("CREATE DATABASE session")
        sql("CREATE FUNCTION session.test_func() RETURNS STRING RETURN 'persistent'")
        sql("CREATE TEMPORARY FUNCTION test_func() RETURNS STRING RETURN 'temp'")
        try {
          checkAnswer(sql("SELECT session.test_func()"), Row("temp"))
          checkAnswer(sql("SELECT system.session.test_func()"), Row("temp"))
        } finally {
          sql("DROP TEMPORARY FUNCTION test_func")
        }
        sql("DROP FUNCTION IF EXISTS session.test_func")
      }
    }
  }

  test("SECTION 16d: persistentCatalogFirst=true - persistent catalog wins") {
    withSQLConf("spark.sql.legacy.persistentCatalogFirst" -> "true") {
      withDatabase("session") {
        sql("CREATE DATABASE session")
        sql("CREATE FUNCTION session.test_func() RETURNS STRING RETURN 'persistent'")
        checkAnswer(sql("SELECT session.test_func()"), Row("persistent"))
        sql("DROP FUNCTION IF EXISTS session.test_func")
      }
    }
  }

  test("SECTION 16e: persistentCatalogFirst=false - fallback when persistent doesn't exist") {
    withSQLConf("spark.sql.legacy.persistentCatalogFirst" -> "false") {
      withDatabase("builtin") {
        sql("CREATE DATABASE builtin")
        checkAnswer(sql("SELECT builtin.abs(-5)"), Row(5))
        checkAnswer(sql("SELECT builtin.coalesce(1, 2)"), Row(1))
      }
    }
  }

  test("SECTION 16f: persistentCatalogFirst=true - fallback when persistent doesn't exist") {
    withSQLConf("spark.sql.legacy.persistentCatalogFirst" -> "true") {
      withDatabase("builtin") {
        sql("CREATE DATABASE builtin")
        checkAnswer(sql("SELECT builtin.abs(-5)"), Row(5))
        checkAnswer(sql("SELECT builtin.coalesce(1, 2)"), Row(1))
      }
    }
  }

  test("SECTION 16g: persistentCatalogFirst=true - persistent wins over temp") {
    withSQLConf("spark.sql.legacy.persistentCatalogFirst" -> "true") {
      withDatabase("session") {
        sql("CREATE DATABASE session")
        sql("CREATE FUNCTION session.test_func() RETURNS STRING RETURN 'persistent'")
        sql("CREATE TEMPORARY FUNCTION test_func() RETURNS STRING RETURN 'temp'")
        try {
          checkAnswer(sql("SELECT session.test_func()"), Row("persistent"))
        } finally {
          sql("DROP TEMPORARY FUNCTION test_func")
        }
        sql("DROP FUNCTION IF EXISTS session.test_func")
      }
    }
  }

  test("SECTION 16h: persistentCatalogFirst=false - table function resolves to system builtin") {
    withSQLConf("spark.sql.legacy.persistentCatalogFirst" -> "false") {
      withDatabase("builtin") {
        sql("CREATE DATABASE builtin")
        // No persistent table function named range; builtin.range(3) resolves to system
        checkAnswer(sql("SELECT * FROM builtin.range(3)"), Seq(Row(0), Row(1), Row(2)))
        checkAnswer(sql("SELECT * FROM system.builtin.range(3)"), Seq(Row(0), Row(1), Row(2)))
      }
    }
  }

  test("SECTION 16i: persistentCatalogFirst=true - persistent table function wins") {
    withSQLConf("spark.sql.legacy.persistentCatalogFirst" -> "true") {
      withDatabase("builtin") {
        sql("CREATE DATABASE builtin")
        sql("CREATE FUNCTION builtin.my_tvf() RETURNS TABLE(id INT) RETURN SELECT 1 AS id")
        try {
          checkAnswer(sql("SELECT * FROM builtin.my_tvf()"), Row(1))
          checkAnswer(sql("SELECT * FROM system.builtin.range(2)"), Seq(Row(0), Row(1)))
        } finally {
          sql("DROP FUNCTION IF EXISTS builtin.my_tvf")
        }
      }
    }
  }

  test("SECTION 16j: Non-default catalog - builtin still resolves to system when prioritized") {
    withSQLConf(
      "spark.sql.catalog.othercat" -> classOf[InMemoryTableCatalog].getName,
      SQLConf.DEFAULT_CATALOG.key -> "othercat",
      "spark.sql.legacy.persistentCatalogFirst" -> "false") {
      // Current catalog is othercat (no builtin namespace); builtin.abs resolves to system
      checkAnswer(sql("SELECT builtin.abs(-5)"), Row(5))
      checkAnswer(sql("SELECT system.builtin.abs(-5)"), Row(5))
    }
  }

  test("SECTION 17a: SPARK-57758 built-in fast-path respects dynamic session order") {
    withTempView("t") {
      sql("CREATE TEMPORARY VIEW t AS SELECT 1 AS id")
      // Register a temp function shadowing builtin `abs` (overrideIfExists allows any order).
      spark.udf.register("abs", (x: Int) => x + 100)
      try {
        // Default order (second): builtin precedes session, so the fast-path returns the builtin
        // and the temp is reachable only via `session.` qualification.
        withSQLConf("spark.sql.functionResolution.sessionOrder" -> "second") {
          checkAnswer(sql("SELECT abs(-5) FROM t"), Row(5))
          checkAnswer(sql("SELECT session.abs(-5) FROM t"), Row(95))
        }
        // first: session precedes builtin, so the fast-path is bypassed and the temp shadows the
        // builtin for unqualified names. Same session, so this also exercises per-pass recompute.
        withSQLConf("spark.sql.functionResolution.sessionOrder" -> "first") {
          checkAnswer(sql("SELECT abs(-5) FROM t"), Row(95))
          checkAnswer(sql("SELECT builtin.abs(-5) FROM t"), Row(5))
        }
      } finally {
        spark.sessionState.catalog.dropTempFunction("abs", ignoreIfNotExists = true)
      }
    }
  }

  test("SECTION 17b: SPARK-57758 built-in table-function fast-path") {
    // Smoke test that built-in / extension table functions resolve unqualified. Under the default
    // path `system.builtin` leads, so the slow loop's first candidate is already the built-in --
    // this yields the same rows whether or not the fast-path fires, and so does not by itself
    // distinguish the gate's on/off behavior. That signal is asserted by
    // CatalogManagerSuite.isBuiltinFirstOnPath and by SECTION 17c/17d/17e.
    checkAnswer(sql("SELECT * FROM range(3)"), Seq(Row(0), Row(1), Row(2)))
    // Extension table functions (stored as builtins) also resolve unqualified.
    checkAnswer(sql("SELECT * FROM test_ext_table_func()"), Seq(Row(0L), Row(1L), Row(2L)))
  }

  test("SECTION 17c: SPARK-57758 fast-path is bypassed when a catalog precedes system.builtin") {
    // SPARK-57758 regression guard: the built-in fast-path is safe only when `system.builtin` is
    // the FIRST path entry. A custom `SET PATH` can place a catalog/schema before `system.builtin`,
    // and an unqualified name found there must win over the built-in -- the fast-path must not
    // short-circuit to the built-in. (The default `sessionOrder` modes always keep catalogs after
    // `system.builtin`, so only a custom SET PATH exercises this.)
    withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
      withDatabase("path_abs_shadow") {
        sql("CREATE DATABASE path_abs_shadow")
        // Persistent function shadowing the built-in `abs`.
        sql("CREATE FUNCTION path_abs_shadow.abs(x INT) RETURNS INT RETURN x * 10")
        try {
          // Catalog before system.builtin: the persistent `abs` must win (50), not the
          // built-in (5). Pre-fix, the fast-path returned the built-in here.
          sql("SET PATH = spark_catalog.path_abs_shadow, system.builtin")
          checkAnswer(sql("SELECT abs(5)"), Row(50))
          // system.builtin first: the fast-path is enabled and resolves the built-in (abs(-5) = 5),
          // confirming the optimization still applies when builtin leads the path.
          sql("SET PATH = system.builtin, spark_catalog.path_abs_shadow")
          checkAnswer(sql("SELECT abs(-5)"), Row(5))
        } finally {
          sql("SET PATH = DEFAULT_PATH")
          sql("DROP FUNCTION IF EXISTS path_abs_shadow.abs")
        }
      }
    }
  }

  test("SECTION 17d: SPARK-57758 table-function fast-path is bypassed when a catalog precedes " +
      "system.builtin") {
    // Table-function counterpart of SECTION 17c: the table-function fast-path shares the same
    // `builtinFastPathSafe` gate, so a persistent table function in a schema placed before
    // `system.builtin` via `SET PATH` must win over the built-in TVF of the same name.
    withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
      withDatabase("path_range_shadow") {
        sql("CREATE DATABASE path_range_shadow")
        // Persistent table function shadowing the built-in `range` (ignores its argument).
        sql("CREATE FUNCTION path_range_shadow.range(n INT) RETURNS TABLE(id INT) RETURN SELECT 99")
        try {
          // Catalog before system.builtin: the persistent `range` must win (one row [99]), not the
          // built-in `range(1)` (one row [0]). Pre-fix, the fast-path returned the built-in here.
          sql("SET PATH = spark_catalog.path_range_shadow, system.builtin")
          checkAnswer(sql("SELECT * FROM range(1)"), Row(99))
          // system.builtin first: the fast-path resolves the built-in `range(1)` (one row [0]).
          sql("SET PATH = system.builtin, spark_catalog.path_range_shadow")
          checkAnswer(sql("SELECT * FROM range(1)"), Row(0))
        } finally {
          sql("SET PATH = DEFAULT_PATH")
          sql("DROP FUNCTION IF EXISTS path_range_shadow.range")
        }
      }
    }
  }

  test("SECTION 17e: SPARK-57758 built-in fast-path raises the built-in's argument error rather " +
      "than falling through to a same-named session function") {
    // Invariant: the fast-path and the slow candidate loop must fail on the SAME candidate.
    // `resolveScalarFunctionByIdentifier` returns None only when the built-in is absent; an
    // existing built-in invoked with bad arity throws. So with `system.builtin` first, an
    // unqualified `abs(1, 2)` must hit the built-in `abs` (1-arg) and raise its argument error --
    // it must NOT silently fall through to a compatible 2-arg session `abs`. The slow loop would
    // also hit `system.builtin.abs` first and throw, so the two paths stay equivalent.
    withTempView("t") {
      sql("CREATE TEMPORARY VIEW t AS SELECT 1 AS id")
      spark.udf.register("abs", (x: Int, y: Int) => x + y)
      try {
        withSQLConf("spark.sql.functionResolution.sessionOrder" -> "second") {
          // The 2-arg session function is reachable via explicit `session.` qualification...
          checkAnswer(sql("SELECT session.abs(1, 2) FROM t"), Row(3))
          // ...but the unqualified name resolves to the built-in `abs` first and raises its
          // argument error instead of resolving the 2-arg session function.
          intercept[AnalysisException](sql("SELECT abs(1, 2) FROM t").collect())
        }
      } finally {
        spark.sessionState.catalog.dropTempFunction("abs", ignoreIfNotExists = true)
      }
    }
  }

  test("SECTION 17f: SPARK-57758 per-pass memo recomputes for a SQL-function body whose pinned " +
      "path differs from the caller") {
    // The subtlest recompute trigger: a SQL-function body runs under a FRESH AnalysisContext
    // carrying the function's own stored resolution path (not the caller's). The memo lives on the
    // context, so the body computes its own path within the same analysis pass as the outer query.
    // Here the body's `abs` is pinned to the built-in (created under a builtin-first path) while
    // the caller resolves the unqualified `abs` to a shadowing persistent function (catalog-first)
    // -- so a single statement must yield both resolutions, proving neither context reuses the
    // other's memo.
    withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
      withDatabase("path_body") {
        sql("CREATE DATABASE path_body")
        // Persistent `abs` shadowing the built-in for the caller's catalog-first path.
        sql("CREATE FUNCTION path_body.abs(x INT) RETURNS INT RETURN x * 10")
        try {
          // Create the function body while `system.builtin` leads -> the body's unqualified `abs`
          // is pinned to the built-in.
          sql("SET PATH = system.builtin, spark_catalog.path_body")
          sql("CREATE FUNCTION path_body.use_abs(x INT) RETURNS INT RETURN abs(x)")
          // Caller path puts the catalog first -> a top-level unqualified `abs` resolves to the
          // persistent `abs` (x * 10), while the body keeps resolving its `abs` to the built-in.
          sql("SET PATH = spark_catalog.path_body, system.builtin")
          checkAnswer(
            sql("SELECT abs(-5) AS top, path_body.use_abs(-5) AS body"),
            Row(-50, 5))
        } finally {
          sql("SET PATH = DEFAULT_PATH")
          sql("DROP FUNCTION IF EXISTS path_body.use_abs")
          sql("DROP FUNCTION IF EXISTS path_body.abs")
        }
      }
    }
  }

  test("SPARK-62178: disabled OBJECT_PICK does not hide a user function") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      sql("CREATE TEMPORARY FUNCTION object_pick(a INT, b INT) RETURNS INT RETURN a + b")
      try {
        checkAnswer(sql("SELECT object_pick(1, 2)"), Row(3))
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS object_pick")
      }
    }
  }

  test("SPARK-62179: disabled OBJECT_DELETE does not hide a user function") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      sql("CREATE TEMPORARY FUNCTION object_delete(a INT, b INT) RETURNS INT RETURN a + b")
      try {
        checkAnswer(sql("SELECT object_delete(1, 2)"), Row(3))
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS object_delete")
      }
    }
  }
}

/**
 * Test extension that registers mock extension functions.
 * This simulates what real extensions like Apache Sedona would do.
 */
class TestExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    // Register a mock extension scalar function
    // Use the full 11-parameter ExpressionInfo constructor
    extensions.injectFunction(
      (FunctionIdentifier("test_ext_func"),
       new ExpressionInfo(
         "org.apache.spark.sql.FunctionQualificationSuite",  // className
         "",                                                  // db
         "test_ext_func",                                     // name
         "Returns 9999 for testing",                          // usage
         "",                                                  // arguments
         "",                                                  // examples
         "",                                                  // note
         "",                                                  // group
         "4.2.0",                                             // since
         "",                                                  // deprecated
         ""),                                                 // source (empty is allowed)
       (exprs: Seq[Expression]) => Literal(9999, IntegerType))
    )
    // Register a mock extension table function (returns 3 rows: 0, 1, 2)
    extensions.injectTableFunction(
      (FunctionIdentifier("test_ext_table_func"),
       new ExpressionInfo(
         "org.apache.spark.sql.FunctionQualificationSuite",
         "",
         "test_ext_table_func",
         "Returns a 3-row table for testing",
         "",
         "",
         "",
         "table_funcs",
         "4.2.0",
         "",
         ""),
       (_: Seq[Expression]) => Range(0, 3, 1, None, Range.getOutputAttrs, isStreaming = false))
    )
  }
}
