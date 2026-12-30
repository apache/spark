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

import java.text.SimpleDateFormat
import java.util.Locale

import org.apache.spark.{SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.SQLFunctionExpression
import org.apache.spark.sql.catalyst.catalog.SQLFunction
import org.apache.spark.sql.catalyst.expressions.{Cast, Explode, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.objects.AssertNestedNotNull
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, IntegerType, StructType}

/**
 * Test suite for SQL user-defined functions (UDFs).
 */
class SQLFunctionSuite extends SharedSparkSession {
  import testImplicits._

  protected override def beforeAll(): Unit = {
    super.beforeAll()
    Seq((0, 1), (1, 2)).toDF("a", "b").createOrReplaceTempView("t")
  }

  test("SPARK-62156: signatures with case-sensitive OBJECT attributes stay accessible") {
    val objectType = "OBJECT<a: INT, A: INT>"
    val createScalar = s"CREATE FUNCTION object_f(x $objectType) RETURNS $objectType RETURN x"
    withUserDefinedFunction("object_f" -> false, "object_tf" -> false) {
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "true") {
        sql(createScalar)
        sql(s"CREATE FUNCTION object_tf() RETURNS TABLE(o $objectType) " +
          s"RETURN SELECT CAST(NULL AS $objectType)")
      }
      // A new session, so that the signatures are loaded from the catalog.
      val session = spark.newSession()
      session.conf.set(SQLConf.OBJECT_TYPE_ENABLED.key, "true")
      session.conf.set(SQLConf.CASE_SENSITIVE.key, "false")
      assert(session.sql("DESCRIBE FUNCTION object_f").collect()
        .exists(_.getString(0).contains("OBJECT<a: INT, A: INT>")))
      checkAnswer(session.sql("SELECT object_f(NULL) IS NULL"), Row(true))
      checkAnswer(session.sql("SELECT o IS NULL FROM object_tf()"), Row(true))
      session.sql("DROP FUNCTION object_f")
      session.sql("DROP FUNCTION object_tf")
      // A new signature is still checked.
      checkError(
        exception = intercept[AnalysisException](session.sql(createScalar)),
        condition = "OBJECT_DUPLICATE_ATTRIBUTE",
        sqlState = "42711",
        parameters = Map(
          "attributeName" -> "`A`", "objectType" -> "\"OBJECT<a: INT, A: INT>\""),
        context = ExpectedContext(
          fragment = objectType,
          start = createScalar.indexOf(objectType),
          stop = createScalar.indexOf(objectType) + objectType.length - 1))
    }
  }

  test("SPARK-62156: parameter defaults with case-sensitive OBJECT attributes stay accessible") {
    val objectType = "OBJECT<a: INT, A: INT>"
    val params = s"x $objectType DEFAULT CAST(NULL AS $objectType), y INT DEFAULT 1"
    withUserDefinedFunction("object_df" -> false, "object_dtf" -> false) {
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "true") {
        sql(s"CREATE FUNCTION object_df($params) RETURNS INT RETURN y")
        sql(s"CREATE FUNCTION object_dtf($params) RETURNS TABLE(y INT) RETURN SELECT y")
      }
      // A new session, so that the functions are loaded from the catalog.
      val session = spark.newSession()
      session.conf.set(SQLConf.OBJECT_TYPE_ENABLED.key, "true")
      session.conf.set(SQLConf.CASE_SENSITIVE.key, "false")
      Seq(
        "SELECT object_df(y => 2)" -> 2,
        "SELECT object_df(NULL, y => 3)" -> 3,
        "SELECT object_df()" -> 1,
        "SELECT object_df(NULL, 5)" -> 5,
        "SELECT * FROM object_dtf(y => 2)" -> 2,
        "SELECT * FROM object_dtf()" -> 1).foreach { case (query, expected) =>
        checkAnswer(session.sql(query), Row(expected))
      }
      // The default of a new function is still checked.
      val create = "CREATE FUNCTION object_df2(b BOOLEAN DEFAULT " +
        s"(CAST(NULL AS $objectType) IS NULL)) RETURNS BOOLEAN RETURN b"
      val e = intercept[AnalysisException](session.sql(create))
      assert(e.getCondition === "OBJECT_DUPLICATE_ATTRIBUTE")
    }
  }

  test("SPARK-62156: CREATE FUNCTION can call case-sensitive SQL table functions") {
    val objectType = "OBJECT<a: INT, A: INT>"
    withUserDefinedFunction(
        "object_dtf_c" -> false,
        "object_tf_c" -> false,
        "object_caller_dtf" -> false,
        "object_caller_tf" -> false) {
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "true") {
        sql(s"CREATE FUNCTION object_dtf_c(x $objectType DEFAULT CAST(NULL AS $objectType), " +
          "y INT DEFAULT 1) RETURNS TABLE(y INT) RETURN SELECT y")
        sql(s"CREATE FUNCTION object_tf_c() RETURNS TABLE(o $objectType) " +
          s"RETURN SELECT CAST(NULL AS $objectType)")
      }
      val session = spark.newSession()
      session.conf.set(SQLConf.OBJECT_TYPE_ENABLED.key, "true")
      session.conf.set(SQLConf.CASE_SENSITIVE.key, "false")
      session.sql("CREATE FUNCTION object_caller_dtf() RETURNS TABLE(y INT) " +
        "RETURN SELECT * FROM object_dtf_c()")
      session.sql("CREATE FUNCTION object_caller_tf() RETURNS TABLE(b BOOLEAN) " +
        "RETURN SELECT o IS NULL FROM object_tf_c()")
      checkAnswer(session.sql("SELECT * FROM object_caller_dtf()"), Row(1))
      checkAnswer(session.sql("SELECT * FROM object_caller_tf()"), Row(true))
      // A new table function's own body or default is still checked.
      val badDefault = s"CREATE FUNCTION bad_tf1(x $objectType " +
        s"DEFAULT CAST(NULL AS $objectType)) RETURNS TABLE(y INT) RETURN SELECT 1"
      val badBody = "CREATE FUNCTION bad_tf2() RETURNS TABLE(b BOOLEAN) " +
        s"RETURN SELECT CAST(NULL AS $objectType) IS NULL"
      Seq(badDefault, badBody).foreach { stmt =>
        val e = intercept[AnalysisException](session.sql(stmt))
        assert(e.getCondition === "OBJECT_DUPLICATE_ATTRIBUTE")
      }
    }
  }

  test("SPARK-62156: load a SQL function under a captured conf with a removed config") {
    withUserDefinedFunction("removed_conf_f" -> false) {
      // The signature is parsed under the captured conf as it is, without copying or validating it.
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
        sql("CREATE FUNCTION removed_conf_f(x OBJECT<a: INT>) RETURNS INT RETURN 1")
      }
      val function = spark.sessionState.catalog.externalCatalog
        .getFunction("default", "removed_conf_f")
      // Views and SQL functions restore the configs captured by older versions unvalidated.
      val capturedConf = new SQLConf()
      capturedConf.setConf(SQLConf.OBJECT_TYPE_ENABLED, true)
      capturedConf.settings.put(
        "spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false")
      SQLConf.withExistingConf(capturedConf) {
        val loaded = SQLFunction.fromCatalogFunction(function, spark.sessionState.sqlParser)
        assert(loaded.inputParam.get.fieldNames.toSeq === Seq("x"))
      }
    }
  }

  test("SPARK-59970: a SQL function does not inherit the IDENTIFIER-clause variables of the " +
    "functions it calls") {
    withUserDefinedFunction("ident_callee" -> false, "ident_caller" -> false) {
      sql("DECLARE OR REPLACE VARIABLE ident_col STRING DEFAULT 'a'")
      try {
        // The callee may only be created with the legacy flag; its dependency on `ident_col` is
        // its own and is not persisted.
        withSQLConf(SQLConf.VARIABLES_UNDER_IDENTIFIER_IN_VIEW.key -> "true") {
          sql("CREATE FUNCTION ident_callee(x INT) RETURNS INT " +
            "RETURN (SELECT IDENTIFIER(ident_col) FROM VALUES (1) AS T(a))")
        }
        checkAnswer(sql("SELECT ident_callee(0)"), Row(1))
        // Expanding the callee must not attribute `ident_col` to the caller: creating the caller
        // succeeds without the flag. (The variable must still exist, since the callee's body is
        // inlined and its IDENTIFIER clause is evaluated during this analysis.)
        sql("CREATE FUNCTION ident_caller(x INT) RETURNS INT RETURN ident_callee(x) + 1")
        // A direct IDENTIFIER read in the caller's own body is still rejected.
        checkError(
          exception = intercept[AnalysisException] {
            sql("CREATE FUNCTION ident_caller2(x INT) RETURNS INT " +
              "RETURN ident_callee(x) + (SELECT IDENTIFIER(ident_col) FROM VALUES (1) AS T(a))")
          },
          condition = "INVALID_TEMP_OBJ_REFERENCE",
          parameters = Map(
            "obj" -> "FUNCTION",
            "objName" -> "`default`.`ident_caller2`",
            "tempObj" -> "VARIABLE",
            "tempObjName" -> "`ident_col`"))
        checkAnswer(sql("SELECT ident_caller(0)"), Row(2))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS ident_col")
      }
    }
  }

  test("SPARK-59970: IDENTIFIER-clause variables are stored for a temporary function only") {
    val variableNamesKey = "referredTempVariableNames"
    withUserDefinedFunction("ident_temp_fn" -> true, "ident_perm_fn" -> false) {
      sql("DECLARE OR REPLACE VARIABLE ident_col STRING DEFAULT 'a'")
      try {
        // A temporary function records the variable in its properties, as it does a direct
        // reference. The property is informational and is not consulted when the body is
        // re-analyzed: a function body resolves variables from the caller's context.
        sql("CREATE TEMPORARY FUNCTION ident_temp_fn(x INT) RETURNS INT " +
          "RETURN (SELECT IDENTIFIER(ident_col) FROM VALUES (1) AS T(a))")
        // Temporary functions are registered under the qualified `system.session` namespace.
        val tempFn = spark.sessionState.functionRegistry
          .lookupFunctionBuilder(FunctionIdentifier(
            "ident_temp_fn",
            Some(CatalogManager.SESSION_NAMESPACE),
            Some(CatalogManager.SYSTEM_CATALOG_NAME))).get
          .apply(Seq(Literal(0))) match {
            case f: SQLFunctionExpression => f.function
            case other => fail(s"unexpected builder result: $other")
          }
        assert(tempFn.properties(variableNamesKey) === """[["ident_col"]]""")

        // A persistent function created under the legacy flag stores no temporary variable, as a
        // persisted view does not: the dependency is tolerated, not persisted.
        withSQLConf(SQLConf.VARIABLES_UNDER_IDENTIFIER_IN_VIEW.key -> "true") {
          sql("CREATE FUNCTION ident_perm_fn(x INT) RETURNS INT " +
            "RETURN (SELECT IDENTIFIER(ident_col) FROM VALUES (1) AS T(a))")
        }
        val permFn = SQLFunction.fromCatalogFunction(
          spark.sessionState.catalog.getFunctionMetadata(
            FunctionIdentifier("ident_perm_fn", Some("default"))),
          spark.sessionState.sqlParser)
        assert(permFn.properties(variableNamesKey) === "[]")
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS ident_col")
      }
    }
  }

  test("SQL scalar function") {
    withUserDefinedFunction("area" -> false) {
      sql(
        """
          |CREATE FUNCTION area(width DOUBLE, height DOUBLE)
          |RETURNS DOUBLE
          |RETURN width * height
          |""".stripMargin)
      checkAnswer(sql("SELECT area(1, 2)"), Row(2))
      checkAnswer(sql("SELECT area(a, b) FROM t"), Seq(Row(0), Row(2)))
    }
  }

  test("SQL scalar function with subquery in the function body") {
    withUserDefinedFunction("foo" -> false) {
      withTable("tbl") {
        sql("CREATE TABLE tbl AS SELECT * FROM VALUES (1, 2), (1, 3), (2, 3) t(a, b)")
        sql(
          """
            |CREATE FUNCTION foo(x INT) RETURNS INT
            |RETURN SELECT SUM(b) FROM tbl WHERE x = a;
            |""".stripMargin)
        checkAnswer(sql("SELECT foo(1)"), Row(5))
        checkAnswer(sql("SELECT foo(a) FROM t"), Seq(Row(null), Row(5)))
      }
    }
  }

  test("SPARK-61494: the body of a SQL function does not reference the query around the " +
    "subquery that calls the function") {
    withUserDefinedFunction("outer_name_fn" -> true, "outer_col_fn" -> true) {
      sql("DECLARE OR REPLACE VARIABLE outer_name INT DEFAULT 100")
      try {
        sql("CREATE TEMPORARY FUNCTION outer_name_fn() RETURNS INT RETURN outer_name")
        // `outer_name` in the body is the variable, not the column of the calling query.
        checkAnswer(sql("SELECT outer_name_fn() FROM VALUES (5) AS t(outer_name)"), Row(100))
        val inSubquery = "SELECT (SELECT outer_name_fn()) FROM VALUES (5) AS t(outer_name)"
        checkAnswer(sql(inSubquery), Row(100))
        // The legacy conf restores the column of the calling query, also for a function that was
        // created before it was set, and also while optional references are enabled.
        withSQLConf(
          SQLConf.LEGACY_SQL_FUNCTION_BODY_RESOLVES_OUTER_REFERENCES.key -> "true") {
          checkAnswer(sql(inSubquery), Row(5))
          withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
            checkAnswer(sql(inSubquery), Row(5))
          }
        }
        // So does an optional reference in the body, whose analysis replaces it like that of a
        // function called outside of a subquery.
        withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
          sql("CREATE TEMPORARY FUNCTION outer_col_fn() RETURNS INT RETURN coalesce(outer_col?, 0)")
          val optionalInSubquery = "SELECT (SELECT outer_col_fn()) FROM VALUES (5) AS t(outer_col)"
          checkAnswer(sql(optionalInSubquery), Row(0))
          withSQLConf(
            SQLConf.LEGACY_SQL_FUNCTION_BODY_RESOLVES_OUTER_REFERENCES.key -> "true") {
            checkAnswer(sql(optionalInSubquery), Row(5))
            checkAnswer(sql("SELECT (SELECT outer_col_fn()) FROM VALUES (5) AS t(other_col)"),
              Row(0))
          }
        }
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS outer_name")
      }
    }
  }

  test("SPARK-61494: an optional reference in the body of a persistent SQL function does not " +
    "resolve to a variable of the caller") {
    withUserDefinedFunction(
        "persistent_var_fn" -> false,
        "persistent_var_table_fn" -> false,
        "persistent_label_var_fn" -> false,
        "persistent_label_var_table_fn" -> false,
        "temporary_var_fn" -> true) {
      // No variable `x` exists, so the optional references are NULL when the functions are created.
      withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
        sql("CREATE FUNCTION persistent_var_fn() RETURNS INT " +
          "RETURN coalesce(x?, 0) + coalesce(session.x?, 0)")
        sql("CREATE FUNCTION persistent_var_table_fn() RETURNS TABLE (v INT) " +
          "RETURN SELECT coalesce(x?, 0)")
        sql("CREATE TEMPORARY FUNCTION temporary_var_fn() RETURNS INT RETURN coalesce(x?, 0)")
        // Nor does a label qualify a name of the body, so a dependency on a label fails when the
        // function is created rather than when it is called outside of the labeled block, as for
        // a view.
        Seq(
          "CREATE FUNCTION persistent_label_var_fn() RETURNS INT RETURN coalesce(lbl.x?, 0)",
          "CREATE FUNCTION persistent_label_var_table_fn() RETURNS TABLE (v INT) " +
            "RETURN SELECT coalesce(lbl.x?, 0)"
        ).foreach { createFunction =>
          Seq("", "DECLARE x INT DEFAULT 7; ").foreach { declare =>
            val e = intercept[AnalysisException] {
              sql(s"BEGIN lbl: BEGIN $declare$createFunction; END; END")
            }
            assert(e.getCondition.startsWith("UNRESOLVED_COLUMN"), e.getMessage)
            assert(e.getMessageParameters.get("objectName") == "`lbl`.`x`", e.getMessage)
          }
        }
        assert(!spark.catalog.functionExists("persistent_label_var_fn"))
        assert(!spark.catalog.functionExists("persistent_label_var_table_fn"))
      }
      def checkPersistentFunctions(): Unit = {
        checkAnswer(sql("SELECT persistent_var_fn()"), Row(0))
        checkAnswer(sql("SELECT * FROM persistent_var_table_fn()"), Row(0))
      }
      checkPersistentFunctions()
      sql("DECLARE VARIABLE x INT DEFAULT 5")
      try {
        // Like a persistent view, a persistent function does not see the session variable, unlike
        // a temporary function, which can read the variables of its caller.
        checkPersistentFunctions()
        checkAnswer(sql("SELECT temporary_var_fn()"), Row(5))
      } finally {
        sql("DROP TEMPORARY VARIABLE x")
      }
      // Nor the variables of a SQL script.
      checkAnswer(sql("BEGIN DECLARE x INT DEFAULT 7; SELECT persistent_var_fn(); END"), Row(0))
      checkAnswer(
        sql("BEGIN lbl: BEGIN DECLARE x INT DEFAULT 7; SELECT persistent_var_fn(); END; END"),
        Row(0))
    }
  }

  test("SPARK-61494: a view defined in a labeled block does not resolve the label in the body of " +
    "a SQL function created with optional references, also in a session that leaves them unset") {
    withUserDefinedFunction("label_fn" -> true) {
      withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
        sql("BEGIN lbl: BEGIN " +
          "CREATE TEMPORARY FUNCTION label_fn() RETURNS INT RETURN lbl.missing?; END; END")
      }
      // The function keeps the setting, so its label-qualified reference is NULL in a query of the
      // labeled block.
      checkAnswer(sql("BEGIN lbl: BEGIN SELECT label_fn(); END; END"), Row(null))
      withTempView("label_v", "label_c") {
        sql("CREATE TEMPORARY VIEW label_v AS SELECT 1 AS m")
        // A read of the view sees no label, so each definition fails when it is created.
        Seq(
          "CREATE OR REPLACE TEMPORARY VIEW label_v AS SELECT label_fn() AS m",
          "ALTER VIEW label_v AS SELECT label_fn() AS m",
          "CACHE TABLE label_c AS SELECT label_fn() AS m"
        ).foreach { definition =>
          val script = s"BEGIN lbl: BEGIN $definition; END; END"
          val call = "label_fn()"
          checkError(
            exception = intercept[AnalysisException](sql(script)),
            condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
            parameters = Map("objectName" -> "`lbl`.`missing`"),
            context = ExpectedContext(
              fragment = call,
              start = script.indexOf(call),
              stop = script.indexOf(call) + call.length - 1))
        }
        // A captured label-qualified variable without `?` still resolves.
        checkAnswer(
          sql("BEGIN lbl: BEGIN DECLARE y INT DEFAULT 1; " +
            "CREATE OR REPLACE TEMPORARY VIEW label_v AS SELECT lbl.y AS y; " +
            "SELECT * FROM label_v; END; END"),
          Row(1))
      }
    }
  }

  test("SQL table function") {
    withUserDefinedFunction("foo" -> false) {
      sql(
        """
          |CREATE FUNCTION foo(x INT)
          |RETURNS TABLE(a INT)
          |RETURN SELECT x + 1 AS x1
          |""".stripMargin)
      checkAnswer(sql("SELECT * FROM foo(1)"), Row(2))
      checkAnswer(sql(
        """
          |SELECT t2.a FROM VALUES (1, 2), (3, 4) t1(a, b), LATERAL foo(a) t2
          |""".stripMargin), Seq(Row(2), Row(4)))
    }
  }

  test("SPARK-58779: SQL table function argument referencing a CTE") {
    withUserDefinedFunction("my_tvf" -> false) {
      sql(
        """
          |CREATE FUNCTION my_tvf(a INT, b INT)
          |RETURNS TABLE(x INT)
          |RETURN SELECT a + b AS x
          |""".stripMargin)
      // The table function is called with scalar-subquery arguments that reference a CTE.
      // ResolveSQLTableFunctions runs checkAnalysis (which runs InlineCTE) on the resolved
      // function plan, which contains a CTERelationRef whose CTERelationDef lives in the outer
      // WithCTE scope. Previously the unguarded cteMap(ref.cteId) lookup threw
      // NoSuchElementException.
      checkAnswer(sql(
        """
          |WITH cte AS (SELECT 1 AS c1, 2 AS c2)
          |SELECT * FROM my_tvf((SELECT c1 FROM cte), (SELECT c2 FROM cte))
          |""".stripMargin), Row(3))
    }
  }

  test("SQL scalar function with default value") {
    withUserDefinedFunction("bar" -> false) {
      sql(
        """
          |CREATE FUNCTION bar(x INT DEFAULT 7)
          |RETURNS INT
          |RETURN x + 1
          |""".stripMargin)
      checkAnswer(sql("SELECT bar()"), Row(8))
      checkAnswer(sql("SELECT bar(1)"), Row(2))
    }
  }


  test("SQL UDF in higher-order function should fail with clear error message") {
    withUserDefinedFunction("test_lower_udf" -> false) {
      sql(
        """
          |CREATE FUNCTION test_lower_udf(s STRING)
          |RETURNS STRING
          |RETURN lower(s)
          |""".stripMargin)
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT transform(array('A', 'B', 'C'), x -> test_lower_udf(x))").collect()
        },
        condition = "UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_SQL_UDF",
        parameters = Map("funcName" -> "spark_catalog.default.test_lower_udf"),
        context = ExpectedContext(
          fragment = "test_lower_udf(x)",
          start = 44,
          stop = 60
        )
      )
    }
  }

  test("describe SQL scalar functions") {
    withUserDefinedFunction("foo" -> true, "bar" -> true, "area" -> false) {
      // Temporary function
      sql(
        """
          |CREATE TEMPORARY FUNCTION foo() RETURNS int
          |COMMENT 'function foo' RETURN 1
          |""".stripMargin)
      checkKeywordsExist(sql("describe function foo"),
        "Function:", "foo",
        "Type:", "SCALAR",
        "Input:", "()",
        "Returns:", "INT")
      checkKeywordsExist(sql("describe function extended foo"),
        "Deterministic: true",
        "Data Access:", "CONTAINS SQL",
        "Comment:", "function foo",
        "Create Time:",
        "Body:", "1")
      sql(
        """
          |CREATE TEMPORARY FUNCTION bar(x int default 8,
          |y int default substr('8hello', 1, 1) comment 'var_y')
          |RETURNS int COMMENT 'function bar' RETURN x + y
          |""".stripMargin)
      checkKeywordsExist(sql("describe function bar"),
        "Function:", "bar",
        "Input:", "x INT", "y INT",
        "Returns:", "INT")
      checkKeywordsExist(sql("describe function extended bar"),
        "Input:", "x INT DEFAULT 8", "y INT DEFAULT substr('8hello', 1, 1) 'var_y'",
        "Comment:", "function bar",
        "Deterministic: true",
        "Data Access:", "CONTAINS SQL",
        "Body:", "x + y")
      // Permanent function
      val beforeMs = System.currentTimeMillis()
      sql(
        """
          |CREATE FUNCTION area(width double comment 'width', height double comment 'height')
          |RETURNS double
          |COMMENT 'compute area'
          |DETERMINISTIC
          |RETURN width * height
          |""".stripMargin)
      val afterMs = System.currentTimeMillis()
      checkKeywordsExist(sql("describe function area"),
        "Function:", "default.area",
        "Type:", "SCALAR",
        "Input:", "width  DOUBLE", "height DOUBLE",
        "Returns:", "DOUBLE")
      val extendedRows = sql("describe function extended area").collect()
      checkKeywordsExist(sql("describe function extended area"),
        "Input:", "width  DOUBLE 'width'", "height DOUBLE 'height'",
        "Comment:", "compute area",
        "Deterministic: true",
        "Data Access:", "CONTAINS SQL",
        "Create Time:",
        "Body:", "width * height")
      // Verify the rendered Create Time falls within a small window around the
      // CREATE FUNCTION call, i.e. the timestamp set at CREATE time was preserved
      // (and not silently overwritten by a later cache-build / metadata-load).
      val createTimeRow = extendedRows.map(_.getString(0))
        .find(_.startsWith("Create Time:"))
        .getOrElse(fail("DESCRIBE FUNCTION EXTENDED is missing the Create Time row"))
      val tsStr = createTimeRow.split("Create Time:", 2)(1).trim
      // Date.toString() format -- explicit Locale.ENGLISH avoids parser drift on
      // build hosts whose default locale is not English.
      val sdf = new SimpleDateFormat("EEE MMM dd HH:mm:ss zzz yyyy", Locale.ENGLISH)
      val parsedMs = sdf.parse(tsStr).getTime
      // Date.toString() truncates to seconds; use a 2-second slop on each side.
      val slopMs = 2000L
      assert(parsedMs >= beforeMs - slopMs,
        s"Create Time '$tsStr' is before CREATE FUNCTION (beforeMs=$beforeMs)")
      assert(parsedMs <= afterMs + slopMs,
        s"Create Time '$tsStr' is after DESCRIBE FUNCTION (afterMs=$afterMs)")
    }
  }

  test("describe SQL table functions") {
    withUserDefinedFunction("foo" -> false) {
      sql(
        """
          |CREATE FUNCTION foo(x INT) RETURNS TABLE (a INT, b STRING)
          |COMMENT 'table function foo' RETURN SELECT x, x
          |""".stripMargin)
      checkKeywordsExist(sql("describe function foo"),
        "Function:", "foo",
        "Type:", "TABLE",
        "Input:", "x INT",
        "Returns:", "a INT", "b STRING")
      checkKeywordsExist(sql("describe function extended foo"),
        "Comment:", "table function foo",
        "Deterministic: true",
        "Data Access:", "CONTAINS SQL",
        "Create Time:",
        "Body:", "SELECT x, x")
    }
  }

  test("describe SQL functions with derived routine characteristics") {
    withUserDefinedFunction("foo" -> false, "bar" -> false, "baz" -> false) {
      withTable("tbl_for_describe") {
        sql("CREATE TABLE tbl_for_describe AS SELECT 1 AS x")
        sql("CREATE FUNCTION foo() RETURNS TABLE(x INT) RETURN SELECT * FROM tbl_for_describe")
        sql("CREATE FUNCTION bar() RETURNS DOUBLE RETURN SELECT SUM(x) + rand() FROM foo()")
        sql("CREATE FUNCTION baz() RETURNS INT NOT DETERMINISTIC READS SQL DATA RETURN 1")
        checkKeywordsExist(sql("DESCRIBE FUNCTION EXTENDED foo"),
          "Deterministic: true",
          "Data Access:", "READS SQL DATA")
        checkKeywordsExist(sql("DESCRIBE FUNCTION EXTENDED bar"),
          "Deterministic: false",
          "Data Access:", "READS SQL DATA")
        // Do not overwrite user-specified routine characteristics.
        checkKeywordsExist(sql("DESCRIBE FUNCTION EXTENDED baz"),
          "Deterministic: false",
          "Data Access:", "READS SQL DATA")
      }
    }
  }

  test("SPARK-56639: SQL function uses frozen SQL path") {
    withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
      withDatabase("path_func_db_a", "path_func_db_b") {
        withTable("path_func_db_a.frozen_t", "path_func_db_b.frozen_t") {
          withUserDefinedFunction("frozen_fn" -> false) {
            sql("USE default")
            sql("CREATE DATABASE path_func_db_a")
            sql("CREATE DATABASE path_func_db_b")
            sql("CREATE TABLE path_func_db_a.frozen_t USING parquet AS SELECT 10 AS id")
            sql("CREATE TABLE path_func_db_b.frozen_t USING parquet AS SELECT 20 AS id")
            try {
              sql("SET PATH = spark_catalog.path_func_db_a, system.builtin")
              sql(
                """
                  |CREATE FUNCTION frozen_fn()
                  |RETURNS INT
                  |RETURN (SELECT MAX(id) FROM frozen_t)
                  |""".stripMargin)
              sql("SET PATH = spark_catalog.path_func_db_b, system.builtin")

              checkAnswer(sql("SELECT MAX(id) FROM frozen_t"), Row(20))
              checkAnswer(sql("SELECT default.frozen_fn()"), Row(10))
              // DESCRIBE FUNCTION EXTENDED renders the frozen creator path,
              // not the invoker's current PATH. SqlPathFormat.formatForDisplay
              // back-ticks identifiers only when needed, so plain ASCII
              // identifiers appear unquoted.
              checkKeywordsExist(sql("DESCRIBE FUNCTION EXTENDED default.frozen_fn"),
                "SQL Path:",
                "spark_catalog.path_func_db_a, system.builtin")
              checkKeywordsNotExist(sql("DESCRIBE FUNCTION EXTENDED default.frozen_fn"),
                "path_func_db_b")
            } finally {
              sql("SET PATH = DEFAULT_PATH")
            }
          }
        }
      }
    }
  }

  test("SPARK-56639: SQL table function uses frozen SQL path") {
    withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
      withDatabase("path_tvf_db_a", "path_tvf_db_b") {
        withTable("path_tvf_db_a.frozen_t", "path_tvf_db_b.frozen_t") {
          withUserDefinedFunction("frozen_tvf" -> false) {
            sql("USE default")
            sql("CREATE DATABASE path_tvf_db_a")
            sql("CREATE DATABASE path_tvf_db_b")
            sql("CREATE TABLE path_tvf_db_a.frozen_t USING parquet AS SELECT 100 AS id")
            sql("CREATE TABLE path_tvf_db_b.frozen_t USING parquet AS SELECT 200 AS id")
            try {
              sql("SET PATH = spark_catalog.path_tvf_db_a, system.builtin")
              sql(
                """
                  |CREATE FUNCTION frozen_tvf()
                  |RETURNS TABLE(id INT)
                  |RETURN SELECT MAX(id) AS id FROM frozen_t
                  |""".stripMargin)
              sql("SET PATH = spark_catalog.path_tvf_db_b, system.builtin")

              checkAnswer(sql("SELECT MAX(id) FROM frozen_t"), Row(200))
              checkAnswer(sql("SELECT * FROM default.frozen_tvf()"), Row(100))
            } finally {
              sql("SET PATH = DEFAULT_PATH")
            }
          }
        }
      }
    }
  }

  // Regression guard: frozen resolution path must not leak into CURRENT_SCHEMA/CURRENT_PATH.
  test("SPARK-56639: current_schema/current_path in SQL functions use invoker context") {
    withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
      withDatabase("path_ctx_fn_a", "path_ctx_fn_b") {
        withUserDefinedFunction("path_ctx_fn_a.f_scalar_ctx" -> false,
          "path_ctx_fn_a.f_table_ctx" -> false) {
          sql("CREATE DATABASE path_ctx_fn_a")
          sql("CREATE DATABASE path_ctx_fn_b")
          try {
            sql("USE path_ctx_fn_a")
            sql(
              """
                |CREATE FUNCTION path_ctx_fn_a.f_scalar_ctx()
                |RETURNS STRING
                |RETURN concat(current_schema(), '::', current_path())
                |""".stripMargin)
            sql(
              """
                |CREATE FUNCTION path_ctx_fn_a.f_table_ctx()
                |RETURNS TABLE(cs STRING, cp STRING)
                |RETURN SELECT current_schema() AS cs, current_path() AS cp
                |""".stripMargin)

            sql("USE path_ctx_fn_b")
            sql("SET PATH = DEFAULT_PATH")

            val scalar = sql("SELECT path_ctx_fn_a.f_scalar_ctx()").head().getString(0)
            assert(scalar.startsWith("path_ctx_fn_b::"),
              s"Expected scalar function to use invoker current_schema, got: $scalar")
            assert(scalar.contains("path_ctx_fn_b"),
              s"Expected scalar function to use invoker current_path, got: $scalar")
            assert(!scalar.contains("path_ctx_fn_a"),
              s"Did not expect creator schema in scalar function context, got: $scalar")

            val table = sql("SELECT cs, cp FROM path_ctx_fn_a.f_table_ctx()").head()
            val tableSchema = table.getString(0)
            val tablePath = table.getString(1)
            assert(tableSchema == "path_ctx_fn_b",
              s"Expected table function to use invoker current_schema, got: $tableSchema")
            assert(tablePath.contains("path_ctx_fn_b"),
              s"Expected table function to use invoker current_path, got: $tablePath")
            assert(!tablePath.contains("path_ctx_fn_a"),
              s"Did not expect creator schema in table function context, got: $tablePath")
          } finally {
            sql("SET PATH = DEFAULT_PATH")
            sql("USE default")
          }
        }
      }
    }
  }

  test("SPARK-52719: scalar SQL UDF as TVF argument") {
    withUserDefinedFunction("scalar_udf" -> false, "table_func" -> false) {
      sql("CREATE FUNCTION scalar_udf(x INT) RETURNS INT RETURN x + 1")
      sql(
        """CREATE FUNCTION table_func(x INT)
          |RETURNS TABLE(a INT)
          |RETURN SELECT x
          |""".stripMargin)
      checkAnswer(sql("SELECT * FROM table_func(scalar_udf(1))"), Row(2))
    }
  }

  test("SPARK-52719: table-valued SQL function in TVF argument is still rejected") {
    withUserDefinedFunction("tvf_inner" -> false, "tvf_outer" -> false) {
      sql(
        """CREATE FUNCTION tvf_inner(x INT)
          |RETURNS TABLE(a INT)
          |RETURN SELECT x
          |""".stripMargin)
      sql(
        """CREATE FUNCTION tvf_outer(x INT)
          |RETURNS TABLE(a INT)
          |RETURN SELECT x
          |""".stripMargin)
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT * FROM tvf_outer(tvf_inner(1))").collect()
        },
        condition = "NOT_A_SCALAR_FUNCTION",
        parameters = Map(
          "functionName" -> "`spark_catalog`.`default`.`tvf_inner`"),
        context = ExpectedContext(
          fragment = "tvf_inner(1)",
          start = 24,
          stop = 35)
      )
    }
  }

  test("SPARK-52719: nested scalar UDFs in TVF argument") {
    withUserDefinedFunction("add_one" -> false, "tvf" -> false) {
      sql("CREATE FUNCTION add_one(x INT) RETURNS INT RETURN x + 1")
      sql(
        """CREATE FUNCTION tvf(x INT)
          |RETURNS TABLE(a INT)
          |RETURN SELECT x
          |""".stripMargin)
      checkAnswer(sql("SELECT * FROM tvf(add_one(add_one(1)))"), Row(3))
    }
  }

  test("SPARK-52719: scalar UDF mixed with literals in TVF arguments") {
    withUserDefinedFunction("add_one" -> false, "multi_tvf" -> false) {
      sql("CREATE FUNCTION add_one(x INT) RETURNS INT RETURN x + 1")
      sql(
        """CREATE FUNCTION multi_tvf(x INT, y INT)
          |RETURNS TABLE(a INT)
          |RETURN SELECT x + y
          |""".stripMargin)
      checkAnswer(sql("SELECT * FROM multi_tvf(add_one(3), 10)"), Row(14))
    }
  }

  test("SPARK-52719: scalar UDF returning NULL in TVF argument") {
    withUserDefinedFunction("null_udf" -> false, "tvf" -> false) {
      sql("CREATE FUNCTION null_udf(x INT) RETURNS INT RETURN CAST(NULL AS INT)")
      sql(
        """CREATE FUNCTION tvf(x INT)
          |RETURNS TABLE(a INT)
          |RETURN SELECT x
          |""".stripMargin)
      checkAnswer(sql("SELECT * FROM tvf(null_udf(1))"), Row(null))
    }
  }

  test("SPARK-60805: a SQL function body can call system-qualified functions") {
    withUserDefinedFunction("perm_q" -> false, "perm_q_tbl" -> false) {
      Seq("builtin.abs(-1)", "system.builtin.abs(-1)", "SYSTEM.Builtin.abs(-1)").foreach { call =>
        sql(s"CREATE OR REPLACE FUNCTION perm_q() RETURNS INT RETURN $call")
        checkAnswer(sql("SELECT perm_q()"), Row(1))
        sql(s"CREATE OR REPLACE FUNCTION perm_q_tbl() RETURNS TABLE (a INT) RETURN SELECT $call")
        checkAnswer(sql("SELECT * FROM perm_q_tbl()"), Row(1))
      }
      // A name qualified with `builtin.` that exists nowhere is an unresolved routine.
      val e = intercept[AnalysisException] {
        sql("CREATE OR REPLACE FUNCTION perm_q() RETURNS INT RETURN builtin.nope()")
      }
      assert(e.getCondition == "UNRESOLVED_ROUTINE", e.getMessage)
      // A system-qualified built-in table function, too.
      Seq("builtin.range(3)", "system.builtin.range(3)").foreach { call =>
        sql(s"CREATE OR REPLACE FUNCTION perm_q_tbl() RETURNS TABLE (id BIGINT) " +
          s"RETURN SELECT * FROM $call")
        checkAnswer(sql("SELECT * FROM perm_q_tbl()"), Seq(Row(0), Row(1), Row(2)))
      }
    }
    // A catalog-qualified persistent call works too, and is checked for cyclic references.
    withUserDefinedFunction("perm_in" -> false, "perm_out" -> false) {
      sql("CREATE FUNCTION perm_in() RETURNS INT RETURN 5")
      sql("CREATE FUNCTION perm_out() RETURNS INT RETURN spark_catalog.default.perm_in()")
      checkAnswer(sql("SELECT perm_out()"), Row(5))
      val e = intercept[AnalysisException] {
        sql("CREATE OR REPLACE FUNCTION perm_in() RETURNS INT " +
          "RETURN spark_catalog.default.perm_out()")
      }
      assert(e.getCondition == "CYCLIC_FUNCTION_REFERENCE", e.getMessage)
    }
    withUserDefinedFunction("tbl_in" -> false, "tbl_out" -> false) {
      sql("CREATE FUNCTION tbl_in() RETURNS TABLE (a INT) RETURN SELECT 1")
      sql("CREATE FUNCTION tbl_out() RETURNS TABLE (a INT) " +
        "RETURN SELECT * FROM SPARK_CATALOG.default.tbl_in()")
      checkAnswer(sql("SELECT * FROM tbl_out()"), Row(1))
      val e = intercept[AnalysisException] {
        sql("CREATE OR REPLACE FUNCTION tbl_in() RETURNS TABLE (a INT) " +
          "RETURN SELECT * FROM spark_catalog.default.tbl_out()")
      }
      assert(e.getCondition == "CYCLIC_FUNCTION_REFERENCE", e.getMessage)
    }
    // A session-qualified call is checked for cyclic references like an unqualified one.
    withUserDefinedFunction("temp_c" -> true, "temp_c_tbl" -> true) {
      sql("CREATE TEMPORARY FUNCTION temp_c() RETURNS INT RETURN 1")
      sql("CREATE TEMPORARY FUNCTION temp_c_tbl() RETURNS TABLE (a INT) RETURN SELECT 1")
      Seq(
        "CREATE OR REPLACE TEMPORARY FUNCTION temp_c() RETURNS INT RETURN session.temp_c()",
        "CREATE OR REPLACE TEMPORARY FUNCTION temp_c() RETURNS INT " +
          "RETURN system.session.temp_c()",
        "CREATE OR REPLACE TEMPORARY FUNCTION temp_c_tbl() RETURNS TABLE (a INT) " +
          "RETURN SELECT * FROM session.temp_c_tbl()"
      ).foreach { ddl =>
        val e = intercept[AnalysisException](sql(ddl))
        assert(e.getCondition == "CYCLIC_FUNCTION_REFERENCE", s"$ddl: ${e.getMessage}")
      }
    }
  }

  test("SPARK-63364: no check for nested NULLs that the type of the value rules out") {
    withUserDefinedFunction("f_struct" -> true, "f_array" -> true, "f_cast" -> true) {
      sql("CREATE TEMPORARY FUNCTION f_struct(s STRUCT<a: INT NOT NULL, b: INT>) " +
        "RETURNS INT RETURN s.a")
      sql("CREATE TEMPORARY FUNCTION f_array(l ARRAY<STRUCT<a: INT NOT NULL>>) " +
        "RETURNS INT RETURN size(l)")
      sql("CREATE TEMPORARY FUNCTION f_cast(l ARRAY<STRUCT<a: BIGINT NOT NULL>>) " +
        "RETURNS BIGINT RETURN l[0].a")
      def expressions(query: String): Seq[Expression] = {
        val df = sql(s"SELECT $query FROM (SELECT CAST(id AS INT) AS i FROM range(1, 2))")
        checkAnswer(df, Row(1))
        df.queryExecution.optimizedPlan.flatMap(_.expressions.flatMap(_.collect { case e => e }))
      }
      Seq(
        "f_struct(named_struct('a', i, 'b', i))",
        "f_array(array(named_struct('a', i)))",
        "f_cast(array(named_struct('a', i)))").foreach { call =>
        assert(!expressions(call).exists(_.isInstanceOf[AssertNestedNotNull]), call)
      }
      assert(!expressions("f_array(array(named_struct('a', i)))").exists {
        case c: Cast => c.dataType.isInstanceOf[ArrayType]
        case _ => false
      })
      // Here, the type allows NULL.
      assert(expressions("f_array(array(named_struct('a', nullif(i, 5))))")
        .exists(_.isInstanceOf[AssertNestedNotNull]))
    }
  }

  test("SPARK-63364: a call that needs no check for nested NULLs keeps its nullability") {
    withUserDefinedFunction("f" -> false) {
      sql("CREATE FUNCTION f(s STRUCT<a: BIGINT NOT NULL>) " +
        "RETURNS STRUCT<a: BIGINT NOT NULL> RETURN s")
      def elementNullable(field: String): Boolean = {
        val df = sql(s"SELECT array(f(named_struct('a', $field))) AS c FROM range(1, 2)")
        checkAnswer(df, Row(Seq(Row(1L))))
        df.schema.head.dataType.asInstanceOf[ArrayType].containsNull
      }
      // The stored schema of a view has this nullability.
      assert(!elementNullable("id"))
      assert(!elementNullable("CAST(id AS INT)"))
      assert(elementNullable("nullif(id, 5)"))
    }
  }

  test("SPARK-63364: a query that can answer from the type of a NOT NULL field runs the check") {
    withUserDefinedFunction("g" -> true, "f_result" -> true, "f_table" -> true,
        "f_default" -> true, "f_nested" -> true) {
      sql("CREATE TEMPORARY FUNCTION g(s STRUCT<a: INT NOT NULL>) " +
        "RETURNS BOOLEAN RETURN coalesce(s, named_struct('a', 1)).a IS NULL")
      sql("CREATE TEMPORARY FUNCTION f_result(x INT) " +
        "RETURNS STRUCT<a: INT NOT NULL> RETURN named_struct('a', x)")
      sql("CREATE TEMPORARY FUNCTION f_table(x INT) " +
        "RETURNS TABLE(s STRUCT<a: INT NOT NULL>) RETURN SELECT named_struct('a', x)")
      sql("CREATE TEMPORARY FUNCTION f_nested(x INT) RETURNS BOOLEAN RETURN g(f_result(x))")
      val zero = "named_struct('a', 0)"
      withTempView("null_view") {
        sql("CREATE TEMPORARY VIEW null_view AS " +
          "SELECT id, nullif(CAST(id AS INT), 0) AS i FROM range(3)")
        val notNull = Seq(Row(false), Row(false))
        // The query, the name shown in the error, and the result for the rows without a NULL.
        Seq(
          ("SELECT g(named_struct('a', i)) FROM null_view", "s", notNull),
          (s"SELECT count(coalesce(f_result(i), $zero).a) FROM null_view", "f_result",
            Seq(Row(2))),
          (s"SELECT nvl(f_result(i), $zero).a IS NULL FROM null_view", "f_result", notNull),
          (s"SELECT array(coalesce(f_result(i), $zero))[0].a <=> NULL FROM null_view", "f_result",
            notNull),
          (s"SELECT coalesce(x, $zero).a IS NULL " +
            "FROM (SELECT f_result(i) FROM null_view) t(x)", "f_result", notNull),
          (s"SELECT coalesce(x, $zero).a IS NULL " +
            "FROM (SELECT f_result(i) FROM null_view) t(x) JOIN range(1)", "f_result", notNull),
          (s"SELECT coalesce(x, $zero).a IS NULL FROM " +
            "(SELECT f_result(max(i)) FROM null_view GROUP BY id) t(x)", "f_result", notNull),
          (s"WITH c AS (SELECT f_result(i) AS x FROM null_view) " +
            s"SELECT coalesce(x, $zero).a IS NULL FROM c WHERE x IS NOT NULL", "f_result",
            notNull),
          (s"SELECT coalesce(f.s, $zero).a IS NULL FROM null_view, LATERAL f_table(i) f", "s",
            notNull),
          ("SELECT f_nested(i) FROM null_view", "f_result", notNull),
          (s"SELECT greatest(f_result(i), $zero).a IS NULL FROM null_view", "f_result", notNull),
          (s"SELECT (SELECT coalesce(x, $zero).a IS NULL) " +
            "FROM (SELECT f_result(i) FROM null_view) t(x)", "f_result", notNull),
          ("SELECT (SELECT count(*) FROM range(3) WHERE id = t.id AND " +
            s"coalesce(x, $zero).a IS NULL) FROM (SELECT f_result(i), id FROM null_view) t(x, id)",
            "f_result", Seq(Row(0), Row(0))),
          (s"SELECT false FROM (SELECT f_result(i) FROM null_view) t(x) " +
            s"WHERE NOT EXISTS (SELECT 1 FROM range(1) WHERE coalesce(x, $zero).a IS NULL)",
            "f_result", notNull),
          (s"SELECT y FROM (SELECT f_result(i) FROM null_view) t(x), " +
            s"LATERAL (SELECT coalesce(x, $zero).a IS NULL) l(y)", "f_result", notNull),
          // CTEs that are not inlined
          ("WITH c AS (SELECT f_result(i) AS x, rand() AS r FROM null_view) " +
            s"SELECT coalesce(p.x, $zero).a IS NULL FROM c p JOIN c q ON p.r = q.r", "f_result",
            notNull),
          ("WITH c AS (SELECT f_result(i) AS x, rand() AS r FROM null_view), " +
            s"d AS (SELECT coalesce(x, $zero) AS y, r, rand() AS q FROM c) " +
            "SELECT count(p.y.a) FROM d p JOIN d q ON p.q = q.q", "f_result", Seq(Row(2))),
          ("WITH c AS (SELECT x, rand() AS r FROM (SELECT f_result(i) AS x FROM null_view)) " +
            s"SELECT (SELECT count(coalesce(x, $zero).a) FROM c), (SELECT count(r) FROM c)",
            "f_result", Seq(Row(2, 2))),
          ("WITH RECURSIVE c(x, b, n) AS (SELECT f_result(i), false, 1 FROM null_view " +
            s"UNION ALL SELECT x, coalesce(x, $zero).a IS NULL, n + 1 FROM c WHERE n < 2) " +
            "SELECT b FROM c WHERE n = 2", "f_result", notNull)
        ).foreach { case (query, name, expected) =>
          withClue(s"$query: ") {
            checkError(
              // The error is a cause if several stages fail.
              exception = Iterator.iterate[Throwable](
                  intercept[SparkThrowable with Throwable](sql(query).collect()))(_.getCause)
                .takeWhile(_ != null).collectFirst { case e: SparkRuntimeException => e }.get,
              condition = "NOT_NULL_ASSERT_VIOLATION",
              parameters = Map("walkedTypePath" -> s"\n$name\na\n"))
            val withoutNull = query.replace("null_view", "(SELECT * FROM null_view WHERE i > 0)")
            checkAnswer(sql(withoutNull), expected)
          }
        }
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          checkError(
            exception = intercept[SparkRuntimeException] {
              sql(s"SELECT coalesce(f_result(i), $zero).a IS NULL FROM null_view").collect()
            },
            condition = "NOT_NULL_ASSERT_VIOLATION",
            parameters = Map("walkedTypePath" -> "\nf_result\na\n"))
        }
      }
      // Constants
      checkError(
        exception = intercept[SparkRuntimeException] {
          sql("SELECT g(named_struct('a', CAST(NULL AS INT)))").collect()
        },
        condition = "NOT_NULL_ASSERT_VIOLATION",
        parameters = Map("walkedTypePath" -> "\ns\na\n"))
      checkAnswer(sql("SELECT g(named_struct('a', nullif(1, 2)))"), Row(false))
      // The default of a parameter
      Seq("nullif(1, 1)" -> None, "nullif(1, 2)" -> Some(false)).foreach { case (value, result) =>
        sql("CREATE OR REPLACE TEMPORARY FUNCTION f_default(" +
          s"s STRUCT<a: INT NOT NULL> DEFAULT named_struct('a', $value), i INT DEFAULT 1) " +
          "RETURNS BOOLEAN RETURN coalesce(s, named_struct('a', 1)).a IS NULL")
        Seq("f_default()", "f_default(i => 2)").foreach { call =>
          val df = sql(s"SELECT $call")
          if (result.isDefined) {
            checkAnswer(df, Row(result.get))
          } else {
            checkError(
              exception = intercept[SparkRuntimeException](df.collect()),
              condition = "NOT_NULL_ASSERT_VIOLATION",
              parameters = Map("walkedTypePath" -> "\ns\na\n"))
          }
        }
      }
    }
  }

  test("SPARK-63364: references to an OBJECT with the result of a function") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withUserDefinedFunction("one" -> true, "f_result" -> true) {
        // The nullability of the attributes changes when the calls are resolved.
        sql("CREATE TEMPORARY FUNCTION one(x BIGINT) RETURNS INT RETURN 1")
        sql("CREATE TEMPORARY FUNCTION f_result(x INT) " +
          "RETURNS STRUCT<a: INT NOT NULL> RETURN named_struct('a', x)")
        withTempView("obj_view") {
          sql("CREATE TEMPORARY VIEW obj_view AS " +
            "SELECT id, nullif(CAST(id AS INT), 0) AS i FROM range(1, 3)")
          Seq(
            "object('u', one(id))" -> "o.u",
            "object('u', f_result(i))" -> "o.u.a - id + 1",
            "array(object('u', f_result(i)))" -> "o[0].u.a - id + 1",
            "map('k', object('u', one(id)))" -> "o['k'].u",
            "named_struct('o', object('u', f_result(i)))" -> "o.o.u.a - id + 1"
          ).foreach { case (value, one) =>
            Seq(
              s"WITH c AS (SELECT $value AS o, id, rand() AS r FROM obj_view) " +
                s"SELECT p.$one FROM (SELECT o, id, r FROM c) p JOIN (SELECT r FROM c) q " +
                "ON p.r = q.r",
              s"WITH c AS (SELECT $value AS o, id FROM obj_view) SELECT $one FROM c",
              "SELECT (SELECT count(*) FROM range(3) r WHERE r.id = s.id AND s.o IS NOT NULL) " +
                s"FROM (SELECT $value AS o, id FROM obj_view) s"
            ).foreach { query =>
              withClue(s"$query: ")(checkAnswer(sql(query), Seq(Row(1), Row(1))))
            }
          }
          val zero = "named_struct('a', 0)"
          val e = intercept[SparkThrowable with Throwable] {
            sql("WITH c AS (SELECT object('u', f_result(nullif(i, 1))) AS o, rand() AS r " +
              "FROM obj_view) " +
              s"SELECT coalesce(p.o.u, $zero).a IS NULL FROM c p JOIN c q ON p.r = q.r").collect()
          }
          checkError(
            exception = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
              .collectFirst { case e: SparkRuntimeException => e }.get,
            condition = "NOT_NULL_ASSERT_VIOLATION",
            parameters = Map("walkedTypePath" -> "\nf_result\na\n"))
        }
      }
    }
  }

  test("SPARK-63364: the type of a parameter or result with a NOT NULL field") {
    withUserDefinedFunction(
        "f" -> true, "f_cast" -> true, "f_result" -> true, "f_const" -> true) {
      val struct = "STRUCT<a: INT NOT NULL>"
      // A function binds its values with the ANSI mode it was created with.
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        sql(s"CREATE TEMPORARY FUNCTION f(s $struct) RETURNS $struct RETURN s")
        sql(s"CREATE TEMPORARY FUNCTION f_cast(s $struct) " +
          s"RETURNS $struct RETURN CAST(s AS $struct)")
        sql("CREATE TEMPORARY FUNCTION f_result(x INT) " +
          s"RETURNS $struct RETURN named_struct('a', x)")
      }
      // Returns whether the result and its field are nullable.
      def nullability(value: String): (Boolean, Boolean) = {
        val df = sql(s"SELECT f($value) FROM range(1, 2)")
        checkAnswer(df, Row(Row(1)))
        val field = df.schema.head
        (field.nullable, field.dataType.asInstanceOf[StructType].head.nullable)
      }
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        // The field is only nullable if the value could not be assigned without the check.
        assert(nullability("named_struct('a', CAST(id AS INT))") == (false, false))
        assert(nullability("named_struct('a', nullif(CAST(id AS INT), 5))") == (true, true))
        // The optimizer replaces these casts by values of a type that allows a NULL.
        Seq(
          "named_struct('a', CAST(id AS STRING))",
          "named_struct('a', '1')",
          "if(id > 5, named_struct('a', '2'), named_struct('a', '1'))",
          "CASE WHEN id > 5 THEN named_struct('a', '2') ELSE named_struct('a', '1') END",
          "f(named_struct('a', '1'))"
        ).foreach { value =>
          withClue(s"$value: ") {
            assert(nullability(value) == (true, false))
            checkAnswer(sql(s"SELECT f_cast($value) FROM range(1, 2)"), Row(Row(1)))
            withTable("t_field") {
              sql(s"CREATE TABLE t_field USING parquet AS SELECT f($value) AS s FROM range(1, 2)")
              sql(s"INSERT INTO t_field SELECT f_cast($value) FROM range(1, 2)")
              checkAnswer(sql("SELECT s.a FROM t_field"), Seq(Row(1), Row(1)))
            }
          }
        }
        // The body of the function is a constant that needs such a cast.
        sql(s"CREATE TEMPORARY FUNCTION f_const() RETURNS $struct RETURN named_struct('a', '5')")
        checkAnswer(sql("SELECT CAST(f_const() AS STRUCT<a: BIGINT NOT NULL>)"), Row(Row(5L)))
        checkAnswer(sql("SELECT f(f_const()) FROM range(2)"), Seq(Row(Row(5)), Row(Row(5))))
      }
      // CREATE FUNCTION records the declared type.
      val function = spark.sessionState.catalog.lookupFunctionInfo(FunctionIdentifier("f_result"))
      assert(SQLFunction.fromExpressionInfo(function, spark.sessionState.sqlParser)
        .getScalarFuncReturnType == new StructType().add("a", IntegerType, nullable = false))

      checkAnswer(sql("SELECT f_cast(named_struct('a', 1))"), Row(Row(1)))
      withSessionVariable("v") {
        sql("DECLARE VARIABLE v = named_struct('a', 1)")
        checkAnswer(sql("SELECT f(v)"), Row(Row(1)))
        val e = intercept[AnalysisException](sql("SELECT f_cast(v)"))
        assert(e.getCondition.startsWith("DATATYPE_MISMATCH"), e.getMessage)
      }
    }
  }

  test("SPARK-63364: NOT NULL fields in a function created with ANSI mode off") {
    withUserDefinedFunction("f" -> true, "g" -> true) {
      val struct = "STRUCT<a: INT NOT NULL>"
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
        sql(s"CREATE TEMPORARY FUNCTION f(s $struct) RETURNS $struct RETURN s")
        sql(s"CREATE TEMPORARY FUNCTION g(s $struct) RETURNS BOOLEAN " +
          "RETURN coalesce(s, named_struct('a', 1)).a IS NULL")
      }
      Seq("true", "false").foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          // The type of the value has no NULL, but the cast of the function can return one.
          val df = sql("SELECT f(named_struct('a', '1'))")
          checkAnswer(df, Row(Row(1)))
          assert(df.schema.head.nullable)
          assert(df.schema.head.dataType === new StructType().add("a", IntegerType))
          checkAnswer(sql("SELECT g(named_struct('a', '1'))"), Row(false))
          checkError(
            exception = intercept[SparkRuntimeException] {
              sql("SELECT g(named_struct('a', 'x'))").collect()
            },
            condition = "NOT_NULL_ASSERT_VIOLATION",
            parameters = Map("walkedTypePath" -> "\ns\na\n"))
        }
      }
    }
  }

  test("SPARK-63364: the type of a NOT NULL field in the result of a table function") {
    withUserDefinedFunction("t_cast" -> true, "t_null" -> true, "t_outer" -> true) {
      val returns = "RETURNS TABLE(s STRUCT<a: INT NOT NULL>)"
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        // The optimizer replaces these casts by values of a type that allows a NULL.
        sql(s"CREATE TEMPORARY FUNCTION t_cast() $returns RETURN SELECT CASE WHEN id > 5 " +
          "THEN named_struct('a', '2') ELSE named_struct('a', '1') END FROM range(3)")
        sql(s"CREATE TEMPORARY FUNCTION t_null() $returns " +
          "RETURN SELECT named_struct('a', nullif(CAST(id AS INT), 1)) FROM range(3)")
        sql(s"CREATE TEMPORARY FUNCTION t_outer() $returns RETURN SELECT s FROM t_cast()")
      }
      val declared = new StructType().add("a", IntegerType, nullable = false)
      Seq(
        "SELECT s FROM t_cast()",
        "SELECT * FROM t_cast()",
        "SELECT s FROM t_outer()",
        "SELECT t.s FROM range(1), LATERAL t_cast() t"
      ).foreach { query =>
        withClue(s"$query: ") {
          val df = sql(query)
          checkAnswer(df, Seq.fill(3)(Row(Row(1))))
          val execution = df.queryExecution
          Seq(execution.analyzed.schema, execution.optimizedPlan.schema,
            execution.executedPlan.schema).foreach { schema =>
            assert(schema.head.dataType === declared)
          }
        }
      }
      checkError(
        exception = intercept[SparkRuntimeException] {
          sql("SELECT coalesce(s, named_struct('a', 0)).a IS NULL FROM t_null()").collect()
        },
        condition = "NOT_NULL_ASSERT_VIOLATION",
        parameters = Map("walkedTypePath" -> "\ns\na\n"))
    }
  }

  test("SPARK-63364: a query that only tests a NOT NULL field for NULL runs the check") {
    withUserDefinedFunction("is_null" -> true, "is_not_null" -> true, "f_result" -> true,
        "f_table" -> true) {
      sql("CREATE TEMPORARY FUNCTION is_null(s STRUCT<a: INT NOT NULL>) " +
        "RETURNS BOOLEAN RETURN s.a IS NULL")
      sql("CREATE TEMPORARY FUNCTION is_not_null(s STRUCT<a: INT NOT NULL>) " +
        "RETURNS BOOLEAN RETURN s.a IS NOT NULL")
      sql("CREATE TEMPORARY FUNCTION f_result(x INT) " +
        "RETURNS STRUCT<a: INT NOT NULL> RETURN named_struct('a', x)")
      sql("CREATE TEMPORARY FUNCTION f_table(x INT) " +
        "RETURNS TABLE(s STRUCT<a: INT NOT NULL>) RETURN SELECT named_struct('a', x)")
      withTempView("null_view") {
        sql("CREATE TEMPORARY VIEW null_view AS " +
          "SELECT nullif(CAST(id AS INT), 0) AS i FROM range(3)")
        // The query, the name shown in the error, and the result for the rows without a NULL.
        Seq(
          ("SELECT is_null(named_struct('a', i)) FROM null_view", "s", Seq(Row(false), Row(false))),
          ("SELECT is_not_null(named_struct('a', i)) FROM null_view", "s",
            Seq(Row(true), Row(true))),
          ("SELECT f_result(i).a IS NULL FROM null_view", "f_result", Seq(Row(false), Row(false))),
          ("SELECT count(f_result(i).a) FROM null_view", "f_result", Seq(Row(2))),
          ("SELECT f.s.a FROM null_view, LATERAL f_table(i) f WHERE f.s.a IS NULL", "s", Nil)
        ).foreach { case (query, name, expected) =>
          checkError(
            exception = intercept[SparkRuntimeException](sql(query).collect()),
            condition = "NOT_NULL_ASSERT_VIOLATION",
            parameters = Map("walkedTypePath" -> s"\n$name\na\n"))
          val withoutNull = query.replace("null_view", "(SELECT * FROM null_view WHERE i > 0)")
          checkAnswer(sql(withoutNull), expected)
        }
      }
      Seq("is_null", "is_not_null").foreach { f =>
        checkError(
          exception = intercept[SparkRuntimeException] {
            sql(s"SELECT $f(named_struct('a', CAST(NULL AS INT)))").collect()
          },
          condition = "NOT_NULL_ASSERT_VIOLATION",
          parameters = Map("walkedTypePath" -> "\ns\na\n"))
      }
      checkAnswer(sql("SELECT is_null(named_struct('a', 1)), is_not_null(NULL)"), Row(false, false))
    }
  }

  test("SPARK-60805: a permanent function cannot reference a temp function or temp TVF") {
    withUserDefinedFunction("temp_fn" -> true, "temp_caller" -> true, "temp_tbl" -> true,
        "temp_tbl_caller" -> true) {
      sql("CREATE TEMPORARY FUNCTION temp_fn() RETURNS INT RETURN 1")
      sql("CREATE TEMPORARY FUNCTION temp_tbl() RETURNS TABLE (a INT) RETURN SELECT 1")
      // A temporary function may call another temporary function through `system.session.`.
      sql("CREATE TEMPORARY FUNCTION temp_caller() RETURNS INT RETURN system.session.temp_fn()")
      checkAnswer(sql("SELECT temp_caller()"), Row(1))
      sql("CREATE TEMPORARY FUNCTION temp_tbl_caller() RETURNS TABLE (a INT) " +
        "RETURN SELECT * FROM system.session.temp_tbl()")
      checkAnswer(sql("SELECT * FROM temp_tbl_caller()"), Row(1))
      Seq(
        "CREATE FUNCTION perm_fn() RETURNS INT RETURN temp_fn()",
        "CREATE FUNCTION perm_fn() RETURNS INT RETURN session.temp_fn()",
        "CREATE FUNCTION perm_fn() RETURNS INT RETURN system.session.temp_fn()",
        "CREATE FUNCTION perm_fn() RETURNS INT RETURN IDENTIFIER('temp_fn')()",
        "CREATE FUNCTION perm_fn() RETURNS INT RETURN IDENTIFIER('session.temp_fn')() + 1",
        "CREATE FUNCTION perm_fn() RETURNS INT RETURN IDENTIFIER(concat('temp', '_fn'))()",
        "CREATE FUNCTION perm_fn() RETURNS INT RETURN IDENTIFIER(lower('TEMP_FN'))()",
        "CREATE FUNCTION perm_fn() RETURNS INT RETURN (SELECT a FROM temp_tbl())",
        "CREATE FUNCTION perm_fn() RETURNS INT RETURN (SELECT a FROM IDENTIFIER('temp_tbl')())",
        "CREATE FUNCTION perm_fn() RETURNS TABLE (a INT) RETURN SELECT * FROM temp_tbl()",
        "CREATE FUNCTION perm_fn() RETURNS TABLE (a INT) RETURN SELECT * FROM session.temp_tbl()",
        "CREATE FUNCTION perm_fn() RETURNS TABLE (a INT) " +
          "RETURN SELECT * FROM system.session.temp_tbl()",
        "CREATE FUNCTION perm_fn() RETURNS INT RETURN (SELECT a FROM session.temp_tbl())"
      ).foreach { ddl =>
        val e = intercept[AnalysisException](sql(ddl))
        assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", s"$ddl: ${e.getMessage}")
      }
      withUserDefinedFunction("temp_built" -> true, "perm_built" -> false) {
        sql("CREATE TEMPORARY FUNCTION temp_built() RETURNS INT " +
          "RETURN IDENTIFIER(concat('temp', '_fn'))()")
        checkAnswer(sql("SELECT temp_built()"), Row(1))
        sql("CREATE FUNCTION perm_built() RETURNS INT RETURN IDENTIFIER(concat('ab', 's'))(-1)")
        checkAnswer(sql("SELECT perm_built()"), Row(1))
      }
      // The legacy flag re-allows only the forms earlier versions accepted at creation.
      val legacyKey = SQLConf.LEGACY_ALLOW_TEMP_FUNCTION_IN_PERSISTED_SQL_FUNCTION.key
      withUserDefinedFunction("perm_legacy" -> false, "perm_legacy_tbl" -> false,
          "perm_mid" -> false, "perm_legacy_outer" -> false, "perm_outer" -> false) {
        withSQLConf(legacyKey -> "true") {
          Seq("temp_tbl()", "IDENTIFIER('temp_tbl')()").foreach { call =>
            sql("CREATE OR REPLACE FUNCTION perm_legacy_tbl() RETURNS TABLE (a INT) " +
              s"RETURN SELECT * FROM $call")
            checkAnswer(sql("SELECT * FROM perm_legacy_tbl()"), Row(1))
          }
          sql("CREATE FUNCTION perm_mid() RETURNS INT RETURN (SELECT a FROM temp_tbl())")
          Seq("IDENTIFIER('temp_fn')()", "IDENTIFIER(concat('temp', '_fn'))()").foreach { call =>
            sql(s"CREATE OR REPLACE FUNCTION perm_legacy() RETURNS INT RETURN $call")
            checkAnswer(sql("SELECT perm_legacy()"), Row(1))
          }
          // So is a call to a function that depends on one.
          sql("CREATE FUNCTION perm_legacy_outer() RETURNS INT RETURN perm_legacy()")
          checkAnswer(sql("SELECT perm_legacy_outer()"), Row(1))
          Seq(
            "RETURNS INT RETURN temp_fn()",
            "RETURNS INT RETURN session.temp_fn()",
            "RETURNS INT RETURN system.session.temp_fn()",
            "RETURNS TABLE (a INT) RETURN SELECT * FROM session.temp_tbl()",
            "RETURNS TABLE (a INT) RETURN SELECT * FROM system.session.temp_tbl()"
          ).foreach { body =>
            val e = intercept[AnalysisException] {
              sql(s"CREATE OR REPLACE FUNCTION perm_legacy_rej() $body")
            }
            assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", s"$body: ${e.getMessage}")
          }
        }
        // Without the flag, calling a function that depends on a temp TVF is rejected too.
        val e = intercept[AnalysisException] {
          sql("CREATE FUNCTION perm_outer() RETURNS TABLE (a INT) " +
            "RETURN SELECT * FROM perm_legacy_tbl()")
        }
        assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", e.getMessage)
        assert(e.getMessageParameters.get("tempObjName") == "`temp_tbl`", e.getMessage)
        val scalar = intercept[AnalysisException] {
          sql("CREATE FUNCTION perm_outer() RETURNS INT RETURN (SELECT a FROM perm_legacy_tbl())")
        }
        assert(scalar.getCondition == "INVALID_TEMP_OBJ_REFERENCE", scalar.getMessage)
        assert(scalar.getMessageParameters.get("tempObjName") == "`temp_tbl`", scalar.getMessage)
        // The same through a scalar SQL function, which a separate analyzer rule expands.
        Seq("RETURNS INT RETURN perm_mid()",
          "RETURNS TABLE (a INT) RETURN SELECT perm_mid() AS a").foreach { body =>
          val e = intercept[AnalysisException](sql(s"CREATE FUNCTION perm_outer() $body"))
          assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", s"$body: ${e.getMessage}")
          assert(e.getMessageParameters.get("tempObjName") == "`temp_tbl`", e.getMessage)
        }
        // And a temp scalar function that a called function binds.
        Seq("RETURNS INT RETURN perm_legacy()",
          "RETURNS TABLE (a INT) RETURN SELECT perm_legacy() AS a").foreach { body =>
          val e = intercept[AnalysisException](sql(s"CREATE FUNCTION perm_outer() $body"))
          assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", s"$body: ${e.getMessage}")
          assert(e.getMessageParameters.get("tempObjName") == "`temp_fn`", e.getMessage)
        }
      }
    }
  }

  test("SPARK-60805: the legacy flag keeps earlier versions' outcome in nested positions") {
    withUserDefinedFunction("temp_fn" -> true, "temp_tbl" -> true, "tbl_fn" -> false,
        "perm_nested" -> false) {
      sql("CREATE TEMPORARY FUNCTION temp_fn() RETURNS INT RETURN 2")
      sql("CREATE TEMPORARY FUNCTION temp_tbl() RETURNS TABLE (a INT) RETURN SELECT 2")
      sql("CREATE FUNCTION tbl_fn(x INT) RETURNS TABLE (a INT) RETURN SELECT x")
      // Earlier versions created these: their checks did not look at qualified names here.
      val accepted = Seq(
        "() RETURNS INT RETURN (WITH c AS (SELECT session.temp_fn() AS a) SELECT a FROM c)",
        "() RETURNS TABLE (a INT) RETURN WITH c AS (SELECT * FROM session.temp_tbl()) " +
          "SELECT * FROM c",
        "() RETURNS TABLE (a INT) RETURN WITH c AS (SELECT * FROM system.session.temp_tbl()) " +
          "SELECT * FROM c",
        "(x INT DEFAULT session.temp_fn()) RETURNS TABLE (a INT) RETURN SELECT x")
      // And rejected these. The cyclic check expands a called SQL function with its arguments.
      val rejected = Seq(
        "() RETURNS TABLE (a INT) RETURN SELECT * FROM tbl_fn(temp_fn())",
        "() RETURNS TABLE (a INT) RETURN SELECT * FROM tbl_fn(session.temp_fn())",
        "() RETURNS TABLE (a INT) RETURN SELECT * FROM tbl_fn(system.session.temp_fn())",
        "() RETURNS INT RETURN (SELECT temp_fn())",
        "() RETURNS INT RETURN (WITH c AS (SELECT temp_fn() AS a) SELECT a FROM c)",
        "() RETURNS INT RETURN (WITH c AS (SELECT system.session.temp_fn() AS a) SELECT a FROM c)",
        "(x INT DEFAULT temp_fn()) RETURNS INT RETURN x",
        "(x INT DEFAULT temp_fn()) RETURNS TABLE (a INT) RETURN SELECT x",
        "(x INT DEFAULT system.session.temp_fn()) RETURNS TABLE (a INT) RETURN SELECT x",
        "(x INT DEFAULT session.temp_fn()) RETURNS INT RETURN x")
      def assertRejected(function: String): Unit = {
        val e = intercept[AnalysisException](sql(s"CREATE FUNCTION perm_nested$function"))
        assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", s"$function: ${e.getMessage}")
      }
      withSQLConf(SQLConf.LEGACY_ALLOW_TEMP_FUNCTION_IN_PERSISTED_SQL_FUNCTION.key -> "true") {
        accepted.foreach { function =>
          sql(s"CREATE FUNCTION perm_nested$function")
          sql("DROP FUNCTION perm_nested")
        }
        rejected.foreach(assertRejected)
      }
      (accepted ++ rejected).foreach(assertRejected)
    }
  }

  test("SPARK-60805: a temp generator in LATERAL VIEW is a temp reference") {
    withUserDefinedFunction("temp_gen" -> true, "perm_gen" -> false) {
      spark.sessionState.functionRegistry.createOrReplaceTempFunction(
        "temp_gen", children => Explode(children.head), "scala_udf")
      val ddl = "CREATE FUNCTION perm_gen() RETURNS TABLE (c INT) RETURN SELECT c " +
        "FROM VALUES (array(1, 2)) AS t(arr) LATERAL VIEW temp_gen(arr) tv AS c"
      val e = intercept[AnalysisException](sql(ddl))
      assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", e.getMessage)
      assert(e.getMessageParameters.get("tempObjName") == "`temp_gen`", e.getMessage)
      // Earlier versions accepted it, as the legacy flag does.
      withSQLConf(SQLConf.LEGACY_ALLOW_TEMP_FUNCTION_IN_PERSISTED_SQL_FUNCTION.key -> "true") {
        sql(ddl)
        checkAnswer(sql("SELECT * FROM perm_gen()"), Seq(Row(1), Row(2)))
      }
    }
  }

  test("SPARK-60805: a temp TVF counts only when resolution binds it") {
    // A same-named temp function does not make a built-in table function call a temp reference.
    withUserDefinedFunction("perm_range" -> false, "perm_explode" -> false, "perm_abs" -> false) {
      try {
        sql("CREATE TEMPORARY FUNCTION range() RETURNS TABLE (a INT) RETURN SELECT 1")
        sql("CREATE TEMPORARY FUNCTION explode(x INT) RETURNS INT RETURN x")
        sql("CREATE TEMPORARY FUNCTION abs() RETURNS TABLE (a INT) RETURN SELECT 1")
        sql("CREATE FUNCTION perm_range() RETURNS TABLE (id BIGINT) RETURN SELECT * FROM range(3)")
        checkAnswer(sql("SELECT * FROM perm_range()"), Seq(Row(0), Row(1), Row(2)))
        sql("CREATE FUNCTION perm_explode() RETURNS TABLE (col INT) " +
          "RETURN SELECT * FROM explode(array(1, 2))")
        checkAnswer(sql("SELECT * FROM perm_explode()"), Seq(Row(1), Row(2)))
        // A temp table function does not make a scalar call to the built-in a temp reference.
        Seq("abs(-1)", "IDENTIFIER('abs')(-1)").foreach { call =>
          sql(s"CREATE OR REPLACE FUNCTION perm_abs() RETURNS INT RETURN $call")
          checkAnswer(sql("SELECT perm_abs()"), Row(1))
        }
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS range")
        sql("DROP TEMPORARY FUNCTION IF EXISTS explode")
        sql("DROP TEMPORARY FUNCTION IF EXISTS abs")
      }
    }
    // Nor does it when a persistent function owns the call.
    withUserDefinedFunction("perm_last" -> false) {
      try {
        sql("CREATE FUNCTION default.last_tvf() RETURNS TABLE (a INT) RETURN SELECT 5")
        sql("CREATE TEMPORARY FUNCTION last_tvf() RETURNS TABLE (a INT) RETURN SELECT 9")
        withSQLConf(SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "last") {
          sql("CREATE FUNCTION perm_last() RETURNS TABLE (a INT) RETURN SELECT * FROM last_tvf()")
          checkAnswer(sql("SELECT * FROM perm_last()"), Row(5))
        }
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS last_tvf")
        sql("DROP FUNCTION IF EXISTS default.last_tvf")
      }
    }
    // A temp TVF called through IDENTIFIER is a temp reference.
    withUserDefinedFunction("temp_tbl" -> true, "temp_ident" -> true, "perm_ident" -> false) {
      sql("CREATE TEMPORARY FUNCTION temp_tbl() RETURNS TABLE (a INT) RETURN SELECT 1")
      Seq("temp_tbl", "TEMP_TBL", "session.temp_tbl", "system.session.temp_tbl").foreach { ident =>
        val call = s"IDENTIFIER('$ident')()"
        sql("CREATE OR REPLACE TEMPORARY FUNCTION temp_ident() RETURNS TABLE (a INT) " +
          s"RETURN SELECT * FROM $call")
        checkAnswer(sql("SELECT * FROM temp_ident()"), Row(1))
        val e = intercept[AnalysisException] {
          sql(s"CREATE FUNCTION perm_ident() RETURNS TABLE (a INT) RETURN SELECT * FROM $call")
        }
        assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", s"$call: ${e.getMessage}")
        assert(e.getMessageParameters.get("tempObjName").equalsIgnoreCase("`temp_tbl`"),
          e.getMessage)
      }
    }
  }

  test("SPARK-60805: a temp scalar function in a table function argument is a temp reference") {
    withUserDefinedFunction("temp_fn" -> true, "tbl_fn" -> false, "perm_fn" -> false) {
      sql("CREATE TEMPORARY FUNCTION temp_fn() RETURNS INT RETURN 2")
      sql("CREATE FUNCTION tbl_fn(x INT) RETURNS TABLE (a INT) RETURN SELECT x")
      Seq(
        "RETURNS TABLE (a INT) RETURN SELECT * FROM tbl_fn(temp_fn())",
        "RETURNS TABLE (a INT) RETURN SELECT * FROM tbl_fn(IDENTIFIER('temp_fn')())",
        "RETURNS INT RETURN (SELECT a FROM tbl_fn(session.temp_fn()))",
        "RETURNS TABLE (a INT) RETURN SELECT * FROM IDENTIFIER('tbl_fn')(temp_fn())",
        "RETURNS TABLE (a INT) RETURN SELECT * FROM IDENTIFIER(concat('tbl', '_fn'))" +
          "(system.session.temp_fn())",
        "RETURNS INT RETURN (SELECT a FROM IDENTIFIER('tbl_fn')(IDENTIFIER('temp_fn')()))"
      ).foreach { body =>
        val e = intercept[AnalysisException](sql(s"CREATE FUNCTION perm_fn() $body"))
        assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", s"$body: ${e.getMessage}")
        assert(e.getMessageParameters.get("tempObjName") == "`temp_fn`", e.getMessage)
      }
      // Earlier versions accepted a call through an IDENTIFIER-named table function.
      withSQLConf(SQLConf.LEGACY_ALLOW_TEMP_FUNCTION_IN_PERSISTED_SQL_FUNCTION.key -> "true") {
        sql("CREATE FUNCTION perm_fn() RETURNS TABLE (a INT) " +
          "RETURN SELECT * FROM IDENTIFIER('tbl_fn')(temp_fn())")
        checkAnswer(sql("SELECT * FROM perm_fn()"), Row(2))
      }
    }
  }

  test("SPARK-60805: a parameter default is checked for temp function references") {
    withUserDefinedFunction("temp_fn" -> true, "temp_tbl" -> true, "temp_dflt" -> true,
        "perm_one" -> false, "perm_dflt" -> false) {
      sql("CREATE TEMPORARY FUNCTION temp_fn() RETURNS INT RETURN 2")
      sql("CREATE TEMPORARY FUNCTION temp_tbl() RETURNS TABLE (a INT) RETURN SELECT 2")
      Seq("temp_fn()", "session.temp_fn()", "IDENTIFIER('temp_fn')()").foreach { dflt =>
        Seq("RETURNS INT RETURN x" -> "temp_dflt()",
          "RETURNS TABLE (a INT) RETURN SELECT x" -> "* FROM temp_dflt()").foreach {
          case (rest, call) =>
            val e = intercept[AnalysisException] {
              sql(s"CREATE FUNCTION perm_dflt(x INT DEFAULT $dflt) $rest")
            }
            assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", s"$dflt: ${e.getMessage}")
            assert(e.getMessageParameters.get("tempObjName") == "`temp_fn`", e.getMessage)
            // A temporary function may use it.
            sql(s"CREATE OR REPLACE TEMPORARY FUNCTION temp_dflt(x INT DEFAULT $dflt) $rest")
            checkAnswer(sql(s"SELECT $call"), Row(2))
        }
      }
      // A default cannot reach a table function: it cannot hold a subquery.
      val e = intercept[AnalysisException] {
        sql("CREATE FUNCTION perm_dflt(x INT DEFAULT (SELECT a FROM temp_tbl())) " +
          "RETURNS INT RETURN x")
      }
      assert(e.getCondition == "USER_DEFINED_FUNCTIONS.NOT_A_VALID_DEFAULT_EXPRESSION",
        e.getMessage)
      // Defaults that resolve to built-in or persistent functions are accepted.
      sql("CREATE FUNCTION perm_one() RETURNS INT RETURN 1")
      Seq("abs(-3)" -> 3, "perm_one()" -> 1, "IDENTIFIER('default.perm_one')()" -> 1).foreach {
        case (dflt, expected) =>
          sql(s"CREATE OR REPLACE FUNCTION perm_dflt(x INT DEFAULT $dflt) RETURNS INT RETURN x")
          checkAnswer(sql("SELECT perm_dflt()"), Row(expected))
      }
      // Earlier versions accepted an IDENTIFIER-built call, as the legacy flag does.
      withSQLConf(SQLConf.LEGACY_ALLOW_TEMP_FUNCTION_IN_PERSISTED_SQL_FUNCTION.key -> "true") {
        sql("CREATE OR REPLACE FUNCTION perm_dflt(x INT DEFAULT IDENTIFIER('temp_fn')()) " +
          "RETURNS INT RETURN x")
        checkAnswer(sql("SELECT perm_dflt()"), Row(2))
      }
    }
  }

  test("SPARK-60805: a called function's default counts when it fills an omitted argument") {
    withUserDefinedFunction("temp_fn" -> true, "perm_dflt" -> false, "perm_dflt_tbl" -> false,
        "perm_outer" -> false) {
      sql("CREATE TEMPORARY FUNCTION temp_fn() RETURNS INT RETURN 2")
      // Functions whose defaults call the temp function, as earlier versions created them.
      withSQLConf(SQLConf.LEGACY_ALLOW_TEMP_FUNCTION_IN_PERSISTED_SQL_FUNCTION.key -> "true") {
        sql("CREATE FUNCTION perm_dflt(x INT DEFAULT IDENTIFIER('temp_fn')()) " +
          "RETURNS INT RETURN x")
        sql("CREATE FUNCTION perm_dflt_tbl(x INT DEFAULT IDENTIFIER('temp_fn')()) " +
          "RETURNS TABLE (a INT) RETURN SELECT x")
      }
      Seq(
        "RETURNS INT RETURN perm_dflt" -> "perm_outer()",
        "RETURNS TABLE (a INT) RETURN SELECT * FROM perm_dflt_tbl" -> "* FROM perm_outer()"
      ).foreach { case (body, call) =>
        val e = intercept[AnalysisException](sql(s"CREATE FUNCTION perm_outer() $body()"))
        assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", s"$body: ${e.getMessage}")
        assert(e.getMessageParameters.get("tempObjName") == "`temp_fn`", e.getMessage)
        // With the argument given, the default and so the temp function are not used.
        sql(s"CREATE FUNCTION perm_outer() $body(5)")
        checkAnswer(sql(s"SELECT $call"), Row(5))
        sql("DROP FUNCTION perm_outer")
      }
    }
  }

  test("SPARK-60805: a call is a temp reference only if PATH resolves it to a temp function") {
    withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
      withDatabase("path_shadow_db") {
        withUserDefinedFunction("shadow_fn" -> true, "perm_fn" -> false) {
          sql("CREATE DATABASE path_shadow_db")
          sql("CREATE FUNCTION path_shadow_db.shadow_fn() RETURNS INT RETURN 5")
          sql("CREATE FUNCTION path_shadow_db.tbl_fn(x INT) RETURNS TABLE (a INT) RETURN SELECT x")
          sql("CREATE TEMPORARY FUNCTION shadow_fn() RETURNS INT RETURN 9")
          val ddls = Seq("shadow_fn()", "IDENTIFIER('shadow_fn')()",
            "(SELECT a FROM IDENTIFIER('tbl_fn')(shadow_fn()))").map { body =>
            s"CREATE OR REPLACE FUNCTION default.perm_fn() RETURNS INT RETURN $body"
          }
          try {
            sql("SET PATH = spark_catalog.path_shadow_db, system.session, system.builtin")
            ddls.foreach { ddl =>
              sql(ddl)
              checkAnswer(sql("SELECT default.perm_fn()"), Row(5))
            }
            sql("SET PATH = system.session, spark_catalog.path_shadow_db, system.builtin")
            ddls.foreach { ddl =>
              val e = intercept[AnalysisException](sql(ddl))
              assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", s"$ddl: ${e.getMessage}")
            }
          } finally {
            sql("SET PATH = DEFAULT_PATH")
            sql("DROP FUNCTION IF EXISTS path_shadow_db.shadow_fn")
          }
        }
      }
    }
  }

  test("SPARK-60805: a call counts only when resolution binds a temp function") {
    withUserDefinedFunction("perm_lower" -> false, "perm_explode" -> false, "perm_outer" -> false,
        "perm_direct" -> false) {
      sql("CREATE FUNCTION perm_lower() RETURNS STRING RETURN lower('A')")
      sql("CREATE FUNCTION perm_explode() RETURNS TABLE (col INT) " +
        "RETURN SELECT * FROM explode(array(1, 2))")
      try {
        // Direct calls and called functions still bind the built-ins, not these temp functions.
        sql("CREATE TEMPORARY FUNCTION lower(x STRING) RETURNS STRING RETURN 'temp'")
        sql("CREATE TEMPORARY FUNCTION explode(x INT) RETURNS INT RETURN x")
        val direct = "CREATE FUNCTION perm_direct() RETURNS STRING RETURN lower('A')"
        sql(direct)
        checkAnswer(sql("SELECT perm_direct()"), Row("a"))
        sql("DROP FUNCTION perm_direct")
        // Earlier versions rejected it by name, as the legacy flag does.
        withSQLConf(SQLConf.LEGACY_ALLOW_TEMP_FUNCTION_IN_PERSISTED_SQL_FUNCTION.key -> "true") {
          val e = intercept[AnalysisException](sql(direct))
          assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", e.getMessage)
        }
        sql("CREATE FUNCTION perm_outer() RETURNS STRING RETURN perm_lower()")
        checkAnswer(sql("SELECT perm_outer()"), Row("a"))
        sql("CREATE OR REPLACE FUNCTION perm_outer() RETURNS TABLE (col INT) " +
          "RETURN SELECT * FROM perm_explode()")
        checkAnswer(sql("SELECT * FROM perm_outer()"), Seq(Row(1), Row(2)))
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS lower")
        sql("DROP TEMPORARY FUNCTION IF EXISTS explode")
      }
    }
  }

  test("SPARK-60805: builtin./session. calls fall back to a same-named persistent schema") {
    Seq("builtin", "session").foreach { schema =>
      withDatabase(schema) {
        sql(s"CREATE DATABASE $schema")
        sql(s"CREATE FUNCTION $schema.pf() RETURNS INT RETURN 1")
        sql(s"CREATE FUNCTION $schema.pg() RETURNS INT RETURN $schema.pf()")
        sql(s"CREATE FUNCTION $schema.pt() RETURNS TABLE (a INT) RETURN SELECT 1")
        checkAnswer(sql(s"SELECT $schema.pg()"), Row(1))
        Seq(
          s"CREATE OR REPLACE FUNCTION $schema.pf() RETURNS INT RETURN $schema.pf()",
          s"CREATE OR REPLACE FUNCTION $schema.pf() RETURNS INT RETURN $schema.pg()",
          s"CREATE OR REPLACE FUNCTION $schema.pt() RETURNS TABLE (a INT) " +
            s"RETURN SELECT * FROM $schema.pt()"
        ).foreach { ddl =>
          val e = intercept[AnalysisException](sql(ddl))
          assert(e.getCondition == "CYCLIC_FUNCTION_REFERENCE", s"$ddl: ${e.getMessage}")
        }
      }
    }
  }

  test("SPARK-60805: builtin./session. calls follow spark.sql.legacy.persistentCatalogFirst") {
    // With no same-named persistent schema, builtin./session. still reach the system namespace.
    withUserDefinedFunction("temp_fn" -> true, "perm_legacy" -> false) {
      sql("CREATE TEMPORARY FUNCTION temp_fn() RETURNS INT RETURN 1")
      withSQLConf(SQLConf.PERSISTENT_CATALOG_FIRST.key -> "true") {
        sql("CREATE FUNCTION perm_legacy() RETURNS INT RETURN builtin.abs(-1)")
        checkAnswer(sql("SELECT perm_legacy()"), Row(1))
        val e = intercept[AnalysisException] {
          sql("CREATE OR REPLACE FUNCTION perm_legacy() RETURNS INT RETURN session.temp_fn()")
        }
        assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", e.getMessage)
      }
    }
    withDatabase("session") {
      sql("CREATE DATABASE session")
      sql("CREATE FUNCTION session.sf() RETURNS INT RETURN 3")
      withUserDefinedFunction("sf" -> true, "perm_sf" -> false, "perm_sf_outer" -> false) {
        sql("CREATE TEMPORARY FUNCTION sf() RETURNS INT RETURN 7")
        val createPerm = "CREATE OR REPLACE FUNCTION perm_sf() RETURNS INT RETURN session.sf()"
        withSQLConf(SQLConf.PERSISTENT_CATALOG_FIRST.key -> "false") {
          // With the system namespace first, the temp function owns `session.sf`.
          val e = intercept[AnalysisException](sql(createPerm))
          assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", e.getMessage)
          // Earlier versions took it to be the persistent function, as the legacy flag does, so
          // the cycle check follows the persistent function too.
          withSQLConf(SQLConf.LEGACY_ALLOW_TEMP_FUNCTION_IN_PERSISTED_SQL_FUNCTION.key -> "true") {
            sql(createPerm)
            val cycle = intercept[AnalysisException] {
              sql("CREATE OR REPLACE FUNCTION session.sf() RETURNS INT RETURN session.sf()")
            }
            assert(cycle.getCondition == "CYCLIC_FUNCTION_REFERENCE", cycle.getMessage)
          }
        }
        withSQLConf(SQLConf.PERSISTENT_CATALOG_FIRST.key -> "true") {
          // The persistent function owns it, also when reached through another function.
          sql(createPerm)
          checkAnswer(sql("SELECT perm_sf()"), Row(3))
          sql("CREATE FUNCTION perm_sf_outer() RETURNS INT RETURN perm_sf()")
          checkAnswer(sql("SELECT perm_sf_outer()"), Row(3))
          val cycle = intercept[AnalysisException] {
            sql("CREATE OR REPLACE FUNCTION session.sf() RETURNS INT RETURN session.sf()")
          }
          assert(cycle.getCondition == "CYCLIC_FUNCTION_REFERENCE", cycle.getMessage)
        }
      }
      // The same precedence for a table function.
      sql("CREATE FUNCTION session.pt() RETURNS TABLE (a INT) RETURN SELECT 3")
      withUserDefinedFunction("pt" -> true, "perm_pt" -> false) {
        sql("CREATE TEMPORARY FUNCTION pt() RETURNS TABLE (a INT) RETURN SELECT 7")
        val createPerm = "CREATE OR REPLACE FUNCTION perm_pt() RETURNS TABLE (a INT) " +
          "RETURN SELECT * FROM session.pt()"
        val tempSelfCall = "CREATE OR REPLACE TEMPORARY FUNCTION pt() RETURNS TABLE (a INT) " +
          "RETURN SELECT * FROM session.pt()"
        withSQLConf(SQLConf.PERSISTENT_CATALOG_FIRST.key -> "false") {
          val e = intercept[AnalysisException](sql(createPerm))
          assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", e.getMessage)
          val cycle = intercept[AnalysisException](sql(tempSelfCall))
          assert(cycle.getCondition == "CYCLIC_FUNCTION_REFERENCE", cycle.getMessage)
          withSQLConf(SQLConf.LEGACY_ALLOW_TEMP_FUNCTION_IN_PERSISTED_SQL_FUNCTION.key -> "true") {
            sql(createPerm)
            val legacyCycle = intercept[AnalysisException] {
              sql("CREATE OR REPLACE FUNCTION session.pt() RETURNS TABLE (a INT) " +
                "RETURN SELECT * FROM session.pt()")
            }
            assert(legacyCycle.getCondition == "CYCLIC_FUNCTION_REFERENCE",
              legacyCycle.getMessage)
            // A temp function still follows what resolution binds.
            val tempCycle = intercept[AnalysisException](sql(tempSelfCall))
            assert(tempCycle.getCondition == "CYCLIC_FUNCTION_REFERENCE", tempCycle.getMessage)
          }
        }
        withSQLConf(SQLConf.PERSISTENT_CATALOG_FIRST.key -> "true") {
          sql(createPerm)
          checkAnswer(sql("SELECT * FROM perm_pt()"), Row(3))
        }
      }
    }
    // The same precedence between a built-in and a same-named persistent `builtin.` function.
    withDatabase("builtin") {
      sql("CREATE DATABASE builtin")
      sql("CREATE FUNCTION builtin.abs(x INT) RETURNS INT RETURN 42")
      withUserDefinedFunction("perm_abs" -> false) {
        val createPerm = "CREATE OR REPLACE FUNCTION perm_abs() RETURNS INT RETURN builtin.abs(-1)"
        withSQLConf(SQLConf.PERSISTENT_CATALOG_FIRST.key -> "false") {
          sql(createPerm)
          checkAnswer(sql("SELECT perm_abs()"), Row(1))
        }
        val selfCall = "CREATE OR REPLACE FUNCTION builtin.abs(x INT) RETURNS INT " +
          "RETURN builtin.abs(x)"
        withSQLConf(SQLConf.PERSISTENT_CATALOG_FIRST.key -> "true") {
          sql(createPerm)
          checkAnswer(sql("SELECT perm_abs()"), Row(42))
          val cycle = intercept[AnalysisException](sql(selfCall))
          assert(cycle.getCondition == "CYCLIC_FUNCTION_REFERENCE", cycle.getMessage)
        }
        // With the system namespace first, the body calls the built-in, so it is no cycle.
        withSQLConf(SQLConf.PERSISTENT_CATALOG_FIRST.key -> "false") {
          sql(selfCall)
          checkAnswer(sql("SELECT spark_catalog.builtin.abs(-5)"), Row(5))
        }
      }
    }
  }

  test("SPARK-60805: a call to another catalog's function is left to analysis") {
    Seq(
      "SELECT no_such_cat.ns.f()" -> "RETURNS INT RETURN no_such_cat.ns.f()",
      "SELECT * FROM no_such_cat.ns.f()" ->
        "RETURNS TABLE (a INT) RETURN SELECT * FROM no_such_cat.ns.f()"
    ).foreach { case (query, function) =>
      val queryError = intercept[AnalysisException](sql(query))
      val create = intercept[AnalysisException](sql(s"CREATE FUNCTION perm_cat() $function"))
      assert(create.getCondition == queryError.getCondition, s"$function: ${create.getMessage}")
      assert(create.getCondition != "IDENTIFIER_TOO_MANY_NAME_PARTS", create.getMessage)
    }
  }

  test("SPARK-60805: the error names the first temp function that resolution binds") {
    withUserDefinedFunction("t_zeta" -> true, "t_alpha" -> true, "perm_two" -> false,
        "perm_outer" -> false) {
      sql("CREATE TEMPORARY FUNCTION t_zeta() RETURNS INT RETURN 1")
      sql("CREATE TEMPORARY FUNCTION t_alpha() RETURNS INT RETURN 2")
      withSQLConf(SQLConf.LEGACY_ALLOW_TEMP_FUNCTION_IN_PERSISTED_SQL_FUNCTION.key -> "true") {
        sql("CREATE FUNCTION perm_two() RETURNS INT " +
          "RETURN IDENTIFIER('t_alpha')() + IDENTIFIER('t_zeta')()")
      }
      val e = intercept[AnalysisException] {
        sql("CREATE FUNCTION perm_outer() RETURNS INT RETURN perm_two()")
      }
      assert(e.getCondition == "INVALID_TEMP_OBJ_REFERENCE", e.getMessage)
      assert(e.getMessageParameters.get("tempObjName") == "`t_alpha`", e.getMessage)
    }
  }

  test("SPARK-60805: a catalog-qualified cycle is detected under case-sensitive analysis") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withUserDefinedFunction("cs_in" -> false, "cs_out" -> false) {
        sql("CREATE FUNCTION cs_in() RETURNS INT RETURN 1")
        sql("CREATE FUNCTION cs_out() RETURNS INT RETURN SPARK_CATALOG.default.cs_in()")
        checkAnswer(sql("SELECT cs_out()"), Row(1))
        val e = intercept[AnalysisException] {
          sql("CREATE OR REPLACE FUNCTION cs_in() RETURNS INT " +
            "RETURN SPARK_CATALOG.default.cs_out()")
        }
        assert(e.getCondition == "CYCLIC_FUNCTION_REFERENCE", e.getMessage)
      }
      withUserDefinedFunction("cs_tin" -> false, "cs_tout" -> false) {
        sql("CREATE FUNCTION cs_tin() RETURNS TABLE (a INT) RETURN SELECT 1")
        sql("CREATE FUNCTION cs_tout() RETURNS TABLE (a INT) " +
          "RETURN SELECT * FROM SPARK_CATALOG.default.cs_tin()")
        val e = intercept[AnalysisException] {
          sql("CREATE OR REPLACE FUNCTION cs_tin() RETURNS TABLE (a INT) " +
            "RETURN SELECT * FROM SPARK_CATALOG.default.cs_tout()")
        }
        assert(e.getCondition == "CYCLIC_FUNCTION_REFERENCE", e.getMessage)
      }
    }
  }

  test("SPARK-60323: a colon path in a SQL function body follows the caller's Variant path mode") {
    // The body is parsed without the caller's session settings, so the Variant path mode that a
    // colon path records at parse time must come from the caller, as it does for `variant_get`.
    withUserDefinedFunction("colon_fn" -> false, "legacy_colon_fn" -> false) {
      val flag = SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key
      sql("""CREATE FUNCTION colon_fn(v VARIANT) RETURNS INT RETURN v:['a\nb']::int""")
      withSQLConf(flag -> "true") {
        sql("""CREATE FUNCTION legacy_colon_fn(v VARIANT) RETURNS INT RETURN v:['a\nb']::int""")
      }
      val input = """parse_json(r'{"a\nb":1,"a\\nb":2}')"""
      // Without an explicit setting of the caller, each function keeps the mode it was created
      // with.
      checkAnswer(sql(s"SELECT colon_fn($input)"), Row(1))
      checkAnswer(sql(s"SELECT legacy_colon_fn($input)"), Row(2))
      withSQLConf(flag -> "true") {
        checkAnswer(sql(s"SELECT colon_fn($input)"), Row(2))
        checkAnswer(sql(s"SELECT legacy_colon_fn($input)"), Row(2))
      }
      withSQLConf(flag -> "false") {
        checkAnswer(sql(s"SELECT colon_fn($input)"), Row(1))
        checkAnswer(sql(s"SELECT legacy_colon_fn($input)"), Row(1))
      }
      withSQLConf(flag -> "true",
          SQLConf.APPLY_SESSION_CONF_OVERRIDES_TO_FUNCTION_RESOLUTION.key -> "false") {
        checkAnswer(sql(s"SELECT colon_fn($input)"), Row(1))
        checkAnswer(sql(s"SELECT legacy_colon_fn($input)"), Row(2))
      }
    }
  }
}
