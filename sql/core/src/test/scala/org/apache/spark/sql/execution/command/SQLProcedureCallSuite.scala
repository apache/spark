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

package org.apache.spark.sql.execution.command

import org.apache.spark.{SparkArithmeticException, SparkConf, SparkException}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

class SQLProcedureCallSuite extends SharedSparkSession {
  // The subclasses of the suite run it with a CALL that runs during analysis, as the legacy
  // config `spark.sql.legacy.runCallDuringAnalysis` does.
  protected def runCallDuringAnalysis: Boolean = false

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key, runCallDuringAnalysis.toString)
    .set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
    .set(StaticSQLConf.CATALOG_IMPLEMENTATION, "in-memory")

  test("CALL of a session catalog procedure fails as before while the flag is off") {
    sql("CREATE PROCEDURE off_call() BEGIN SELECT 1; END")
    try {
      withSQLConf(
          SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
          SQLConf.PATH_ENABLED.key -> "false",
          SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "false") {
        // The session catalog is not a procedure catalog, so it has no procedures to call.
        checkError(
          exception = intercept[AnalysisException](sql("CALL spark_catalog.default.off_call()")),
          condition = "MISSING_CATALOG_ABILITY.PROCEDURES",
          parameters = Map("plugin" -> "spark_catalog"))
        Seq("CALL off_call()", "BEGIN CALL off_call(); END").foreach { statement =>
          val error = intercept[AnalysisException](sql(statement))
          assert(error.getCondition == "UNRESOLVED_ROUTINE", statement)
        }
      }
      withSQLConf(
          SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
          SQLConf.PATH_ENABLED.key -> "false") {
        checkAnswer(sql("CALL off_call()"), Row(1))
      }
    } finally {
      sql("DROP PROCEDURE IF EXISTS off_call")
    }
  }

  test("a SQL procedure is not executed while the flag is off") {
    val procedure = SQLStoredProcedure(
      FunctionIdentifier("direct_call", Some("default")), None, "SELECT 1", None, None, Map.empty)
    withSQLConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "false") {
      val error = intercept[AnalysisException] {
        procedure.call(new GenericInternalRow(Array.empty[Any]))
      }
      assert(error.getCondition == "PROCEDURE_NOT_SUPPORTED")
    }
  }

  test("standalone and scripted CALL return the full last result") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE call_add(a INT, b INT DEFAULT 2) " +
        "BEGIN SELECT -1; SELECT a + b AS result UNION ALL SELECT a + b + 1; END")
      try {
        checkAnswer(sql("CALL call_add(3)"), Seq(Row(5), Row(6)))
        checkAnswer(sql("CALL default.call_add(b => 4, a => 1)"), Seq(Row(5), Row(6)))
        checkAnswer(sql("CALL call_add(1, b => 4)"), Seq(Row(5), Row(6)))
        checkAnswer(sql("BEGIN CALL call_add(3); END"), Seq(Row(5), Row(6)))
      } finally {
        sql("DROP PROCEDURE IF EXISTS call_add")
      }
    }
  }

  test("caller locals and outer parameters can be passed as IN arguments") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE inner_arg(v INT) BEGIN SELECT v; END")
      sql("CREATE PROCEDURE outer_arg(v INT) BEGIN CALL inner_arg(v + 1); END")
      try {
        checkAnswer(sql("BEGIN DECLARE x INT DEFAULT 3; CALL inner_arg(x); END"), Row(3))
        checkAnswer(sql("BEGIN DECLARE x INT DEFAULT 3; CALL outer_arg(x); END"), Row(4))
      } finally {
        sql("DROP PROCEDURE IF EXISTS inner_arg")
        sql("DROP PROCEDURE IF EXISTS outer_arg")
      }
    }
  }

  test("a last result with no rows retains its schema") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE empty_result(v INT) BEGIN SELECT v AS result WHERE false; END")
      try {
        val result = sql("CALL empty_result(1)")
        assert(result.schema.fieldNames.toSeq == Seq("result"))
        checkAnswer(result, Seq.empty)
        checkAnswer(sql("BEGIN CALL empty_result(1); END"), Seq.empty)
      } finally {
        sql("DROP PROCEDURE IF EXISTS empty_result")
      }
    }
  }

  test("SQL procedures cannot read caller local variables") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE read_local() BEGIN SELECT local_secret; END")
      sql("CREATE PROCEDURE read_dynamic_local() " +
        "BEGIN EXECUTE IMMEDIATE 'SELECT local_secret'; END")
      try {
        intercept[AnalysisException] {
          sql("BEGIN DECLARE local_secret INT DEFAULT 42; CALL read_local(); END")
        }
        intercept[AnalysisException] {
          sql("BEGIN DECLARE local_secret INT DEFAULT 42; CALL read_dynamic_local(); END")
        }
      } finally {
        sql("DROP PROCEDURE IF EXISTS read_local")
        sql("DROP PROCEDURE IF EXISTS read_dynamic_local")
      }
    }
  }

  test("SQL procedures read and set session variables") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("DECLARE VARIABLE session_value INT DEFAULT 10")
      sql("CREATE PROCEDURE read_session() BEGIN SELECT session.session_value, session_value; END")
      sql("CREATE PROCEDURE set_session(v INT) " +
        "BEGIN SET session.session_value = v; SET session_value = session_value + 1; END")
      try {
        checkAnswer(sql("CALL read_session()"), Row(10, 10))
        sql("CALL set_session(5)").collect()
        checkAnswer(sql("SELECT session.session_value"), Row(6))
        checkAnswer(sql("CALL read_session()"), Row(6, 6))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS session_value")
        sql("DROP PROCEDURE IF EXISTS read_session")
        sql("DROP PROCEDURE IF EXISTS set_session")
      }
    }
  }

  test("procedure parameters and body locals shadow session variables") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("DECLARE VARIABLE shadowed INT DEFAULT 1")
      sql("CREATE PROCEDURE shadow_param(shadowed INT) " +
        "BEGIN SET shadowed = shadowed + 10; SELECT shadowed; END")
      sql("CREATE PROCEDURE shadow_local() " +
        "BEGIN DECLARE shadowed INT DEFAULT 20; SET shadowed = shadowed + 1; " +
        "SELECT shadowed, session.shadowed; END")
      try {
        checkAnswer(sql("CALL shadow_param(1)"), Row(11))
        checkAnswer(sql("CALL shadow_local()"), Row(21, 1))
        // Neither procedure assigns the session variable it shadows.
        checkAnswer(sql("SELECT session.shadowed"), Row(1))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS shadowed")
        sql("DROP PROCEDURE IF EXISTS shadow_param")
        sql("DROP PROCEDURE IF EXISTS shadow_local")
      }
    }
  }

  test("nested calls and EXECUTE IMMEDIATE in a procedure body see session variables") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("DECLARE VARIABLE nested_value INT DEFAULT 6")
      sql("CREATE PROCEDURE inner_read() BEGIN SELECT nested_value; END")
      sql("CREATE PROCEDURE outer_read() BEGIN CALL inner_read(); SELECT nested_value + 1; END")
      sql("CREATE PROCEDURE dynamic_qualified() " +
        "BEGIN EXECUTE IMMEDIATE 'SELECT session.nested_value'; END")
      sql("CREATE PROCEDURE dynamic_unqualified() " +
        "BEGIN EXECUTE IMMEDIATE 'SELECT nested_value + 1'; END")
      try {
        checkAnswer(sql("CALL outer_read()"), Row(7))
        checkAnswer(sql("CALL dynamic_qualified()"), Row(6))
        checkAnswer(sql("CALL dynamic_unqualified()"), Row(7))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS nested_value")
        sql("DROP PROCEDURE IF EXISTS inner_read")
        sql("DROP PROCEDURE IF EXISTS outer_read")
        sql("DROP PROCEDURE IF EXISTS dynamic_qualified")
        sql("DROP PROCEDURE IF EXISTS dynamic_unqualified")
      }
    }
  }

  test("unqualified names in a SQL procedure body resolve in the caller's current schema") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE SCHEMA proc_schema_a")
      sql("CREATE SCHEMA proc_schema_b")
      sql("CREATE TABLE proc_schema_a.t (v INT) USING parquet")
      sql("CREATE TABLE proc_schema_b.t (v INT) USING parquet")
      sql("INSERT INTO proc_schema_a.t VALUES (1)")
      sql("INSERT INTO proc_schema_b.t VALUES (2)")
      sql("CREATE PROCEDURE default.read_current_t() BEGIN SELECT v FROM t; END")
      try {
        sql("USE proc_schema_a")
        checkAnswer(sql("CALL default.read_current_t()"), Row(1))
        sql("USE proc_schema_b")
        checkAnswer(sql("CALL default.read_current_t()"), Row(2))
      } finally {
        sql("USE default")
        sql("DROP PROCEDURE IF EXISTS default.read_current_t")
        sql("DROP SCHEMA IF EXISTS proc_schema_a CASCADE")
        sql("DROP SCHEMA IF EXISTS proc_schema_b CASCADE")
      }
    }
  }

  test("SET and USE in a SQL procedure body persist in the caller session") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE SCHEMA proc_use_target")
      // Inside a script, `SET name = value` assigns a variable, so the conf is set with EXECUTE
      // IMMEDIATE.
      sql("CREATE PROCEDURE default.set_and_use() BEGIN " +
        "EXECUTE IMMEDIATE 'SET spark.sql.shuffle.partitions = 7'; USE proc_use_target; END")
      try {
        sql("CALL default.set_and_use()").collect()
        checkAnswer(sql("SET spark.sql.shuffle.partitions"),
          Row("spark.sql.shuffle.partitions", "7"))
        checkAnswer(sql("SELECT current_database()"), Row("proc_use_target"))
      } finally {
        sql("RESET spark.sql.shuffle.partitions")
        sql("USE default")
        sql("DROP PROCEDURE IF EXISTS default.set_and_use")
        sql("DROP SCHEMA IF EXISTS proc_use_target CASCADE")
      }
    }
  }

  test("the caller's SQL configs apply in a SQL procedure body") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE default.divide_by_zero() BEGIN SELECT 1 / CAST(0 AS INT); END")
      try {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          checkAnswer(sql("CALL default.divide_by_zero()"), Row(null))
        }
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          intercept[SparkArithmeticException] { sql("CALL default.divide_by_zero()").collect() }
        }
      } finally {
        sql("DROP PROCEDURE IF EXISTS default.divide_by_zero")
      }
    }
  }

  test("caller handlers can catch exceptions raised in a procedure") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE fail_proc() BEGIN SELECT 1 / 0; END")
      try {
        val script = """BEGIN
          |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN SELECT 77; END;
          |  CALL fail_proc();
          |END""".stripMargin
        checkAnswer(sql(script), Row(77))
      } finally {
        sql("DROP PROCEDURE IF EXISTS fail_proc")
      }
    }
  }

  test("recursive calls are bounded") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT.key -> "3") {
      sql("CREATE PROCEDURE recurse_proc() BEGIN CALL recurse_proc(); END")
      try {
        val error = intercept[SparkException] { sql("CALL recurse_proc()") }
        assert(error.getCondition == "SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT_EXCEEDED")
      } finally {
        sql("DROP PROCEDURE IF EXISTS recurse_proc")
      }
    }
  }

  test("the inputs of a CALL get the rewrites of a SELECT") {
    try {
      sql("CREATE PROCEDURE echo_date(x DATE) BEGIN SELECT x; END")
      sql("CREATE PROCEDURE echo_two(x DATE, y DOUBLE) BEGIN SELECT x; END")
      sql("CREATE PROCEDURE echo_bool(x BOOLEAN) BEGIN SELECT x; END")
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        assert(sql("SELECT CAST('epoch' AS DATE)").collect().head.get(0).toString == "1970-01-01")
        Seq("CALL echo_date(CAST('epoch' AS DATE))",
          "CALL echo_two(CAST('epoch' AS DATE), 0D)").foreach { statement =>
          assert(sql(statement).collect().head.get(0).toString == "1970-01-01", statement)
        }
        checkAnswer(sql("CALL echo_bool(current_timestamp() = current_timestamp())"), Row(true))
        val nonFoldable = "CALL echo_two(CAST('epoch' AS DATE), rand())"
        if (runCallDuringAnalysis) {
          // The legacy path evaluates every argument as a SELECT does.
          assert(sql(nonFoldable).collect().head.get(0).toString == "1970-01-01")
        } else {
          // As for the procedures of connectors, an argument must fold when the CALL is planned.
          checkError(
            exception = intercept[AnalysisException] { sql(nonFoldable).collect() },
            condition = "NON_FOLDABLE_ARGUMENT",
            parameters = Map(
              "funcName" -> "`echo_two`", "paramName" -> "`y`", "paramType" -> "\"DOUBLE\""))
        }
      }
    } finally {
      Seq("echo_date", "echo_two", "echo_bool").foreach { name =>
        sql(s"DROP PROCEDURE IF EXISTS $name")
      }
    }
  }

  test("only the defaults of the omitted parameters are evaluated") {
    try {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
        sql("CREATE PROCEDURE div_proc(x DOUBLE DEFAULT 1D / 0D) BEGIN SELECT x; END")
      }
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        checkAnswer(sql("CALL div_proc(7D)"), Row(7.0))
        checkAnswer(sql("CALL div_proc(x => 7D)"), Row(7.0))
        intercept[SparkArithmeticException](sql("CALL div_proc()").collect())
      }
    } finally {
      sql("DROP PROCEDURE IF EXISTS div_proc")
    }
  }

  test("a plain string literal takes the collation of the parameter") {
    withSQLConf(SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true") {
      try {
        sql("CREATE PROCEDURE lcase_param(x STRING) DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN SELECT x = 'A', collation(x); END")
        Seq("CALL lcase_param('a')", "CALL lcase_param('a' COLLATE UTF8_LCASE)").foreach {
          statement =>
            checkAnswer(sql(statement), Row(true, "SYSTEM.BUILTIN.UTF8_LCASE"))
        }
      } finally {
        sql("DROP PROCEDURE IF EXISTS lcase_param")
      }
    }
  }

  private def withLcaseParameterProcedure(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      try {
        sql("CREATE PROCEDURE lcase_in(x STRING) DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN SELECT collation(x), x = 'A'; END")
        f
      } finally {
        sql("DROP PROCEDURE IF EXISTS lcase_in")
      }
    }
  }

  private val lcaseRow = Row("SYSTEM.BUILTIN.UTF8_LCASE", true)

  test("a string expression takes the collation of the parameter") {
    withLcaseParameterProcedure {
      checkAnswer(sql("CALL lcase_in(lower('A'))"), lcaseRow)
    }
  }

  test("a variable takes the collation of the parameter") {
    withLcaseParameterProcedure {
      checkAnswer(sql("BEGIN DECLARE v STRING DEFAULT 'a'; CALL lcase_in(v); END"), lcaseRow)
    }
  }

  test("an argument with another explicit collation takes the collation of the parameter") {
    withLcaseParameterProcedure {
      checkAnswer(sql("CALL lcase_in('a' COLLATE UNICODE)"), lcaseRow)
      checkAnswer(sql("CALL lcase_in('a' COLLATE UTF8_BINARY)"), lcaseRow)
    }
  }

  test("a literal passed by a procedure with a default collation takes the parameter collation") {
    withSQLConf(
        SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      try {
        sql("CREATE PROCEDURE delta_in(x STRING) BEGIN SELECT collation(x), x = 'A'; END")
        sql("CREATE PROCEDURE delta_call() DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN CALL delta_in('a'); END")
        val binary = Row("SYSTEM.BUILTIN.UTF8_BINARY", false)
        checkAnswer(sql("CALL delta_in('a')"), binary)
        checkAnswer(sql("CALL delta_call()"), binary)
      } finally {
        sql("DROP PROCEDURE IF EXISTS delta_call")
        sql("DROP PROCEDURE IF EXISTS delta_in")
      }
    }
  }

  test("the default collation of a procedure applies to the statements of its body") {
    withSQLConf(
        SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      try {
        sql("CREATE PROCEDURE check_cl() DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN SELECT collation('A'), 'A' = 'a'; END")
        sql("CREATE PROCEDURE outer_cl() DEFAULT COLLATION UNICODE " +
          "BEGIN CALL check_cl(); SELECT collation('A'); END")
        val lcase = Row("SYSTEM.BUILTIN.UTF8_LCASE", true)
        checkAnswer(sql("CALL check_cl()"), lcase)
        checkAnswer(sql("BEGIN CALL check_cl(); END"), lcase)
        // The collation of the caller is back when the procedure returns.
        checkAnswer(sql("BEGIN CALL check_cl(); SELECT collation('A'); END"),
          Row("SYSTEM.BUILTIN.UTF8_BINARY"))
        // A procedure called by another one has its own collation.
        checkAnswer(sql("CALL outer_cl()"), Row("SYSTEM.BUILTIN.UNICODE"))
      } finally {
        Seq("check_cl", "outer_cl").foreach { name =>
          sql(s"DROP PROCEDURE IF EXISTS $name")
        }
      }
    }
  }

  test("the bytes of a string input are kept") {
    try {
      sql("CREATE PROCEDURE delta_hex(x STRING) BEGIN SELECT hex(x); END")
      checkAnswer(sql("SELECT hex(CAST(X'80' AS STRING))"), Row("80"))
      checkAnswer(sql("CALL delta_hex(CAST(X'80' AS STRING))"), Row("80"))
    } finally {
      sql("DROP PROCEDURE IF EXISTS delta_hex")
    }
  }

  test("the collation of a procedure does not reach the SQL functions it calls") {
    withSQLConf(
        SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      try {
        sql("CREATE FUNCTION default.fn_from_proc() RETURNS BOOLEAN RETURN 'A' = 'a'")
        sql("CREATE PROCEDURE fn_p() DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN SELECT default.fn_from_proc(), 'A' = 'a'; END")
        checkAnswer(sql("SELECT default.fn_from_proc()"), Row(false))
        checkAnswer(sql("CALL fn_p()"), Row(false, true))
        checkAnswer(sql("SELECT default.fn_from_proc()"), Row(false))
      } finally {
        sql("DROP PROCEDURE IF EXISTS fn_p")
        sql("DROP FUNCTION IF EXISTS default.fn_from_proc")
      }
    }
  }

  test("ADD COLUMN in a procedure gives the column the collation of the table") {
    withSQLConf(
        SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        "spark.sql.catalog.altcat" -> classOf[InMemoryTableCatalog].getName) {
      try {
        sql("CREATE NAMESPACE IF NOT EXISTS altcat.default")
        sql("CREATE TABLE altcat.default.tbl (a STRING) DEFAULT COLLATION UTF8_LCASE")
        sql("ALTER TABLE altcat.default.tbl ADD COLUMN direct STRING")
        sql("CREATE PROCEDURE do_add_same() DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN ALTER TABLE altcat.default.tbl ADD COLUMN c_same STRING; END")
        sql("CALL do_add_same()")
        sql("INSERT INTO altcat.default.tbl VALUES ('A', 'A', 'A')")
        checkAnswer(
          sql("SELECT collation(direct), collation(c_same), direct = 'a', c_same = 'a' " +
            "FROM altcat.default.tbl"),
          Row("SYSTEM.BUILTIN.UTF8_LCASE", "SYSTEM.BUILTIN.UTF8_LCASE", true, true))
      } finally {
        sql("DROP PROCEDURE IF EXISTS do_add_same")
        sql("DROP TABLE IF EXISTS altcat.default.tbl")
        spark.sessionState.catalogManager.reset()
      }
    }
  }

  test("the rows of an inline table in a body get the collation of the procedure") {
    withSQLConf(
        SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      Seq("true", "false").foreach { eager =>
        withSQLConf(SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eager) {
          try {
            sql("CREATE PROCEDURE delta_values() DEFAULT COLLATION UTF8_LCASE " +
              "BEGIN SELECT collation(c), c = 'a' FROM VALUES ('A') AS t(c); END")
            checkAnswer(sql("CALL delta_values()"), Row("SYSTEM.BUILTIN.UTF8_LCASE", true))
          } finally {
            sql("DROP PROCEDURE IF EXISTS delta_values")
          }
        }
      }
    }
  }

  test("SHOW CREATE PROCEDURE keeps the collation of the body when the schema default changes") {
    withSQLConf(
        SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true",
        SQLConf.SCHEMA_LEVEL_COLLATIONS_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      try {
        sql("CREATE SCHEMA ns_delta")
        sql("CREATE PROCEDURE ns_delta.p_empty() " +
          "BEGIN SELECT collation('A'), 'A' = 'a'; END")
        sql("ALTER SCHEMA ns_delta DEFAULT COLLATION UTF8_LCASE")
        val binary = Row("SYSTEM.BUILTIN.UTF8_BINARY", false)
        checkAnswer(sql("CALL ns_delta.p_empty()"), binary)
        val ddl = sql("SHOW CREATE PROCEDURE ns_delta.p_empty").collect().head.getString(0)
        sql("DROP PROCEDURE ns_delta.p_empty")
        sql(ddl)
        checkAnswer(sql("CALL ns_delta.p_empty()"), binary)
      } finally {
        sql("DROP PROCEDURE IF EXISTS ns_delta.p_empty")
        sql("DROP SCHEMA IF EXISTS ns_delta CASCADE")
      }
    }
  }

  test("SET DEFAULT on a parameter assigns the default text of a parameter, not its DEFAULT") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      try {
        sql("CREATE PROCEDURE set_default_in(x INT DEFAULT 3, s STRING DEFAULT 'a') " +
          "SQL SECURITY INVOKER BEGIN SET x = DEFAULT; SET s = DEFAULT; SELECT x, s; END")
        // The same result with an omitted and with a given argument.
        checkAnswer(sql("CALL set_default_in()"), Row(0, "0"))
        checkAnswer(sql("CALL set_default_in(5, 'b')"), Row(0, "0"))
        // A type that this text cannot be coerced to has no such default.
        sql("CREATE PROCEDURE set_default_date(d DATE) SQL SECURITY INVOKER " +
          "BEGIN SET d = DEFAULT; END")
        checkError(
          exception = intercept[AnalysisException] {
            sql("CALL set_default_date(DATE'2026-01-01')")
          },
          condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
          parameters = Map(
            "statement" -> "INSERT",
            "colName" -> "`d`",
            "expectedType" -> "\"DATE\"",
            "defaultValue" -> "0",
            "actualType" -> "\"INT\""))
        // A local variable with the same declaration resets to its DEFAULT.
        checkAnswer(
          sql("BEGIN DECLARE x INT DEFAULT 3; SET x = 5; SET x = DEFAULT; SELECT x; END"),
          Row(3))
      } finally {
        sql("DROP PROCEDURE IF EXISTS set_default_in")
        sql("DROP PROCEDURE IF EXISTS set_default_date")
      }
    }
  }
}
