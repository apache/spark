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

import org.apache.spark.{SparkArithmeticException, SparkConf, SparkException, SparkNumberFormatException}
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

  test("OUT and INOUT write back to session and script variables") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE update_proc(IN a INT, OUT b INT, INOUT c INT) " +
        "BEGIN SET b = coalesce(b, 100) + a; SET c = c + 1; SELECT b, c; END")
      sql("DECLARE VARIABLE v_out BIGINT DEFAULT 9")
      sql("DECLARE VARIABLE v_io INT DEFAULT 4")
      try {
        checkAnswer(sql("CALL update_proc(3, session.v_out, session.v_io)"), Row(103, 5))
        checkAnswer(sql("SELECT session.v_out, session.v_io"), Row(103L, 5))
        checkAnswer(sql("CALL update_proc(1, c => session.v_io, b => session.v_out)"),
          Row(101, 6))
        checkAnswer(sql("SELECT session.v_out, session.v_io"), Row(101L, 6))
        val duplicate = intercept[AnalysisException] {
          sql("CALL update_proc(1, session.v_io, session.v_io)")
        }
        assert(duplicate.getCondition == "DUPLICATE_ASSIGNMENTS")
        checkAnswer(sql("SELECT session.v_io"), Row(6))
        checkAnswer(sql("CALL update_proc(session.v_io, session.v_out, session.v_io)"),
          Row(106, 7))
        val script = """BEGIN
          |  DECLARE v_out INT DEFAULT 9;
          |  DECLARE v_io INT DEFAULT 4;
          |  CALL update_proc(3, v_out, v_io);
          |  SELECT v_out, v_io;
          |END""".stripMargin
        checkAnswer(sql(script), Row(103, 5))
        checkAnswer(sql("SELECT session.v_out, session.v_io"), Row(106L, 7))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_out")
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_io")
        sql("DROP PROCEDURE IF EXISTS update_proc")
      }
    }
  }

  test("output writeback follows body assignments to the target") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE set_both(OUT o INT) BEGIN SET session_target = 10; SET o = 20; END")
      sql("CREATE PROCEDURE set_unset(OUT o INT) BEGIN SET session_target = 10; END")
      sql("CREATE PROCEDURE set_keep(INOUT io INT) BEGIN SET session_target = 10; END")
      sql("DECLARE VARIABLE session_target INT DEFAULT 1")
      try {
        sql("CALL set_both(session.session_target)")
        checkAnswer(sql("SELECT session.session_target"), Row(20))
        sql("CALL set_unset(session.session_target)")
        checkAnswer(sql("SELECT session.session_target"), Row(null))
        sql("SET VAR session_target = 3")
        sql("CALL set_keep(session.session_target)")
        checkAnswer(sql("SELECT session.session_target"), Row(3))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS session_target")
        sql("DROP PROCEDURE IF EXISTS set_both")
        sql("DROP PROCEDURE IF EXISTS set_unset")
        sql("DROP PROCEDURE IF EXISTS set_keep")
      }
    }
  }

  test("quoted named output parameters") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE quoted_proc(INOUT `Mixed Name` INT) " +
        "BEGIN SET `Mixed Name` = `Mixed Name` + 1; END")
      sql("DECLARE VARIABLE v_out INT DEFAULT 5")
      try {
        sql("CALL quoted_proc(`Mixed Name` => session.v_out)")
        checkAnswer(sql("SELECT session.v_out"), Row(6))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_out")
        sql("DROP PROCEDURE IF EXISTS quoted_proc")
      }
    }
  }

  test("labeled LEAVE and handled exceptions preserve output parameters") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE leave_proc(INOUT v INT) proc_label: BEGIN " +
        "SET v = v + 1; LEAVE proc_label; SET v = 999; END proc_label")
      sql("CREATE PROCEDURE handled_proc(OUT v INT) BEGIN " +
        "DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN SET v = 7; END; " +
        "SET v = 1; SELECT 1 / 0; SET v = 999; END")
      sql("DECLARE VARIABLE v_out INT DEFAULT 5")
      try {
        sql("CALL leave_proc(session.v_out)")
        checkAnswer(sql("SELECT session.v_out"), Row(6))
        sql("CALL handled_proc(session.v_out)")
        checkAnswer(sql("SELECT session.v_out"), Row(7))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_out")
        sql("DROP PROCEDURE IF EXISTS leave_proc")
        sql("DROP PROCEDURE IF EXISTS handled_proc")
      }
    }
  }

  test("INOUT value-dependent output cast fails after the body") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> "ANSI") {
      withTable("procedure_value_effect") {
        sql("CREATE TABLE procedure_value_effect(v INT) USING parquet")
        sql("CREATE PROCEDURE bad_value(INOUT n STRING) " +
          "BEGIN INSERT INTO procedure_value_effect VALUES (1); SET n = 'not-an-int'; END")
        sql("DECLARE VARIABLE input_int INT DEFAULT 7")
        try {
          val error = intercept[SparkNumberFormatException] {
            sql("CALL bad_value(session.input_int)")
          }
          assert(error.getCondition == "CAST_INVALID_INPUT")
          checkAnswer(sql("SELECT * FROM procedure_value_effect"), Row(1))
          checkAnswer(sql("SELECT session.input_int"), Row(7))
        } finally {
          sql("DROP TEMPORARY VARIABLE IF EXISTS input_int")
          sql("DROP PROCEDURE IF EXISTS bad_value")
        }
      }
    }
  }

  test("a failing output cast leaves all caller variables unchanged") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> "ANSI") {
      sql("DECLARE VARIABLE atomic_first INT DEFAULT 7")
      sql("DECLARE VARIABLE atomic_second INT DEFAULT 8")
      sql("DECLARE VARIABLE atomic_decimal DECIMAL(3, 0) DEFAULT 8")
      sql("CREATE PROCEDURE atomic_overflow(OUT a BIGINT, OUT b BIGINT) " +
        "BEGIN SET a = 42; SET b = 1099511627776; END")
      sql("CREATE PROCEDURE atomic_overflow_reverse(OUT a BIGINT, OUT b BIGINT) " +
        "BEGIN SET a = 1099511627776; SET b = 42; END")
      sql("CREATE PROCEDURE atomic_decimal_overflow(OUT a INT, OUT b DECIMAL(10, 0)) " +
        "BEGIN SET a = 42; SET b = 99999; END")
      try {
        intercept[SparkArithmeticException] {
          sql("CALL atomic_overflow(session.atomic_first, session.atomic_second)")
        }
        checkAnswer(sql("SELECT atomic_first, atomic_second"), Row(7, 8))
        intercept[SparkArithmeticException] {
          sql("CALL atomic_overflow_reverse(session.atomic_first, session.atomic_second)")
        }
        checkAnswer(sql("SELECT atomic_first, atomic_second"), Row(7, 8))
        intercept[SparkArithmeticException] {
          sql("CALL atomic_decimal_overflow(session.atomic_first, session.atomic_decimal)")
        }
        checkAnswer(sql("SELECT atomic_first, CAST(atomic_decimal AS INT)"), Row(7, 8))
      } finally {
        sql("DROP PROCEDURE IF EXISTS atomic_overflow")
        sql("DROP PROCEDURE IF EXISTS atomic_overflow_reverse")
        sql("DROP PROCEDURE IF EXISTS atomic_decimal_overflow")
        sql("DROP TEMPORARY VARIABLE IF EXISTS atomic_first")
        sql("DROP TEMPORARY VARIABLE IF EXISTS atomic_second")
        sql("DROP TEMPORARY VARIABLE IF EXISTS atomic_decimal")
      }
    }
  }

  test("a removed output target leaves other caller variables unchanged") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      Seq(("atomic_first", "atomic_second", 8), ("atomic_second", "atomic_first", 7))
        .foreach { case (removed, retained, expected) =>
          sql("DECLARE VARIABLE atomic_first INT DEFAULT 7")
          sql("DECLARE VARIABLE atomic_second INT DEFAULT 8")
          sql("CREATE PROCEDURE atomic_drop(OUT a INT, OUT b INT) " +
            "BEGIN SET a = 42; SET b = 43; " +
            s"EXECUTE IMMEDIATE 'DROP TEMPORARY VARIABLE session.$removed'; END")
          try {
            val error = intercept[AnalysisException] {
              sql("CALL atomic_drop(session.atomic_first, session.atomic_second)")
            }
            assert(error.getCondition == "UNRESOLVED_VARIABLE")
            checkAnswer(sql(s"SELECT session.$retained"), Row(expected))
          } finally {
            sql("DROP PROCEDURE IF EXISTS atomic_drop")
            sql("DROP TEMPORARY VARIABLE IF EXISTS atomic_first")
            sql("DROP TEMPORARY VARIABLE IF EXISTS atomic_second")
          }
        }
    }
  }

  test("a NOT NULL caller parameter rejects all output writeback") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false") {
      sql("DECLARE VARIABLE atomic_first INT DEFAULT 7")
      sql("DECLARE VARIABLE atomic_second INT DEFAULT 8")
      sql("DECLARE VARIABLE atomic_seen INT DEFAULT 0")
      sql("CREATE PROCEDURE atomic_inner(OUT a INT, OUT b INT) " +
        "BEGIN SET a = 42; SET session.atomic_seen = 1; END")
      sql("CREATE PROCEDURE atomic_inner_reverse(OUT a INT, OUT b INT) " +
        "BEGIN SET b = 42; SET session.atomic_seen = 1; END")
      sql("""CREATE PROCEDURE atomic_outer_reverse(INOUT a INT NOT NULL, INOUT b INT)
        |BEGIN
        |  DECLARE CONTINUE HANDLER FOR SQL_PROCEDURE_PARAMETER_NOT_NULL
        |    SET session.atomic_seen = 2;
        |  CALL atomic_inner_reverse(a, b);
        |END""".stripMargin)
      sql("""CREATE PROCEDURE atomic_outer(INOUT a INT, INOUT b INT NOT NULL)
        |BEGIN
        |  DECLARE CONTINUE HANDLER FOR SQL_PROCEDURE_PARAMETER_NOT_NULL
        |    SET session.atomic_seen = 2;
        |  CALL atomic_inner(a, b);
        |END""".stripMargin)
      try {
        sql("CALL atomic_outer(session.atomic_first, session.atomic_second)")
        checkAnswer(sql("SELECT atomic_first, atomic_second, atomic_seen"), Row(7, 8, 2))
        sql("SET VAR atomic_seen = 0")
        sql("CALL atomic_outer_reverse(session.atomic_first, session.atomic_second)")
        checkAnswer(sql("SELECT atomic_first, atomic_second, atomic_seen"), Row(7, 8, 2))
      } finally {
        sql("DROP PROCEDURE IF EXISTS atomic_inner")
        sql("DROP PROCEDURE IF EXISTS atomic_inner_reverse")
        sql("DROP PROCEDURE IF EXISTS atomic_outer")
        sql("DROP PROCEDURE IF EXISTS atomic_outer_reverse")
        sql("DROP TEMPORARY VARIABLE IF EXISTS atomic_first")
        sql("DROP TEMPORARY VARIABLE IF EXISTS atomic_second")
        sql("DROP TEMPORARY VARIABLE IF EXISTS atomic_seen")
      }
    }
  }

  test("OUT arguments are not evaluated or cast as inputs") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("DECLARE VARIABLE out_calls INT DEFAULT 0")
      sql("DECLARE VARIABLE out_text STRING DEFAULT 'abc'")
      sql("DECLARE VARIABLE out_big BIGINT DEFAULT 2147483648")
      sql("CREATE PROCEDURE set_out(OUT value INT) BEGIN " +
        "SET session.out_calls = session.out_calls + 1; SET value = 7; END")
      try {
        Seq(true, false).foreach { ansi =>
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
            sql("CALL set_out(session.out_text)")
            checkAnswer(sql("SELECT session.out_text, session.out_calls"), Row("7", 1))
            sql("CALL set_out(session.out_big)")
            checkAnswer(sql("SELECT session.out_big, session.out_calls"), Row(7L, 2))
            sql("SET VAR out_text = 'abc'")
            sql("SET VAR out_big = 2147483648")
            sql("SET VAR out_calls = 0")
          }
        }
      } finally {
        sql("DROP PROCEDURE IF EXISTS set_out")
        sql("DROP TEMPORARY VARIABLE IF EXISTS out_calls")
        sql("DROP TEMPORARY VARIABLE IF EXISTS out_text")
        sql("DROP TEMPORARY VARIABLE IF EXISTS out_big")
      }
    }
  }

  test("OUT target assignment types are checked before the procedure body") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> "ANSI") {
      withTable("procedure_type_effect") {
        sql("CREATE TABLE procedure_type_effect(v INT) USING parquet")
        sql("CREATE PROCEDURE bad_out(OUT value INT) " +
          "BEGIN INSERT INTO procedure_type_effect VALUES (1); SET value = 1; END")
        sql("DECLARE VARIABLE output_date DATE DEFAULT DATE '2020-01-01'")
        try {
          val error = intercept[AnalysisException] {
            sql("CALL bad_out(session.output_date)")
          }
          assert(error.getCondition == "DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION")
          checkAnswer(sql("SELECT * FROM procedure_type_effect"), Seq.empty)
        } finally {
          sql("DROP PROCEDURE IF EXISTS bad_out")
          sql("DROP TEMPORARY VARIABLE IF EXISTS output_date")
        }
      }
    }
  }

  test("INOUT input casts fail before the procedure body in ANSI mode") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("inout_cast_effect") {
        sql("CREATE TABLE inout_cast_effect(v INT) USING parquet")
        sql("DECLARE VARIABLE input_text STRING DEFAULT 'not-an-int'")
        sql("CREATE PROCEDURE bad_inout(INOUT value INT) BEGIN " +
          "INSERT INTO inout_cast_effect VALUES (1); SET value = value + 1; END")
        try {
          val error = intercept[SparkNumberFormatException] {
            sql("CALL bad_inout(session.input_text)")
          }
          assert(error.getCondition == "CAST_INVALID_INPUT")
          checkAnswer(sql("SELECT * FROM inout_cast_effect"), Seq.empty)
          checkAnswer(sql("SELECT session.input_text"), Row("not-an-int"))
          withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
            sql("CALL bad_inout(session.input_text)")
            checkAnswer(sql("SELECT * FROM inout_cast_effect"), Row(1))
            checkAnswer(sql("SELECT session.input_text"), Row(null))
          }
        } finally {
          sql("DROP PROCEDURE IF EXISTS bad_inout")
          sql("DROP TEMPORARY VARIABLE IF EXISTS input_text")
        }
      }
    }
  }

  test("OUT and INOUT arguments must be bare variables before execution") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("DECLARE VARIABLE out_calls INT DEFAULT 0")
      sql("DECLARE VARIABLE out_value INT DEFAULT 9")
      sql("CREATE PROCEDURE require_out(IN x INT, OUT y INT) BEGIN " +
        "SET session.out_calls = session.out_calls + 1; SET y = x; END")
      sql("CREATE PROCEDURE require_inout(IN x INT, INOUT y INT) BEGIN " +
        "SET session.out_calls = session.out_calls + 1; SET y = y + x; END")
      try {
        val rejected = Seq(
          "CALL require_out(x => 1, y => 42)" -> "\"42\"",
          "CALL require_out(1, NULL)" -> "\"NULL\"",
          "CALL require_out(x => 1, y => 1 + 1)" -> "\"1 + 1\"",
          "CALL require_out(x => 1, y => CAST(out_value AS INT))" ->
            "\"CAST(out_value AS INT)\"",
          "CALL require_inout(x => 1, y => 99)" -> "\"99\"")
        rejected.foreach { case (statement, inputSql) =>
          val error = intercept[AnalysisException] { sql(statement) }
          assert(error.getCondition == "DATATYPE_MISMATCH.SCALAR_WRITEBACK_ARG_NOT_VARIABLE")
          assert(error.getMessageParameters.get("paramIndex") == "second")
          assert(error.getMessageParameters.get("paramName") == "y")
          assert(error.getMessageParameters.get("inputSql") == inputSql)
          checkAnswer(sql("SELECT out_calls"), Row(0))
        }
        Seq("CALL require_out(1, DEFAULT)", "CALL require_inout(1, DEFAULT)").foreach {
          statement =>
            intercept[AnalysisException] { sql(statement) }
            checkAnswer(sql("SELECT out_calls"), Row(0))
        }
        sql("EXPLAIN CALL require_out(1, out_value)").collect()
        checkAnswer(sql("SELECT out_calls, out_value"), Row(0, 9))
      } finally {
        sql("DROP PROCEDURE IF EXISTS require_out")
        sql("DROP PROCEDURE IF EXISTS require_inout")
        sql("DROP TEMPORARY VARIABLE IF EXISTS out_calls")
        sql("DROP TEMPORARY VARIABLE IF EXISTS out_value")
      }
    }
  }

  test("failed procedures do not write output parameters") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE fail_out(OUT a INT, INOUT b INT) " +
        "BEGIN SET a = 42; SET b = 22; SELECT 1 / 0; END")
      sql("DECLARE VARIABLE v_out INT DEFAULT 7")
      sql("DECLARE VARIABLE v_io INT DEFAULT 8")
      try {
        val error = intercept[SparkArithmeticException] {
          sql("CALL fail_out(session.v_out, session.v_io)")
        }
        assert(error.getCondition == "DIVIDE_BY_ZERO")
        checkAnswer(sql("SELECT session.v_out, session.v_io"), Row(7, 8))
        val script = """BEGIN
          |  DECLARE v_out INT DEFAULT 7;
          |  DECLARE v_io INT DEFAULT 8;
          |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN SELECT v_out, v_io; END;
          |  CALL fail_out(v_out, v_io);
          |END""".stripMargin
        checkAnswer(sql(script), Row(7, 8))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_out")
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_io")
        sql("DROP PROCEDURE IF EXISTS fail_out")
      }
    }
  }

  test("nested SQL procedures write back to the calling procedure") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE nested_bump(INOUT v INT) BEGIN SET v = v + 1; END")
      sql("CREATE PROCEDURE nested_relay(INOUT v INT) BEGIN CALL nested_bump(v); END")
      sql("DECLARE VARIABLE v_out INT DEFAULT 5")
      try {
        val result = sql("CALL nested_relay(session.v_out)")
        assert(result.schema.isEmpty)
        checkAnswer(result, Seq.empty)
        checkAnswer(sql("SELECT session.v_out"), Row(6))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_out")
        sql("DROP PROCEDURE IF EXISTS nested_relay")
        sql("DROP PROCEDURE IF EXISTS nested_bump")
      }
    }
  }

  test("recursive procedure output writeback obeys the nesting limit") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT.key -> "4") {
      sql("""CREATE PROCEDURE factorial(IN n INT, OUT fact INT) BEGIN
          |  DECLARE previous INT;
          |  IF n > 1 THEN
          |    CALL factorial(n - 1, previous);
          |    SET fact = n * previous;
          |  ELSE
          |    SET fact = 1;
          |  END IF;
          |END""".stripMargin)
      sql("DECLARE VARIABLE factorial_result INT DEFAULT 99")
      try {
        sql("CALL factorial(4, factorial_result)")
        checkAnswer(sql("SELECT factorial_result"), Row(24))
        val error = intercept[SparkException] { sql("CALL factorial(5, factorial_result)") }
        assert(error.getCondition == "SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT_EXCEEDED")
        checkAnswer(sql("SELECT factorial_result"), Row(24))
      } finally {
        sql("DROP PROCEDURE IF EXISTS factorial")
        sql("DROP TEMPORARY VARIABLE IF EXISTS factorial_result")
      }
    }
  }
}
