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
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

class SQLProcedureCallSuite extends SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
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
}
