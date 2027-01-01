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

import org.apache.spark.{SparkConf, SparkException}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils.{registerTestUDF, shouldTestPythonUDFs, TestPythonUDF}
import org.apache.spark.sql.exceptions.SqlScriptingException
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

class SQLProcedureCallBoundariesSuite extends SharedSparkSession {
  // The subclasses of the suite run it with a CALL that runs during analysis, as the legacy
  // config `spark.sql.legacy.runCallDuringAnalysis` does.
  protected def runCallDuringAnalysis: Boolean = false

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key, runCallDuringAnalysis.toString)
    .set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
    .set(StaticSQLConf.CATALOG_IMPLEMENTATION, "in-memory")

  test("body locals shadow parameters while qualified parameters remain visible") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE shadow_param(a INT) " +
        "BEGIN DECLARE a INT DEFAULT 3; SELECT a, shadow_param.a; END")
      try {
        checkAnswer(sql("CALL shadow_param(1)"), Row(3, 1))
      } finally {
        sql("DROP PROCEDURE IF EXISTS shadow_param")
      }
    }
  }

  test("procedure body labels and mixed-case parameter names") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      sql("CREATE PROCEDURE label_proc(IN inParam INT) " +
        "lbl: BEGIN DECLARE x INT DEFAULT label_proc.inParam; SELECT lbl.x; END")
      try {
        checkAnswer(sql("CALL label_proc(3)"), Row(3))
        checkAnswer(sql("BEGIN CALL label_proc(4); END"), Row(4))
      } finally {
        sql("DROP PROCEDURE IF EXISTS label_proc")
      }
    }
  }

  test("EXPLAIN CALL does not execute the procedure") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE explain_value INT DEFAULT 0")
      sql("CREATE PROCEDURE explain_proc() BEGIN SET session.explain_value = 1; END")
      try {
        sql("EXPLAIN CALL explain_proc()").collect()
        checkAnswer(sql("SELECT session.explain_value"), Row(0))
      } finally {
        sql("DROP PROCEDURE IF EXISTS explain_proc")
        sql("DROP TEMPORARY VARIABLE IF EXISTS explain_value")
      }
    }
  }

  test("SQL procedure argument errors use qualified names") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE name_proc(a INT, b INT) BEGIN END")
      try {
        val missing = intercept[AnalysisException] { sql("CALL default.name_proc(1)") }
        assert(missing.getCondition == "REQUIRED_PARAMETER_NOT_FOUND")
        assert(missing.getMessageParameters.get("routineName") ==
          "`spark_catalog`.`default`.`name_proc`")
        val excess = intercept[AnalysisException] { sql("CALL default.name_proc(1, 2, 3)") }
        assert(excess.getCondition == "WRONG_NUM_ARGS.WITHOUT_SUGGESTION")
        assert(excess.getMessageParameters.get("functionName") ==
          "`spark_catalog`.`default`.`name_proc`")
      } finally {
        sql("DROP PROCEDURE IF EXISTS name_proc")
      }
    }
  }

  test("procedure invocation requires SQL scripting") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE gate_proc() BEGIN SELECT 1; END")
      try {
        withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "false") {
          val error = intercept[SqlScriptingException] { sql("CALL gate_proc()") }
          assert(error.getCondition == "UNSUPPORTED_FEATURE.SQL_SCRIPTING")
        }
      } finally {
        sql("DROP PROCEDURE IF EXISTS gate_proc")
      }
    }
  }

  test("nested calls are limited at the maximum supported depth") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT.key -> "65") {
      sql("CREATE PROCEDURE depth_proc() BEGIN CALL depth_proc(); END")
      try {
        val error = intercept[SparkException] { sql("CALL depth_proc()") }
        assert(error.getCondition == "SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT_EXCEEDED")
        assert(error.getMessageParameters.get("limit") == "64")
        assert(error.getMessageParameters.get("procedureName") ==
          "`spark_catalog`.`default`.`depth_proc`")
        assert(error.getMessageParameters.size() == 2)
      } finally {
        sql("DROP PROCEDURE IF EXISTS depth_proc")
      }
    }
  }

  test("recursion through EXECUTE IMMEDIATE respects the call limit") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT.key -> "3") {
      sql("CREATE PROCEDURE dynamic_depth() " +
        "BEGIN EXECUTE IMMEDIATE 'CALL dynamic_depth()'; END")
      try {
        val error = intercept[SparkException] { sql("CALL dynamic_depth()") }
        assert(error.getCondition == "SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT_EXCEEDED")
      } finally {
        sql("DROP PROCEDURE IF EXISTS dynamic_depth")
      }
    }
  }

  test("Python UDF arguments are evaluated before a SQL procedure call") {
    assume(shouldTestPythonUDFs)
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE python_arg(v STRING) BEGIN SELECT v; END")
      try {
        withUserDefinedFunction("call_pyudf" -> true) {
          registerTestUDF(TestPythonUDF(name = "call_pyudf"), spark)
          if (runCallDuringAnalysis) {
            checkAnswer(sql("CALL python_arg(call_pyudf(3))"), Row("3"))
          } else {
            // The argument does not fold when the CALL is planned, as for the procedures of
            // connectors.
            checkError(
              exception = intercept[AnalysisException] {
                sql("CALL python_arg(call_pyudf(3))").collect()
              },
              condition = "NON_FOLDABLE_ARGUMENT",
              parameters = Map(
                "funcName" -> "`python_arg`", "paramName" -> "`v`", "paramType" -> "\"STRING\""))
          }
        }
      } finally {
        sql("DROP PROCEDURE IF EXISTS python_arg")
      }
    }
  }
}
