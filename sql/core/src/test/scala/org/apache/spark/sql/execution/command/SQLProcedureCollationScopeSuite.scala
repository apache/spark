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

import org.apache.spark.{SparkConf, SparkRuntimeException}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Tests of the collation scope of the body of a SQL procedure, and of the string inputs of CALL.
 */
class SQLProcedureCollationScopeSuite extends SharedSparkSession {
  // The subclasses of the suite run it with a CALL that runs during analysis, as the legacy
  // config `spark.sql.legacy.runCallDuringAnalysis` does.
  protected def runCallDuringAnalysis: Boolean = false

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key, runCallDuringAnalysis.toString)
    .set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
    .set(StaticSQLConf.CATALOG_IMPLEMENTATION, "in-memory")

  private val lcase = "SYSTEM.BUILTIN.UTF8_LCASE"
  private val binary = "SYSTEM.BUILTIN.UTF8_BINARY"

  private def withProcedures(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false") {
      f
    }
  }

  test("a SQL function keeps its own collation scope in a subquery of the procedure body") {
    withProcedures {
      try {
        sql("CREATE FUNCTION fn_lit() RETURNS BOOLEAN RETURN 'A' = 'a'")
        sql("CREATE FUNCTION fn_type() RETURNS BOOLEAN RETURN typeof(1) = 'INT'")
        sql("CREATE PROCEDURE p_pair() SQL SECURITY INVOKER DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN SELECT fn_lit(), (SELECT fn_lit()), 'A' = 'a'; END")
        sql("CREATE PROCEDURE p_type() SQL SECURITY INVOKER DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN SELECT fn_type(), (SELECT fn_type()), typeof(1) = 'INT'; END")
        // The comparison written in the body belongs to the procedure, the one in a function not.
        checkAnswer(sql("SELECT fn_lit(), (SELECT fn_lit())"), Row(false, false))
        checkAnswer(sql("CALL p_pair()"), Row(false, false, true))
        checkAnswer(sql("SELECT fn_type(), (SELECT fn_type())"), Row(false, false))
        checkAnswer(sql("CALL p_type()"), Row(false, false, true))
      } finally {
        sql("DROP PROCEDURE IF EXISTS p_pair")
        sql("DROP PROCEDURE IF EXISTS p_type")
        sql("DROP FUNCTION IF EXISTS fn_lit")
        sql("DROP FUNCTION IF EXISTS fn_type")
      }
    }
  }

  test("a local variable declared with a string type takes the collation of the procedure") {
    withProcedures {
      try {
        sql("CREATE PROCEDURE p_decl() SQL SECURITY INVOKER DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN " +
          "DECLARE x STRING DEFAULT 'A'; " +
          "DECLARE y DEFAULT 'A'; " +
          "DECLARE z STRING COLLATE UTF8_BINARY DEFAULT 'A'; " +
          "DECLARE w STRING; " +
          "SELECT collation(x), x = 'a', collation(y), y = 'a', collation(z), z = 'a', " +
          "collation(w); END")
        // An explicit COLLATE clause is kept.
        checkAnswer(sql("CALL p_decl()"), Row(lcase, true, lcase, true, binary, false, lcase))
      } finally {
        sql("DROP PROCEDURE IF EXISTS p_decl")
      }
    }
  }

  test("a local variable default that is an explicit cast keeps the cast semantics") {
    withProcedures {
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        try {
          sql("CREATE PROCEDURE p_local_lcase() SQL SECURITY INVOKER " +
            "DEFAULT COLLATION UTF8_LCASE " +
            "BEGIN DECLARE x DEFAULT CAST('abcd' AS VARCHAR(2)); " +
            "SELECT x, typeof(x), collation(x); END")
          checkAnswer(
            sql("CALL p_local_lcase()"),
            Row("ab", "varchar(2) collate UTF8_LCASE", lcase))
        } finally {
          sql("DROP PROCEDURE IF EXISTS p_local_lcase")
        }
      }
    }
  }

  test("a dynamic statement runs with the collation of the procedure") {
    withProcedures {
      try {
        sql("CREATE PROCEDURE p_dyn1() SQL SECURITY INVOKER DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN EXECUTE IMMEDIATE 'SELECT 1'; END")
        checkAnswer(sql("CALL p_dyn1()"), Row(1))
        sql("CREATE PROCEDURE p_dyn2() SQL SECURITY INVOKER DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN EXECUTE IMMEDIATE " +
          "'SELECT collation(c), c = ''a'', ''A'' = ''a'' FROM VALUES (''A'') AS t(c)'; END")
        Seq("true", "false").foreach { eager =>
          withSQLConf(SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eager) {
            checkAnswer(sql("CALL p_dyn2()"), Row(lcase, true, true))
          }
        }
      } finally {
        sql("DROP PROCEDURE IF EXISTS p_dyn1")
        sql("DROP PROCEDURE IF EXISTS p_dyn2")
      }
    }
  }

  test("an input of CALL is evaluated with the session settings") {
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
      try {
        sql("CREATE PROCEDURE p_dedup(x INT) SQL SECURITY INVOKER BEGIN SELECT x; END")
        val folded = "size(map_from_arrays(array(1, 1), array(1, 2)))"
        checkAnswer(sql(s"SELECT $folded"), Row(1))
        checkAnswer(sql(s"CALL p_dedup($folded)"), Row(1))
        val input = "size(transform_keys(map(1, spark_partition_id(), 2, 9), (k, v) -> 0))"
        checkAnswer(sql(s"SELECT $input"), Row(1))
        if (runCallDuringAnalysis) {
          // The legacy path evaluates every argument as a SELECT does.
          checkAnswer(sql(s"CALL p_dedup($input)"), Row(1))
        } else {
          // An argument must fold when the CALL is planned, as for the procedures of connectors.
          checkError(
            exception = intercept[AnalysisException] { sql(s"CALL p_dedup($input)").collect() },
            condition = "NON_FOLDABLE_ARGUMENT",
            parameters = Map(
              "funcName" -> "`p_dedup`", "paramName" -> "`x`", "paramType" -> "\"INT\""))
        }
      } finally {
        sql("DROP PROCEDURE IF EXISTS p_dedup")
      }
    }
  }

  test("a CHAR or VARCHAR parameter enforces its declared length and padding") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      try {
        sql("CREATE PROCEDURE vshort(x VARCHAR(2)) SQL SECURITY INVOKER " +
          "BEGIN SELECT length(x), typeof(x); END")
        sql("CREATE PROCEDURE cfour(x CHAR(4)) SQL SECURITY INVOKER " +
          "BEGIN SELECT length(x), typeof(x); END")
        checkAnswer(sql("CALL vshort('ab')"), Row(2, "varchar(2)"))
        checkAnswer(sql("CALL vshort(CAST('ab' AS VARCHAR(2)))"), Row(2, "varchar(2)"))
        val tooLong = intercept[SparkRuntimeException] { sql("CALL vshort('abcd')").collect() }
        assert(tooLong.getCondition == "EXCEED_LIMIT_LENGTH")
        checkAnswer(sql("CALL cfour('a')"), Row(4, "char(4)"))
        checkAnswer(sql("CALL cfour('a' COLLATE UTF8_LCASE)"), Row(4, "char(4)"))
        val charTooLong = intercept[SparkRuntimeException] { sql("CALL cfour('abcde')").collect() }
        assert(charTooLong.getCondition == "EXCEED_LIMIT_LENGTH")
      } finally {
        sql("DROP PROCEDURE IF EXISTS vshort")
        sql("DROP PROCEDURE IF EXISTS cfour")
      }
    }
  }
}
