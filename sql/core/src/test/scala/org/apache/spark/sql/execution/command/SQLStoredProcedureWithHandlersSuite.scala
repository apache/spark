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

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

class SQLStoredProcedureWithHandlersSuite extends SharedSparkSession {
  // The subclasses of the suite run it with a CALL that runs during analysis, as the legacy
  // config `spark.sql.legacy.runCallDuringAnalysis` does.
  protected def runCallDuringAnalysis: Boolean = false

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key, runCallDuringAnalysis.toString)
    .set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
    .set(StaticSQLConf.CATALOG_IMPLEMENTATION, "in-memory")

  test("nested output parameters are written by the caller handler") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.ANSI_ENABLED.key -> "true") {
      sql("""CREATE PROCEDURE outer_outputs(OUT x INT, OUT y INT) BEGIN
          |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN SET x = 3; END;
          |  SET x = 1;
          |  SET y = 1;
          |  CALL inner_outputs(x, y);
          |END""".stripMargin)
      sql("""CREATE PROCEDURE inner_outputs(OUT x INT, OUT y INT) BEGIN
          |  SET x = 2;
          |  SET y = 2;
          |  SELECT 1 / 0;
          |END""".stripMargin)
      try {
        checkAnswer(sql("""BEGIN
          |  DECLARE x INT DEFAULT 0;
          |  DECLARE y INT DEFAULT 0;
          |  CALL outer_outputs(x, y);
          |  SELECT x, y;
          |END""".stripMargin), Row(3, 1))
      } finally {
        sql("DROP PROCEDURE IF EXISTS inner_outputs")
        sql("DROP PROCEDURE IF EXISTS outer_outputs")
      }
    }
  }

  test("exception handler from the stored procedure handles the error") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.ANSI_ENABLED.key -> "true") {
      sql("""CREATE PROCEDURE handler_proc() BEGIN
          |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN SELECT 1; END;
          |  SELECT 1 / 0;
          |END""".stripMargin)
      try {
        checkAnswer(sql("BEGIN CALL handler_proc(); END"), Row(1))
      } finally {
        sql("DROP PROCEDURE IF EXISTS handler_proc")
      }
    }
  }

  test("stored procedure is called from the exception handler") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.ANSI_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE handler_proc() BEGIN SELECT 1; END")
      try {
        checkAnswer(sql("""BEGIN
          |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN CALL handler_proc(); END;
          |  SELECT 1 / 0;
          |END""".stripMargin), Row(1))
      } finally {
        sql("DROP PROCEDURE IF EXISTS handler_proc")
      }
    }
  }

  test("completion condition in procedure is handled by a caller-only NOT FOUND handler") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE trace STRING DEFAULT ''")
      try {
        sql("""CREATE PROCEDURE completion_proc() BEGIN
            |  DECLARE x INT;
            |  DECLARE cur CURSOR FOR SELECT 1 AS val WHERE false;
            |  OPEN cur;
            |  SET trace = trace || 'P1;';
            |  FETCH cur INTO x;
            |  SET trace = trace || 'P2;';
            |END""".stripMargin)
        checkAnswer(sql("""BEGIN
          |  DECLARE CONTINUE HANDLER FOR NOT FOUND BEGIN SET trace = trace || 'H;'; END;
          |  CALL completion_proc();
          |  SET trace = trace || 'C;';
          |  SELECT trace;
          |END""".stripMargin), Row("P1;H;C;"))
      } finally {
        sql("DROP PROCEDURE IF EXISTS completion_proc")
        sql("DROP TEMPORARY VARIABLE IF EXISTS trace")
      }
    }
  }

  test("exhausted FETCH in procedure is handled by a caller-only NOT FOUND handler") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE trace STRING DEFAULT ''")
      sql("""CREATE PROCEDURE fetch_past_end() BEGIN
          |  DECLARE x INT;
          |  DECLARE cur CURSOR FOR SELECT 1 AS val;
          |  OPEN cur;
          |  FETCH cur INTO x;
          |  SET trace = trace || 'F' || x || ';';
          |  FETCH cur INTO x;
          |  SET trace = trace || 'P2;';
          |  CLOSE cur;
          |END""".stripMargin)
      try {
        checkAnswer(sql("""BEGIN
          |  DECLARE CONTINUE HANDLER FOR NOT FOUND BEGIN SET trace = trace || 'H;'; END;
          |  CALL fetch_past_end();
          |  SET trace = trace || 'C;';
          |  SELECT trace;
          |END""".stripMargin), Row("F1;H;C;"))
      } finally {
        sql("DROP PROCEDURE IF EXISTS fetch_past_end")
        sql("DROP TEMPORARY VARIABLE IF EXISTS trace")
      }
    }
  }

  test("unhandled completion in a procedure resumes the callee and caller") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE trace STRING DEFAULT ''")
      try {
        sql("""CREATE PROCEDURE no_handler() BEGIN
            |  DECLARE x INT;
            |  DECLARE cur CURSOR FOR SELECT 1 AS val WHERE false;
            |  OPEN cur;
            |  SET trace = trace || 'P1;';
            |  FETCH cur INTO x;
            |  SET trace = trace || 'P2;';
            |END""".stripMargin)
        checkAnswer(sql("""BEGIN
          |  CALL no_handler();
          |  SET trace = trace || 'C;';
          |  SELECT trace;
          |END""".stripMargin), Row("P1;P2;C;"))
      } finally {
        sql("DROP PROCEDURE IF EXISTS no_handler")
        sql("DROP TEMPORARY VARIABLE IF EXISTS trace")
      }
    }
  }

  test("nested procedure completion reaches a caller-only NOT FOUND handler") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE trace STRING DEFAULT ''")
      try {
        sql("""CREATE PROCEDURE inner_fetch() BEGIN
            |  DECLARE x INT;
            |  DECLARE cur CURSOR FOR SELECT 1 AS val WHERE false;
            |  OPEN cur;
            |  SET trace = trace || 'I;';
            |  FETCH cur INTO x;
            |  SET trace = trace || 'X;';
            |END""".stripMargin)
        sql("""CREATE PROCEDURE outer_fetch() BEGIN
            |  SET trace = trace || 'O;';
            |  CALL inner_fetch();
            |  SET trace = trace || 'Y;';
            |END""".stripMargin)
        checkAnswer(sql("""BEGIN
          |  DECLARE CONTINUE HANDLER FOR NOT FOUND BEGIN SET trace = trace || 'H;'; END;
          |  CALL outer_fetch();
          |  SET trace = trace || 'C;';
          |  SELECT trace;
          |END""".stripMargin), Row("O;I;H;C;"))
      } finally {
        sql("DROP PROCEDURE IF EXISTS inner_fetch")
        sql("DROP PROCEDURE IF EXISTS outer_fetch")
        sql("DROP TEMPORARY VARIABLE IF EXISTS trace")
      }
    }
  }

  test("nested exit handlers across three procedure levels") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.ANSI_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE trace STRING DEFAULT ''")
      try {
        sql("""CREATE PROCEDURE inner_proc() BEGIN
            |  DECLARE EXIT HANDLER FOR CAST_INVALID_INPUT BEGIN
            |    SET trace = CONCAT(trace, 'INNER;');
            |    SELECT 1 / 0;
            |    SET trace = CONCAT(trace, 'X;');
            |  END;
            |  SET trace = CONCAT(trace, 'START;');
            |  SELECT CAST('invalid' AS INT);
            |  SET trace = CONCAT(trace, 'Y;');
            |END""".stripMargin)
        sql("""CREATE PROCEDURE outer_proc() BEGIN
            |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN
            |    SET trace = CONCAT(trace, 'OUTER;');
            |    SELECT missing_column;
            |    SET trace = CONCAT(trace, 'Z;');
            |  END;
            |  CALL inner_proc();
            |  SET trace = CONCAT(trace, 'A;');
            |END""".stripMargin)
        checkAnswer(sql("""BEGIN
          |  BEGIN
          |    DECLARE EXIT HANDLER FOR UNRESOLVED_COLUMN.WITHOUT_SUGGESTION BEGIN
          |      SET trace = CONCAT(trace, 'SCRIPT');
          |    END;
          |    CALL outer_proc();
          |    SET trace = CONCAT(trace, 'B');
          |  END;
          |  SELECT trace;
          |END""".stripMargin), Row("START;INNER;OUTER;SCRIPT"))
      } finally {
        sql("DROP PROCEDURE IF EXISTS inner_proc")
        sql("DROP PROCEDURE IF EXISTS outer_proc")
        sql("DROP TEMPORARY VARIABLE IF EXISTS trace")
      }
    }
  }

  test("last procedure result survives a caller-handled division error") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE error_handled BOOLEAN DEFAULT FALSE")
      sql("""CREATE PROCEDURE result_before_division() BEGIN
          |  SELECT 7 AS value;
          |  SELECT 1 / 0;
          |END""".stripMargin)
      try {
        checkAnswer(sql("""BEGIN
          |  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN SET error_handled = TRUE; END;
          |  SELECT 1 AS value;
          |  CALL result_before_division();
          |END""".stripMargin), Row(7))
        checkAnswer(sql("SELECT error_handled"), Row(true))
      } finally {
        sql("DROP PROCEDURE IF EXISTS result_before_division")
        sql("DROP TEMPORARY VARIABLE IF EXISTS error_handled")
      }
    }
  }

  test("last result of an INVOKER procedure is kept when the caller handles its error") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE error_handled BOOLEAN DEFAULT FALSE")
      try {
        sql("""CREATE PROCEDURE result_then_error() BEGIN
            |  SELECT 7 AS value;
            |  SELECT 1 / 0;
            |END""".stripMargin)
        checkAnswer(sql("""BEGIN
          |  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN SET error_handled = TRUE; END;
          |  SELECT 1 AS value;
          |  CALL result_then_error();
          |END""".stripMargin), Row(7))
        checkAnswer(sql("SELECT error_handled"), Row(true))
      } finally {
        sql("DROP PROCEDURE IF EXISTS result_then_error")
        sql("DROP TEMPORARY VARIABLE IF EXISTS error_handled")
      }
    }
  }
}
