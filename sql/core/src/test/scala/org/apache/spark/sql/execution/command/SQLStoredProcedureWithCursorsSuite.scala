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
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

class SQLStoredProcedureWithCursorsSuite extends SharedSparkSession {
  // The subclasses of the suite run it with a CALL that runs during analysis, as the legacy
  // config `spark.sql.legacy.runCallDuringAnalysis` does.
  protected def runCallDuringAnalysis: Boolean = false

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key, runCallDuringAnalysis.toString)
    .set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
    .set(StaticSQLConf.CATALOG_IMPLEMENTATION, "in-memory")

  Seq("OPEN", "FETCH", "CLOSE").foreach { operation =>
    test(s"caller cursor is not visible to $operation inside a procedure") {
      withSQLConf(
          SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
          SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
        val statement = operation match {
          case "OPEN" => "OPEN cur;"
          case "FETCH" => "DECLARE x INT; FETCH cur INTO x;"
          case "CLOSE" => "CLOSE cur;"
        }
        sql(s"CREATE PROCEDURE cursor_proc() BEGIN $statement END")
        try {
          val open = if (operation == "OPEN") "" else "OPEN cur;"
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"BEGIN DECLARE cur CURSOR FOR SELECT 1 AS val; $open CALL cursor_proc(); END")
            },
            condition = "CURSOR_NOT_FOUND",
            parameters = Map("cursorName" -> "`cur`"))
        } finally {
          sql("DROP PROCEDURE IF EXISTS cursor_proc")
        }
      }
    }
  }

  test("a caller NOT FOUND handler unwinds the procedure before it runs") {
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key -> "true") {
      sql(
        """CREATE PROCEDURE nf_proc() BEGIN
          |  DECLARE v INT;
          |  DECLARE c CURSOR FOR SELECT 1 WHERE false;
          |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SELECT 2 AS callee_handler;
          |  OPEN c;
          |  FETCH c INTO v;
          |  SELECT 3 AS after_fetch;
          |END""".stripMargin)
      try {
        // The error raised by the caller's handler is handled by the caller, not by the
        // procedure that the handler unwound.
        checkAnswer(
          sql(
            """BEGIN
              |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SELECT 1 AS caller_handler;
              |  BEGIN
              |    DECLARE CONTINUE HANDLER FOR NOT FOUND SELECT 1 / 0;
              |    CALL nf_proc();
              |  END;
              |END""".stripMargin),
          Row(1))
      } finally {
        sql("DROP PROCEDURE IF EXISTS nf_proc")
      }
    }
  }
}
