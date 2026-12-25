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

package org.apache.spark.sql.catalyst.expressions

import org.json4s._
import org.json4s.jackson.JsonMethods.parse

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StringType
import org.apache.spark.unsafe.types.UTF8String

class ParseSqlSuite extends SparkFunSuite with ExpressionEvalHelper with SQLHelper {

  private def evalJson(sql: String): JValue = {
    val result = ParseSql(Literal(sql)).eval().asInstanceOf[UTF8String].toString
    parse(result)
  }

  private def evalStatements(sql: String): List[JObject] = evalJson(sql) match {
    case JArray(values) => values.map(_.asInstanceOf[JObject])
    case other => fail(s"expected JSON array, got: $other")
  }

  private def evalStatement(sql: String): JObject = evalStatements(sql) match {
    case value :: Nil => value
    case other => fail(s"expected one statement, got ${other.size}: $other")
  }

  test("parse_sql is disabled by default") {
    assert(!SQLConf.get.parseSqlEnabled)
    checkError(
      exception = intercept[AnalysisException] {
        ParseSql(Literal("SELECT 1")).checkInputDataTypes()
      },
      condition = "FEATURE_NOT_ENABLED",
      parameters = Map(
        "featureName" -> "parse_sql",
        "configKey" -> SQLConf.PARSE_SQL_ENABLED.key,
        "configValue" -> "true"))
  }

  test("parse_sql type check succeeds when enabled") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      assert(ParseSql(Literal("SELECT 1")).checkInputDataTypes() ===
        TypeCheckResult.TypeCheckSuccess)
      assert(ParseSql(Literal("SELECT 1"), Literal("ANALYZE")).checkInputDataTypes() ===
        TypeCheckResult.TypeCheckSuccess)
    }
  }

  test("parse_sql returns NULL for a NULL mode") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      checkEvaluation(
        ParseSql(Literal("SELECT 1"), Literal.create(null, StringType)), null)
    }
  }

  test("parse_sql rejects an invalid mode") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      checkError(
        exception = intercept[AnalysisException] {
          ParseSql(Literal("SELECT 1"), Literal("bogus")).checkInputDataTypes()
        },
        condition = "INVALID_PARAMETER_VALUE.PARSE_SQL_MODE",
        parameters = Map(
          "functionName" -> "`parse_sql`",
          "parameter" -> "`mode`",
          "invalidValue" -> "\"bogus\""))
    }
  }

  test("parse_sql returns JSON for a valid SELECT") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val j = evalStatement("SELECT 1 AS a")
      assert(j \ "start" === JInt(1))
      assert(j \ "length" === JInt(13))
      assert(j \ "parse_success" === JBool(true))
      assert(j \ "statement_identifier" === JString("SELECT"))
      assert(j \ "statement_code" === JInt(21))
    }
  }

  test("parse_sql returns null for null input") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      checkEvaluation(ParseSql(Literal.create(null, StringType)), null)
    }
  }

  test("parse_sql does not throw on syntax error") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val j = evalStatement("NOT A STATEMENT !!!")
      assert(j \ "parse_success" === JBool(false))
      assert(j \ "error" \ "errorClass" === JString("PARSE_SYNTAX_ERROR"))
    }
  }

  test("parse_sql works with CodegenFallback path") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val expr = ParseSql(Literal("INSERT INTO t SELECT 1"))
      assert(expr.isInstanceOf[CodegenFallback])
      val j = evalStatement("INSERT INTO t SELECT 1")
      assert(j \ "statement_identifier" === JString("INSERT"))
    }
  }

  test("parse_sql classifies CREATE and DROP PROCEDURE as routine statements") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
      val create = evalStatement("CREATE PROCEDURE p() BEGIN SELECT 1; END")
      assert(create \ "parse_success" === JBool(true))
      assert(create \ "statement_identifier" === JString("CREATE ROUTINE"))
      assert(create \ "statement_code" === JInt(14))
      val drop = evalStatement("DROP PROCEDURE p")
      assert(drop \ "parse_success" === JBool(true))
      assert(drop \ "statement_identifier" === JString("DROP ROUTINE"))
      assert(drop \ "statement_code" === JInt(30))
    }
  }

  test("parse_sql classifies CREATE PROCEDURE with an IDENTIFIER() name") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
      val create = evalStatement(
        "CREATE PROCEDURE IDENTIFIER('p' || '1')() SQL SECURITY INVOKER AS BEGIN END")
      assert(create \ "parse_success" === JBool(true))
      assert(create \ "statement_identifier" === JString("CREATE ROUTINE"))
      assert(create \ "statement_code" === JInt(14))
    }
  }

  test("parse_sql classifies DROP PROCEDURE with an IDENTIFIER() name") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
      val drop = evalStatement("DROP PROCEDURE IDENTIFIER('p' || '1')")
      assert(drop \ "parse_success" === JBool(true))
      assert(drop \ "statement_identifier" === JString("DROP ROUTINE"))
      assert(drop \ "statement_code" === JInt(30))
    }
  }

  test("parse_sql does not report the parameter markers of a CREATE PROCEDURE body") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true",
        SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "false") {
      // A script reports the markers it needs.
      val script = evalStatement("BEGIN SELECT :v; END")
      assert(script \ "parameter_markers" ===
        JObject(List("named" -> JArray(List(JString("v"))))))
      // The body of a procedure is validated and kept as text, so its markers are not reported,
      // as for a view, where markers in the query are rejected altogether. The markers of a
      // cursor query are bound at OPEN.
      val create = evalStatement(
        "CREATE PROCEDURE p() SQL SECURITY INVOKER AS BEGIN SELECT :v; END")
      assert(create \ "parse_success" === JBool(true))
      assert(create \ "parameter_markers" === JNothing)
      val view = evalStatement("CREATE VIEW v AS SELECT :v")
      assert(view \ "parse_success" === JBool(false))
    }
  }

  test("parse_sql returns a JSON array for a SQL batch") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val statements = evalStatements("SELECT 1; SELECT 2")
      assert(statements.size === 2)
      assert(statements.map(_ \ "start") === Seq(JInt(1), JInt(11)))
      assert(statements.map(_ \ "length") === Seq(JInt(8), JInt(8)))
    }
  }
}
