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
import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.{CurrentUserContext, FunctionIdentifier}
import org.apache.spark.sql.catalyst.analysis.ResolvedSQLProcedure
import org.apache.spark.sql.catalyst.catalog.{CatalogFunction, LanguageSQL, StoredProcedure, StoredProcedureArg, StoredProcedureDefinition}
import org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter.Mode
import org.apache.spark.sql.exceptions.SqlScriptingException
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.util.Utils

class SQLStoredProcedureSuite extends QueryTest with SharedSparkSession {
  // The subclasses of the suite run it with a CALL that runs during analysis, as the legacy
  // config `spark.sql.legacy.runCallDuringAnalysis` does.
  protected def runCallDuringAnalysis: Boolean = false

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key, runCallDuringAnalysis.toString)
    .set(StaticSQLConf.CATALOG_IMPLEMENTATION, "in-memory")
    .set(SQLConf.SQL_SCRIPTING_ENABLED.key, "true")
    .set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
    .set(SQLConf.PATH_ENABLED.key, "false")
    .set(SQLConf.LEGACY_NON_IDENTIFIER_OUTPUT_CATALOG_NAME.key, "false")

  private val ident = FunctionIdentifier("ddl_proc", Some("default"))

  test("CREATE and DROP PROCEDURE fail while the SQL stored procedure flag is off") {
    withSQLConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "false") {
      Seq(
        "CREATE PROCEDURE off_proc() BEGIN SELECT 1; END",
        "DROP PROCEDURE off_proc",
        "DROP PROCEDURE IF EXISTS off_proc").foreach { statement =>
        val error = intercept[SqlScriptingException] { sql(statement) }
        assert(error.getCondition == "PROCEDURE_NOT_SUPPORTED", statement)
      }
    }
    // A procedure created while the flag was on cannot be dropped while it is off.
    sql("CREATE PROCEDURE off_proc() BEGIN SELECT 1; END")
    try {
      withSQLConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "false") {
        assert(intercept[SqlScriptingException] { sql("DROP PROCEDURE off_proc") }.getCondition ==
          "PROCEDURE_NOT_SUPPORTED")
      }
      assert(spark.sessionState.catalog.procedureExists(
        FunctionIdentifier("off_proc", Some("default"))))
    } finally {
      sql("DROP PROCEDURE IF EXISTS off_proc")
    }
  }

  test("not null IN parameters reject null arguments before executing the body") {
    sql("DECLARE VARIABLE null_test INT DEFAULT 0")
    sql("CREATE PROCEDURE ddl_proc(a INT NOT NULL) " +
      "BEGIN SET session.null_test = 1; END")
    try {
      val error = intercept[SparkException] { sql("CALL ddl_proc(NULL)") }
      assert(error.getCondition == "SQL_PROCEDURE_PARAMETER_NOT_NULL")
      assert(error.getMessageParameters.get("parameterName") == "a")
      assert(error.getMessageParameters.get("procedureName") == "ddl_proc")
      val nestedError = intercept[SparkException] { sql("BEGIN CALL ddl_proc(NULL); END") }
      assert(nestedError.getCondition == "SQL_PROCEDURE_PARAMETER_NOT_NULL")
      assert(nestedError.getMessageParameters.get("procedureName") == "ddl_proc")
      checkAnswer(sql("SELECT session.null_test"), Row(0))
      sql("CALL ddl_proc(2)")
      checkAnswer(sql("SELECT session.null_test"), Row(1))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP TEMPORARY VARIABLE IF EXISTS null_test")
    }
  }

  test("not null IN parameters reject null assignments in the body") {
    sql("CREATE PROCEDURE ddl_proc(a INT NOT NULL) BEGIN SET a = NULL; END")
    try {
      val error = intercept[SparkException] { sql("CALL ddl_proc(1)") }
      assert(error.getCondition == "SQL_PROCEDURE_PARAMETER_NOT_NULL")
      assert(error.getMessageParameters.get("parameterName") == "a")
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("CREATE PROCEDURE fails when a script turns the flag off after parsing") {
    val catalog = spark.sessionState.catalog
    val name = FunctionIdentifier("flip_create_proc", Some("default"))
    try {
      val error = intercept[AnalysisException] {
        sql(
          """BEGIN
            |  EXECUTE IMMEDIATE 'SET spark.sql.sqlStoredProcedure.enabled=false';
            |  CREATE PROCEDURE flip_create_proc() BEGIN SELECT 1; END;
            |END""".stripMargin)
      }
      assert(error.getCondition == "PROCEDURE_NOT_SUPPORTED")
      assert(!catalog.procedureExists(name))
    } finally {
      spark.conf.set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
      sql("DROP PROCEDURE IF EXISTS flip_create_proc")
    }
  }

  test("DROP PROCEDURE fails when a script turns the flag off after parsing") {
    val catalog = spark.sessionState.catalog
    val name = FunctionIdentifier("flip_drop_proc", Some("default"))
    sql("CREATE PROCEDURE flip_drop_proc() BEGIN SELECT 1; END")
    try {
      val error = intercept[AnalysisException] {
        sql(
          """BEGIN
            |  EXECUTE IMMEDIATE 'SET spark.sql.sqlStoredProcedure.enabled=false';
            |  DROP PROCEDURE flip_drop_proc;
            |END""".stripMargin)
      }
      assert(error.getCondition == "PROCEDURE_NOT_SUPPORTED")
      // The procedure was not dropped.
      spark.conf.set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
      assert(catalog.procedureExists(name))
    } finally {
      spark.conf.set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
      sql("DROP PROCEDURE IF EXISTS flip_drop_proc")
    }
  }

  test("create, replace and drop without resolving the procedure body") {
    val catalog = spark.sessionState.catalog
    try {
      val beforeCreation = System.currentTimeMillis()
      sql("CREATE PROCEDURE ddl_proc(IN a INT, OUT b STRING) " +
        "COMMENT 'procedure' LANGUAGE SQL SQL SECURITY INVOKER " +
        "BEGIN SELECT * FROM missing_table; END")
      val afterCreation = System.currentTimeMillis()
      val created = catalog.getProcedure(ident)
      assert(created.owner.contains(Utils.getCurrentUserName()))
      assert(created.createTimeMs >= beforeCreation && created.createTimeMs <= afterCreation)
      assert(created.codeLiteral.contains("missing_table"))
      assert(created.comment.contains("procedure"))
      assert(created.getSQLConfigs.isEmpty)
      assert(created.inputParam.get.fields.map(StoredProcedureArg.unapply(_).get._4.get.toString)
        .toSeq == Seq("IN", "OUT"))
      val duplicate = intercept[AnalysisException] {
        sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
      }
      assert(duplicate.getCondition == "ROUTINE_ALREADY_EXISTS")
      sql("CREATE PROCEDURE IF NOT EXISTS ddl_proc() BEGIN SELECT 2; END")
      assert(catalog.getProcedure(ident).codeLiteral == created.codeLiteral)
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        intercept[AnalysisException] {
          sql("CREATE OR REPLACE PROCEDURE ddl_proc(a INT, A INT) BEGIN SELECT 1; END")
        }
      }
      assert(catalog.getProcedure(ident).codeLiteral == created.codeLiteral)
      sql("CREATE OR REPLACE PROCEDURE ddl_proc() BEGIN SELECT 3; END")
      assert(catalog.getProcedure(ident).codeLiteral == "BEGIN SELECT 3; END")
      sql("DROP PROCEDURE ddl_proc")
      assert(!catalog.procedureExists(ident))
      assert(intercept[AnalysisException] {
        sql("DROP PROCEDURE ddl_proc")
      }.getCondition == "ROUTINE_NOT_FOUND")
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("EXIT handler in a called procedure leaves its body on every loop iteration") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE handler_count INT DEFAULT 0")
      try {
        sql("""CREATE PROCEDURE ddl_proc()
          |BEGIN
          |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
          |    SET session.handler_count = session.handler_count + 1;
          |  SELECT 1 / 0;
          |  SET session.handler_count = session.handler_count + 100;
          |END""".stripMargin)
        sql("""BEGIN
          |  FOR r AS (SELECT * FROM VALUES (1), (2) t(x)) DO
          |    CALL ddl_proc();
          |  END FOR;
          |END""".stripMargin)
        checkAnswer(sql("SELECT session.handler_count"), Row(2))
      } finally {
        sql("DROP PROCEDURE IF EXISTS ddl_proc")
        sql("DROP TEMPORARY VARIABLE IF EXISTS handler_count")
      }
    }
  }

  test("procedure result names use aliases and written variable names") {
    sql("DECLARE VARIABLE result_name_session INT DEFAULT 2")
    try {
      val outside = sql("SELECT session.result_name_session + 1").schema.fieldNames.head
      assert(outside.toLowerCase(java.util.Locale.ROOT).contains("variablereference("))
      val identifierName =
        sql("SELECT IDENTIFIER('session.result_name_session')").schema.fieldNames.head
      assert(identifierName.toLowerCase(java.util.Locale.ROOT).startsWith("variablereference("))
      val cases = Seq(
        ("p", "p", 1),
        ("p + 1 AS result", "result", 2),
        ("local_name", "local_name", 3),
        ("session.result_name_session + 1 AS result", "result", 3))
      cases.foreach { case (expression, name, value) =>
        sql(s"""CREATE OR REPLACE PROCEDURE ddl_proc(p INT)
          |BEGIN
          |  DECLARE local_name INT DEFAULT 3;
          |  SELECT $expression;
          |END""".stripMargin)
        val result = sql("CALL ddl_proc(1)")
        assert(result.schema.fieldNames.toSeq == Seq(name))
        checkAnswer(result, Row(value))
      }
      assert(sql("SELECT session.result_name_session + 1").schema.fieldNames.head == outside)
      assert(sql("SELECT IDENTIFIER('session.result_name_session')").schema.fieldNames.head ==
        identifierName)
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP TEMPORARY VARIABLE IF EXISTS result_name_session")
    }
  }

  test("aliased procedure result columns have stable names") {
    try {
      sql("CREATE PROCEDURE ddl_proc(a INT) BEGIN SELECT a + 1 AS result; END")
      val first = sql("CALL ddl_proc(1)").schema
      val second = sql("CALL ddl_proc(2)").schema
      assert(first == second)
      assert(first.fieldNames.toSeq == Seq("result"))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("procedure result names do not expose session variable values") {
    sql("DECLARE VARIABLE result_var INT DEFAULT 1")
    try {
      sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT result_var + 1 AS result; END")
      val first = sql("CALL ddl_proc()").schema
      sql("SET VAR result_var = 2")
      val second = sql("CALL ddl_proc()").schema
      assert(first == second)
      assert(first.fieldNames.toSeq == Seq("result"))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP TEMPORARY VARIABLE IF EXISTS result_var")
    }
  }

  test("catalog procedure parameters retain OUT and INOUT modes") {
    try {
      sql("CREATE PROCEDURE ddl_proc(IN a INT, OUT b INT, INOUT c INT) " +
        "BEGIN SET b = a; SET c = c + 1; END")
      val parameters = spark.sessionState.catalog.getProcedure(ident).inputParameters
      assert(parameters.map(_.mode()).toSeq == Seq(Mode.IN, Mode.OUT, Mode.INOUT))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("NOT NULL OUT parameters start null and validate before writeback") {
    def createProcedure(mode: String, body: String): Unit = {
      sql(s"CREATE PROCEDURE ddl_proc($mode a INT NOT NULL) $body")
    }
    sql("DECLARE VARIABLE output_target INT DEFAULT 7")
    try {
      createProcedure("OUT", "BEGIN SET a = 9; END")
      sql("CALL ddl_proc(session.output_target)")
      checkAnswer(sql("SELECT session.output_target"), Row(9))
      sql("DROP PROCEDURE ddl_proc")

      createProcedure("OUT", "BEGIN END")
      val unsetError = intercept[SparkException] {
        sql("CALL ddl_proc(session.output_target)")
      }
      assert(unsetError.getCondition == "SQL_PROCEDURE_PARAMETER_NOT_NULL")
      checkAnswer(sql("SELECT session.output_target"), Row(9))
      sql("DROP PROCEDURE ddl_proc")

      createProcedure("OUT", "BEGIN SET a = NULL; END")
      val assignmentError = intercept[SparkException] {
        sql("CALL ddl_proc(session.output_target)")
      }
      assert(assignmentError.getCondition == "SQL_PROCEDURE_PARAMETER_NOT_NULL")
      checkAnswer(sql("SELECT session.output_target"), Row(9))
      sql("DROP PROCEDURE ddl_proc")

      createProcedure("INOUT", "BEGIN SET a = NULL; END")
      val inoutError = intercept[SparkException] {
        sql("CALL ddl_proc(session.output_target)")
      }
      assert(inoutError.getCondition == "SQL_PROCEDURE_PARAMETER_NOT_NULL")
      checkAnswer(sql("SELECT session.output_target"), Row(9))
      sql("SET VAR output_target = NULL")
      val inputError = intercept[SparkException] {
        sql("CALL ddl_proc(session.output_target)")
      }
      assert(inputError.getCondition == "SQL_PROCEDURE_PARAMETER_NOT_NULL")
      checkAnswer(sql("SELECT session.output_target"), Row(null))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP TEMPORARY VARIABLE IF EXISTS output_target")
    }
  }

  test("NOT NULL output parameters are validated before any writeback") {
    sql("CREATE PROCEDURE ddl_proc(OUT a INT, OUT b INT NOT NULL) " +
      "BEGIN SET a = 42; END")
    sql("DECLARE VARIABLE first_target INT DEFAULT 7")
    sql("DECLARE VARIABLE second_target INT DEFAULT 8")
    try {
      val error = intercept[SparkException] {
        sql("CALL ddl_proc(session.first_target, session.second_target)")
      }
      assert(error.getCondition == "SQL_PROCEDURE_PARAMETER_NOT_NULL")
      checkAnswer(sql("SELECT first_target, second_target"), Row(7, 8))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP TEMPORARY VARIABLE IF EXISTS first_target")
      sql("DROP TEMPORARY VARIABLE IF EXISTS second_target")
    }
  }

  test("a handler in a called procedure resolves a shadowing local before the parameter") {
    sql(
      """CREATE PROCEDURE proc_shadow(IN x INT) BEGIN
        |  DECLARE x INT DEFAULT 10;
        |  BEGIN
        |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |      SELECT x AS local_x, proc_shadow.x AS param_x;
        |    SELECT 1 / 0;
        |  END;
        |END""".stripMargin)
    try {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        checkAnswer(sql("CALL proc_shadow(4)"), Row(10, 4))
      }
    } finally {
      sql("DROP PROCEDURE IF EXISTS proc_shadow")
    }
  }

  test("an empty compound body is a valid routine") {
    try {
      sql("CREATE PROCEDURE ddl_proc() LANGUAGE SQL SQL SECURITY INVOKER AS BEGIN END")
      assert(spark.sessionState.catalog.getProcedure(ident).codeLiteral == "BEGIN END")
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("functions and procedures cannot replace or drop each other") {
    val catalog = spark.sessionState.catalog
    try {
      sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
      assert(!catalog.functionExists(ident))
      intercept[AnalysisException] { sql("DROP FUNCTION ddl_proc") }
      sql("DROP FUNCTION IF EXISTS ddl_proc")
      assert(catalog.procedureExists(ident))
      assert(intercept[AnalysisException] {
        sql("CREATE FUNCTION ddl_proc(x INT) RETURNS INT RETURN x")
      }.getCondition == "ROUTINE_KIND_CONFLICT")
      sql("DROP PROCEDURE ddl_proc")
      sql("CREATE FUNCTION ddl_proc(x INT) RETURNS INT RETURN x")
      for (prefix <- Seq("CREATE", "CREATE OR REPLACE", "CREATE PROCEDURE IF NOT EXISTS")) {
        val statement = if (prefix.endsWith("EXISTS")) s"$prefix ddl_proc()" else {
          s"$prefix PROCEDURE ddl_proc()"
        }
        assert(intercept[AnalysisException] {
          sql(s"$statement BEGIN SELECT 1; END")
        }.getCondition == "ROUTINE_KIND_CONFLICT")
      }
      intercept[AnalysisException] { sql("DROP PROCEDURE ddl_proc") }
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      assert(catalog.functionExists(ident))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP FUNCTION IF EXISTS ddl_proc")
    }
  }

  test("a stale function registry cannot drop a procedure") {
    val other = spark.newSession()
    try {
      sql("CREATE FUNCTION ddl_proc(x INT) RETURNS INT RETURN x + 1")
      assert(other.sql("SELECT default.ddl_proc(1)").collect().head.getInt(0) == 2)
      sql("DROP FUNCTION ddl_proc")
      sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
      assert(other.sessionState.catalog.isRegisteredFunction(ident))
      intercept[AnalysisException] { other.sql("DROP FUNCTION ddl_proc") }
      other.sql("DROP FUNCTION IF EXISTS ddl_proc")
      assert(spark.sessionState.catalog.procedureExists(ident))
      intercept[AnalysisException] { other.sql("REFRESH FUNCTION ddl_proc") }
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP FUNCTION IF EXISTS ddl_proc")
    }
  }

  test("procedure parameters and defaults are validated") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false", SQLConf.ANSI_ENABLED.key -> "true") {
      val invalid = Seq(
        "a INT, A STRING",
        "a INT DEFAULT 1, b INT",
        "a INT DEFAULT unknown",
        "a INT DEFAULT (SELECT 1)",
        "a INT DEFAULT array(1)")
      invalid.foreach { params =>
        intercept[AnalysisException] {
          sql(s"CREATE PROCEDURE ddl_proc($params) BEGIN SELECT 1; END")
        }
      }
      try {
        sql("CREATE PROCEDURE ddl_proc(a INT DEFAULT 1 + 2) BEGIN SELECT 1; END")
        val field = spark.sessionState.catalog.getProcedure(ident).inputParam.get.head
        assert(StoredProcedureArg.unapply(field).get._5.contains("1 + 2"))
      } finally {
        sql("DROP PROCEDURE IF EXISTS ddl_proc")
      }
    }
  }

  test("procedure names use the current namespace and reject non-session catalogs") {
    withSQLConf("spark.sql.catalog.procedure_testcat" -> classOf[InMemoryTableCatalog].getName) {
      sql("CREATE NAMESPACE procedure_ns")
      try {
        sql("USE procedure_ns")
        sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
        assert(spark.sessionState.catalog.procedureExists(
          FunctionIdentifier("ddl_proc", Some("procedure_ns"))))
        sql("DROP PROCEDURE spark_catalog.procedure_ns.ddl_proc")
        for (statement <- Seq(
            "CREATE PROCEDURE procedure_testcat.ns.p() BEGIN SELECT 1; END",
            "DROP PROCEDURE procedure_testcat.ns.p")) {
          assert(intercept[AnalysisException] {
            sql(statement)
          }.getCondition == "UNSUPPORTED_PROCEDURE_CATALOG")
        }
        for (statement <- Seq(
            "CREATE PROCEDURE spark_catalog.a.b.p() BEGIN SELECT 1; END",
            "DROP PROCEDURE spark_catalog.a.b.p")) {
          assert(intercept[AnalysisException] {
            sql(statement)
          }.getCondition == "REQUIRES_SINGLE_PART_NAMESPACE")
        }
        intercept[AnalysisException] {
          sql("CREATE TEMPORARY PROCEDURE ddl_proc() BEGIN SELECT 1; END")
        }
      } finally {
        sql("USE default")
        sql("DROP NAMESPACE procedure_ns CASCADE")
      }
    }
  }

  test("CREATE OR REPLACE keeps the original procedure when the new one cannot be stored") {
    val name = FunctionIdentifier("replace_proc", Some("default"))
    sql("CREATE PROCEDURE replace_proc() BEGIN SELECT 7; END")
    try {
      val tooLarge = "x" * 3997000
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"CREATE OR REPLACE PROCEDURE replace_proc() BEGIN /* $tooLarge */ SELECT 8; END")
        },
        condition = "USER_DEFINED_FUNCTIONS.ROUTINE_PROPERTY_TOO_LARGE",
        parameters = Map("name" -> "`replace_proc`"))
      assert(spark.sessionState.catalog.getProcedure(name).codeLiteral ==
        "BEGIN SELECT 7; END")
    } finally {
      sql("DROP PROCEDURE IF EXISTS replace_proc")
    }
  }

  test("CREATE PROCEDURE rejects the defaults that CALL cannot use") {
    // The error is the one of the rule that CALL applies, except for a subquery, which CREATE
    // FUNCTION reports as it does here.
    Seq("x INT DEFAULT sum(3)" -> "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
      "x DOUBLE DEFAULT rand()" -> "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
      "x INT DEFAULT (SELECT 1)" -> "USER_DEFINED_FUNCTIONS.NOT_A_VALID_DEFAULT_EXPRESSION",
      "x INT DEFAULT unknown_column" -> "INVALID_DEFAULT_VALUE.UNRESOLVED_EXPRESSION")
      .foreach { case (param, condition) =>
        val e = intercept[AnalysisException] {
          sql(s"CREATE PROCEDURE bad_default_proc($param) BEGIN SELECT x; END")
        }
        assert(e.getCondition == condition, (param, e.getCondition))
      }
    // Constant defaults keep working.
    try {
      sql("CREATE PROCEDURE good_default_proc(x INT DEFAULT 1 + 2, y STRING DEFAULT 'a') " +
        "BEGIN SELECT x; END")
      assert(spark.sessionState.catalog.procedureExists(
        FunctionIdentifier("good_default_proc", Some("default"))))
    } finally {
      sql("DROP PROCEDURE IF EXISTS good_default_proc")
    }
  }

  test("CREATE PROCEDURE accepts a keyword function as the default of a parameter") {
    try {
      sql("CREATE PROCEDURE keyword_default_proc(" +
        "ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP, d DATE DEFAULT CURRENT_DATE, " +
        "u STRING DEFAULT CURRENT_USER) BEGIN SELECT 1; END")
      assert(spark.sessionState.catalog.procedureExists(
        FunctionIdentifier("keyword_default_proc", Some("default"))))
    } finally {
      sql("DROP PROCEDURE IF EXISTS keyword_default_proc")
    }
  }

  test("a NOT NULL parameter cannot have a default that folds to NULL") {
    // The rule returns a NULL of another type under a cast to the type of the parameter.
    withSQLConf(SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true") {
      Seq("x INT NOT NULL DEFAULT CAST(NULL AS INT)", "x INT NOT NULL DEFAULT NULLIF(1, 1)",
        "x BIGINT NOT NULL DEFAULT CAST(NULL AS INT)",
        "x INT NOT NULL DEFAULT coalesce(NULL, NULL)",
        "x STRING NOT NULL DEFAULT CAST(NULL AS STRING)").foreach { param =>
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"CREATE PROCEDURE not_null_proc($param) DEFAULT COLLATION UNICODE " +
              "BEGIN SELECT x; END")
          },
          condition = "PROCEDURE_CREATION_PARAMETER_NOT_NULL_DEFAULT",
          parameters = Map("parameterName" -> "x"))
        assert(!spark.sessionState.catalog.procedureExists(
          FunctionIdentifier("not_null_proc", Some("default"))), param)
      }
    }
    try {
      sql("CREATE PROCEDURE not_null_proc(x BIGINT NOT NULL DEFAULT 1, " +
        "y BIGINT DEFAULT CAST(NULL AS INT)) BEGIN SELECT x; END")
      assert(spark.sessionState.catalog.procedureExists(
        FunctionIdentifier("not_null_proc", Some("default"))))
    } finally {
      sql("DROP PROCEDURE IF EXISTS not_null_proc")
    }
  }

  test("a FILE in the signature of a procedure is a plain FILE") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      Seq("a FILE EXTERNAL", "a ARRAY<FILE EXTERNAL>").foreach { param =>
        assert(intercept[AnalysisException] {
          sql(s"CREATE PROCEDURE file_proc($param) BEGIN SELECT 1; END")
        }.getCondition == "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER", param)
        assert(!spark.sessionState.catalog.procedureExists(
          FunctionIdentifier("file_proc", Some("default"))), param)
      }
      try {
        sql("CREATE PROCEDURE file_proc(a FILE) BEGIN SELECT 1; END")
        assert(spark.sessionState.catalog.procedureExists(
          FunctionIdentifier("file_proc", Some("default"))))
      } finally {
        sql("DROP PROCEDURE IF EXISTS file_proc")
      }
    }
  }

  test("analysis reads the metadata of the schema once for a schema without a collation") {
    withSQLConf(
        "spark.sql.catalog.count_ns_cat" -> classOf[NamespaceReadsCountingCatalog].getName,
        SQLConf.SCHEMA_LEVEL_COLLATIONS_ENABLED.key -> "true") {
      sql("CREATE NAMESPACE count_ns_cat.ns")
      NamespaceReadsCountingCatalog.reads.set(0)
      // The statement fails on a catalog that is not the session catalog, after its analysis.
      assert(intercept[AnalysisException] {
        sql("CREATE PROCEDURE count_ns_cat.ns.p() BEGIN SELECT 1; END")
      }.getCondition == "UNSUPPORTED_PROCEDURE_CATALOG")
      assert(NamespaceReadsCountingCatalog.reads.get == 1)
    }
  }

  test("the owner of a procedure is the current user of the session") {
    val saved = CurrentUserContext.CURRENT_USER.get()
    try {
      CurrentUserContext.CURRENT_USER.set("procedure_owner_user")
      sql("CREATE PROCEDURE owner_proc() BEGIN SELECT 1; END")
      val name = FunctionIdentifier("owner_proc", Some("default"))
      assert(spark.sessionState.catalog.getProcedure(name).owner
        .contains("procedure_owner_user"))
      CurrentUserContext.CURRENT_USER.remove()
      sql("CREATE OR REPLACE PROCEDURE owner_proc() BEGIN SELECT 1; END")
      assert(spark.sessionState.catalog.getProcedure(name).owner
        .contains(Utils.getCurrentUserName()))
    } finally {
      CurrentUserContext.CURRENT_USER.set(saved)
      sql("DROP PROCEDURE IF EXISTS owner_proc")
    }
  }

  test("CREATE OR REPLACE PROCEDURE creates a procedure under a name that holds no routine") {
    val name = FunctionIdentifier("replace_new_proc", Some("default"))
    try {
      assert(!spark.sessionState.catalog.procedureExists(name))
      sql("CREATE OR REPLACE PROCEDURE replace_new_proc() BEGIN SELECT 1; END")
      assert(spark.sessionState.catalog.procedureExists(name))
      sql("CREATE OR REPLACE PROCEDURE replace_new_proc() BEGIN SELECT 2; END")
      assert(spark.sessionState.catalog.getProcedure(name).codeLiteral == "BEGIN SELECT 2; END")
    } finally {
      sql("DROP PROCEDURE IF EXISTS replace_new_proc")
    }
  }

  test("a procedure name is checked when the statement is analyzed") {
    Seq("CREATE PROCEDURE spark_catalog.a.b.p() BEGIN SELECT 1; END",
      "DROP PROCEDURE spark_catalog.a.b.p").foreach { statement =>
      // The statement is analyzed and not run.
      assert(intercept[AnalysisException] {
        spark.sessionState.executePlan(spark.sessionState.sqlParser.parsePlan(statement)).analyzed
      }.getCondition == "REQUIRES_SINGLE_PART_NAMESPACE", statement)
    }
  }

  test("a procedure with an empty body can be created and dropped") {
    sql("CREATE PROCEDURE empty_body_proc() BEGIN END")
    try {
      assert(spark.sessionState.catalog.procedureExists(
        FunctionIdentifier("empty_body_proc", Some("default"))))
    } finally {
      sql("DROP PROCEDURE empty_body_proc")
    }
    assert(!spark.sessionState.catalog.procedureExists(
      FunctionIdentifier("empty_body_proc", Some("default"))))
  }

  test("blank or missing routine literals are rejected by the command") {
    for (body <- Seq(None, Some("  "))) {
      // The grammar always gives a definition, so this is an internal error.
      assert(intercept[SparkException] {
        CreateProcedureCommand(ident, None, None, body, None, None, None,
          LanguageSQL, ignoreIfExists = false, replace = false).run(spark)
      }.getCondition == "INTERNAL_ERROR")
    }
  }

  test("SQL scripting gate and CREATE inside a script") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "false") {
      assert(intercept[SqlScriptingException] {
        sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
      }.getCondition == "UNSUPPORTED_FEATURE.SQL_SCRIPTING")
    }
    try {
      sql("BEGIN CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END; END")
      assert(spark.sessionState.catalog.procedureExists(ident))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("SHOW and DESCRIBE procedures from the session catalog") {
    val catalog = spark.sessionState.catalog
    val procedure = StoredProcedureDefinition(ident, None, "BEGIN END", Some("comment"),
      Some(false), Map("sqlConfig.spark.sql.ansi.enabled" -> "true"),
      owner = Some("owner"), createTimeMs = 0L)
    catalog.createProcedure(procedure, ignoreIfExists = false)
    try {
      for (statement <- Seq("SHOW PROCEDURES", "SHOW PROCEDURES IN default",
          "SHOW PROCEDURES FROM spark_catalog.default")) {
        checkAnswer(sql(statement),
          Seq(Row("spark_catalog", Seq("default"), "default", "ddl_proc")))
      }
      val simple = sql("DESCRIBE PROCEDURE spark_catalog.default.ddl_proc")
        .collect().map(_.getString(0)).toSeq
      assert(simple == Seq("Procedure:  spark_catalog.default.ddl_proc", "Parameters: ()"))
      val extended = sql("DESCRIBE PROCEDURE EXTENDED ddl_proc")
        .collect().map(_.getString(0)).toSeq
      assert(extended.exists(_.contains("Comment:       comment")))
      assert(extended.exists(_.contains("Deterministic: false")))
      assert(extended.exists(_.contains("Data Access:   MODIFIES SQL DATA")))
      assert(extended.exists(_.contains("Security Type: INVOKER")))
      assert(!extended.exists(_.contains("Configs:")))
      assert(extended.exists(_.contains("Owner:         owner")))
      assert(extended.exists(_.contains("Body:          BEGIN END")))
      assert(extended.exists(_.contains("Language:      SQL")))
    } finally {
      catalog.dropProcedure(ident, ignoreIfNotExists = true)
    }
  }

  test("SHOW PROCEDURES lists names even if a catalog record is corrupt") {
    val catalog = spark.sessionState.catalog
    val corrupt = FunctionIdentifier("corrupt_proc", Some("default"))
    catalog.externalCatalog.createFunction(
      "default", CatalogFunction(corrupt, StoredProcedure.CLASS_NAME, Seq.empty))
    try {
      sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
      assert(intercept[AnalysisException] {
        catalog.getProcedure(corrupt)
      }.getCondition == "CORRUPTED_CATALOG_PROCEDURE")
      checkAnswer(sql("SHOW PROCEDURES IN default"), Seq(
        Row("spark_catalog", Seq("default"), "default", "corrupt_proc"),
        Row("spark_catalog", Seq("default"), "default", "ddl_proc")))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      catalog.externalCatalog.dropFunction("default", "corrupt_proc")
    }
  }

  test("SHOW CREATE PROCEDURE round trips names, modes, defaults and comments") {
    try {
      sql("""CREATE PROCEDURE ddl_proc(INOUT `my param` INT NOT NULL,
        |  OUT `col.with.dots` STRING NOT NULL,
        |  `default value` INT DEFAULT 2 COMMENT 'argument')
        |  LANGUAGE SQL SQL SECURITY INVOKER COMMENT 'procedure' NOT DETERMINISTIC
        |  AS BEGIN SELECT 1; END""".stripMargin)
      val ddl = sql("SHOW CREATE PROCEDURE spark_catalog.default.ddl_proc")
        .collect().head.getString(0)
      assert(ddl.contains("CREATE PROCEDURE `spark_catalog`.`default`.`ddl_proc`"))
      assert(ddl.contains("INOUT `my param` INT NOT NULL"))
      assert(ddl.contains("OUT `col.with.dots` STRING COLLATE UTF8_BINARY NOT NULL"))
      assert(ddl.contains("IN `default value` INT DEFAULT 2 COMMENT 'argument'"))
      assert(ddl.contains("COMMENT 'procedure'"))
      assert(ddl.contains("NOT DETERMINISTIC"))
      assert(ddl.contains("SQL SECURITY INVOKER"))
      val plain = sql("DESCRIBE PROCEDURE ddl_proc").collect().map(_.getString(0)).mkString("\n")
      val extended = sql("DESCRIBE PROCEDURE EXTENDED ddl_proc")
        .collect().map(_.getString(0)).mkString("\n")
      assert(plain.contains("INT NOT NULL") && plain.contains("STRING NOT NULL"))
      assert(extended.contains("INT NOT NULL") && extended.contains("STRING NOT NULL"))
      assert(!plain.contains("DEFAULT 2") && !plain.contains("argument"))
      assert(extended.contains("DEFAULT 2") && extended.contains("argument"))
      sql("DROP PROCEDURE ddl_proc")
      sql(ddl)
      assert(sql("SHOW CREATE PROCEDURE ddl_proc").collect().head.getString(0) == ddl)
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("SHOW CREATE PROCEDURE keeps the default collation and the collation of the parameters") {
    withSQLConf(SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true") {
      try {
        sql("CREATE PROCEDURE collated_proc(x STRING) DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN SELECT 1; END")
        val ddl = sql("SHOW CREATE PROCEDURE collated_proc").collect().head.getString(0)
        assert(ddl.contains("DEFAULT COLLATION UTF8_LCASE"))
        assert(ddl.contains("IN x STRING COLLATE UTF8_LCASE"))
        sql("DROP PROCEDURE collated_proc")
        sql(ddl)
        assert(sql("SHOW CREATE PROCEDURE collated_proc").collect().head.getString(0) == ddl)
      } finally {
        sql("DROP PROCEDURE IF EXISTS collated_proc")
      }
    }
  }

  test("SHOW CREATE PROCEDURE shows the binary collation of parameters without a default") {
    withSQLConf(
        SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true",
        SQLConf.SCHEMA_LEVEL_COLLATIONS_ENABLED.key -> "true") {
      try {
        sql("CREATE SCHEMA show_create_schema")
        sql("CREATE PROCEDURE show_create_schema.plain_proc(x STRING) BEGIN SELECT 1; END")
        val ddl = sql("SHOW CREATE PROCEDURE show_create_schema.plain_proc")
          .collect().head.getString(0)
        assert(ddl.contains("IN x STRING COLLATE UTF8_BINARY"))
        // The binary collation of the body is written out too.
        assert(ddl.contains("DEFAULT COLLATION UTF8_BINARY"))
        // A schema default that is set later does not change the parameter after a replay.
        sql("DROP PROCEDURE show_create_schema.plain_proc")
        sql("ALTER SCHEMA show_create_schema DEFAULT COLLATION UTF8_LCASE")
        sql(ddl)
        val replayed = sql("SHOW CREATE PROCEDURE show_create_schema.plain_proc")
          .collect().head.getString(0)
        assert(replayed.contains("IN x STRING COLLATE UTF8_BINARY"))
        assert(replayed.contains("DEFAULT COLLATION UTF8_BINARY"))
      } finally {
        sql("DROP PROCEDURE IF EXISTS show_create_schema.plain_proc")
        sql("DROP SCHEMA IF EXISTS show_create_schema CASCADE")
      }
    }
  }

  test("SHOW CREATE PROCEDURE quotes parameter names that are reserved keywords") {
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.ENFORCE_RESERVED_KEYWORDS.key -> "true") {
      try {
        sql("CREATE PROCEDURE reserved_proc(IN `select` INT, OUT `plain` INT) BEGIN SELECT 1; END")
        val ddl = sql("SHOW CREATE PROCEDURE reserved_proc").collect().head.getString(0)
        assert(ddl.contains("IN `select` INT"))
        assert(ddl.contains("OUT plain INT"))
        sql("DROP PROCEDURE reserved_proc")
        sql(ddl)
        assert(sql("SHOW CREATE PROCEDURE reserved_proc").collect().head.getString(0) == ddl)
      } finally {
        sql("DROP PROCEDURE IF EXISTS reserved_proc")
      }
    }
  }

  test("resolution carries the definition of a SQL procedure") {
    try {
      sql("CREATE PROCEDURE carried_proc() BEGIN SELECT 1; END")
      val plan = sql("DESCRIBE PROCEDURE carried_proc").queryExecution.analyzed
      val resolved = plan.collectFirst { case r: ResolvedSQLProcedure => r }
      assert(resolved.map(_.procedure.codeLiteral).contains("BEGIN SELECT 1; END"))
    } finally {
      sql("DROP PROCEDURE IF EXISTS carried_proc")
    }
  }

  test("DESCRIBE and SHOW CREATE reject nonexistent procedures") {
    for (statement <- Seq("DESCRIBE PROCEDURE missing_proc",
        "DESCRIBE PROCEDURE EXTENDED missing_proc", "SHOW CREATE PROCEDURE missing_proc")) {
      assert(intercept[AnalysisException] {
        sql(statement)
      }.getCondition == "UNRESOLVED_ROUTINE")
    }
  }

  test("SHOW CREATE PROCEDURE escapes comments and handles no parameters") {
    val catalog = spark.sessionState.catalog
    val procedure = StoredProcedureDefinition(ident, None, "BEGIN END", Some("it's \\ tricky"),
      None, Map.empty)
    catalog.createProcedure(procedure, ignoreIfExists = false)
    try {
      val ddl = sql("SHOW CREATE PROCEDURE ddl_proc").collect().head.getString(0)
      assert(ddl.contains("`ddl_proc`()"))
      catalog.dropProcedure(ident, ignoreIfNotExists = false)
      sql(ddl)
      assert(catalog.getProcedure(ident).comment == procedure.comment)
      assert(sql("SHOW CREATE PROCEDURE ddl_proc").collect().head.getString(0) == ddl)
    } finally {
      catalog.dropProcedure(ident, ignoreIfNotExists = true)
    }
  }

  test("SHOW PROCEDURES is scoped to the requested database") {
    sql("CREATE SCHEMA procedure_listing")
    try {
      sql("CREATE PROCEDURE procedure_listing.ddl_proc() BEGIN END")
      checkAnswer(sql("SHOW PROCEDURES IN default"), Nil)
      checkAnswer(sql("SHOW PROCEDURES FROM procedure_listing"),
        Row("spark_catalog", Seq("procedure_listing"), "procedure_listing", "ddl_proc"))
    } finally {
      sql("DROP PROCEDURE IF EXISTS procedure_listing.ddl_proc")
      sql("DROP SCHEMA procedure_listing")
    }
  }

  test("an explicit procedure collation applies to parameter types") {
    withSQLConf(SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true") {
      try {
        sql("CREATE PROCEDURE ddl_proc(a STRING) DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN SELECT 1; END")
        val procedure = spark.sessionState.catalog.getProcedure(ident)
        assert(procedure.inputParam.get.head.dataType.sql.contains("UTF8_LCASE"))
        assert(procedure.properties.get("collation").contains("UTF8_LCASE"))
      } finally {
        sql("DROP PROCEDURE IF EXISTS ddl_proc")
      }
    }
  }

  test("the DEFAULT COLLATION clause wins over the default collation of the schema") {
    withSQLConf(SQLConf.SCHEMA_LEVEL_COLLATIONS_ENABLED.key -> "true",
      SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true") {
      sql("CREATE SCHEMA procedure_collation_both DEFAULT COLLATION UTF8_LCASE")
      try {
        sql("CREATE PROCEDURE procedure_collation_both.p(a STRING) DEFAULT COLLATION UNICODE " +
          "BEGIN SELECT 1; END")
        val procedure = spark.sessionState.catalog.getProcedure(
          FunctionIdentifier("p", Some("procedure_collation_both")))
        assert(procedure.inputParam.get.head.dataType.sql.contains("UNICODE"))
        assert(procedure.properties.get("collation").contains("UNICODE"))
      } finally {
        sql("DROP PROCEDURE IF EXISTS procedure_collation_both.p")
        sql("DROP SCHEMA procedure_collation_both")
      }
    }
  }

  test("parameter types capture the schema default collation") {
    withSQLConf(SQLConf.SCHEMA_LEVEL_COLLATIONS_ENABLED.key -> "true") {
      sql("CREATE SCHEMA procedure_collation DEFAULT COLLATION UTF8_LCASE")
      try {
        sql("CREATE PROCEDURE procedure_collation.p(a STRING) BEGIN SELECT 1; END")
        val name = FunctionIdentifier("p", Some("procedure_collation"))
        val procedure = spark.sessionState.catalog.getProcedure(name)
        assert(procedure.inputParam.get.head.dataType.sql.contains("UTF8_LCASE"))
        sql("ALTER SCHEMA procedure_collation DEFAULT COLLATION UNICODE")
        assert(spark.sessionState.catalog.getProcedure(name) == procedure)
      } finally {
        sql("DROP PROCEDURE IF EXISTS procedure_collation.p")
        sql("DROP SCHEMA procedure_collation")
      }
    }
  }
}

/** A catalog that counts the reads of the metadata of its namespaces. */
class NamespaceReadsCountingCatalog extends InMemoryTableCatalog {
  override def loadNamespaceMetadata(namespace: Array[String]): java.util.Map[String, String] = {
    NamespaceReadsCountingCatalog.reads.incrementAndGet()
    super.loadNamespaceMetadata(namespace)
  }
}

object NamespaceReadsCountingCatalog {
  val reads = new java.util.concurrent.atomic.AtomicInteger(0)
}
