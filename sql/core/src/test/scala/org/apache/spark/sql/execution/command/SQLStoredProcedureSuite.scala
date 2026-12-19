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
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.ResolvedIdentifier
import org.apache.spark.sql.catalyst.catalog.{LanguageSQL, StoredProcedureArg}
import org.apache.spark.sql.connector.catalog.{Identifier, InMemoryTableCatalog}
import org.apache.spark.sql.exceptions.SqlScriptingException
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.util.Utils

class SQLStoredProcedureSuite extends SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(StaticSQLConf.CATALOG_IMPLEMENTATION, "in-memory")
    .set(SQLConf.SQL_SCRIPTING_ENABLED.key, "true")
    .set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")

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
      // The record is a procedure only while stored procedures are on: it was not dropped.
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
    Seq("x INT DEFAULT sum(3)", "x DOUBLE DEFAULT rand()", "x INT DEFAULT (SELECT 1)",
      "x INT DEFAULT unknown_column").foreach { param =>
      val e = intercept[AnalysisException] {
        sql(s"CREATE PROCEDURE bad_default_proc($param) BEGIN SELECT x; END")
      }
      assert(Set(
        "USER_DEFINED_FUNCTIONS.NOT_A_VALID_DEFAULT_EXPRESSION",
        "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION").contains(e.getCondition), (param, e.getCondition))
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
    val child = ResolvedIdentifier(spark.sessionState.catalogManager.v2SessionCatalog,
      Identifier.of(Array("default"), "ddl_proc"))
    for (body <- Seq(None, Some("  "))) {
      assert(intercept[AnalysisException] {
        CreateProcedureCommand(child, None, None, body, None, None, None,
          LanguageSQL, ignoreIfExists = false, replace = false).run(spark)
      }.getCondition == "PROCEDURE_CREATION_EMPTY_ROUTINE")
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
