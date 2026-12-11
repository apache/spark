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

import java.util.{Collections, Locale}
import java.util.concurrent.atomic.AtomicInteger

import org.json4s._
import org.json4s.jackson.JsonMethods.parse

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.{InternalRow, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{NoSuchNamespaceException, SuppliedRelationRegistry}
import org.apache.spark.sql.catalyst.plans.logical.{MergeIntoTable, UpdateTable}
import org.apache.spark.sql.connector.{ReserveSchemaNullabilityCatalog, V2InMemoryRelationCatalog}
import org.apache.spark.sql.connector.catalog.{
  Identifier, InMemoryCatalog, InMemoryRelationCatalog, InMemoryRowLevelOperationTableCatalog, Table
}
import org.apache.spark.sql.connector.catalog.procedures.{
  BoundProcedure,
  ProcedureParameter,
  UnboundProcedure
}
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.execution.CommandExecutionMode
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DataTypes, StructType}
import org.apache.spark.util.Utils

class ParseSqlAnalyzeSuite extends QueryTest with SharedSparkSession {

  private def evalJson(sql: String, mode: String = "ANALYZE"): JValue = {
    val result = spark.sql(s"SELECT parse_sql($sql, '$mode')").head().getString(0)
    parse(result)
  }

  private def evalStatement(sql: String, mode: String = "ANALYZE"): JObject = {
    evalJson("'" + sql.replace("'", "''") + "'", mode) match {
      case JArray(List(value: JObject)) => value
      case other => fail(s"expected one statement object, got: $other")
    }
  }

  private def jsonType(name: String): JObject = JObject("name" -> JString(name))
  private val jsonInt: JObject = jsonType("int")
  private val jsonBigint: JObject = jsonType("bigint")
  private val jsonString: JObject = JObject(
    "name" -> JString("string"),
    "collation" -> JString("UTF8_BINARY"))

  private val jsonBoolean: JObject = jsonType("boolean")

  test("DECLARE CURSOR reports syntax with literal-only parameter markers before OPEN") {
    withScriptCursors {
      withSQLConf(
          SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "false",
          SQLConf.LEGACY_IDENTIFIER_CLAUSE_ONLY.key -> "false") {
        val text =
          """BEGIN
            |  DECLARE c CURSOR FOR SELECT * FROM t TABLESAMPLE (? PERCENT);
            |  DECLARE d CURSOR FOR SELECT CAST(abs(x) AS DECIMAL(:p,2)) AS n FROM t;
            |  SELECT 1 AS done;
            |END""".stripMargin
        val parsed = evalStatement(text, "PARSE")
        val List(sample, decimal, _) = nested(parsed)
        val tables = JArray(List(ref("t")))
        val functions = JArray(List(ref("abs")))
        assert(parsed \ "source_table_references" === tables)
        assert(parsed \ "function_references" === functions)
        assert(parsed \ "parameter_markers" === JNothing)
        assert(sample \ "source_table_references" === tables)
        assert(sample \ "select_list" === JArray(List(JObject("name" -> ref("*")))))
        assert(sample \ "parameter_markers" === JObject("unnamed_count" -> JInt(1)))
        assert(decimal \ "source_table_references" === tables)
        assert(decimal \ "function_references" === functions)
        assert(decimal \ "select_list" === JArray(List(JObject("name" -> ref("n")))))
        assert(decimal \ "parameter_markers" === JObject("named" -> ref("p")))

        val stringSlots = nested(evalStatement(
          "BEGIN DECLARE c CURSOR FOR WITH q AS (SELECT * FROM t) " +
            "SELECT json_value(doc, :path) AS IDENTIFIER(:alias), q.* FROM q; END", "PARSE")).head
        assert(stringSlots \ "source_table_references" === tables)
        assert(stringSlots \ "function_references" === JArray(List(ref("json_value"))))
        assert(stringSlots \ "select_list" ===
          JArray(List(JObject("name" -> ref()), JObject("name" -> ref("q", "*")))))
        assert(stringSlots \ "parameter_markers" === JObject("named" -> ref("path", "alias")))

        val analyzed = evalStatement(text)
        assert(analyzed \ "analyze_success" === JBool(true), analyzed)
        assert(analyzed \ "source_table_references" === JNothing)
        assert(analyzed \ "function_references" === JNothing)
        assert(nested(analyzed).last \ "select_list" === typedColumns("done" -> jsonInt))

        val badPrecision = nested(evalStatement(
          "BEGIN DECLARE c CURSOR FOR SELECT CAST(1 AS DECIMAL(?, 0)); " +
            "OPEN c USING array(1); SELECT 1 AS done; END"))
        assert(badPrecision(1) \ "analyze_success" === JBool(false), badPrecision)
        assert(badPrecision.last \ "select_list" === typedColumns("done" -> jsonInt))

        Seq("(10 PERCENT) REPEATABLE (9223372036854775808)", "(2147483648 PERCENT)")
          .foreach { sample =>
            val leaves = nested(evalStatement(
              s"BEGIN DECLARE c CURSOR FOR SELECT * FROM t TABLESAMPLE $sample; " +
                "OPEN c; SELECT 1 AS done; END"))
            assert(leaves.head \ "analyze_success" === JBool(true))
            assert(errorClass(leaves(1)) === JString("INVALID_NUMERIC_LITERAL_RANGE"), leaves)
            assert(leaves.last \ "select_list" === typedColumns("done" -> jsonInt))
          }
      }
    }
  }

  test("ANALYZE types selected columns and PARSE does not") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val analyzed = evalStatement("SELECT 1 AS a", "ANALYZE")
      assert(analyzed \ "parse_success" === JBool(true))
      assert(analyzed \ "analyze_success" === JBool(true))
      assert(analyzed \ "select_list" === JArray(List(
        JObject("name" -> JArray(List(JString("a"))), "type" -> jsonInt))))

      val parsed = evalStatement("SELECT 1 AS a", "PARSE")
      assert(parsed \ "analyze_success" === JNothing)
      assert(parsed \ "select_list" === JArray(List(
        JObject("name" -> JArray(List(JString("a")))))))
    }
  }

  test("ANALYZE fully qualifies tables and builtin routines") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_analyze_t") {
        sql("CREATE TABLE parse_sql_analyze_t (a INT, b STRING) USING parquet")
        val j = evalStatement(
          "SELECT count(a) AS c FROM parse_sql_analyze_t", "analyze")
        assert(j \ "analyze_success" === JBool(true))
        assert(j \ "source_table_references" === JArray(List(JArray(List(
          JString("spark_catalog"), JString("default"), JString("parse_sql_analyze_t"))))))
        assert(j \ "function_references" === JArray(List(JArray(List(
          JString("system"), JString("builtin"), JString("count"))))))
        assert(j \ "select_list" === JArray(List(
          JObject("name" -> JArray(List(JString("c"))), "type" -> jsonBigint))))
      }
    }
  }

  test("ANALYZE qualifies local temp views as system.session") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTempView("parse_sql_analyze_v") {
        sql("CREATE OR REPLACE TEMP VIEW parse_sql_analyze_v AS SELECT 1 AS a, 'x' AS b")
        val j = evalStatement("SELECT a, b FROM parse_sql_analyze_v")
        assert(j \ "analyze_success" === JBool(true))
        assert(j \ "source_table_references" === JArray(List(JArray(List(
          JString("system"), JString("session"), JString("parse_sql_analyze_v"))))))
        assert(j \ "select_list" === JArray(List(
          JObject("name" -> JArray(List(JString("a"))), "type" -> jsonInt),
          JObject("name" -> JArray(List(JString("b"))), "type" -> jsonString))))
      }
    }
  }

  test("ANALYZE keeps parse metadata when analysis fails") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val j = evalStatement("SELECT a FROM missing_parse_sql_analyze_t")
      assert(j \ "parse_success" === JBool(true))
      assert(j \ "analyze_success" === JBool(false))
      assert(j \ "statement_identifier" === JString("SELECT"))
      assert(j \ "source_table_references" === JArray(List(JArray(List(
        JString("spark_catalog"),
        JString("default"),
        JString("missing_parse_sql_analyze_t"))))))
      val errorClass = (j \ "error" \ "errorClass").asInstanceOf[JString].s
      assert(errorClass === "TABLE_OR_VIEW_NOT_FOUND")
    }
  }

  for (legacy <- Seq(false, true)) {
    test(s"ANALYZE OPEN preserves complex USING types without evaluation (legacy=$legacy)") {
      withScriptCursors {
        withSQLConf(
            SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> legacy.toString,
            SQLConf.ANSI_ENABLED.key -> "true") {
          val script = evalStatement(
            """BEGIN
              |  DECLARE c CURSOR FOR SELECT :a AS a, :m AS m, :s AS s, :z AS z;
              |  OPEN c USING array(1) AS a, map(1, 2L) AS m, named_struct('f', 3) AS s,
              |    array(1 DIV 0) AS z;
              |END""".stripMargin)
          val open = nested(script).last
          assert(open \ "analyze_success" === JBool(true), open)
          val expected = evalStatement(
            "SELECT array(1) AS a, map(1, 2L) AS m, named_struct('f', 3) AS s, " +
              "array(1 DIV 0) AS z")
          assert(open \ "select_list" === expected \ "select_list")
        }
      }
    }

    test(s"ANALYZE OPEN matches duplicate USING aliases for positional markers (legacy=$legacy)") {
      withScriptCursors {
        withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> legacy.toString) {
          val script =
            """BEGIN
              |  DECLARE x, y BIGINT;
              |  DECLARE c CURSOR FOR SELECT ? AS a, ? AS b;
              |  OPEN c USING 1 AS p, 2L AS p;
              |  FETCH c INTO x, y;
              |  CLOSE c;
              |  SELECT x, y;
              |END""".stripMargin
          checkAnswer(spark.sql(script), Row(if (legacy) 1L else 2L, 2L))
          val open = nested(evalStatement(script))(2)
          assert(open \ "select_list" ===
            typedColumns("a" -> (if (legacy) jsonInt else jsonBigint), "b" -> jsonBigint), open)
        }
      }
    }

    test(s"ANALYZE OPEN attributes invalid LIMIT to the cursor marker (legacy=$legacy)") {
      withScriptCursors {
        withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> legacy.toString) {
          val body = s"SELECT /* $emoji */ 1 LIMIT ?"
          val open = nested(evalStatement(s"BEGIN DECLARE c CURSOR FOR $body; " +
            "OPEN c USING 'bad'; END")).last
          assert(errorClass(open) === JString("INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE"), open)
          val ctx = queryContext(open)
          val position = body.codePointCount(0, body.length)
          assert(ctx \ "objectType" === JString("CURSOR"))
          assert(ctx \ "objectName" === JString("c"))
          assert(ctx \ "startIndex" === JInt(position))
          assert(ctx \ "stopIndex" === JInt(position))
          assert(ctx \ "fragment" === JString("?"))
        }
      }
    }
  }

  test("ANALYZE OPEN keeps original markers in stable aliases of type-only arguments") {
    withScriptCursors {
      withSQLConf(
          SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "false",
          SQLConf.STABLE_DERIVED_COLUMN_ALIAS_ENABLED.key -> "true") {
        val script = evalStatement(
          """BEGIN
            |  DECLARE p CURSOR FOR SELECT ?, ? AS k, ?[0] + ?[0], '?' || ?[0];
            |  DECLARE n CURSOR FOR SELECT :xs, :xs[0] + :xs[0], CAST(1 AS DECIMAL(:pr,0)) AS d;
            |  OPEN p USING array(1), 7, array(2), array(3L), array('x');
            |  OPEN n USING 4 AS pr, array(1) AS xs;
            |END""".stripMargin)
        val List(_, _, positional, named) = nested(script)
        assert(script \ "analyze_success" === JBool(true), script)
        val arrayOfInt = JObject("name" -> JString("array"), "element_type" -> jsonInt,
          "element_nullable" -> JBool(false))
        assert(positional \ "select_list" === typedColumns(
          "?" -> arrayOfInt, "k" -> jsonInt, "?[0]+?[0]" -> jsonBigint, "'?'||?[0]" -> jsonString))
        val decimal = JObject("name" -> JString("decimal"), "precision" -> JInt(4),
          "scale" -> JInt(0))
        assert(named \ "select_list" === typedColumns(
          ":xs" -> arrayOfInt, ":xs[0]+:xs[0]" -> jsonInt, "d" -> decimal))
      }
    }
  }

  test("ANALYZE OPEN rejects a type-only argument in a literal-only grammar position") {
    withScriptCursors {
      withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "false") {
        val script = evalStatement(
          """BEGIN
            |  DECLARE c CURSOR FOR SELECT * FROM t TABLESAMPLE (? PERCENT);
            |  OPEN c USING array(1);
            |END""".stripMargin)
        val List(declare, open) = nested(script)
        assert(declare \ "analyze_success" === JBool(true), declare)
        assert(errorClass(open) === JString("PARSE_SYNTAX_ERROR"), open)
      }
    }
  }

  test("ANALYZE OPEN uses the last alias's deferred status for both marker forms") {
    withScriptCursors {
      withSQLConf(
          SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "false",
          SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
          SQLConf.STABLE_DERIVED_COLUMN_ALIAS_ENABLED.key -> "true") {
        val script = evalStatement(
          """BEGIN
            |  DECLARE p CURSOR FOR SELECT ?[0] + ?[0], CAST(0 AS DECIMAL(?, ?)) AS d;
            |  DECLARE n CURSOR FOR SELECT :xs? AS xs, CAST(0 AS DECIMAL(:pr, :pr)) AS d;
            |  OPEN p USING 1 AS xs, array(2L) AS xs, array(3) AS pr, 4 AS pr;
            |  OPEN n USING 1 AS xs, array(2L) AS xs, array(3) AS pr, 4 AS pr;
            |END""".stripMargin)
        val List(_, _, positional, named) = nested(script)
        val decimal = JObject("name" -> JString("decimal"), "precision" -> JInt(4),
          "scale" -> JInt(4))
        val arrayOfLong = JObject("name" -> JString("array"), "element_type" -> jsonBigint,
          "element_nullable" -> JBool(false))
        assert(positional \ "select_list" === typedColumns(
          "?[0]+?[0]" -> jsonBigint, "d" -> decimal), positional)
        assert(named \ "select_list" === typedColumns("xs" -> arrayOfLong, "d" -> decimal), named)
      }
    }
  }

  test("ANALYZE inherits the invoker schema") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE DATABASE parse_sql_ctx_a")
      sql("CREATE DATABASE parse_sql_ctx_b")
      try {
        sql("CREATE TABLE parse_sql_ctx_a.t (a INT) USING parquet")
        sql("USE parse_sql_ctx_b")
        try {
          val missing = evalStatement("SELECT a FROM t")
          assert(missing \ "analyze_success" === JBool(false))
          assert(missing \ "source_table_references" === JArray(List(JArray(List(
            JString("spark_catalog"), JString("parse_sql_ctx_b"), JString("t"))))))
        } finally {
          sql("USE parse_sql_ctx_a")
        }
        try {
          val found = evalStatement("SELECT a FROM t")
          assert(found \ "analyze_success" === JBool(true))
          assert(found \ "source_table_references" === JArray(List(JArray(List(
            JString("spark_catalog"), JString("parse_sql_ctx_a"), JString("t"))))))
          assert(spark.sql("SELECT current_schema()").head().getString(0) ===
            "parse_sql_ctx_a")
        } finally {
          sql("USE default")
        }
      } finally {
        sql("DROP TABLE IF EXISTS parse_sql_ctx_a.t")
        sql("DROP DATABASE IF EXISTS parse_sql_ctx_a CASCADE")
        sql("DROP DATABASE IF EXISTS parse_sql_ctx_b CASCADE")
      }
    }
  }

  test("ANALYZE named mode argument") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val json = spark.sql(
        """SELECT parse_sql(
          |  sqlStmt => 'SELECT 1 AS a',
          |  mode => 'ANALYZE')""".stripMargin).head().getString(0)
      val analyzed = parse(json) match {
        case JArray(List(value: JObject)) => value
        case other => fail(s"expected one statement object, got: $other")
      }
      assert(analyzed \ "analyze_success" === JBool(true))
      assert(analyzed \ "select_list" === JArray(List(
        JObject("name" -> JArray(List(JString("a"))), "type" -> jsonInt))))
    }
  }

  test("ANALYZE without parameter marker types leaves the query unresolved") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val json = spark.sql("SELECT parse_sql('SELECT abs(?) AS x', 'ANALYZE')")
        .head().getString(0)
      val analyzed = parse(json) match {
        case JArray(List(value: JObject)) => value
        case other => fail(s"expected one statement object, got: $other")
      }
      assert(analyzed \ "parse_success" === JBool(true))
      assert(analyzed \ "analyze_success" === JBool(false))
    }
  }

  private def evalBatch(sql: String): List[JObject] =
    evalJson("'" + sql.replace("'", "''") + "'") match {
      case JArray(values) => values.map(_.asInstanceOf[JObject])
      case other => fail(s"expected a JSON array, got: $other")
    }

  private def typedColumns(columns: (String, JObject)*): JArray = JArray(columns.map {
    case (name, dataType) => JObject("name" -> JArray(List(JString(name))), "type" -> dataType)
  }.toList)

  private def ref(parts: String*): JArray = JArray(parts.map(JString).toList)

  /** Run a full `SELECT parse_sql(...)` and return its statement objects. */
  private def evalCall(query: String): List[JObject] =
    parse(spark.sql(query).head().getString(0)) match {
      case JArray(values) => values.map(_.asInstanceOf[JObject])
      case other => fail(s"expected a JSON array, got: $other")
    }

  private def errorClass(statement: JObject): JValue = statement \ "error" \ "errorClass"

  test("ANALYZE script sees tables and views it creates without creating them") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.LEGACY_CREATE_HIVE_TABLE_BY_DEFAULT.key -> "false") {
      val results = evalBatch(
        """BEGIN
          |  CREATE TABLE parse_sql_script_t (a INT, b STRING);
          |  CREATE TEMPORARY VIEW parse_sql_script_v AS
          |    SELECT a * 2L AS a2 FROM parse_sql_script_t;
          |  INSERT INTO parse_sql_script_t SELECT a2, 'x' FROM parse_sql_script_v;
          |  CREATE TABLE parse_sql_script_c AS
          |    SELECT b, a2 FROM parse_sql_script_t, parse_sql_script_v;
          |  SELECT * FROM parse_sql_script_c;
          |END;
          |SELECT b FROM parse_sql_script_t""".stripMargin)
      val script = results.head
      assert(script \ "analyze_success" === JBool(true), script)
      val statements = nested(script)
      assert(statements.map(_ \ "analyze_success").distinct === List(JBool(true)))
      assert(statements(4) \ "select_list" === typedColumns("b" -> jsonString, "a2" -> jsonBigint))
      val table = ref("spark_catalog", "default", "parse_sql_script_t")
      val view = ref("system", "session", "parse_sql_script_v")
      assert(statements(2) \ "target_table_references" === JArray(List(table)))
      assert(statements(2) \ "source_table_references" === JArray(List(view)))
      assert(script \ "source_table_references" === JArray(List(table, view,
        ref("spark_catalog", "default", "parse_sql_script_c"))))
      assert(results(1) \ "analyze_success" === JBool(true))
      assert(results(1) \ "select_list" === typedColumns("b" -> jsonString))
      assert(!spark.catalog.tableExists("parse_sql_script_t"))
      assert(!spark.catalog.tableExists("parse_sql_script_v"))
      assert(!spark.catalog.tableExists("parse_sql_script_c"))
    }
  }

  test("ANALYZE batch carries DECLARE VARIABLE and DDL to later statements") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.LEGACY_CREATE_HIVE_TABLE_BY_DEFAULT.key -> "false") {
      val results = evalBatch(
        """DECLARE VARIABLE parse_sql_batch_v BIGINT DEFAULT 1;
          |SELECT parse_sql_batch_v AS x;
          |CREATE TABLE parse_sql_batch_t (a INT);
          |SELECT a + parse_sql_batch_v AS y FROM parse_sql_batch_t;
          |DROP TABLE parse_sql_batch_t;
          |DROP TEMPORARY VARIABLE parse_sql_batch_v;
          |SELECT parse_sql_batch_v AS z;
          |SELECT a FROM parse_sql_batch_t""".stripMargin)
      assert(results.take(6).forall(_ \ "analyze_success" == JBool(true)), results)
      assert(results(1) \ "select_list" === typedColumns("x" -> jsonBigint))
      assert(results(3) \ "select_list" === typedColumns("y" -> jsonBigint))
      assert(results(6) \ "analyze_success" === JBool(false))
      assert(results(7) \ "analyze_success" === JBool(false))
      assert(spark.sessionState.catalogManager.tempVariableManager.isEmpty)
      assert(!spark.catalog.tableExists("parse_sql_batch_t"))
    }
  }

  test("ANALYZE carries successful session and script declarations only") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val results = evalBatch(
        """DECLARE parse_sql_ok DEFAULT 2L;
          |DECLARE parse_sql_bad INT DEFAULT no_such_column;
          |BEGIN
          |  DECLARE local_bad INT DEFAULT no_such_column;
          |  DECLARE local_ok DEFAULT parse_sql_ok;
          |  SELECT local_ok AS x;
          |  SELECT local_bad;
          |  SELECT parse_sql_bad;
          |END;
          |SELECT local_ok""".stripMargin)
      assert(results.map(_ \ "analyze_success") ===
        List(JBool(true), JBool(false), JBool(false), JBool(false)), results)
      val stmts = nested(results(2))
      assert(stmts.map(_ \ "analyze_success") ===
        List(JBool(false), JBool(true), JBool(true), JBool(false), JBool(false)), stmts)
      assert(stmts(2) \ "select_list" === typedColumns("x" -> jsonBigint))
      assert(spark.sessionState.catalogManager.tempVariableManager.isEmpty)
    }
  }

  test("ANALYZE checks all local DECLARE names before recording any") {
    Seq(false, true).foreach { sensitive =>
      withSQLConf(
          SQLConf.PARSE_SQL_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> sensitive.toString) {
        val results = evalBatch(
          """DECLARE first_var STRING;
            |BEGIN
            |  block_vars: BEGIN
            |    DECLARE Mixed INT;
            |    DECLARE first_var, IDENTIFIER('mi' || 'xed') BIGINT;
            |    DECLARE absent, IDENTIFIER('ab' || 'sent') STRING;
            |    SET Mixed = 7;
            |    SELECT Mixed AS original, mixed AS lower_name, first_var AS first_name;
            |    SELECT absent;
            |  END block_vars;
            |END;
            |SELECT first_var AS outer_name""".stripMargin)
        val stmts = nested(results(1))
        if (sensitive) {
          assert(stmts(1) \ "analyze_success" === JBool(true), stmts)
        } else {
          assert(errorClass(stmts(1)) === JString("VARIABLE_ALREADY_EXISTS"), stmts)
          assert(stmts(1) \ "error" \ "messageParameters" \ "variableName" ===
            JString("`block_vars`.`mixed`"))
        }
        assert(errorClass(stmts(2)) === JString("DUPLICATE_VARIABLE_NAME_INSIDE_DECLARE"))
        assert(stmts(2) \ "error" \ "messageParameters" \ "variableName" ===
          JString("`block_vars`.`absent`"))
        assert(stmts(3) \ "analyze_success" === JBool(true))
        assert(stmts(4) \ "select_list" === typedColumns(
          "original" -> jsonInt,
          "lower_name" -> (if (sensitive) jsonBigint else jsonInt),
          "first_name" -> (if (sensitive) jsonBigint else jsonString)), stmts)
        assert(stmts(5) \ "analyze_success" === JBool(false))
        assert(results(2) \ "select_list" === typedColumns("outer_name" -> jsonString))
      }
    }
  }

  test("ANALYZE failed session declarations cannot hide a real session variable") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      sql("DECLARE parse_sql_guarded INT DEFAULT 42")
      try {
        val results = evalBatch(
          """DECLARE parse_sql_partial, parse_sql_guarded STRING;
            |SELECT parse_sql_partial;
            |DECLARE OR REPLACE parse_sql_guarded, IDENTIFIER('PARSE_SQL_' || 'GUARDED') STRING;
            |SELECT parse_sql_guarded AS v;
            |DECLARE OR REPLACE parse_sql_guarded BIGINT;
            |SET VAR parse_sql_guarded = 7;
            |SELECT parse_sql_guarded AS v;
            |DROP TEMPORARY VARIABLE parse_sql_guarded;
            |SELECT parse_sql_guarded AS v""".stripMargin)
        assert(errorClass(results(0)) === JString("VARIABLE_ALREADY_EXISTS"), results)
        assert(results(1) \ "analyze_success" === JBool(false))
        assert(errorClass(results(2)) === JString("DUPLICATE_VARIABLE_NAME_INSIDE_DECLARE"))
        assert(results(3) \ "select_list" === typedColumns("v" -> jsonInt))
        assert(results.slice(4, 8).forall(_ \ "analyze_success" == JBool(true)), results)
        assert(results(6) \ "select_list" === typedColumns("v" -> jsonBigint))
        assert(results(8) \ "select_list" === typedColumns("v" -> jsonInt))
        checkAnswer(sql("SELECT parse_sql_guarded"), Row(42))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS parse_sql_guarded")
      }
    }
  }

  test("ANALYZE carries temp view identities and DROP removes only the named stand-in") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val global = spark.conf.get(StaticSQLConf.GLOBAL_TEMP_DATABASE.key)
      val name = "parse_sql_layers"
      val results = evalBatch(
        s"""CREATE TABLE $name (base_col INT) USING parquet;
           |CREATE TEMP VIEW $name (local_col) AS SELECT 1L;
           |CREATE GLOBAL TEMP VIEW $name (global_col) AS SELECT 2;
           |SELECT missing FROM $name;
           |DROP VIEW $name;
           |SELECT base_col FROM $name;
           |SELECT global_col FROM $global.$name;
           |DROP VIEW $global.$name;
           |SELECT global_col FROM $global.$name""".stripMargin)
      val localView = JArray(List(ref("system", "session", name)))
      val globalView = JArray(List(ref("spark_catalog", global, name)))
      assert(results(3) \ "source_table_references" === localView, results)
      assert(results(4) \ "target_table_references" === localView)
      assert(results(5) \ "select_list" === typedColumns("base_col" -> jsonInt))
      assert(results(6) \ "select_list" === typedColumns("global_col" -> jsonInt))
      assert(results(6) \ "source_table_references" === globalView)
      assert(results(7) \ "target_table_references" === globalView)
      assert(errorClass(results(8)) === JString("TABLE_OR_VIEW_NOT_FOUND"))
      assert(!spark.catalog.tableExists(name))
      assert(!spark.catalog.tableExists(s"$global.$name"))
    }
  }

  test("ANALYZE preserves real and supplied schemas for IF NOT EXISTS") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_existing") {
        sql("CREATE TABLE parse_sql_existing (real_col STRING) USING parquet")
        val results = evalCall(
          """SELECT parse_sql(
            | 'CREATE TABLE IF NOT EXISTS parse_sql_existing (ignored INT) USING parquet;
            |  SELECT real_col FROM parse_sql_existing;
            |  CREATE TABLE IF NOT EXISTS parse_sql_supplied USING parquet AS SELECT 1 AS ignored;
            |  SELECT supplied_col FROM parse_sql_supplied;
            |  DROP TABLE parse_sql_existing;
            |  SELECT real_col FROM parse_sql_existing',
            | 'ANALYZE',
            | relations => array(named_struct(
            |   'name', 'parse_sql_supplied', 'schema', 'supplied_col INT')))
            |""".stripMargin)
        assert(results.forall(_ \ "analyze_success" == JBool(true)), results)
        assert(results(1) \ "select_list" === typedColumns("real_col" -> jsonString))
        assert(results(3) \ "select_list" === typedColumns("supplied_col" -> jsonInt))
        assert(results(5) \ "select_list" === typedColumns("real_col" -> jsonString))
      }
    }
  }

  test("ANALYZE CREATE VIEW preserves the schema on conflict and changes it on replacement") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val v = "parse_sql_conflict_v"
      val results = evalBatch(
        s"""CREATE VIEW $v AS SELECT 1 AS before_col;
           |CREATE VIEW $v AS SELECT true AS wrong_col;
           |CREATE VIEW IF NOT EXISTS $v AS SELECT true AS ignored_col;
           |SELECT * FROM $v;
           |CREATE OR REPLACE VIEW $v AS SELECT 2L AS after_col;
           |SELECT * FROM $v""".stripMargin)
      assert(errorClass(results(1)) === JString("TABLE_OR_VIEW_ALREADY_EXISTS"), results)
      assert(results(2) \ "analyze_success" === JBool(true))
      assert(results(3) \ "select_list" === typedColumns("before_col" -> jsonInt))
      assert(results(5) \ "select_list" === typedColumns("after_col" -> jsonBigint))
      assert(!spark.catalog.tableExists(v))
    }
  }

  test("ANALYZE replacing a temp view USING without a schema invalidates old columns") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val v = "parse_sql_schema_change"
      withTempView(v) {
        sql(s"CREATE TEMP VIEW $v AS SELECT 1 AS real_col")
        val results = evalBatch(
          s"""CREATE TEMP VIEW $v AS SELECT 2 AS wrong_col;
             |CREATE OR REPLACE TEMP VIEW $v AS SELECT 2L AS old_col;
             |CREATE TEMP VIEW $v AS SELECT 3 AS wrong_col;
             |SELECT * FROM $v;
             |CREATE OR REPLACE TEMP VIEW $v USING parquet OPTIONS (path '/no/parse_sql/input');
             |SELECT old_col FROM $v;
             |SELECT real_col FROM $v;
             |SELECT 1, * FROM $v;
             |CREATE TEMP VIEW $v AS SELECT 3 AS wrong_col;
             |CREATE OR REPLACE TEMP VIEW $v (new_col BOOLEAN) USING parquet;
             |SELECT * FROM $v;
             |DROP VIEW $v;
             |SELECT * FROM $v""".stripMargin)
        val exists = JString("TEMP_TABLE_OR_VIEW_ALREADY_EXISTS")
        assert(errorClass(results.head) === exists, results)
        assert(errorClass(results(2)) === exists)
        assert(results(3) \ "select_list" === typedColumns("old_col" -> jsonBigint))
        assert(results(4) \ "analyze_success" === JBool(true))
        assert(results.slice(5, 8).forall(_ \ "analyze_success" == JBool(false)))
        assert(errorClass(results(8)) === exists)
        assert(results(10) \ "select_list" === typedColumns("new_col" -> jsonBoolean))
        assert(results(12) \ "select_list" === typedColumns("real_col" -> jsonInt))
        checkAnswer(sql(s"SELECT real_col FROM $v"), Row(1))
      }
    }
  }

  test("ANALYZE rejects a wrong-kind replacement or drop and preserves the carried relation") {
    val cat = "parse_sql_kind_cat"
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        s"spark.sql.catalog.$cat" -> classOf[InMemoryRelationCatalog].getName) {
      Seq("parse_sql_kind_t", s"$cat.ns.t").foreach { t =>
        val results = evalBatch(
          s"""CREATE TABLE $t (a INT) USING parquet;
             |CREATE OR REPLACE VIEW $t AS SELECT 'wrong' AS bogus;
             |DROP VIEW IF EXISTS $t;
             |SELECT * FROM $t;
             |DROP TABLE $t;
             |CREATE VIEW $t AS SELECT 1L AS b;
             |DROP TABLE IF EXISTS $t;
             |SELECT * FROM $t;
             |DROP VIEW $t""".stripMargin)
        assert(errorClass(results(1)) === JString("EXPECT_VIEW_NOT_TABLE.NO_ALTERNATIVE"), results)
        assert(errorClass(results(2)) === JString("WRONG_COMMAND_FOR_OBJECT_TYPE"), results)
        assert(results(3) \ "select_list" === typedColumns("a" -> jsonInt))
        assert(errorClass(results(6)) === JString("WRONG_COMMAND_FOR_OBJECT_TYPE"), results)
        assert(results(7) \ "select_list" === typedColumns("b" -> jsonBigint))
        assert(results(8) \ "analyze_success" === JBool(true))
      }
      val v = s"$cat.ns.v"
      val replaceTable = evalBatch(
        s"""CREATE VIEW $v AS SELECT true AS original;
           |REPLACE TABLE $v USING parquet AS SELECT 1 AS bogus;
           |CREATE OR REPLACE TABLE $v (bogus INT) USING parquet;
           |SELECT * FROM $v""".stripMargin)
      assert(errorClass(replaceTable(1)) === JString("TABLE_OR_VIEW_NOT_FOUND"), replaceTable)
      assert(errorClass(replaceTable(2)) === JString("TABLE_OR_VIEW_ALREADY_EXISTS"))
      assert(replaceTable.last \ "select_list" === typedColumns("original" -> jsonBoolean))
      // The caller supplies only a schema, so no known table kind forbids this replacement.
      val supplied = evalCall(
        """SELECT parse_sql('CREATE OR REPLACE VIEW supplied AS SELECT true AS b;
          | SELECT * FROM supplied', 'ANALYZE',
          | relations => array(named_struct('name','supplied','schema','a INT')))""".stripMargin)
      assert(supplied.last \ "select_list" === typedColumns("b" -> jsonBoolean), supplied)
    }
  }

  test("ANALYZE validates view column counts before IF NOT EXISTS in the session catalog") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val results = evalBatch(
        """CREATE VIEW parse_sql_arity_view AS SELECT 1 AS original;
          |CREATE VIEW IF NOT EXISTS parse_sql_arity_view (a, b) AS SELECT 1 AS a;
          |CREATE VIEW IF NOT EXISTS parse_sql_arity_view (a) AS SELECT 1 AS a, 2 AS b;
          |SELECT * FROM parse_sql_arity_view""".stripMargin)
      assert(errorClass(results(1)) ===
        JString("CREATE_VIEW_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS"), results)
      assert(errorClass(results(2)) ===
        JString("CREATE_VIEW_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS"), results)
      assert(results.last \ "select_list" === typedColumns("original" -> jsonInt))
      withView("parse_sql_real_arity") {
        sql("CREATE VIEW parse_sql_real_arity AS SELECT 1 AS original")
        val real = evalBatch(
          """CREATE VIEW IF NOT EXISTS parse_sql_real_arity (a, b) AS SELECT 1 AS a;
            |SELECT * FROM parse_sql_real_arity""".stripMargin)
        assert(errorClass(real.head) === errorClass(results(1)), real)
        assert(real.last \ "select_list" === typedColumns("original" -> jsonInt))
      }
    }
  }

  test("ANALYZE v2 CREATE VIEW IF NOT EXISTS skips column validation for views only") {
    val cat = "parse_sql_ifne_cat"
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        s"spark.sql.catalog.$cat" -> classOf[InMemoryRelationCatalog].getName) {
      val realView = s"$cat.ns.real_v"
      val realTable = s"$cat.ns.real_t"
      val mismatch = JString("CREATE_VIEW_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS")
      val wrongKind = JString("EXPECT_VIEW_NOT_TABLE.NO_ALTERNATIVE")
      withTable(realTable) {
        withView(realView) {
          sql(s"CREATE TABLE $realTable (old_t INT) USING parquet")
          sql(s"CREATE VIEW $realView AS SELECT 1L AS old_v")
          Seq(false, true).foreach { carried =>
            val v = if (carried) s"$cat.ns.batch_v" else realView
            val t = if (carried) s"$cat.ns.batch_t" else realTable
            val seed = if (carried) {
              s"CREATE TABLE $t (old_t INT) USING parquet; CREATE VIEW $v AS SELECT 1L AS old_v;"
            } else {
              ""
            }
            val results = evalBatch(
              s"""$seed
                 |CREATE VIEW IF NOT EXISTS $v (a, b) AS SELECT 1 AS a;
                 |SELECT * FROM $v;
                 |CREATE VIEW IF NOT EXISTS $t (a, b) AS SELECT 1 AS a;
                 |CREATE VIEW IF NOT EXISTS $t (a) AS SELECT 1 AS a;
                 |CREATE OR REPLACE VIEW $t (a, b) AS SELECT 1 AS a;
                 |CREATE OR REPLACE VIEW $t (a) AS SELECT 1 AS a;
                 |SELECT * FROM $t;
                 |CREATE OR REPLACE VIEW $v (a, b) AS SELECT 1 AS a;
                 |CREATE OR REPLACE VIEW $v AS SELECT true AS replaced;
                 |SELECT * FROM $v""".stripMargin)
            val stmts = if (carried) results.drop(2) else results
            assert(stmts.map(errorClass) === List(JNothing, JNothing, mismatch, JNothing,
              mismatch, wrongKind, JNothing, mismatch, JNothing, JNothing), results)
            assert(stmts(1) \ "select_list" === typedColumns("old_v" -> jsonBigint))
            assert(stmts(6) \ "select_list" === typedColumns("old_t" -> jsonInt))
            assert(stmts.last \ "select_list" === typedColumns("replaced" -> jsonBoolean))
          }
          // A supplied schema is not proof of a view. Only the backing catalog, if it has this
          // identity, distinguishes an actual view from a table or an otherwise absent object.
          val absent = s"$cat.ns.absent"
          val supplied = Seq(realView, realTable, absent).map { id =>
            s"named_struct('name','$id','schema','supplied_col STRING')"
          }.mkString("array(", ",", ")")
          val results = evalCall(
            s"""SELECT parse_sql('CREATE VIEW IF NOT EXISTS $realView (a, b) AS SELECT 1 AS a;
               | CREATE VIEW IF NOT EXISTS $realTable (a, b) AS SELECT 1 AS a;
               | CREATE VIEW IF NOT EXISTS $absent (a, b) AS SELECT 1 AS a;
               | CREATE VIEW IF NOT EXISTS $absent (a) AS SELECT 1 AS a;
               | SELECT * FROM $absent;
               | CREATE OR REPLACE VIEW $realTable AS SELECT 1 AS a;
               | SELECT * FROM $realTable;
               | CREATE OR REPLACE VIEW $absent AS SELECT true AS replaced;
               | SELECT * FROM $absent', 'ANALYZE', relations => $supplied)""".stripMargin)
          assert(results.map(errorClass) === List(JNothing, mismatch, mismatch, JNothing, JNothing,
            wrongKind, JNothing, JNothing, JNothing), results)
          assert(results(4) \ "select_list" === typedColumns("supplied_col" -> jsonString))
          assert(results(6) \ "select_list" === typedColumns("supplied_col" -> jsonString))
          assert(results.last \ "select_list" === typedColumns("replaced" -> jsonBoolean))
          assert(!spark.catalog.tableExists(absent))
          assert(spark.table(realView).columns.toList === List("old_v"))
          assert(spark.table(realTable).columns.toList === List("old_t"))
        }
      }
    }
  }

  test("ANALYZE distinguishes an empty query schema from an uninferred schema in dynamic SQL") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val results = evalBatch(
        """CREATE TEMP VIEW parse_sql_empty AS SELECT * EXCEPT (id) FROM VALUES (1) AS t(id);
          |SELECT count(*) AS n FROM parse_sql_empty;
          |EXECUTE IMMEDIATE 'SELECT count(*) AS n FROM parse_sql_empty';
          |CREATE OR REPLACE TEMP VIEW parse_sql_empty USING parquet;
          |EXECUTE IMMEDIATE 'CREATE TEMP VIEW nested_view AS SELECT * FROM parse_sql_empty';
          |SELECT count(*) AS n FROM parse_sql_empty""".stripMargin)
      assert(results.head \ "analyze_success" === JBool(true), results)
      assert(results.head \ "select_list" === JNothing)
      assert(results(1) \ "select_list" === typedColumns("n" -> jsonBigint), results)
      assert(results(2) \ "select_list" === typedColumns("n" -> jsonBigint), results)
      assert(results(3) \ "analyze_success" === JBool(true))
      assert(results.drop(4).map(errorClass) === List.fill(2)(JString("UNABLE_TO_INFER_SCHEMA")))
      assert(!spark.catalog.tableExists("parse_sql_empty"))
      assert(!spark.catalog.tableExists("nested_view"))
    }
  }

  test("ANALYZE an unknown carried schema does not change a stored view definition") {
    Seq("false", "true").foreach { storePlan =>
      withSQLConf(
          SQLConf.PARSE_SQL_ENABLED.key -> "true",
          SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storePlan) {
        withTempView("parse_sql_real_base", "parse_sql_stored") {
          sql("CREATE TEMP VIEW parse_sql_real_base AS SELECT true AS b")
          sql("CREATE TEMP VIEW parse_sql_stored AS SELECT b FROM parse_sql_real_base")
          val results = evalBatch(
            """CREATE OR REPLACE TEMP VIEW parse_sql_real_base USING parquet;
              |SELECT * FROM parse_sql_stored;
              |SELECT * FROM parse_sql_real_base""".stripMargin)
          assert(results(1) \ "select_list" === typedColumns("b" -> jsonBoolean), results)
          assert(errorClass(results(2)) === JString("UNABLE_TO_INFER_SCHEMA"))
          checkAnswer(sql("SELECT b FROM parse_sql_real_base"), Row(true))
        }
      }
    }
  }

  test("ANALYZE enforces CREATE, IF NOT EXISTS and REPLACE for table stand-ins") {
    val cat = "parse_sql_conflict_cat"
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
        s"spark.sql.catalog.$cat" -> classOf[InMemoryCatalog].getName) {
      val v2 = s"$cat.ns.created"
      Seq("parse_sql_conflict_t", v2).foreach { t =>
        val results = evalBatch(
          s"""CREATE TABLE $t (old_col INT) USING parquet;
             |CREATE TABLE $t USING parquet AS SELECT 2 AS wrong_col;
             |CREATE TABLE IF NOT EXISTS $t USING parquet AS SELECT 2 AS ignored_col;
             |SELECT * FROM $t""".stripMargin)
        assert(errorClass(results(1)) === JString("TABLE_OR_VIEW_ALREADY_EXISTS"), results)
        assert(results(2) \ "analyze_success" === JBool(true))
        assert(results(3) \ "select_list" === typedColumns("old_col" -> jsonInt))
        assert(!spark.catalog.tableExists(t))
      }
      val results = evalBatch(
        s"""REPLACE TABLE $v2 (x INT) USING parquet;
           |CREATE OR REPLACE TABLE $v2 (x BIGINT) USING parquet;
           |SELECT * FROM $v2;
           |REPLACE TABLE $v2 (z STRING) USING parquet;
           |SELECT * FROM $v2;
           |REPLACE TABLE $v2 USING parquet AS SELECT true AS y;
           |SELECT * FROM $v2""".stripMargin)
      assert(errorClass(results.head) === JString("TABLE_OR_VIEW_NOT_FOUND"), results)
      assert(results(2) \ "select_list" === typedColumns("x" -> jsonBigint))
      assert(results(4) \ "select_list" === typedColumns("z" -> jsonString))
      assert(results(6) \ "select_list" === typedColumns("y" -> jsonBoolean))
      assert(!spark.catalog.tableExists(v2))
    }
  }

  test("ANALYZE carries CHAR and VARCHAR schemas under the call's schema") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false") {
      withDatabase("parse_sql_carry_db") {
        sql("CREATE DATABASE parse_sql_carry_db")
        for (standard <- Seq("false", "true")) {
          withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard) {
            val results = evalCall(
              """SELECT parse_sql(
                | 'CREATE TABLE t (c CHAR(3), v VARCHAR(8)) USING parquet;
                |  INSERT INTO t VALUES (''a'', ''b'');
                |  CREATE VIEW v (x, y) AS SELECT c, v FROM t;
                |  SELECT * FROM v',
                | 'ANALYZE', `current_schema` => 'parse_sql_carry_db')""".stripMargin)
            assert(results.forall(_ \ "analyze_success" == JBool(true)), results)
            assert(results.last \ "source_table_references" ===
              JArray(List(ref("spark_catalog", "parse_sql_carry_db", "v"))))
            assert(results.last \ "select_list" === typedColumns(
              "x" -> JObject("name" -> JString("char"), "length" -> JInt(3)),
              "y" -> JObject("name" -> JString("varchar"), "length" -> JInt(8))))
          }
        }
        assert(!spark.catalog.tableExists("parse_sql_carry_db.t"))
        assert(!spark.catalog.tableExists("parse_sql_carry_db.v"))
      }
    }
  }

  test("ANALYZE carries CREATE LIKE from catalog sources; ALTER does not change stand-ins") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_like_src") {
        sql("CREATE TABLE parse_sql_like_src (real_col STRING) USING parquet")
        val results = evalCall(
          """SELECT parse_sql(
            | 'CREATE TABLE parse_sql_copy LIKE parse_sql_like_src;
            |  ALTER TABLE parse_sql_copy ADD COLUMN extra INT;
            |  CREATE TABLE parse_sql_copy2 LIKE parse_sql_copy;
            |  SELECT * FROM parse_sql_copy',
            | 'ANALYZE', relations => array(named_struct(
            |   'name', 'parse_sql_like_src', 'schema', 'supplied_col INT')))""".stripMargin)
        assert(results.map(_ \ "analyze_success") ===
          List(JBool(true), JBool(false), JBool(false), JBool(true)), results)
        assert(results.last \ "select_list" === typedColumns("real_col" -> jsonString))
        assert(!spark.catalog.tableExists("parse_sql_copy"))
        assert(!spark.catalog.tableExists("parse_sql_copy2"))
      }
    }
  }

  test("ANALYZE carries CTAS query output and catalog-specific nullability") {
    val preserve = "parse_sql_preserve_nullability"
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
        s"spark.sql.catalog.$preserve" -> classOf[ReserveSchemaNullabilityCatalog].getName) {
      Seq(("parse_sql_v1_ctas", true), (s"$preserve.ns.t", false)).foreach {
        case (name, nullable) =>
          val results = evalBatch(
            s"""CREATE TABLE $name USING parquet AS
               |  SELECT array(1) AS a, map(1, 2) AS m, struct(1 AS v) AS s
               |  FROM VALUES (0) AS source(not_projected);
               |SELECT * FROM $name""".stripMargin)
          assert(results.forall(_ \ "analyze_success" == JBool(true)), results)
          val cols = (results.last \ "select_list").children
          assert(cols.map(_ \ "name") === List(ref("a"), ref("m"), ref("s")))
          assert(cols(0) \ "type" \ "element_nullable" === JBool(nullable))
          assert(cols(1) \ "type" \ "value_nullable" === JBool(nullable))
          assert((cols(2) \ "type" \ "fields")(0) \ "nullable" === JBool(nullable))
      }
    }
  }

  test("ANALYZE carries CTAS and view schemas without reloading their query sources") {
    val cat = "parse_sql_loads"
    val base = s"$cat.ns.base"
    val view = s"$cat.ns.source_view"
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
        s"spark.sql.catalog.$cat" -> classOf[V2InMemoryRelationCatalog].getName) {
      val catalog = spark.sessionState.catalogManager.catalog(cat)
        .asInstanceOf[V2InMemoryRelationCatalog]
      // Recording a new target checks whether it already exists. Count only query sources.
      val sources = Set("source_view", "base")
      def sourceLoads: Seq[String] = catalog.loadRelationCalls.map(_.name()).filter(sources).sorted
      withTable(base) {
        withView(view) {
          sql(s"CREATE TABLE $base (id BIGINT) USING parquet")
          sql(s"CREATE VIEW $view AS SELECT id FROM $base")
          for {
            target <- Seq("parse_sql_carried", s"$cat.ns.carried")
            create <- Seq(s"CREATE TABLE $target USING parquet", s"CREATE VIEW $target")
          } {
            val ddl = s"$create AS SELECT id AS carried FROM $view"
            val state = spark.sessionState
            catalog.resetLoadRelationCalls()
            state.executePlan(state.sqlParser.parsePlan(ddl), CommandExecutionMode.SKIP).analyzed
            val expected = sourceLoads
            assert(expected.toSet === sources, ddl)

            catalog.resetLoadRelationCalls()
            val List(created, read) = evalBatch(s"$ddl; SELECT * FROM $target")
            assert(created \ "analyze_success" === JBool(true), created)
            assert(created \ "source_table_references" ===
              JArray(List(ref(cat, "ns", "source_view"))))
            assert(read \ "select_list" === typedColumns("carried" -> jsonBigint), read)
            assert(sourceLoads === expected, ddl)
          }
        }
      }
    }
  }

  test("ANALYZE does not run CALL, directly or through EXECUTE IMMEDIATE") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      spark.conf.set("spark.sql.catalog.parse_sql_cat", classOf[InMemoryCatalog].getName)
      try {
        val catalog = spark.sessionState.catalogManager.catalog("parse_sql_cat")
          .asInstanceOf[InMemoryCatalog]
        catalog.createProcedure(
          Identifier.of(Array("ns"), "record"), ParseSqlAnalyzeSuite.UnboundRecord)
        ParseSqlAnalyzeSuite.calls.set(0)
        val results = evalBatch(
          """CALL parse_sql_cat.ns.record(1);
            |EXECUTE IMMEDIATE 'CALL parse_sql_cat.ns.record(2)'""".stripMargin)
        assert(results.map(_ \ "parse_success") === List(JBool(true), JBool(true)))
        assert(results.map(_ \ "analyze_success") === List(JBool(true), JBool(true)))
        assert(ParseSqlAnalyzeSuite.calls.get === 0)
        sql("CALL parse_sql_cat.ns.record(3)").collect()
        assert(ParseSqlAnalyzeSuite.calls.get === 1)
      } finally {
        spark.sessionState.catalogManager.reset()
        spark.sessionState.conf.unsetConf("spark.sql.catalog.parse_sql_cat")
      }
    }
  }

  test("ANALYZE inside a SQL script does not see the script's locals") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val json = spark.sql(
        """BEGIN
          |  DECLARE parse_sql_outer INT DEFAULT 5;
          |  SELECT parse_sql('SELECT parse_sql_outer AS x', 'ANALYZE');
          |END""".stripMargin).head().getString(0)
      val statement = parse(json) match {
        case JArray(List(value: JObject)) => value
        case other => fail(s"expected one statement object, got: $other")
      }
      assert(statement \ "analyze_success" === JBool(false))
      val cls = (statement \ "error" \ "errorClass").asInstanceOf[JString].s
      assert(cls === "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION" ||
        cls === "UNRESOLVED_COLUMN.WITH_SUGGESTION" ||
        cls.startsWith("UNRESOLVED_COLUMN"))
    }
  }

  test("ANALYZE requires constant arguments; PARSE does not") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val query = "SELECT parse_sql(c, '%s') FROM VALUES ('SELECT 1') AS t(c)"
      val e = intercept[AnalysisException](spark.sql(query.format("ANALYZE")).collect())
      assert(e.getCondition === "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT")
      assert(spark.sql(query.format("PARSE")).collect().length === 1)
      val modeCol = intercept[AnalysisException](
        spark.sql("SELECT parse_sql(c, m) FROM VALUES ('SELECT 1', 'PARSE') AS t(c, m)")
          .collect())
      assert(modeCol.getCondition === "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT")
    }
  }

  test("ANALYZE rejects an argument that does not fold, such as a UDF over literals") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      spark.udf.register("parse_sql_identity", (s: String) => s)
      try {
        for (arg <- Seq("parse_sql_identity('SELECT 1')", "(SELECT 'SELECT 1')")) {
          val e = intercept[AnalysisException](
            spark.sql(s"SELECT parse_sql($arg, 'ANALYZE')").collect())
          assert(e.getCondition === "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT", arg)
        }
        val folded = evalCall(
          "SELECT parse_sql('SELECT 1 AS a', 'ANALYZE', NULL, " +
            "concat(current_schema(), ''))")
        assert(folded.head \ "analyze_success" === JBool(true), folded)
      } finally {
        spark.sessionState.catalog.dropTempFunction("parse_sql_identity", ignoreIfNotExists = true)
      }
    }
  }

  test("ANALYZE does not execute SQL scripts") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_script_t", "parse_sql_script_u") {
        sql("CREATE TABLE parse_sql_script_t (a INT) USING parquet")
        sql("CREATE TABLE parse_sql_script_u (a INT) USING parquet")
        val schema = spark.sql("SELECT current_schema()").head().getString(0)
        val j = evalStatement(
          """BEGIN
            |  INSERT INTO parse_sql_script_t VALUES (1);
            |  DROP TABLE parse_sql_script_u;
            |END""".stripMargin)
        assert(j \ "parse_success" === JBool(true))
        assert(j \ "analyze_success" === JBool(true))
        assert(spark.table("parse_sql_script_t").count() === 0)
        assert(spark.catalog.tableExists("parse_sql_script_u"))
        assert(spark.sql("SELECT current_schema()").head().getString(0) === schema)
      }
    }
  }

  test("ANALYZE does not execute a SQL script wrapped in named parameter markers") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_wrap_t", "parse_sql_wrap_u") {
        sql("CREATE TABLE parse_sql_wrap_t (a INT) USING parquet")
        sql("CREATE TABLE parse_sql_wrap_u (a INT) USING parquet")
        val json = spark.sql(
          """SELECT parse_sql(
            |  'BEGIN
            |  INSERT INTO parse_sql_wrap_t VALUES (:p);
            |  DROP TABLE parse_sql_wrap_u;
            |END',
            |  'ANALYZE',
            |  parameter_markers => array(named_struct('name', 'p', 'type', 'INT')))
            |""".stripMargin).head().getString(0)
        val j = parse(json) match {
          case JArray(List(value: JObject)) => value
          case other => fail(s"expected one statement object, got: $other")
        }
        assert(j \ "parse_success" === JBool(true))
        assert(j \ "analyze_success" === JBool(true))
        assert(spark.table("parse_sql_wrap_t").count() === 0)
        assert(spark.catalog.tableExists("parse_sql_wrap_u"))
      }
    }
  }

  test("ANALYZE overlays match session and catalog names under case-sensitive analysis") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "true") {
      withTable("parse_sql_cs_t") {
        sql("CREATE TABLE parse_sql_cs_t (a INT) USING parquet")
        withTempView("parse_sql_cs_v") {
          sql("CREATE TEMP VIEW parse_sql_cs_v AS SELECT 1 AS a")
          val sessionJson = spark.sql(
            """SELECT parse_sql(
              |  'SELECT a FROM SYSTEM.SESSION.parse_sql_cs_v',
              |  'ANALYZE',
              |  relations => array(named_struct(
              |    'name', 'system.session.parse_sql_cs_v',
              |    'schema', 'a STRING')))
              |""".stripMargin).head().getString(0)
          val sessionHit = parse(sessionJson) match {
            case JArray(List(value: JObject)) => value
            case other => fail(s"expected one statement object, got: $other")
          }
          assert(sessionHit \ "analyze_success" === JBool(true))
          assert(sessionHit \ "select_list" === JArray(List(
            JObject("name" -> JArray(List(JString("a"))), "type" -> jsonString))))

          val catalogJson = spark.sql(
            """SELECT parse_sql(
              |  'SELECT a FROM spark_catalog.default.parse_sql_cs_t',
              |  'ANALYZE',
              |  relations => array(named_struct(
              |    'name', 'SPARK_CATALOG.default.parse_sql_cs_t',
              |    'schema', 'a STRING')))
              |""".stripMargin).head().getString(0)
          val catalogHit = parse(catalogJson) match {
            case JArray(List(value: JObject)) => value
            case other => fail(s"expected one statement object, got: $other")
          }
          assert(catalogHit \ "analyze_success" === JBool(true))
          assert(catalogHit \ "select_list" === JArray(List(
            JObject("name" -> JArray(List(JString("a"))), "type" -> jsonString))))
        }
      }
    }
  }

  test("ANALYZE matches temp view prefixes without folding case-sensitive object names") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true", SQLConf.CASE_SENSITIVE.key -> "true") {
      val global = spark.sharedState.globalTempDB.toUpperCase(Locale.ROOT)
      val reads =
        s"""SELECT * FROM SYSTEM.SESSION.Mixed;
           |SELECT * FROM $global.Mixed;
           |SELECT * FROM SYSTEM.SESSION.mixed;
           |SELECT * FROM $global.mixed""".stripMargin
      val supplied = evalCall(
        s"""SELECT parse_sql('$reads', 'ANALYZE', relations => array(
           |  named_struct('name', 'session.Mixed', 'schema', 's INT'),
           |  named_struct('name', '$global.Mixed', 'schema', 'g BIGINT')))""".stripMargin)
      val carried = evalBatch(
        s"""CREATE TEMP VIEW Mixed AS SELECT 1 AS s;
           |CREATE GLOBAL TEMP VIEW Mixed AS SELECT 1L AS g;
           |$reads""".stripMargin)
      assert(carried.take(2).forall(_ \ "analyze_success" == JBool(true)), carried)
      for (result <- Seq(supplied, carried.drop(2))) {
        assert(result.head \ "select_list" === typedColumns("s" -> jsonInt))
        assert(result(1) \ "select_list" === typedColumns("g" -> jsonBigint))
        assert(result.drop(2).map(errorClass) === List.fill(2)(JString("TABLE_OR_VIEW_NOT_FOUND")))
      }
    }
  }

  test("ANALYZE qualifies created temp views, table-valued builtins and temp functions") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTempView("parse_sql_q_v") {
        sql("CREATE TEMPORARY FUNCTION parse_sql_q_f(x INT) RETURNS INT RETURN x + 1")
        sql("CREATE TEMPORARY FUNCTION abs(x INT) RETURNS INT RETURN x + 100")
        try {
          val created = evalStatement("CREATE TEMP VIEW parse_sql_q_v AS SELECT 1 AS a")
          assert(created \ "analyze_success" === JBool(true))
          assert(created \ "target_table_references" === JArray(List(
            ref("system", "session", "parse_sql_q_v"))))

          val tvf = evalStatement("SELECT * FROM range(3)")
          assert(tvf \ "function_references" === JArray(List(
            ref("system", "builtin", "range"))))

          val tempFn = evalStatement("SELECT parse_sql_q_f(1) AS y")
          assert(tempFn \ "function_references" === JArray(List(
            ref("system", "session", "parse_sql_q_f"))))

          // Under the default function resolution order a builtin wins over a temp function.
          val shadowed = evalStatement("SELECT abs(-1) AS z")
          assert(shadowed \ "function_references" === JArray(List(
            ref("system", "builtin", "abs"))))
        } finally {
          sql("DROP TEMPORARY FUNCTION IF EXISTS parse_sql_q_f")
          sql("DROP TEMPORARY FUNCTION IF EXISTS abs")
        }
      }
    }
  }

  test("ANALYZE current_path leaves the invoker's SET PATH unchanged") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "true") {
      sql("SET PATH = spark_catalog.default, system.builtin")
      try {
        val before = spark.sql("SELECT current_path()").head().getString(0)
        val json = spark.sql(
          """SELECT parse_sql(
            |  'SELECT 1 AS a',
            |  'ANALYZE',
            |  current_path => 'system.builtin, spark_catalog.default')""".stripMargin)
          .head().getString(0)
        val analyzed = parse(json) match {
          case JArray(List(value: JObject)) => value
          case other => fail(s"expected one statement object, got: $other")
        }
        assert(analyzed \ "analyze_success" === JBool(true), json)
        assert(spark.sql("SELECT current_path()").head().getString(0) === before)
      } finally {
        sql("SET PATH = DEFAULT_PATH")
      }
    }
  }

  test("ANALYZE unqualified session variables follow the SQL path") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "true") {
      sql("SET PATH = spark_catalog.default, system.builtin")
      try {
        val missedJson = spark.sql(
          """SELECT parse_sql(
            |  'SELECT v AS x',
            |  'ANALYZE',
            |  current_path => 'spark_catalog.default, system.builtin',
            |  variables => array(named_struct(
            |    'name', 'system.session.v',
            |    'type', 'INT')))
            |""".stripMargin).head().getString(0)
        val miss = parse(missedJson) match {
          case JArray(List(value: JObject)) => value
          case other => fail(s"expected one statement object, got: $other")
        }
        assert(miss \ "analyze_success" === JBool(false))

        val hitJson = spark.sql(
          """SELECT parse_sql(
            |  'SELECT v AS x',
            |  'ANALYZE',
            |  current_path => 'system.session, spark_catalog.default, system.builtin',
            |  variables => array(named_struct(
            |    'name', 'system.session.v',
            |    'type', 'INT')))
            |""".stripMargin).head().getString(0)
        val hit = parse(hitJson) match {
          case JArray(List(value: JObject)) => value
          case other => fail(s"expected one statement object, got: $other")
        }
        assert(hit \ "analyze_success" === JBool(true))
        assert(hit \ "select_list" === JArray(List(
          JObject("name" -> JArray(List(JString("x"))), "type" -> jsonInt))))
      } finally {
        sql("SET PATH = DEFAULT_PATH")
      }
    }
  }

  test("ANALYZE current_path does not change the path feature or the invoker's path") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val pathEnabled = spark.conf.get(SQLConf.PATH_ENABLED.key)
      val before = spark.sql("SELECT current_path()").head().getString(0)
      val json = spark.sql(
        """SELECT parse_sql(
          |  'SELECT abs(-1) AS x',
          |  'ANALYZE',
          |  current_path => 'system.builtin')""".stripMargin).head().getString(0)
      val analyzed = parse(json) match {
        case JArray(List(value: JObject)) => value
        case other => fail(s"expected one statement object, got: $other")
      }
      assert(analyzed \ "analyze_success" === JBool(true))
      assert(spark.conf.get(SQLConf.PATH_ENABLED.key) === pathEnabled)
      assert(spark.sql("SELECT current_path()").head().getString(0) === before)
    }
  }

  test("ANALYZE errors on a bound parameter marker do not report the outer parse_sql call") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val json = spark.sql(
        """SELECT parse_sql('SELECT * FROM range(10) LIMIT :n', 'ANALYZE',
          |  parameter_markers => array(named_struct('name', 'n', 'type', 'INT')))""".stripMargin)
        .head().getString(0)
      val analyzed = parse(json) match {
        case JArray(List(value: JObject)) => value
        case other => fail(s"expected one statement object, got: $other")
      }
      assert(analyzed \ "analyze_success" === JBool(false), json)
      assert(analyzed \ "error" \ "errorClass" ===
        JString("INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL"), json)
      // The context must not be the outer parse_sql(...) call text.
      assert((analyzed \ "error" \ "queryContext").children.isEmpty, json)
    }
  }

  test("ANALYZE DDL does not see caller-supplied relations and keeps later statements") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val json = spark.sql(
        """SELECT parse_sql(
          |  'ALTER TABLE parse_sql_ddl_missing RENAME COLUMN a TO b;
          |   SELECT a FROM parse_sql_ddl_missing',
          |  'ANALYZE',
          |  relations => array(named_struct('name', 'parse_sql_ddl_missing', 'schema', 'a INT')))
          |""".stripMargin).head().getString(0)
      val statements = parse(json) match {
        case JArray(values) => values.map(_.asInstanceOf[JObject])
        case other => fail(s"expected a statement array, got: $other")
      }
      assert(statements.length === 2)
      assert(statements(0) \ "parse_success" === JBool(true))
      assert(statements(0) \ "analyze_success" === JBool(false))
      assert(errorClass(statements(0)) === JString("TABLE_OR_VIEW_NOT_FOUND"))
      assert(statements(1) \ "analyze_success" === JBool(true))
    }
  }

  test("ANALYZE DDL on a real table is not replaced by a same-named supplied relation") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_ddl_t") {
        sql("CREATE TABLE parse_sql_ddl_t (a INT) USING parquet")
        val json = spark.sql(
          """SELECT parse_sql(
            |  'ALTER TABLE parse_sql_ddl_t ADD COLUMN b INT',
            |  'ANALYZE',
            |  relations => array(named_struct('name', 'parse_sql_ddl_t', 'schema', 'a STRING')))
            |""".stripMargin).head().getString(0)
        val analyzed = parse(json) match {
          case JArray(List(value: JObject)) => value
          case other => fail(s"expected one statement object, got: $other")
        }
        assert(analyzed \ "analyze_success" === JBool(true), json)
        // The catalog table is the target, not the supplied relation.
        assert(analyzed \ "target_table_references" ===
          JArray(List(JArray(List(
            JString("spark_catalog"), JString("default"), JString("parse_sql_ddl_t"))))), json)
        // ANALYZE does not run the statement.
        assert(spark.table("parse_sql_ddl_t").columns.toSeq === Seq("a"))
      }
    }
  }

  test("ANALYZE reports range as system.builtin and de-duplicates count") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_dedup_t") {
        sql("CREATE TABLE parse_sql_dedup_t (a INT, b INT) USING parquet")
        val rangeStmt = evalStatement("SELECT * FROM range(3)")
        assert(rangeStmt \ "analyze_success" === JBool(true))
        assert(rangeStmt \ "function_references" === JArray(List(
          ref("system", "builtin", "range"))))
        val counts = evalStatement(
          "SELECT count(a), COUNT(b) FROM parse_sql_dedup_t")
        assert(counts \ "analyze_success" === JBool(true))
        assert(counts \ "function_references" === JArray(List(
          ref("system", "builtin", "count"))))
      }
    }
  }

  test("ANALYZE qualifies DDL targets by statement kind") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val tempView = evalStatement("CREATE TEMPORARY VIEW parse_sql_ddl_v AS SELECT 1 AS a")
      assert(tempView \ "analyze_success" === JBool(true))
      assert(tempView \ "target_table_references" === JArray(List(
        ref("system", "session", "parse_sql_ddl_v"))))
      assert(!spark.catalog.tableExists("parse_sql_ddl_v"))
      withTempView("parse_sql_ddl_t") {
        sql("CREATE TEMP VIEW parse_sql_ddl_t AS SELECT 1 AS a")
        val table = evalStatement("CREATE TABLE parse_sql_ddl_t (a INT) USING parquet")
        assert(table \ "analyze_success" === JBool(true))
        assert(table \ "target_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_ddl_t"))))
      }
    }
  }

  test("ANALYZE keeps DDL target and source identities in batches and scripts") {
    val cat = "parse_sql_ddl_cat"
    val name = "parse_sql_like_name"
    val table = ref("spark_catalog", "default", name)
    val local = ref("system", "session", "v")
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
        s"spark.sql.catalog.$cat" -> classOf[InMemoryCatalog].getName) {
      withTempView(name) {
        sql(s"CREATE TEMP VIEW $name AS SELECT 1L AS x")
        val global = spark.sharedState.globalTempDB
        val body =
          s"""CREATE TABLE $name LIKE $name;
             |SELECT * FROM default.$name;
             |CREATE TEMP VIEW v AS SELECT 1 AS a;
             |SELECT * FROM v;
             |CREATE GLOBAL TEMP VIEW v AS SELECT 1;
             |CREATE TEMP VIEW u (a INT) USING parquet;
             |CREATE TABLE t USING parquet AS SELECT 1 AS a;
             |CREATE OR REPLACE TABLE $cat.ns.t USING parquet AS SELECT 2 AS a;
             |CREATE VIEW p AS SELECT 3 AS a""".stripMargin
        val targets = List(table, local, ref("spark_catalog", global, "v"),
          ref("system", "session", "u"), ref("spark_catalog", "default", "t"),
          ref(cat, "ns", "t"), ref("spark_catalog", "default", "p"))
        val script = evalStatement(s"BEGIN $body; END")
        assert(script \ "target_table_references" === JArray(targets), script)
        Seq(evalBatch(body), nested(script)).foreach { stmts =>
          assert(stmts.forall(_ \ "analyze_success" == JBool(true)), stmts)
          assert(stmts.flatMap(s => (s \ "target_table_references").children) === targets)
          assert(stmts.head \ "source_table_references" === JArray(List(
            ref("system", "session", name))))
          assert(stmts(1) \ "source_table_references" === JArray(List(table)))
          assert(stmts(1) \ "select_list" === typedColumns("x" -> jsonBigint))
          assert(stmts(3) \ "source_table_references" === JArray(List(local)))
        }
        val failed = evalStatement(s"CREATE TABLE $name LIKE parse_sql_missing_source")
        assert(failed \ "analyze_success" === JBool(false))
        assert(failed \ "target_table_references" === JArray(List(table)))
      }
    }
  }

  test("ANALYZE read and INSERT identities follow the path across temp view collisions") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> "false",
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      val name = "parse_sql_path_collision"
      withTable(s"default.$name") {
        sql(s"CREATE TABLE default.$name (a INT) USING parquet")
        withTempView(name) {
          sql(s"CREATE TEMP VIEW $name AS SELECT 1L AS b")
          val table = ref("spark_catalog", "default", name)
          val view = ref("system", "session", name)
          Seq(
            ("spark_catalog.default, system.builtin", table),
            ("spark_catalog.default, system.session, system.builtin", table),
            ("system.session, spark_catalog.default, system.builtin", view)
          ).foreach { case (path, id) =>
            val stmts = evalCall(s"SELECT parse_sql('SELECT * FROM $name; " +
              s"SELECT missing_col FROM $name; INSERT INTO $name VALUES (1); " +
              s"CREATE TABLE dst LIKE $name; SELECT * FROM dst; " +
              s"SELECT 1 FROM $name l CROSS JOIN default.$name r', 'ANALYZE', " +
              s"current_path => '$path')")
            assert(stmts.map(_ \ "analyze_success") ===
              List(true, false, id == table, true, true, true).map(JBool(_)), stmts)
            val columns =
              if (id == table) typedColumns("a" -> jsonInt) else typedColumns("b" -> jsonBigint)
            assert(stmts.head \ "select_list" === columns)
            assert(stmts.take(2).forall(_ \ "source_table_references" == JArray(List(id))), stmts)
            assert(stmts(2) \ "target_table_references" === JArray(List(id)))
            // LIKE resolves a catalog object, temp view first, irrespective of the read path.
            assert(stmts(3) \ "source_table_references" === JArray(List(view)))
            assert(stmts(4) \ "select_list" === typedColumns("b" -> jsonBigint))
            assert(stmts.last \ "source_table_references" === JArray(List(id, table).distinct))
          }
        }
      }
    }
  }

  test("ANALYZE types session-catalog CTAS query columns") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      withTable("parse_sql_ctas_t") {
        val ctas = "CREATE TABLE parse_sql_ctas_t USING parquet AS SELECT 1 AS a, 'x' AS b"
        for (j <- Seq(evalStatement(ctas), nested(evalStatement(s"BEGIN $ctas; END")).head)) {
          assert(j \ "analyze_success" === JBool(true), j)
          assert(j \ "select_list" === typedColumns("a" -> jsonInt, "b" -> jsonString))
        }
        assert(!spark.catalog.tableExists("parse_sql_ctas_t"))
      }
    }
  }

  test("ANALYZE does not execute a mixed DDL/DML batch") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_batch_t", "parse_sql_batch_u") {
        sql("CREATE TABLE parse_sql_batch_t (a INT) USING parquet")
        val results = evalBatch(
          """INSERT INTO parse_sql_batch_t VALUES (1);
            |CREATE TABLE parse_sql_batch_u (a INT) USING parquet;
            |DROP TABLE parse_sql_batch_t""".stripMargin)
        assert(results.map(_ \ "analyze_success") ===
          List(JBool(true), JBool(true), JBool(true)))
        assert(spark.table("parse_sql_batch_t").count() === 0)
        assert(!spark.catalog.tableExists("parse_sql_batch_u"))
        assert(spark.catalog.tableExists("parse_sql_batch_t"))
      }
    }
  }

  test("ANALYZE qualifies global temp views and DROP of local temp views") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withGlobalTempView("parse_sql_global_v") {
        sql("CREATE OR REPLACE GLOBAL TEMP VIEW parse_sql_global_v AS SELECT 1 AS a")
        val globalDb = spark.conf.get("spark.sql.globalTempDatabase")
        val j = evalStatement(s"SELECT a FROM $globalDb.parse_sql_global_v")
        assert(j \ "analyze_success" === JBool(true))
        assert(j \ "source_table_references" === JArray(List(
          ref("spark_catalog", globalDb, "parse_sql_global_v"))))
      }
      withTempView("parse_sql_drop_v") {
        sql("CREATE TEMP VIEW parse_sql_drop_v AS SELECT 1 AS a")
        val drop = evalStatement("DROP VIEW parse_sql_drop_v")
        assert(drop \ "analyze_success" === JBool(true))
        assert(drop \ "target_table_references" === JArray(List(
          ref("system", "session", "parse_sql_drop_v"))))
        assert(spark.catalog.tableExists("parse_sql_drop_v"))
      }
    }
  }

  test("ANALYZE types EXPLAIN and DESCRIBE QUERY inner plans") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_explain_t") {
        sql("CREATE TABLE parse_sql_explain_t (a INT) USING parquet")
        val explain = evalStatement("EXPLAIN SELECT a FROM parse_sql_explain_t")
        assert(explain \ "analyze_success" === JBool(true))
        assert(explain \ "select_list" === typedColumns("a" -> jsonInt))
        assert(explain \ "source_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_explain_t"))))
        val missing = evalStatement("EXPLAIN SELECT nope FROM missing_t")
        assert(missing \ "analyze_success" === JBool(false))
        val missingClass = (missing \ "error" \ "errorClass").asInstanceOf[JString].s
        assert(missingClass === "TABLE_OR_VIEW_NOT_FOUND")
        val nested = evalStatement("EXPLAIN EXPLAIN SELECT nope FROM missing_t")
        assert(nested \ "analyze_success" === JBool(false))
      }
      val describe = evalStatement("DESCRIBE QUERY SELECT 1 AS a")
      assert(describe \ "analyze_success" === JBool(true))
      assert(describe \ "select_list" === typedColumns("a" -> jsonInt))
    }
  }

  test("ANALYZE reports path-based datasource tables as format plus path") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        spark.range(1).write.mode("overwrite").parquet(path)
        val j = evalStatement(s"SELECT id FROM parquet.`$path`")
        assert(j \ "analyze_success" === JBool(true))
        assert(j \ "source_table_references" === JArray(List(ref("parquet", path))))
      }
    }
  }

  test("ANALYZE unknown functions stay JSON rather than INTERNAL_ERROR") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val j = evalStatement("SELECT no_such_parse_sql_fn(1)")
      assert(j \ "parse_success" === JBool(true))
      assert(j \ "analyze_success" === JBool(false))
      val cls = (j \ "error" \ "errorClass").asInstanceOf[JString].s
      assert(cls === "UNRESOLVED_ROUTINE")
    }
  }

  test("ANALYZE keeps distinct tables that share a name suffix") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE DATABASE parse_sql_zzdb")
      try {
        withTable("parse_sql_zzdb.t", "t") {
          sql("CREATE TABLE parse_sql_zzdb.t (a INT) USING parquet")
          sql("CREATE TABLE t (a INT) USING parquet")
          val join1 = evalStatement("SELECT * FROM parse_sql_zzdb.t JOIN t")
          assert(join1 \ "analyze_success" === JBool(true))
          assert(join1 \ "source_table_references" === JArray(List(
            ref("spark_catalog", "parse_sql_zzdb", "t"),
            ref("spark_catalog", "default", "t"))))
          val join2 = evalStatement("SELECT * FROM t JOIN parse_sql_zzdb.t")
          assert(join2 \ "analyze_success" === JBool(true))
          assert(join2 \ "source_table_references" === JArray(List(
            ref("spark_catalog", "default", "t"),
            ref("spark_catalog", "parse_sql_zzdb", "t"))))
          val join3 = evalStatement(
            "SELECT * FROM spark_catalog.parse_sql_zzdb.t JOIN t")
          assert(join3 \ "analyze_success" === JBool(true))
          assert(join3 \ "source_table_references" === JArray(List(
            ref("spark_catalog", "parse_sql_zzdb", "t"),
            ref("spark_catalog", "default", "t"))))
        }
      } finally {
        sql("DROP DATABASE IF EXISTS parse_sql_zzdb CASCADE")
      }
    }
  }

  test("ANALYZE persistent CTAS and CREATE VIEW ignore a same-named temp view") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTempView("parse_sql_tv") {
        sql("CREATE TEMP VIEW parse_sql_tv AS SELECT 1 AS a")
        val ctas = evalStatement(
          "CREATE TABLE parse_sql_tv USING parquet AS SELECT 1 AS a")
        assert(ctas \ "analyze_success" === JBool(true))
        assert(ctas \ "target_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_tv"))))
        val view = evalStatement("CREATE VIEW parse_sql_tv AS SELECT 1 AS a")
        assert(view \ "analyze_success" === JBool(true))
        assert(view \ "target_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_tv"))))
      }
    }
  }

  test("ANALYZE expands star select lists") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_star_t") {
        sql("CREATE TABLE parse_sql_star_t (a INT) USING parquet")
        val j = evalStatement("SELECT * FROM parse_sql_star_t")
        assert(j \ "analyze_success" === JBool(true))
        assert(j \ "select_list" === typedColumns("a" -> jsonInt))
      }
    }
  }

  test("ANALYZE keeps session-catalog write and DDL references") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_ref_s", "parse_sql_ref_t", "parse_sql_ref_u") {
        sql("CREATE TABLE parse_sql_ref_s (a INT) USING parquet")
        sql("CREATE TABLE parse_sql_ref_t (a INT) USING parquet")
        val insert = evalStatement(
          "INSERT INTO parse_sql_ref_t SELECT a FROM parse_sql_ref_s")
        assert(insert \ "analyze_success" === JBool(true))
        assert(insert \ "target_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_ref_t"))))
        assert(insert \ "source_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_ref_s"))))
        val ctas = evalStatement(
          "CREATE TABLE parse_sql_ref_u USING parquet AS SELECT a FROM parse_sql_ref_s")
        assert(ctas \ "analyze_success" === JBool(true))
        assert(ctas \ "target_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_ref_u"))))
        assert(ctas \ "source_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_ref_s"))))
        val view = evalStatement(
          "CREATE VIEW parse_sql_ref_v AS SELECT a FROM parse_sql_ref_s")
        assert(view \ "analyze_success" === JBool(true))
        assert(view \ "target_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_ref_v"))))
        assert(view \ "source_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_ref_s"))))
        assert(!spark.catalog.tableExists("parse_sql_ref_u"))
        assert(!spark.catalog.tableExists("parse_sql_ref_v"))
      }
    }
  }

  test("ANALYZE qualifies session-qualified temp view names") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTempView("parse_sql_sess_v") {
        sql("CREATE TEMP VIEW parse_sql_sess_v AS SELECT 1 AS a")
        val drop = evalStatement("DROP VIEW session.parse_sql_sess_v")
        assert(drop \ "analyze_success" === JBool(true))
        assert(drop \ "target_table_references" === JArray(List(
          ref("system", "session", "parse_sql_sess_v"))))
        val qualified = evalStatement("DROP VIEW system.session.parse_sql_sess_v")
        assert(qualified \ "analyze_success" === JBool(true))
        assert(qualified \ "target_table_references" === JArray(List(
          ref("system", "session", "parse_sql_sess_v"))))
        assert(spark.catalog.tableExists("parse_sql_sess_v"))
      }
    }
  }

  test("ANALYZE does not load a misconfigured catalog while qualifying") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      spark.conf.set("spark.sql.catalog.badcat", "com.example.Missing")
      try {
        val results = evalBatch("SELECT 1 AS a; SELECT * FROM badcat.ns.t")
        assert(results.map(_ \ "parse_success") === List(JBool(true), JBool(true)))
        assert(results.head \ "analyze_success" === JBool(true))
        assert(results(1) \ "analyze_success" === JBool(false))
      } finally {
        spark.conf.unset("spark.sql.catalog.badcat")
      }
    }
  }

  test("ANALYZE carries the temp view but not USE or changes to the session") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val schema = spark.sql("SELECT current_schema()").head().getString(0)
      sql("CREATE DATABASE IF NOT EXISTS parse_sql_iso_db")
      try {
        val results = evalBatch(
          """USE parse_sql_iso_db;
            |CREATE TEMP VIEW parse_sql_iso_v AS SELECT 1 AS a;
            |SELECT * FROM parse_sql_iso_v;
            |SELECT 1 AS a FROM missing_parse_sql_iso;
            |SELECT 1 AS ok""".stripMargin)
        assert(results.map(_ \ "analyze_success") ===
          List(JBool(true), JBool(true), JBool(true), JBool(false), JBool(true)))
        assert(results(3) \ "source_table_references" ===
          JArray(List(ref("spark_catalog", schema, "missing_parse_sql_iso"))))
        assert(spark.sql("SELECT current_schema()").head().getString(0) === schema)
        assert(!spark.catalog.tableExists("parse_sql_iso_v"))
      } finally {
        sql("DROP DATABASE IF EXISTS parse_sql_iso_db")
      }
    }
  }

  test("ANALYZE does not run EXECUTE IMMEDIATE DML") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_exec_t") {
        sql("CREATE TABLE parse_sql_exec_t (a INT) USING parquet")
        val j = evalStatement("EXECUTE IMMEDIATE 'INSERT INTO parse_sql_exec_t VALUES (1)'")
        assert(j \ "analyze_success" === JBool(true))
        assert(spark.table("parse_sql_exec_t").count() === 0)
      }
    }
  }

  test("ANALYZE still works when ConstantFolding is excluded") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
          "org.apache.spark.sql.catalyst.optimizer.ConstantFolding") {
      val j = evalStatement("SELECT 1 AS a")
      assert(j \ "analyze_success" === JBool(true))
      assert(j \ "select_list" === typedColumns("a" -> jsonInt))
      val scalar = evalCall(
        "SELECT (SELECT parse_sql('SELECT 1 AS a', 'ANALYZE'))")
      assert(scalar.head \ "analyze_success" === JBool(true))
      assert(scalar.head \ "select_list" === typedColumns("a" -> jsonInt))
    }
  }

  test("ANALYZE still works when ConstantFolding and EvaluateParseSql are excluded") {
    // EvaluateParseSql is not excludable, so this must match the test above. The rule is
    // what runs a constant ANALYZE on the driver; if it were dropped, a task would fail.
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
          ("org.apache.spark.sql.catalyst.optimizer.ConstantFolding," +
            "org.apache.spark.sql.catalyst.optimizer.EvaluateParseSql")) {
      val j = evalStatement("SELECT 1 AS a")
      assert(j \ "analyze_success" === JBool(true))
      assert(j \ "select_list" === typedColumns("a" -> jsonInt))
    }
  }

  test("PARSE keeps a failing constant in an untaken CASE branch under ANSI") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true") {
      val rows = sql(
        "SELECT CASE WHEN id > 0 THEN parse_sql(CAST(1/0 AS STRING)) END FROM range(1)")
        .collect()
      assert(rows.length === 1)
      assert(rows.head.isNullAt(0))
    }
  }

  test("ANALYZE of a failing constant in an untaken CASE branch does not fail the query") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true") {
      val rows = sql(
        "SELECT CASE WHEN id > 0 THEN parse_sql(CAST(1/0 AS STRING), 'ANALYZE') END " +
          "FROM range(1)").collect()
      assert(rows.length === 1)
      assert(rows.head.isNullAt(0))
    }
  }

  test("ANALYZE attributes a MERGE source to the table it names, not the row-level target") {
    val catalog = "parse_sql_rl"
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        s"spark.sql.catalog.$catalog" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      try {
        sql(s"CREATE NAMESPACE $catalog.prod")
        sql(s"CREATE NAMESPACE $catalog.staging")
        sql(s"CREATE TABLE $catalog.prod.t (id INT, v INT)")
        sql(s"CREATE TABLE $catalog.staging.t (id INT, v INT)")
        sql(s"USE $catalog.staging")
        val j = evalStatement(
          s"""MERGE INTO $catalog.prod.t AS tgt USING t AS src ON tgt.id = src.id
             |WHEN MATCHED THEN DELETE""".stripMargin)
        assert(j \ "analyze_success" === JBool(true))
        assert(j \ "target_table_references" === JArray(List(ref(catalog, "prod", "t"))))
        assert(j \ "source_table_references" === JArray(List(ref(catalog, "staging", "t"))))
      } finally {
        sql("USE spark_catalog.default")
        spark.sessionState.catalogManager.reset()
        spark.sessionState.conf.unsetConf(s"spark.sql.catalog.$catalog")
      }
    }
  }

  test("ANALYZE does not report a SQL table function body as the statement's source") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE DATABASE IF NOT EXISTS parse_sql_tvf_db")
      try {
        withTable("parse_sql_tvf_db.t", "t") {
          sql("CREATE TABLE parse_sql_tvf_db.t (x INT) USING parquet")
          sql("CREATE TABLE t (x INT) USING parquet")
          withUserDefinedFunction("parse_sql_tvf" -> false) {
            sql("CREATE FUNCTION parse_sql_tvf() RETURNS TABLE (x INT) " +
              "RETURN SELECT x FROM parse_sql_tvf_db.t")
            val j = evalStatement("SELECT * FROM parse_sql_tvf() JOIN t")
            assert(j \ "analyze_success" === JBool(true))
            assert(j \ "source_table_references" === JArray(List(
              ref("spark_catalog", "default", "t"))))
          }
        }
      } finally {
        sql("DROP DATABASE IF EXISTS parse_sql_tvf_db CASCADE")
      }
    }
  }

  test("ANALYZE reports the stored identity of a table named in another case") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_case_t") {
        sql("CREATE TABLE parse_sql_case_t (a INT) USING parquet")
        val j = evalStatement("SELECT a FROM PARSE_SQL_CASE_T")
        assert(j \ "analyze_success" === JBool(true))
        assert(j \ "source_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_case_t"))))
      }
    }
  }

  test("ANALYZE reports relative path-based datasource tables as format plus path") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val dir = s"parse_sql_rel_${java.util.UUID.randomUUID()}"
      try {
        spark.range(1).write.mode("overwrite").parquet(dir)
        val j = evalStatement(s"SELECT id FROM parquet.`$dir`")
        assert(j \ "analyze_success" === JBool(true))
        assert(j \ "source_table_references" === JArray(List(ref("parquet", dir))))
      } finally {
        Utils.deleteRecursively(new java.io.File(dir))
      }
    }
  }

  test("ANALYZE reports the owner of a routine that a temp function shadows") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      // The temp and persistent functions share a name, so clean up both explicitly.
      try {
        sql("CREATE FUNCTION parse_sql_ord_f() RETURNS INT RETURN 1")
        sql("CREATE TEMPORARY FUNCTION parse_sql_ord_f() RETURNS INT RETURN 2")
        val second = evalStatement("SELECT parse_sql_ord_f()")
        assert(second \ "function_references" === JArray(List(
          ref("system", "session", "parse_sql_ord_f"))))
        withSQLConf(SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "last") {
          // With `last`, the persistent function in the current schema is found first.
          val last = evalStatement("SELECT parse_sql_ord_f()")
          assert(last \ "function_references" === JArray(List(
            ref("spark_catalog", "default", "parse_sql_ord_f"))))
        }
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS parse_sql_ord_f")
        sql("DROP FUNCTION IF EXISTS parse_sql_ord_f")
      }
    }
  }

  test("ANALYZE reports the first routine owner even when it has the wrong kind") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second") {
      def check(name: String, namespace: String, scalarOwner: Boolean): Unit = {
        val scalar = evalStatement(s"SELECT $name(1)")
        val table = evalStatement(s"SELECT * FROM $name(1)")
        val owner = JArray(List(ref("system", namespace, name)))
        assert(scalar \ "function_references" === owner, scalar)
        assert(table \ "function_references" === owner, table)
        assert(scalar \ "analyze_success" === JBool(scalarOwner), scalar)
        assert(table \ "analyze_success" === JBool(!scalarOwner), table)
        if (scalarOwner) {
          assert(errorClass(table) === JString("NOT_A_TABLE_FUNCTION"))
        } else {
          assert(errorClass(scalar) === JString("NOT_A_SCALAR_FUNCTION"))
        }
      }

      try {
        sql("CREATE TEMPORARY FUNCTION range(x INT) RETURNS INT RETURN x")
        sql("CREATE TEMPORARY FUNCTION abs(x INT) RETURNS TABLE(v INT) RETURN SELECT x")
        check("range", "builtin", scalarOwner = false)
        check("abs", "builtin", scalarOwner = true)
        withSQLConf(SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "first") {
          check("range", "session", scalarOwner = true)
          check("abs", "session", scalarOwner = false)
        }
        val parsed = evalStatement("SELECT range(1) FROM range(1)", "PARSE")
        assert(parsed \ "function_references" === JArray(List(ref("range"))))
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS range")
        sql("DROP TEMPORARY FUNCTION IF EXISTS abs")
      }
    }
  }

  test("ANALYZE reports the selected owner of two-part builtin names") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.PERSISTENT_CATALOG_FIRST.key -> "true") {
      withDatabase("builtin") {
        sql("CREATE DATABASE builtin")
        sql("CREATE FUNCTION builtin.abs(x INT) RETURNS INT RETURN x")
        sql("CREATE FUNCTION builtin.range(x INT) RETURNS TABLE(id INT) RETURN SELECT x")
        for (persistentFirst <- Seq(true, false)) {
          withSQLConf(SQLConf.PERSISTENT_CATALOG_FIRST.key -> persistentFirst.toString) {
            val catalog = if (persistentFirst) "spark_catalog" else "system"
            val result = evalStatement("SELECT builtin.abs(id) FROM builtin.range(1)")
            assert(result \ "analyze_success" === JBool(true), result)
            assert(result \ "function_references" === JArray(List(
              ref(catalog, "builtin", "abs"), ref(catalog, "builtin", "range"))))
          }
        }
      }
    }
  }

  test("ANALYZE keeps scalar and table references distinct across a catalog without TVFs") {
    val cat = "parse_sql_routine_cat"
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        s"spark.sql.catalog.$cat" -> classOf[InMemoryCatalog].getName) {
      val result = evalCall(
        "SELECT parse_sql('SELECT abs(1) FROM abs(1)', 'ANALYZE', " +
          s"current_path => '$cat.ns, system.builtin')").head
      // The scalar probe can continue after a miss; the TVF probe stops at the first catalog.
      assert(errorClass(result) === JString("MISSING_CATALOG_ABILITY.TABLE_VALUED_FUNCTIONS"))
      assert(result \ "function_references" === JArray(List(
        ref("system", "builtin", "abs"), ref("abs"))))
    }
  }

  test("ANALYZE reports statement-relative code points for an error after an emoji") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      // The emoji is one code point, so `nope` starts at code point 13 (1-based).
      val emoji = new String(Character.toChars(0x1F600))
      val j = evalStatement(s"SELECT '$emoji', nope")
      assert(j \ "analyze_success" === JBool(false))
      val context = (j \ "error" \ "queryContext")(0)
      assert(context \ "startIndex" === JInt(13))
      assert(context \ "stopIndex" === JInt(16))
      assert(context \ "fragment" === JString("nope"))
    }
  }

  test("ANALYZE reports CHAR and VARCHAR lengths in select_list") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_cv") {
        sql("CREATE TABLE parse_sql_cv (c CHAR(3), v VARCHAR(10)) USING parquet")
        val j = evalStatement("SELECT c, v FROM parse_sql_cv")
        assert(j \ "select_list" === JArray(List(
          JObject("name" -> ref("c"),
            "type" -> JObject("name" -> JString("char"), "length" -> JInt(3))),
          JObject("name" -> ref("v"),
            "type" -> JObject("name" -> JString("varchar"), "length" -> JInt(10))))))
      }
    }
  }

  test("ANALYZE of DSv2 writes reports written columns, not rewrite or command columns") {
    val catalog = "parse_sql_rl2"
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        s"spark.sql.catalog.$catalog" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      try {
        sql(s"CREATE NAMESPACE $catalog.ns")
        sql(s"CREATE TABLE $catalog.ns.rl (id INT, v INT)")
        sql(s"CREATE TABLE $catalog.ns.src (id INT, v INT)")
        val dmlStatements = Seq(
          s"DELETE FROM $catalog.ns.rl WHERE id = 1",
          // The table is truncatable, so this DELETE stays DeleteFromTable instead of a rewrite.
          s"DELETE FROM $catalog.ns.rl",
          s"UPDATE $catalog.ns.rl SET v = 2 WHERE id = 1",
          s"MERGE INTO $catalog.ns.rl AS t USING $catalog.ns.src AS s ON t.id = s.id " +
            "WHEN MATCHED THEN DELETE",
          // An insert-only MERGE becomes InsertOnlyMerge instead of a row-level rewrite.
          s"MERGE INTO $catalog.ns.rl AS t USING $catalog.ns.src AS s ON t.id = s.id " +
            "WHEN NOT MATCHED THEN INSERT *")
        dmlStatements.foreach { statement =>
          val j = evalStatement(statement)
          assert(j \ "analyze_success" === JBool(true), statement)
          assert(j \ "target_table_references" === JArray(List(ref(catalog, "ns", "rl"))))
          assert(j \ "select_list" === JNothing, statement)
        }
        val writeStatements = Seq(
          s"INSERT INTO $catalog.ns.rl SELECT 1 AS id, 2 AS v",
          s"INSERT OVERWRITE $catalog.ns.rl SELECT 1 AS id, 2 AS v",
          s"CREATE TABLE $catalog.ns.ctas AS SELECT 1 AS id, 2 AS v",
          s"CREATE OR REPLACE TABLE $catalog.ns.rl AS SELECT 1 AS id, 2 AS v")
        writeStatements.foreach { statement =>
          val j = evalStatement(statement)
          assert(j \ "analyze_success" === JBool(true), statement)
          assert(j \ "select_list" === typedColumns("id" -> jsonInt, "v" -> jsonInt), statement)
        }
      } finally {
        spark.sessionState.catalogManager.reset()
        spark.sessionState.conf.unsetConf(s"spark.sql.catalog.$catalog")
      }
    }
  }

  test("ANALYZE of DSv2 UPDATE and MERGE that are not rewritten reports no command columns") {
    val catalog = "parse_sql_no_rl"
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        s"spark.sql.catalog.$catalog" -> classOf[InMemoryCatalog].getName) {
      try {
        sql(s"CREATE NAMESPACE $catalog.ns")
        sql(s"CREATE TABLE $catalog.ns.t (id INT, v INT)")
        sql(s"CREATE TABLE $catalog.ns.src (id INT, v INT)")
        Seq(
          s"UPDATE $catalog.ns.t SET v = 2 WHERE id = 1",
          s"MERGE INTO $catalog.ns.t AS t USING $catalog.ns.src AS s ON t.id = s.id " +
            "WHEN MATCHED THEN UPDATE SET *").foreach { statement =>
          // not rewritten, as the table doesn't support row-level operations
          val analyzed = spark.sessionState.executePlan(
            spark.sessionState.sqlParser.parsePlan(statement), CommandExecutionMode.SKIP).analyzed
          assert(analyzed.isInstanceOf[UpdateTable] || analyzed.isInstanceOf[MergeIntoTable],
            statement)

          val j = evalStatement(statement)
          assert(j \ "analyze_success" === JBool(true), statement)
          assert(j \ "select_list" === JNothing, statement)
        }
      } finally {
        spark.sessionState.catalogManager.reset()
        spark.sessionState.conf.unsetConf(s"spark.sql.catalog.$catalog")
      }
    }
  }


  test("ANALYZE reports temp view targets for global, USING and EXPLAIN forms") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val globalDb = spark.sharedState.globalTempDB
      val asGlobal = evalStatement("CREATE GLOBAL TEMP VIEW parse_sql_gtv AS SELECT 1 AS a")
      assert(asGlobal \ "target_table_references" === JArray(List(
        ref("spark_catalog", globalDb, "parse_sql_gtv"))))
      val usingLocal = evalStatement(
        "CREATE TEMPORARY VIEW parse_sql_tu USING parquet OPTIONS (path '/tmp/parse_sql_tu')")
      assert(usingLocal \ "analyze_success" === JBool(true))
      assert(usingLocal \ "target_table_references" === JArray(List(
        ref("system", "session", "parse_sql_tu"))))
      val usingGlobal = evalStatement(
        "CREATE GLOBAL TEMPORARY VIEW parse_sql_tug USING parquet " +
          "OPTIONS (path '/tmp/parse_sql_tug')")
      assert(usingGlobal \ "target_table_references" === JArray(List(
        ref("spark_catalog", globalDb, "parse_sql_tug"))))
      val explain = evalStatement("EXPLAIN CREATE TEMPORARY VIEW parse_sql_etv AS SELECT 1 AS a")
      assert(explain \ "analyze_success" === JBool(true))
      assert(explain \ "target_table_references" === JArray(List(
        ref("system", "session", "parse_sql_etv"))))
      assert(!spark.catalog.tableExists("parse_sql_gtv"))
      assert(!spark.catalog.tableExists("parse_sql_etv"))
    }
  }

  test("ANALYZE does not report a SQL scalar function body as the statement's source") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE DATABASE IF NOT EXISTS parse_sql_fn_db")
      try {
        withTable("parse_sql_fn_db.t", "t") {
          sql("CREATE TABLE parse_sql_fn_db.t (x INT) USING parquet")
          sql("CREATE TABLE t (x INT) USING parquet")
          withUserDefinedFunction("parse_sql_fn_f" -> false) {
            sql("CREATE FUNCTION parse_sql_fn_f() RETURNS INT " +
              "RETURN (SELECT max(x) FROM parse_sql_fn_db.t)")
            val j = evalStatement("SELECT parse_sql_fn_f() FROM t")
            assert(j \ "analyze_success" === JBool(true))
            assert(j \ "source_table_references" === JArray(List(
              ref("spark_catalog", "default", "t"))))
            assert(j \ "function_references" === JArray(List(
              ref("spark_catalog", "default", "parse_sql_fn_f"))))
          }
        }
      } finally {
        sql("DROP DATABASE IF EXISTS parse_sql_fn_db CASCADE")
      }
    }
  }

  test("ANALYZE does not report a view body as the statement's source") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE DATABASE IF NOT EXISTS parse_sql_vw_db")
      try {
        withTable("parse_sql_vw_db.t", "t") {
          sql("CREATE TABLE parse_sql_vw_db.t (x INT) USING parquet")
          sql("CREATE TABLE t (x INT) USING parquet")
          withView("parse_sql_vw_v") {
            sql("CREATE VIEW parse_sql_vw_v AS SELECT x FROM parse_sql_vw_db.t")
            val j = evalStatement("SELECT * FROM parse_sql_vw_v JOIN t")
            assert(j \ "analyze_success" === JBool(true))
            assert(j \ "source_table_references" === JArray(List(
              ref("spark_catalog", "default", "parse_sql_vw_v"),
              ref("spark_catalog", "default", "t"))))
          }
        }
      } finally {
        sql("DROP DATABASE IF EXISTS parse_sql_vw_db CASCADE")
      }
    }
  }

  test("ANALYZE qualifies CACHE and UNCACHE TABLE targets") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_cache_t") {
        sql("CREATE TABLE parse_sql_cache_t (a INT) USING parquet")
        val cache = evalStatement("CACHE TABLE parse_sql_cache_t")
        assert(cache \ "analyze_success" === JBool(true))
        assert(cache \ "target_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_cache_t"))))
        val uncache = evalStatement("UNCACHE TABLE parse_sql_cache_t")
        assert(uncache \ "target_table_references" === JArray(List(
          ref("spark_catalog", "default", "parse_sql_cache_t"))))
      }
    }
  }

  test("ANALYZE qualifies CREATE VIEW and ALTER VIEW sources and targets") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_vs_t") {
        sql("CREATE TABLE parse_sql_vs_t (a INT) USING parquet")
        withView("parse_sql_vs_v") {
          sql("CREATE VIEW parse_sql_vs_v AS SELECT a FROM parse_sql_vs_t")
          val create = evalStatement("CREATE VIEW parse_sql_vs_w AS SELECT a FROM PARSE_SQL_VS_T")
          assert(create \ "analyze_success" === JBool(true))
          assert(create \ "target_table_references" === JArray(List(
            ref("spark_catalog", "default", "parse_sql_vs_w"))))
          assert(create \ "source_table_references" === JArray(List(
            ref("spark_catalog", "default", "parse_sql_vs_t"))))
          val alter = evalStatement("ALTER VIEW parse_sql_vs_v AS SELECT a FROM parse_sql_vs_t")
          assert(alter \ "analyze_success" === JBool(true))
          assert(alter \ "target_table_references" === JArray(List(
            ref("spark_catalog", "default", "parse_sql_vs_v"))))
          assert(alter \ "source_table_references" === JArray(List(
            ref("spark_catalog", "default", "parse_sql_vs_t"))))
        }
      }
    }
  }

  test("ANALYZE of row-level DELETE and insert-only MERGE keeps real source reads") {
    val catalog = "parse_sql_rl3"
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        s"spark.sql.catalog.$catalog" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      try {
        sql(s"CREATE NAMESPACE $catalog.ns")
        sql(s"CREATE TABLE $catalog.ns.rl (id INT, v INT)")
        sql(s"CREATE TABLE $catalog.ns.src (id INT, v INT)")
        val delete = evalStatement(
          s"DELETE FROM $catalog.ns.rl WHERE id IN (SELECT id FROM $catalog.ns.src)")
        assert(delete \ "analyze_success" === JBool(true))
        assert(delete \ "target_table_references" === JArray(List(ref(catalog, "ns", "rl"))))
        assert(delete \ "source_table_references" === JArray(List(ref(catalog, "ns", "src"))))
        val self = evalStatement(
          s"DELETE FROM $catalog.ns.rl WHERE id IN (SELECT id FROM $catalog.ns.rl)")
        assert(self \ "source_table_references" === JArray(List(ref(catalog, "ns", "rl"))))
        val insertOnly = evalStatement(
          s"MERGE INTO $catalog.ns.rl AS t USING $catalog.ns.src AS s ON t.id = s.id " +
            "WHEN NOT MATCHED THEN INSERT *")
        assert(insertOnly \ "analyze_success" === JBool(true))
        assert(insertOnly \ "source_table_references" === JArray(List(ref(catalog, "ns", "src"))))
        assert(insertOnly \ "select_list" === JNothing)
      } finally {
        spark.sessionState.catalogManager.reset()
        spark.sessionState.conf.unsetConf(s"spark.sql.catalog.$catalog")
      }
    }
  }

  test("ANALYZE of a constant whose SQL text depends on a special datetime value") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true", SQLConf.ANSI_ENABLED.key -> "false") {
      // The text is built from CAST('epoch' AS DATE), which only becomes a date after
      // SpecialDatetimeValues runs, so the ANALYZE call must run after Finish Analysis.
      val json = spark.sql(
        "SELECT parse_sql(concat('SELECT DATE''', CAST(CAST('epoch' AS DATE) AS STRING), " +
          "''' AS d'), 'ANALYZE')").head().getString(0)
      val statement = parse(json) match {
        case JArray(List(value: JObject)) => value
        case other => fail(s"expected one statement object, got: $other")
      }
      assert(statement \ "analyze_success" === JBool(true))
      assert(statement \ "select_list" === typedColumns("d" -> jsonType("date")))
    }
  }

  test("ANALYZE current_schema applies to one call and leaves the session unchanged") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE DATABASE parse_sql_per_call_a")
      sql("CREATE DATABASE parse_sql_per_call_b")
      try {
        sql("CREATE TABLE parse_sql_per_call_a.t (a INT) USING parquet")
        sql("CREATE TABLE parse_sql_per_call_b.t (a STRING) USING parquet")
        val before = spark.catalog.currentDatabase
        val inA = evalCall(
          "SELECT parse_sql('SELECT a FROM t', 'ANALYZE', NULL, 'parse_sql_per_call_a')")
        val inB = evalCall(
          "SELECT parse_sql('SELECT a FROM t', 'ANALYZE', NULL, 'parse_sql_per_call_b')")
        assert(inA.head \ "analyze_success" === JBool(true))
        assert(inA.head \ "source_table_references" === JArray(List(
          ref("spark_catalog", "parse_sql_per_call_a", "t"))))
        assert(inA.head \ "select_list" === typedColumns("a" -> jsonInt))
        assert(inB.head \ "analyze_success" === JBool(true))
        assert(inB.head \ "source_table_references" === JArray(List(
          ref("spark_catalog", "parse_sql_per_call_b", "t"))))
        assert(inB.head \ "select_list" === typedColumns("a" -> jsonString))
        assert(spark.catalog.currentDatabase === before)
      } finally {
        sql("DROP DATABASE IF EXISTS parse_sql_per_call_a CASCADE")
        sql("DROP DATABASE IF EXISTS parse_sql_per_call_b CASCADE")
      }
    }
  }

  test("ANALYZE of a missing current_schema is an error and keeps the session") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val before = spark.catalog.currentDatabase
      intercept[NoSuchNamespaceException] {
        spark.sql("SELECT parse_sql('SELECT a FROM t', 'ANALYZE', NULL, " +
          "'parse_sql_per_call_missing')").collect()
      }
      assert(spark.catalog.currentDatabase === before)
    }
  }

  test("ANALYZE checks only a current_schema the caller names") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      spark.conf.set("spark.sql.catalog.parse_sql_nodefault", classOf[InMemoryCatalog].getName)
      try {
        // The catalog reports no namespace, so its default namespace does not exist.
        val derived = evalCall("SELECT parse_sql('SELECT 1', 'ANALYZE', " +
          "current_catalog => 'parse_sql_nodefault')").head
        assert(derived \ "analyze_success" === JBool(true), derived)
        intercept[NoSuchNamespaceException] {
          spark.sql("SELECT parse_sql('SELECT 1', 'ANALYZE', " +
            "current_catalog => 'parse_sql_nodefault', " +
            "current_schema => 'parse_sql_missing')").collect()
        }
      } finally {
        spark.sessionState.catalogManager.reset()
        spark.sessionState.conf.unsetConf("spark.sql.catalog.parse_sql_nodefault")
      }
    }
  }

  test("ANALYZE current_schema does not change the invoker's later resolution") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE DATABASE parse_sql_per_call_c")
      try {
        sql("CREATE TABLE parse_sql_per_call_c.t (a INT) USING parquet")
        val overridden = evalCall(
          "SELECT parse_sql('SELECT a FROM t', 'ANALYZE', NULL, 'parse_sql_per_call_c')")
        assert(overridden.head \ "analyze_success" === JBool(true))
        // A later call with no context still resolves against the invoker's database.
        val inherited = evalStatement("SELECT a FROM t")
        assert(inherited \ "analyze_success" === JBool(false))
      } finally {
        sql("DROP DATABASE IF EXISTS parse_sql_per_call_c CASCADE")
      }
    }
  }

  test("ANALYZE current_catalog matches the session catalog in any case") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE DATABASE parse_sql_per_call_d")
      try {
        sql("CREATE TABLE parse_sql_per_call_d.t (a INT) USING parquet")
        val result = evalCall(
          "SELECT parse_sql('SELECT a FROM t; SELECT a FROM parse_sql_missing_t', " +
            "'ANALYZE', 'SPARK_CATALOG', 'parse_sql_per_call_d')")
        assert(result.head \ "analyze_success" === JBool(true))
        assert(result.head \ "source_table_references" === JArray(List(
          ref("spark_catalog", "parse_sql_per_call_d", "t"))))
        // A statement that fails analysis is still qualified with the call's schema.
        assert(result(1) \ "analyze_success" === JBool(false))
        assert(result(1) \ "source_table_references" === JArray(List(
          ref("spark_catalog", "parse_sql_per_call_d", "parse_sql_missing_t"))))
      } finally {
        sql("DROP DATABASE IF EXISTS parse_sql_per_call_d CASCADE")
      }
    }
  }

  test("ANALYZE current_schema qualifies persistent function references with the call") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE DATABASE parse_sql_per_call_e")
      try {
        sql("CREATE FUNCTION parse_sql_per_call_e.parse_sql_f() RETURNS INT RETURN 1")
        val result = evalCall(
          "SELECT parse_sql('SELECT parse_sql_f() AS x', 'ANALYZE', NULL, " +
            "'parse_sql_per_call_e')")
        assert(result.head \ "analyze_success" === JBool(true), result)
        assert(result.head \ "function_references" === JArray(List(
          ref("spark_catalog", "parse_sql_per_call_e", "parse_sql_f"))))
      } finally {
        sql("DROP DATABASE IF EXISTS parse_sql_per_call_e CASCADE")
      }
    }
  }

  test("ANALYZE current_path expands PATH to the invoker's path") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "true") {
      sql("CREATE DATABASE parse_sql_per_call_f")
      try {
        sql("CREATE TABLE parse_sql_per_call_f.parse_sql_path_t (a INT) USING parquet")
        sql("SET PATH = spark_catalog.parse_sql_per_call_f, system.builtin")
        val result = evalCall(
          "SELECT parse_sql('SELECT a FROM parse_sql_path_t', 'ANALYZE', " +
            "current_path => 'PATH, system.session')")
        assert(result.head \ "analyze_success" === JBool(true), result)
        assert(result.head \ "source_table_references" === JArray(List(
          ref("spark_catalog", "parse_sql_per_call_f", "parse_sql_path_t"))))
      } finally {
        sql("SET PATH = DEFAULT_PATH")
        sql("DROP DATABASE IF EXISTS parse_sql_per_call_f CASCADE")
      }
    }
  }

  test("ANALYZE current_path qualifies a persistent function found on the path") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE DATABASE parse_sql_per_call_g")
      try {
        sql("CREATE FUNCTION parse_sql_per_call_g.parse_sql_g() RETURNS INT RETURN 1")
        val result = evalCall(
          "SELECT parse_sql('SELECT parse_sql_g() AS x', 'ANALYZE', " +
            "current_path => 'system.builtin, SPARK_CATALOG.PARSE_SQL_PER_CALL_G')")
        assert(result.head \ "analyze_success" === JBool(true), result)
        assert(result.head \ "function_references" === JArray(List(
          ref("spark_catalog", "parse_sql_per_call_g", "parse_sql_g"))))
      } finally {
        sql("DROP DATABASE IF EXISTS parse_sql_per_call_g CASCADE")
      }
    }
  }

  test("ANALYZE current_path orders a temp function before a builtin of the same name") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      spark.udf.register("upper", (s: String) => s.length)
      try {
        val builtinFirst = evalCall(
          "SELECT parse_sql('SELECT upper(''a'') AS x', 'ANALYZE', " +
            "current_path => 'system.builtin, system.session')")
        assert(builtinFirst.head \ "select_list" === typedColumns("x" -> jsonString),
          builtinFirst)
        assert(builtinFirst.head \ "function_references" === JArray(List(
          ref("system", "builtin", "upper"))))
        val sessionFirst = evalCall(
          "SELECT parse_sql('SELECT upper(''a'') AS x', 'ANALYZE', " +
            "current_path => 'system.session, system.builtin')")
        assert(sessionFirst.head \ "select_list" === typedColumns("x" -> jsonInt),
          sessionFirst)
        assert(sessionFirst.head \ "function_references" === JArray(List(
          ref("system", "session", "upper"))))
      } finally {
        spark.sessionState.catalog.dropTempFunction("upper", ignoreIfNotExists = true)
      }
    }
  }

  test("ANALYZE overlays do not replace a temp view read by a temp view") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTempView("parse_sql_tv_base", "parse_sql_tv_outer") {
        sql("CREATE TEMPORARY VIEW parse_sql_tv_base AS SELECT 1 AS a")
        sql("CREATE TEMPORARY VIEW parse_sql_tv_outer AS SELECT * FROM parse_sql_tv_base")
        val result = evalCall(
          "SELECT parse_sql('SELECT * FROM parse_sql_tv_outer; SELECT * FROM parse_sql_tv_base', " +
            "'ANALYZE', relations => array(named_struct(" +
            "'name', 'system.session.parse_sql_tv_base', 'schema', 'b STRING')))")
        assert(result.head \ "select_list" === typedColumns("a" -> jsonInt), result)
        assert(result(1) \ "select_list" === typedColumns("b" -> jsonString), result)
      }
    }
  }

  test("ANALYZE overlays do not replace a session variable read by a temp view") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE parse_sql_view_var INT DEFAULT 1")
      try {
        withTempView("parse_sql_var_v") {
          sql("CREATE TEMPORARY VIEW parse_sql_var_v AS SELECT parse_sql_view_var AS x")
          val result = evalCall(
            "SELECT parse_sql('SELECT x FROM parse_sql_var_v; SELECT parse_sql_view_var AS y', " +
              "'ANALYZE', variables => array(named_struct(" +
              "'name', 'parse_sql_view_var', 'type', 'STRING')))")
          assert(result.head \ "select_list" === typedColumns("x" -> jsonInt), result)
          assert(result(1) \ "select_list" === typedColumns("y" -> jsonString), result)
        }
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS parse_sql_view_var")
      }
    }
  }

  test("ANALYZE overlays do not replace a table read by a SQL function body") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_fn_base") {
        withUserDefinedFunction("parse_sql_fn" -> false) {
          sql("CREATE TABLE parse_sql_fn_base (a INT) USING parquet")
          sql("CREATE FUNCTION parse_sql_fn() RETURNS TABLE (a INT) " +
            "RETURN SELECT a FROM parse_sql_fn_base")
          val result = evalCall(
            "SELECT parse_sql('SELECT a FROM parse_sql_fn()', 'ANALYZE', " +
              "relations => array(named_struct(" +
              "'name', 'spark_catalog.default.parse_sql_fn_base', 'schema', 'b STRING')))")
          assert(result.head \ "analyze_success" === JBool(true), result)
          assert(result.head \ "select_list" === typedColumns("a" -> jsonInt), result)
        }
      }
    }
  }

  test("ANALYZE overlays do not replace a table read by a scalar SQL function body") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_sfn_base") {
        withUserDefinedFunction("parse_sql_sfn" -> false) {
          sql("CREATE TABLE parse_sql_sfn_base (a INT) USING parquet")
          sql("CREATE FUNCTION parse_sql_sfn() RETURNS INT " +
            "RETURN (SELECT max(a) FROM parse_sql_sfn_base)")
          val result = evalCall(
            "SELECT parse_sql('SELECT parse_sql_sfn() AS x', 'ANALYZE', " +
              "relations => array(named_struct(" +
              "'name', 'spark_catalog.default.parse_sql_sfn_base', 'schema', 'b STRING')))")
          assert(result.head \ "analyze_success" === JBool(true), result)
          assert(result.head \ "select_list" === typedColumns("x" -> jsonInt), result)
        }
      }
    }
  }

  test("ANALYZE overlays apply to the statement an EXECUTE IMMEDIATE runs") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val result = evalCall(
        "SELECT parse_sql('EXECUTE IMMEDIATE ''SELECT b FROM parse_sql_ei_t''', 'ANALYZE', " +
          "relations => array(named_struct(" +
          "'name', 'spark_catalog.default.parse_sql_ei_t', 'schema', 'b STRING')))")
      assert(result.head \ "analyze_success" === JBool(true), result)
    }
  }

  test("ANALYZE overlays do not replace a table read by a persistent view") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_view_base") {
        withView("parse_sql_evolving_v") {
          sql("CREATE TABLE parse_sql_view_base (a INT) USING parquet")
          sql("CREATE VIEW parse_sql_evolving_v WITH SCHEMA EVOLUTION AS " +
            "SELECT * FROM parse_sql_view_base")
          val result = evalCall(
            "SELECT parse_sql('SELECT * FROM parse_sql_evolving_v', 'ANALYZE', " +
              "relations => array(named_struct(" +
              "'name', 'spark_catalog.default.parse_sql_view_base', " +
              "'schema', 'b STRING')))")
          assert(result.head \ "analyze_success" === JBool(true), result)
          assert(result.head \ "select_list" === typedColumns("a" -> jsonInt), result)
          // A view WITH SCHEMA EVOLUTION would write an overlay's schema to the catalog.
          val stored = spark.sessionState.catalog.getTableMetadata(
            TableIdentifier("parse_sql_evolving_v"))
          assert(stored.schema.fieldNames.toSeq === Seq("a"))
        }
      }
    }
  }

  test("supplied relation identities are canonical under case-sensitive analysis") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "true") {
      val mgr = spark.sessionState.catalogManager
      val globalDb = spark.conf.get(StaticSQLConf.GLOBAL_TEMP_DATABASE)
      assert(SuppliedRelationRegistry.canonicalize(mgr, Seq("SYSTEM", "SESSION", "v")) ===
        Seq("system", "session", "v"))
      assert(SuppliedRelationRegistry.canonicalize(mgr, Seq("System", "Session", "v")) ===
        SuppliedRelationRegistry.sessionIdentity("v"))
      assert(SuppliedRelationRegistry.canonicalize(mgr, Seq("SPARK_CATALOG", "default", "t")) ===
        Seq("spark_catalog", "default", "t"))
      assert(SuppliedRelationRegistry.canonicalize(mgr, Seq("GLOBAL_TEMP", "v")) ===
        Seq(globalDb, "v"))
      // Idempotent, so a stored identity and a looked-up identity agree.
      val once = SuppliedRelationRegistry.canonicalize(mgr, Seq("SPARK_CATALOG", "default", "t"))
      assert(SuppliedRelationRegistry.canonicalize(mgr, once) === once)
    }
  }

  test("ANALYZE resolves injected session variables and restores the invoker") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE parse_sql_existing_v INT DEFAULT 1")
      try {
        // The overlay shadows the declared variable with a STRING type for this call only.
        val json = spark.sql(
          """SELECT parse_sql(
            |  'SELECT system.session.parse_sql_existing_v AS x',
            |  'ANALYZE',
            |  variables => array(named_struct(
            |    'name', 'system.session.parse_sql_existing_v', 'type', 'STRING')))
            |""".stripMargin).head().getString(0)
        val analyzed = parse(json) match {
          case JArray(List(value: JObject)) => value
          case other => fail(s"expected one statement object, got: $other")
        }
        assert(analyzed \ "analyze_success" === JBool(true), json)
        assert(analyzed \ "select_list" === JArray(List(
          JObject("name" -> JArray(List(JString("x"))), "type" -> jsonString))))
        // The overlay is gone after the call, so the declared INT variable is typed as before.
        assert(spark.sql("SELECT parse_sql_existing_v").schema.head.dataType ===
          DataTypes.IntegerType)
        assert(spark.sql("SELECT parse_sql_existing_v").head().getInt(0) === 1)
      } finally {
        sql("DROP TEMPORARY VARIABLE parse_sql_existing_v")
      }
    }
  }

  test("ANALYZE resolves injected procedure variables") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      Seq("false", "true").foreach { singlePass =>
        withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
          val json = spark.sql(
            """SELECT parse_sql(
              |  'SELECT proc.parm1 AS x',
              |  'ANALYZE',
              |  variables => array(named_struct('name', 'proc.parm1', 'type', 'STRING')))
              |""".stripMargin).head().getString(0)
          val analyzed = parse(json) match {
            case JArray(List(value: JObject)) => value
            case other => fail(s"expected one statement object, got: $other")
          }
          assert(analyzed \ "analyze_success" === JBool(true), json)
          assert(analyzed \ "select_list" === JArray(List(
            JObject("name" -> JArray(List(JString("x"))), "type" -> jsonString))))
        }
      }
    }
  }

  test("ANALYZE supplied session variables shadow declared ones without mutating them") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("DECLARE VARIABLE parse_sql_shadow_v INT DEFAULT 1")
      try {
        Seq("false", "true").foreach { singlePass =>
          withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
            val json = spark.sql(
              """SELECT parse_sql(
                |  'SELECT parse_sql_shadow_v AS x',
                |  'ANALYZE',
                |  variables => array(named_struct(
                |    'name', 'parse_sql_shadow_v',
                |    'type', 'STRING')))
                |""".stripMargin).head().getString(0)
            val analyzed = parse(json) match {
              case JArray(List(value: JObject)) => value
              case other => fail(s"expected one statement object, got: $other")
            }
            assert(analyzed \ "analyze_success" === JBool(true), json)
            assert(analyzed \ "select_list" === JArray(List(
              JObject("name" -> JArray(List(JString("x"))), "type" -> jsonString))))
            assert(spark.sql("SELECT parse_sql_shadow_v").head().getInt(0) === 1)
          }
        }
      } finally {
        sql("DROP TEMPORARY VARIABLE parse_sql_shadow_v")
      }
    }
  }

  test("ANALYZE binds supplied local variables by identity") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val json = spark.sql(
        """SELECT parse_sql(
          |  'SELECT proc.parm1 AS x; SELECT parm1 AS x',
          |  'ANALYZE',
          |  variables => array(named_struct('name', 'proc.parm1', 'type', 'STRING')))
          |""".stripMargin).head().getString(0)
      val (hit, miss) = parse(json) match {
        case JArray(List(first: JObject, second: JObject)) => (first, second)
        case other => fail(s"expected two statement objects, got: $other")
      }
      assert(hit \ "analyze_success" === JBool(true), json)
      assert(hit \ "select_list" === JArray(List(
        JObject("name" -> JArray(List(JString("x"))), "type" -> jsonString))), json)
      // A one-part reference names the supplied local by its last part, as a procedure body does.
      assert(miss \ "analyze_success" === JBool(true), json)
      assert(miss \ "select_list" === JArray(List(
        JObject("name" -> JArray(List(JString("x"))), "type" -> jsonString))), json)
    }
  }

  test("ANALYZE resolves injected relations from a DDL column list") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val json = spark.sql(
        """SELECT parse_sql(
          |  'SELECT a, b FROM t',
          |  'ANALYZE',
          |  relations => array(named_struct('name', 't', 'schema', 'a INT, b STRING')))
          |""".stripMargin).head().getString(0)
      val analyzed = parse(json) match {
        case JArray(List(value: JObject)) => value
        case other => fail(s"expected one statement object, got: $other")
      }
      assert(analyzed \ "analyze_success" === JBool(true))
      assert(analyzed \ "select_list" === JArray(List(
        JObject("name" -> JArray(List(JString("a"))), "type" -> jsonInt),
        JObject("name" -> JArray(List(JString("b"))), "type" -> jsonString))))
      assert(analyzed \ "source_table_references" === JArray(List(JArray(List(
        JString("spark_catalog"), JString("default"), JString("t"))))))
    }
  }

  test("ANALYZE one-part overlays eclipse persistent tables; PATH still prefers temp views") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE TABLE parse_sql_overlay_t (a BIGINT) USING parquet")
      try {
        Seq("false", "true").foreach { singlePass =>
          withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
          val supplied = spark.sql(
            """SELECT parse_sql(
              |  'SELECT a FROM parse_sql_overlay_t',
              |  'ANALYZE',
              |  relations => array(named_struct(
              |    'name', 'parse_sql_overlay_t',
              |    'schema', 'a STRING')))
              |""".stripMargin).head().getString(0)
          val suppliedJson = parse(supplied) match {
            case JArray(List(value: JObject)) => value
            case other => fail(s"expected one statement object, got: $other")
          }
          assert(suppliedJson \ "analyze_success" === JBool(true))
          assert(suppliedJson \ "select_list" === JArray(List(
            JObject("name" -> JArray(List(JString("a"))), "type" -> jsonString))))
          }
          sql("CREATE OR REPLACE TEMP VIEW parse_sql_overlay_t AS SELECT true AS a")
          try {
            withSQLConf(
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
              SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
            val temp = spark.sql(
              """SELECT parse_sql(
                |  'SELECT a FROM parse_sql_overlay_t',
                |  'ANALYZE',
                |  relations => array(named_struct(
                |    'name', 'parse_sql_overlay_t',
                |    'schema', 'a STRING')))
                |""".stripMargin).head().getString(0)
            val tempJson = parse(temp) match {
              case JArray(List(value: JObject)) => value
              case other => fail(s"expected one statement object, got: $other")
            }
            assert(tempJson \ "analyze_success" === JBool(true))
            assert(tempJson \ "select_list" === JArray(List(
              JObject("name" -> JArray(List(JString("a"))), "type" -> jsonBoolean))))
            }
          } finally {
            sql("DROP VIEW parse_sql_overlay_t")
          }
        }
      } finally {
        sql("DROP TABLE parse_sql_overlay_t")
      }
    }
  }

  test("ANALYZE system.session overlay eclipses a temp view as source and INSERT target") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTempView("parse_sql_v") {
        sql("CREATE OR REPLACE TEMP VIEW parse_sql_v AS SELECT 1 AS a")
        Seq("false", "true").foreach { singlePass =>
          withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
            val sources = evalCall(
              """SELECT parse_sql(
                |  'SELECT b FROM parse_sql_v;
                |   SELECT b FROM session.parse_sql_v;
                |   SELECT b FROM system.session.parse_sql_v',
                |  'ANALYZE',
                |  relations => array(named_struct(
                |    'name', 'system.session.parse_sql_v',
                |    'schema', 'b INT')))""".stripMargin)
            assert(sources.size === 3)
            sources.foreach { source =>
              assert(source \ "analyze_success" === JBool(true), source)
              assert(source \ "select_list" === typedColumns("b" -> jsonInt))
              assert(source \ "source_table_references" ===
                JArray(List(ref("system", "session", "parse_sql_v"))))
            }
          }
        }
        withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
          val insert = spark.sql(
            """SELECT parse_sql(
              |  'INSERT INTO parse_sql_v VALUES (2)',
              |  'ANALYZE',
              |  relations => array(named_struct(
              |    'name', 'system.session.parse_sql_v',
              |    'schema', 'b INT')))
              |""".stripMargin).head().getString(0)
          val insertJson = parse(insert) match {
            case JArray(List(value: JObject)) => value
            case other => fail(s"expected one statement object, got: $other")
          }
          assert(insertJson \ "analyze_success" === JBool(true), insert)
          assert(insertJson \ "target_table_references" === JArray(List(JArray(List(
            JString("system"), JString("session"), JString("parse_sql_v"))))))
        }
      }
    }
  }

  test("ANALYZE binds qualified relation overlays by identity, not session temp names") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      sql("CREATE DATABASE parse_sql_rel_db")
      try {
        val qualified = spark.sql(
          """SELECT parse_sql(
            |  'SELECT a FROM spark_catalog.parse_sql_rel_db.t',
            |  'ANALYZE',
            |  relations => array(named_struct(
            |    'name', 'spark_catalog.parse_sql_rel_db.t',
            |    'schema', 'a INT')))
            |""".stripMargin).head().getString(0)
        val hit = parse(qualified) match {
          case JArray(List(value: JObject)) => value
          case other => fail(s"expected one statement object, got: $other")
        }
        assert(hit \ "analyze_success" === JBool(true))
        assert(hit \ "source_table_references" === JArray(List(JArray(List(
          JString("spark_catalog"), JString("parse_sql_rel_db"), JString("t"))))))
        assert(hit \ "select_list" === JArray(List(
          JObject("name" -> JArray(List(JString("a"))), "type" -> jsonInt))))

        // The overlay is a different schema; unqualified t in default does not bind.
        val missedJson = spark.sql(
          """SELECT parse_sql(
            |  'SELECT a FROM t',
            |  'ANALYZE',
            |  relations => array(named_struct(
            |    'name', 'spark_catalog.parse_sql_rel_db.t',
            |    'schema', 'a INT')))
            |""".stripMargin).head().getString(0)
        val miss = parse(missedJson) match {
          case JArray(List(value: JObject)) => value
          case other => fail(s"expected one statement object, got: $other")
        }
        assert(miss \ "analyze_success" === JBool(false))
        assert(miss \ "source_table_references" === JArray(List(JArray(List(
          JString("spark_catalog"), JString("default"), JString("t"))))))

        val viaSchema = spark.sql(
          """SELECT parse_sql(
            |  'SELECT a FROM t',
            |  'ANALYZE',
            |  current_schema => 'parse_sql_rel_db',
            |  relations => array(named_struct(
            |    'name', 'spark_catalog.parse_sql_rel_db.t',
            |    'schema', 'a INT')))
            |""".stripMargin).head().getString(0)
        val via = parse(viaSchema) match {
          case JArray(List(value: JObject)) => value
          case other => fail(s"expected one statement object, got: $other")
        }
        assert(via \ "analyze_success" === JBool(true))
        assert(via \ "source_table_references" === JArray(List(JArray(List(
          JString("spark_catalog"), JString("parse_sql_rel_db"), JString("t"))))))

        withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
          sql("SET PATH = spark_catalog.parse_sql_rel_db, system.builtin")
          try {
            val viaPath = spark.sql(
              """SELECT parse_sql(
                |  'SELECT a FROM t',
                |  'ANALYZE',
                |  relations => array(named_struct(
                |    'name', 'spark_catalog.parse_sql_rel_db.t',
                |    'schema', 'a INT')))
                |""".stripMargin).head().getString(0)
            val path = parse(viaPath) match {
              case JArray(List(value: JObject)) => value
              case other => fail(s"expected one statement object, got: $other")
            }
            assert(path \ "analyze_success" === JBool(true))
            assert(path \ "select_list" === JArray(List(
              JObject("name" -> JArray(List(JString("a"))), "type" -> jsonInt))))
          } finally {
            sql("SET PATH = DEFAULT_PATH")
          }
        }
      } finally {
        sql("DROP DATABASE parse_sql_rel_db")
      }
    }
  }

  test("ANALYZE reports invalid variable types as JSON") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val json = spark.sql(
        """SELECT parse_sql(
          |  'SELECT 1 AS a',
          |  'ANALYZE',
          |  variables => array(named_struct('name', 'v', 'type', '!!!')))
          |""".stripMargin).head().getString(0)
      val analyzed = parse(json) match {
        case JArray(List(value: JObject)) => value
        case other => fail(s"expected one statement object, got: $other")
      }
      assert(analyzed \ "parse_success" === JBool(true))
      assert(analyzed \ "analyze_success" === JBool(false))
      assert((analyzed \ "error" \ "errorClass").asInstanceOf[JString].s ===
        "INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT")
    }
  }

  test("ANALYZE reports a variable name with too many parts as JSON") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      Seq("a.system.session.v", "a.b.v").foreach { name =>
        val result = evalCall(
          "SELECT parse_sql('SELECT 1 AS a', 'ANALYZE', variables => array(named_struct(" +
            s"'name', '$name', 'type', 'INT')))")
        assert(result.head \ "analyze_success" === JBool(false), name)
        assert(result.head \ "error" \ "errorClass" ===
          JString("INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT"), name)
      }
    }
  }

  test("ANALYZE resolves UPDATE, DELETE, and MERGE targets to a supplied relation") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val target = JArray(List(ref("spark_catalog", "default", "parse_sql_ovl")))
      def analyze(stmt: String): JObject = evalCall(
        s"SELECT parse_sql('$stmt', 'ANALYZE', relations => array(named_struct(" +
          "'name', 'spark_catalog.default.parse_sql_ovl', 'schema', 'a INT, b STRING')))").head
      Seq(
        "UPDATE parse_sql_ovl SET a = 1 WHERE b = ''x''",
        "DELETE FROM parse_sql_ovl WHERE a = 1",
        "MERGE INTO parse_sql_ovl USING (SELECT 1 AS a) s ON parse_sql_ovl.a = s.a " +
          "WHEN MATCHED THEN UPDATE SET b = ''y''").foreach { stmt =>
        val result = analyze(stmt)
        assert(result \ "analyze_success" === JBool(true), result)
        assert(result \ "target_table_references" === target, result)
      }
      val missing = analyze("UPDATE parse_sql_ovl SET c = 1")
      assert(missing \ "analyze_success" === JBool(false))
      assert(missing \ "error" \ "errorClass" ===
        JString("UNRESOLVED_COLUMN.WITH_SUGGESTION"))
    }
  }

  test("ANALYZE binds supplied positional and named parameter markers") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      Seq("false", "true").foreach { singlePass =>
        withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
          val pos = spark.sql(
            """SELECT parse_sql(
              |  'SELECT abs(?) AS x',
              |  'ANALYZE',
              |  parameter_markers => array(named_struct('name', '?', 'type', 'INT')))
              |""".stripMargin).head().getString(0)
          val posJson = parse(pos) match {
            case JArray(List(value: JObject)) => value
            case other => fail(s"expected one statement object, got: $other")
          }
          assert(posJson \ "analyze_success" === JBool(true))
          assert(posJson \ "select_list" === JArray(List(
            JObject("name" -> JArray(List(JString("x"))), "type" -> jsonInt))))
          assert(posJson \ "parameter_markers" \ "unnamed_count" === JInt(1))

          val named = spark.sql(
            """SELECT parse_sql(
              |  'SELECT :p AS x',
              |  'ANALYZE',
              |  parameter_markers => array(named_struct('name', 'p', 'type', 'STRING')))
              |""".stripMargin).head().getString(0)
          val namedJson = parse(named) match {
            case JArray(List(value: JObject)) => value
            case other => fail(s"expected one statement object, got: $other")
          }
          assert(namedJson \ "analyze_success" === JBool(true))
          assert(namedJson \ "select_list" === JArray(List(
            JObject("name" -> JArray(List(JString("x"))), "type" -> jsonString))))
          assert(namedJson \ "parameter_markers" \ "named" ===
            JArray(List(JString("p"))))
        }
      }
    }
  }

  test("ANALYZE reports invalid parameter marker types as JSON") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val json = spark.sql(
        """SELECT parse_sql(
          |  'SELECT 1 AS a',
          |  'ANALYZE',
          |  parameter_markers => array(named_struct('name', '?', 'type', '!!!')))
          |""".stripMargin).head().getString(0)
      val analyzed = parse(json) match {
        case JArray(List(value: JObject)) => value
        case other => fail(s"expected one statement object, got: $other")
      }
      assert(analyzed \ "analyze_success" === JBool(false))
      assert((analyzed \ "error" \ "errorClass").asInstanceOf[JString].s ===
        "INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT")
    }
  }

  test("PARSE ignores injected parameter markers") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val json = spark.sql(
        """SELECT parse_sql(
          |  'SELECT ? AS x',
          |  'PARSE',
          |  parameter_markers => array(named_struct('name', '?', 'type', 'INT')))
          |""".stripMargin).head().getString(0)
      val parsed = parse(json) match {
        case JArray(List(value: JObject)) => value
        case other => fail(s"expected one statement object, got: $other")
      }
      assert(parsed \ "parse_success" === JBool(true))
      assert(parsed \ "analyze_success" === JNothing)
      assert(parsed \ "parameter_markers" \ "unnamed_count" === JInt(1))
    }
  }

  test("PARSE ignores injected relations") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val json = spark.sql(
        """SELECT parse_sql(
          |  'SELECT a FROM missing_parse_sql_rel',
          |  'PARSE',
          |  relations => array(named_struct('name', 'missing_parse_sql_rel', 'schema', 'a INT')))
          |""".stripMargin).head().getString(0)
      val parsed = parse(json) match {
        case JArray(List(value: JObject)) => value
        case other => fail(s"expected one statement object, got: $other")
      }
      assert(parsed \ "parse_success" === JBool(true))
      assert(parsed \ "analyze_success" === JNothing)
    }
  }

  private def nested(script: JObject): List[JObject] = script \ "statements" match {
    case JArray(values) => values.map(_.asInstanceOf[JObject])
    case other => fail(s"expected nested statements, got: $other")
  }

  private def checkScriptFailure(script: JObject, leaves: Int, condition: String): Unit = {
    assert(script \ "statement_identifier" === JString("BEGIN END"), script)
    val statements = nested(script)
    assert(statements.size === leaves, script)
    (script :: statements).foreach { obj =>
      assert(obj \ "parse_success" === JBool(true), obj)
      assert(obj \ "analyze_success" === JBool(false), obj)
      assert(errorClass(obj) === JString(condition), obj)
    }
  }

  test("ANALYZE rejects positional arguments for scripts only, even for an empty script") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      val results = evalCall(
        """SELECT parse_sql(
          | 'SELECT ? AS a; BEGIN SELECT ?; SELECT ?; END; BEGIN END;
          |  SELECT :p AS b; SELECT 1 AS c', 'ANALYZE',
          | parameter_markers => array(named_struct('name', '?', 'type', 'INT'),
          |   named_struct('name', 'p', 'type', 'STRING')))""".stripMargin)
      val condition = "UNSUPPORTED_FEATURE.SQL_SCRIPTING_WITH_POSITIONAL_PARAMETERS"
      checkScriptFailure(results(1), 2, condition)
      assert(results(1) \ "parameter_markers" \ "unnamed_count" === JInt(2))
      checkScriptFailure(results(2), 0, condition)
      // Other statements in the same batch ignore marker entries they do not use.
      assert(results.head \ "select_list" === typedColumns("a" -> jsonInt))
      assert(results(3) \ "select_list" === typedColumns("b" -> jsonString))
      assert(results(4) \ "select_list" === typedColumns("c" -> jsonInt))
    }
  }

  test("ANALYZE detects mixed script markers across statements and conditions") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      val sql = "BEGIN SELECT ?; IF :p THEN SELECT 1; END IF; END"
      val marked = evalCall(s"SELECT parse_sql('$sql', 'ANALYZE', parameter_markers => " +
        "array(named_struct('name', 'p', 'type', 'BOOLEAN')))").head
      val condition = "INVALID_QUERY_MIXED_QUERY_PARAMETERS"
      checkScriptFailure(marked, 3, condition)
      checkScriptFailure(evalStatement(sql), 3, condition)
      val parsed = evalStatement(sql, "PARSE")
      assert(parsed \ "error" === JNothing)
      assert(nested(marked).map(_ \ "parameter_markers") ===
        nested(parsed).map(_ \ "parameter_markers"))
    }
  }

  test("ANALYZE preserves script statements on an invalid overlay") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      val results = evalCall(
        """SELECT parse_sql('BEGIN END; BEGIN IF true THEN SELECT 1; END IF; END', 'ANALYZE',
          | relations => array(named_struct('name', 't', 'schema', 'INT')))""".stripMargin)
      val condition = "INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT"
      checkScriptFailure(results.head, 0, condition)
      checkScriptFailure(results(1), 2, condition)
    }
  }

  test("script statements omit control-only constructs in both modes") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      val sql = "BEGIN DECLARE c CONDITION; lbl: LOOP LEAVE lbl; ITERATE lbl; END LOOP; END"
      assert(nested(evalStatement(sql, "PARSE")).isEmpty)
      val analyzed = evalStatement(sql)
      assert(analyzed \ "analyze_success" === JBool(true), analyzed)
      assert(nested(analyzed).isEmpty)
    }
  }

  test("ANALYZE script types locals from DECLARE type or DEFAULT") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val script = evalStatement(
        """BEGIN
          |  DECLARE x INT DEFAULT 5;
          |  DECLARE s DEFAULT 'a';
          |  DECLARE d DECIMAL(10, 2);
          |  DECLARE e DEFAULT x * 2L;
          |  SELECT x + 1 AS y, s AS t, d AS u, e AS v;
          |END""".stripMargin)
      assert(script \ "statement_identifier" === JString("BEGIN END"))
      assert(script \ "analyze_success" === JBool(true))
      val statements = nested(script)
      assert(statements.map(_ \ "analyze_success").distinct === List(JBool(true)))
      assert(statements.last \ "select_list" === typedColumns(
        "y" -> jsonInt,
        "t" -> jsonString,
        "u" -> JObject(
          "name" -> JString("decimal"), "precision" -> JInt(10), "scale" -> JInt(2)),
        "v" -> jsonBigint))
      assert(spark.sessionState.catalogManager.tempVariableManager.isEmpty)
    }
  }

  test("ANALYZE script resolves locals by scope and label") {
    // DECLARE needs fixed-point resolution. Tentative mode can still use single-pass for SELECT.
    Seq("false", "true").foreach { tentative =>
      withSQLConf(
          SQLConf.PARSE_SQL_ENABLED.key -> "true",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> tentative,
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        checkScopesAndLabels()
      }
    }
  }

  private def checkScopesAndLabels(): Unit = {
    val batch = evalBatch(
      """DECLARE x BIGINT DEFAULT 2;
        |BEGIN
        |  DECLARE x INT DEFAULT 1;
        |  lbl: BEGIN
        |    DECLARE x STRING DEFAULT 'a';
        |    SELECT x AS inner_x, lbl.x AS lbl_x, session.x AS sx, system.session.x AS ssx;
        |  END lbl;
        |  SELECT x AS outer_x;
        |  blk: BEGIN
        |    DECLARE z INT DEFAULT 1;
        |  END blk;
        |  SELECT z AS gone;
        |END""".stripMargin)
    assert(batch.head \ "analyze_success" === JBool(true))
    val script = batch(1)
    val statements = nested(script)
    assert(statements.init.forall(_ \ "analyze_success" == JBool(true)), statements)
    val selects = statements.filter(_ \ "statement_identifier" == JString("SELECT"))
    assert(selects.head \ "select_list" === typedColumns(
      "inner_x" -> jsonString, "lbl_x" -> jsonString, "sx" -> jsonBigint, "ssx" -> jsonBigint))
    assert(selects(1) \ "select_list" === typedColumns("outer_x" -> jsonInt))
    assert(selects(2) \ "analyze_success" === JBool(false))
    assert(selects(2) \ "error" \ "errorClass" ===
      JString("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION"))
    assert(script \ "analyze_success" === JBool(false))
  }

  /** The source text of each failed leaf, after checking that its relation was not found. */
  private def missingRelations(text: String, leaves: Seq[JObject]): Seq[String] =
    leaves.filterNot(_ \ "analyze_success" == JBool(true)).map { leaf =>
      assert(errorClass(leaf) === JString("TABLE_OR_VIEW_NOT_FOUND"), leaf)
      val start = text.offsetByCodePoints(0, (leaf \ "start").asInstanceOf[JInt].num.toInt - 1)
      val length = (leaf \ "length").asInstanceOf[JInt].num.toInt
      text.substring(start, text.offsetByCodePoints(start, length))
    }

  test("ANALYZE script isolates IF and CASE arms and carries their common bindings") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val exists = "EXISTS (SELECT * FROM parse_sql_one_arm)"
      Seq(
        ("IF true THEN", s"ELSEIF $exists THEN", "END IF"),
        ("CASE WHEN true THEN", s"WHEN $exists THEN", "END CASE"),
        ("CASE true WHEN true THEN", s"WHEN $exists THEN", "END CASE")
      ).foreach { case (first, second, end) =>
        val text =
          s"""BEGIN
             |  $first
             |    CREATE TEMP VIEW parse_sql_one_arm AS SELECT 1 AS x;
             |    SELECT x AS inside FROM parse_sql_one_arm;
             |    CREATE TEMP VIEW parse_sql_common AS SELECT 2 AS y;
             |  $second
             |    SELECT x FROM parse_sql_one_arm;
             |    CREATE TEMP VIEW PARSE_SQL_COMMON AS SELECT 3 AS y;
             |  ELSE
             |    CREATE TEMP VIEW parse_sql_common AS SELECT 4 AS y;
             |  $end;
             |  SELECT x FROM parse_sql_one_arm;
             |END""".stripMargin
        val results = evalBatch(s"$text; SELECT y FROM parse_sql_common")
        val leaves = nested(results.head)
        val parsed = nested(evalStatement(text, "PARSE"))
        assert(parsed.forall(_ \ "analyze_success" == JNothing))
        assert(parsed.map(_ \ "start") === leaves.map(_ \ "start"))
        assert(leaves.size === 9, leaves)
        assert(missingRelations(text, leaves) ===
          Seq(exists, "SELECT x FROM parse_sql_one_arm", "SELECT x FROM parse_sql_one_arm"))
        assert(results.last \ "select_list" === typedColumns("y" -> jsonInt))
      }
    }
  }

  test("ANALYZE script forgets conditional drops and divergent schemas at a join") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      val text =
        """BEGIN
          |  BEGIN CREATE TEMP VIEW parse_sql_block AS SELECT 1 AS x; END;
          |  SELECT x FROM parse_sql_block;
          |  IF false THEN DROP VIEW parse_sql_block; END IF;
          |  SELECT x FROM parse_sql_block;
          |  IF true THEN CREATE TEMP VIEW parse_sql_diff AS SELECT 1 AS x;
          |  ELSE CREATE TEMP VIEW parse_sql_diff AS SELECT 1L AS x; END IF;
          |  SELECT x FROM parse_sql_diff;
          |  early: BEGIN LEAVE early; CREATE TEMP VIEW parse_sql_left AS SELECT 1; END early;
          |  SELECT * FROM parse_sql_left;
          |  CREATE TEMP VIEW parse_sql_replaced AS SELECT 1 AS x;
          |  IF false THEN CREATE OR REPLACE TEMP VIEW parse_sql_replaced USING parquet;
          |  ELSE SELECT x AS original FROM parse_sql_replaced; END IF;
          |  SELECT x FROM parse_sql_replaced;
          |END""".stripMargin
      val leaves = nested(evalStatement(text))
      assert(leaves(1) \ "select_list" === typedColumns("x" -> jsonInt))
      assert(leaves.length === 16, leaves)
      assert(missingRelations(text, leaves) === Seq(
        "SELECT x FROM parse_sql_block", "SELECT x FROM parse_sql_diff",
        "SELECT * FROM parse_sql_left", "SELECT x FROM parse_sql_replaced"))
    }
  }

  test("ANALYZE script does not export loop-only bindings") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      Seq(
        ("WHILE false DO", "END WHILE"),
        ("FOR SELECT 1 AS id WHERE false DO", "END FOR"),
        ("REPEAT", "UNTIL true END REPEAT"),
        ("lbl: LOOP", "LEAVE lbl; END LOOP")
      ).foreach { case (start, end) =>
        val script = evalStatement(
          s"""BEGIN $start
             |  CREATE TEMP VIEW parse_sql_in_loop AS SELECT 1 AS x;
             |  SELECT x FROM parse_sql_in_loop;
             |$end;
             |SELECT x FROM parse_sql_in_loop; END""".stripMargin)
        val leaves = nested(script)
        assert(leaves.init.forall(_ \ "analyze_success" == JBool(true)), script)
        assert(leaves.init.exists(_ \ "select_list" == typedColumns("x" -> jsonInt)), script)
        assert(errorClass(leaves.last) === JString("TABLE_OR_VIEW_NOT_FOUND"), script)
      }
    }
  }

  test("ANALYZE script forgets definitions that can change on repetition or continuation") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key -> "true") {
      val copy = "CREATE OR REPLACE TEMP VIEW parse_sql_copy AS SELECT x FROM parse_sql_feed"
      val feed = "CREATE OR REPLACE TEMP VIEW parse_sql_feed AS SELECT 1L AS x"
      Seq(
        s"WHILE true DO $copy; $feed; END WHILE",
        s"BEGIN DECLARE CONTINUE HANDLER FOR SQLEXCEPTION $feed; SELECT 1 / 0; $copy; END"
      ).foreach { flow =>
        val text =
          s"""BEGIN
             |  CREATE TEMP VIEW parse_sql_feed AS SELECT 1 AS x;
             |  CREATE TEMP VIEW parse_sql_copy AS SELECT 1 AS x;
             |  $flow;
             |  SELECT x FROM parse_sql_copy;
             |END""".stripMargin
        val leaves = nested(evalStatement(text))
        // The first normal visit still sees INT. Repeating the loop or resuming from the handler
        // can instead make the same definition select BIGINT.
        assert(missingRelations(text, leaves) === Seq("SELECT x FROM parse_sql_copy"))
      }
    }
  }

  test("ANALYZE script isolates handlers from protected statements and each other") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      val text =
        """BEGIN
          |  CREATE TEMP VIEW parse_sql_stable AS SELECT 1 AS x;
          |  CREATE TEMP VIEW parse_sql_changed AS SELECT 2 AS x;
          |  BEGIN
          |    DECLARE EXIT HANDLER FOR SQLSTATE '22012' BEGIN
          |      CREATE TEMP VIEW parse_sql_handled AS SELECT x FROM parse_sql_stable;
          |      SELECT x AS inside FROM parse_sql_handled;
          |    END;
          |    DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN
          |      SELECT x FROM parse_sql_handled;
          |      SELECT x FROM parse_sql_body_only;
          |      SELECT x FROM parse_sql_changed;
          |    END;
          |    DROP VIEW parse_sql_changed;
          |    CREATE TEMP VIEW parse_sql_changed AS SELECT 3 AS x;
          |    CREATE TEMP VIEW parse_sql_body_only AS SELECT x FROM parse_sql_changed;
          |  END;
          |  SELECT x FROM parse_sql_handled;
          |  SELECT x FROM parse_sql_body_only;
          |  SELECT x FROM parse_sql_stable;
          |END""".stripMargin
      val leaves = nested(evalStatement(text))
      assert(leaves.length === 13, leaves)
      assert(missingRelations(text, leaves) === Seq(
        "SELECT x FROM parse_sql_handled", "SELECT x FROM parse_sql_body_only",
        "SELECT x FROM parse_sql_changed", "SELECT x FROM parse_sql_handled",
        "SELECT x FROM parse_sql_body_only"))
      assert(leaves.last \ "select_list" === typedColumns("x" -> jsonInt))

      val single = evalStatement(
        """BEGIN
          |  DECLARE EXIT HANDLER FOR NOT FOUND DECLARE handler_local INT;
          |  DECLARE EXIT HANDLER FOR SQLEXCEPTION SELECT handler_local;
          |  SELECT 1;
          |END""".stripMargin)
      assert(errorClass(nested(single)(1)) === JString("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION"))
    }
  }

  test("ANALYZE script binds FOR loop columns and control-flow conditions") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val script = evalStatement(
        """BEGIN
          |  DECLARE c INT DEFAULT 0;
          |  WHILE c < 3 DO
          |    SET c = c + 1;
          |  END WHILE;
          |  FOR r AS SELECT 1 AS id, 'n' AS name DO
          |    SELECT id AS i, r.name AS n, c AS k;
          |  END FOR;
          |  IF c = 3 THEN SELECT c AS done; END IF;
          |END""".stripMargin)
      assert(script \ "analyze_success" === JBool(true))
      val statements = nested(script)
      assert(statements.length === 7)
      assert(statements(1) \ "select_list" === typedColumns("condition" -> jsonBoolean))
      assert(statements(4) \ "select_list" === typedColumns(
        "i" -> jsonInt, "n" -> jsonString, "k" -> jsonInt))
    }
  }

  test("ANALYZE script analyzes handler bodies and simple CASE branches in scope") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val script = evalStatement(
        """BEGIN
          |  DECLARE code STRING DEFAULT 'x';
          |  DECLARE EXIT HANDLER FOR SQLEXCEPTION SELECT code AS failed;
          |  CASE code
          |    WHEN 'x' THEN SELECT 1 AS one;
          |    ELSE SELECT code || '!' AS other;
          |  END CASE;
          |END""".stripMargin)
      assert(script \ "analyze_success" === JBool(true))
      val selected = nested(script).map(_ \ "select_list").collect {
        case JArray(List(column)) => column
      }
      assert(selected === List(
        "failed" -> jsonString,
        "condition" -> jsonBoolean,
        "one" -> jsonInt,
        "other" -> jsonString).map { case (name, dataType) =>
          JObject("name" -> JArray(List(JString(name))), "type" -> dataType)
        })
    }
  }

  private def withScriptCursors(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.PARSE_SQL_ENABLED.key -> "true",
      SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
      SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false")(f)
  }

  test("ANALYZE resolves the cursor query against the tables visible at each OPEN") {
    withScriptCursors {
      val text =
        """BEGIN
          |  DECLARE x BIGINT;
          |  DECLARE c CURSOR FOR SELECT abs(id) AS n FROM parse_sql_cur_t;
          |  CREATE TABLE parse_sql_cur_t USING parquet AS SELECT -1 AS id;
          |  OPEN c;
          |  FETCH c INTO x;
          |  CLOSE c;
          |  CREATE TEMP VIEW parse_sql_cur_t AS SELECT -2L AS id;
          |  OPEN c;
          |  FETCH c INTO x;
          |  CLOSE c;
          |END""".stripMargin
      val parsed = nested(evalStatement(text, "PARSE"))(1)
      assert(parsed \ "source_table_references" === JArray(List(ref("parse_sql_cur_t"))))
      assert(parsed \ "function_references" === JArray(List(ref("abs"))))
      assert(parsed \ "select_list" === JArray(List(JObject("name" -> ref("n")))))
      assert(parsed \ "analyze_success" === JNothing)

      val script = evalStatement(text)
      val leaves = nested(script)
      assert(script \ "analyze_success" === JBool(true), script)
      assert(leaves.size === 10)
      assert(leaves.forall(_ \ "analyze_success" == JBool(true)), leaves)
      val table = ref("spark_catalog", "default", "parse_sql_cur_t")
      val temp = ref("system", "session", "parse_sql_cur_t")
      val declare = leaves(1)
      assert(!(declare \ "source_table_references").children.contains(table))
      assert((declare \ "select_list").children.forall(_ \ "type" == JNothing))
      Seq((leaves(3), table, jsonInt), (leaves(7), temp, jsonBigint)).foreach {
        case (open, expectedSource, expectedType) =>
          assert(open \ "source_table_references" === JArray(List(expectedSource)), open)
          assert(open \ "function_references" === JArray(List(ref("system", "builtin", "abs"))))
          assert(open \ "select_list" === typedColumns("n" -> expectedType))
      }
      assert(!spark.catalog.tableExists("parse_sql_cur_t"))
    }
  }

  test("ANALYZE resolves shadowed and qualified cursors only within their block") {
    withScriptCursors {
      val script = evalStatement(
        """BEGIN
          |  DECLARE x INT;
          |  outer_lbl: BEGIN
          |    DECLARE c CURSOR FOR SELECT :outer_arg;
          |    inner_lbl: BEGIN
          |      DECLARE c CURSOR FOR SELECT :inner_arg;
          |      OPEN c USING 1 AS inner_arg;
          |      OPEN outer_lbl.c USING 2 AS outer_arg;
          |      CLOSE inner_lbl.c;
          |      FETCH outer_lbl.c INTO x;
          |      CLOSE outer_lbl.c;
          |    END inner_lbl;
          |    IF true THEN OPEN c USING 3 AS outer_arg; CLOSE c; END IF;
          |  END outer_lbl;
          |  FETCH c INTO x;
          |  OPEN outer_lbl.c;
          |  CLOSE missing_cur;
          |END""".stripMargin)
      val leaves = nested(script)
      assert(script \ "analyze_success" === JBool(false))
      assert(leaves.dropRight(3).forall(_ \ "analyze_success" == JBool(true)), leaves)
      assert(leaves.takeRight(3).map(errorClass) === List.fill(3)(JString("CURSOR_NOT_FOUND")))
      assert(errorClass(evalStatement("OPEN c")) === JString("CURSOR_OUTSIDE_SCRIPT"))

      val caller = evalCall(
        """BEGIN
          |  DECLARE c CURSOR FOR SELECT 1;
          |  SELECT parse_sql('BEGIN OPEN c; END', 'ANALYZE');
          |END""".stripMargin).head
      assert(errorClass(nested(caller).head) === JString("CURSOR_NOT_FOUND"))
    }
  }

  test("ANALYZE OPEN and CLOSE respect case sensitivity for cursor names") {
    val text =
      """BEGIN
        |  blk: BEGIN
        |    DECLARE MixedCur CURSOR FOR SELECT 1 AS n;
        |    OPEN mixedcur;
        |    CLOSE blk.MIXEDCUR;
        |    OPEN blk.MixedCur;
        |    CLOSE MixedCur;
        |  END blk;
        |END""".stripMargin
    withScriptCursors {
      Seq(false, true).foreach { sensitive =>
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> sensitive.toString) {
          val List(declare, open, close, exactOpen, exactClose) = nested(evalStatement(text))
          assert(declare \ "analyze_success" === JBool(true))
          if (sensitive) {
            assert(errorClass(open) === JString("CURSOR_NOT_FOUND"), open)
            assert(errorClass(close) === JString("CURSOR_NOT_FOUND"), close)
          } else {
            assert(open \ "select_list" === typedColumns("n" -> jsonInt), open)
            assert(close \ "analyze_success" === JBool(true), close)
          }
          assert(exactOpen \ "select_list" === typedColumns("n" -> jsonInt), exactOpen)
          assert(exactClose \ "analyze_success" === JBool(true), exactClose)
        }
      }
    }
  }

  test("ANALYZE keeps common cursor declarations across branches and dynamic CLOSE") {
    withScriptCursors {
      val text =
        """BEGIN
          |  IF false THEN
          |    DECLARE shared_cur CURSOR FOR SELECT 1 AS n;
          |    DECLARE branch_cur CURSOR FOR SELECT 2 AS n;
          |  ELSE
          |    DECLARE shared_cur CURSOR FOR SELECT 1 AS n;
          |  END IF;
          |  OPEN shared_cur;
          |  EXECUTE IMMEDIATE 'CLOSE shared_cur';
          |  OPEN branch_cur;
          |END""".stripMargin
      val statements = nested(evalStatement(text))
      assert(statements.init.forall(_ \ "analyze_success" == JBool(true)), statements)
      assert(statements(4) \ "select_list" === typedColumns("n" -> jsonInt))
      assert(errorClass(statements.last) === JString("CURSOR_NOT_FOUND"))
    }
  }

  test("ANALYZE binds cursor USING arguments independently of the containing script") {
    withScriptCursors {
      val text =
        """BEGIN
          |  DECLARE x, y INT;
          |  DECLARE a CURSOR FOR SELECT ? - ? AS diff;
          |  DECLARE b CURSOR FOR SELECT :lhs - :rhs AS diff;
          |  OPEN a USING :p AS ignored, 1;
          |  FETCH a INTO x;
          |  CLOSE a;
          |  OPEN b USING 1 AS rhs, x AS lhs;
          |  FETCH b INTO y;
          |  CLOSE b;
          |  SELECT y AS answer, :p AS p;
          |END""".stripMargin
      checkAnswer(spark.sql(text, Map("p" -> 7)), Row(5, 7))
      val script = evalCall(s"SELECT parse_sql('$text', 'ANALYZE', parameter_markers => " +
        "array(named_struct('name', 'p', 'type', 'INT')))").head
      assert(script \ "analyze_success" === JBool(true), script)
      val stmts = nested(script)
      assert(script \ "parameter_markers" === JObject("named" -> ref("p")))
      assert(stmts(1) \ "parameter_markers" === JObject("unnamed_count" -> JInt(2)))
      assert(stmts(2) \ "parameter_markers" \ "named" === ref("lhs", "rhs"))
      assert(stmts(3) \ "select_list" === typedColumns("diff" -> jsonInt))
      assert(stmts(6) \ "select_list" === typedColumns("diff" -> jsonInt))
      assert(stmts.last \ "select_list" === typedColumns("answer" -> jsonInt, "p" -> jsonInt))

      // The script's :p is bound, but it does not supply the cursor's :p at OPEN.
      val unbound = evalCall(
        """SELECT parse_sql('BEGIN DECLARE c CURSOR FOR SELECT :p; OPEN c; SELECT :p AS p; END',
          | 'ANALYZE', parameter_markers => array(named_struct('name', 'p', 'type', 'INT')))
          |""".stripMargin).head
      val List(declare, open, select) = nested(unbound)
      assert(declare \ "analyze_success" === JBool(true), declare)
      assert(errorClass(open) === JString("UNBOUND_SQL_PARAMETER"), open)
      assert(select \ "select_list" === typedColumns("p" -> jsonInt))
    }
  }

  test("ANALYZE validates the USING arguments at OPEN") {
    withScriptCursors {
      val script = evalStatement(
        """BEGIN
          |  DECLARE n CURSOR FOR SELECT :p;
          |  DECLARE p CURSOR FOR SELECT 1 AS n LIMIT ?;
          |  OPEN n USING 1;
          |  OPEN p USING (SELECT 1);
          |  OPEN p USING 1;
          |END""".stripMargin)
      val List(declareN, declareP, unnamed, subquery, valid) = nested(script)
      assert(Seq(declareN, declareP).forall(_ \ "analyze_success" == JBool(true)))
      assert(errorClass(unnamed) === JString("ALL_PARAMETERS_MUST_BE_NAMED"), unnamed)
      assert(errorClass(subquery) === JString("UNSUPPORTED_EXPR_FOR_PARAMETER"), subquery)
      assert(valid \ "select_list" === typedColumns("n" -> jsonInt), valid)
    }
  }

  test("ANALYZE reports cursor query errors at OPEN in cursor-relative code points") {
    withScriptCursors {
      withSQLConf(SQLConf.RUN_SQL_ON_FILES.key -> "true") {
        withTempPath { missing =>
          val uri = missing.toURI.toASCIIString
          val script = evalStatement(
            s"""BEGIN
               |  DECLARE c CURSOR FOR SELECT /* $emoji */ missing_col;
               |  DECLARE d CURSOR FOR SELECT :lo, /* $emoji */ missing_col;
               |  DECLARE f CURSOR FOR SELECT * FROM parquet.`$uri`;
               |  OPEN c;
               |  OPEN d USING 1 AS lo;
               |  OPEN f;
               |END""".stripMargin)
          val leaves = nested(script)
          assert(script \ "analyze_success" === JBool(false))
          assert(leaves.take(3).forall(_ \ "analyze_success" == JBool(true)), leaves)
          Seq(("c", leaves(3), 16), ("d", leaves(4), 21)).foreach { case (name, open, start) =>
            assert(errorClass(open) === JString("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION"), open)
            val ctx = queryContext(open)
            assert(ctx \ "objectType" === JString("CURSOR"))
            assert(ctx \ "objectName" === JString(name))
            assert(ctx \ "startIndex" === JInt(start))
            assert(ctx \ "stopIndex" === JInt(start + "missing_col".length - 1))
            assert(ctx \ "fragment" === JString("missing_col"))
          }
          assert(errorClass(leaves(5)) === JString("PATH_NOT_FOUND"), leaves(5))
          assert(leaves(5) \ "error" \ "messageParameters" \ "path" === JString(uri))
        }
      }
    }
  }

  test("ANALYZE system.session overlays do not change persistent view bodies") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_pv_base") {
        withView("parse_sql_pv") {
          sql("CREATE TABLE parse_sql_pv_base (a INT) USING parquet")
          sql("CREATE VIEW parse_sql_pv AS SELECT a FROM parse_sql_pv_base")
          val results = evalCall(
            """SELECT parse_sql(
              |  'SELECT * FROM parse_sql_pv',
              |  'ANALYZE',
              |  relations => array(named_struct(
              |    'name', 'system.session.parse_sql_pv_base', 'schema', 'z STRING')))
              |""".stripMargin)
          assert(results.head \ "analyze_success" === JBool(true))
          assert(results.head \ "select_list" === typedColumns("a" -> jsonInt))
        }
      }
    }
  }

  test("ANALYZE INSERT into an overlay honors a column list") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val results = evalCall(
        """SELECT parse_sql(
          |  'INSERT INTO t (b, a) VALUES (''x'', 1); INSERT INTO t (b) VALUES (''y'')',
          |  'ANALYZE',
          |  relations => array(named_struct('name', 't', 'schema', 'a INT, b STRING')))
          |""".stripMargin)
      assert(results.map(_ \ "analyze_success") === List(JBool(true), JBool(true)))
    }
  }

  test("ANALYZE script applies the interpreter's local variable rules") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val script = evalStatement(
        """BEGIN
          |  DECLARE OR REPLACE v INT;
          |  DECLARE system.session.w INT;
          |  DROP TEMPORARY VARIABLE IF EXISTS u;
          |END""".stripMargin)
      assert(nested(script).map(errorClass) === List(
        JString("INVALID_VARIABLE_DECLARATION.REPLACE_LOCAL_VARIABLE"),
        JString("INVALID_VARIABLE_DECLARATION.QUALIFIED_LOCAL_VARIABLE"),
        JString("UNSUPPORTED_FEATURE.SQL_SCRIPTING_DROP_TEMPORARY_VARIABLE")))
    }
  }

  private def queryContext(statement: JObject): JObject =
    statement \ "error" \ "queryContext" match {
      case JArray(List(ctx: JObject)) => ctx
      case other => fail(s"expected one query context, got: $other")
    }

  private val emoji = new String(Character.toChars(0x1F600))

  test("ANALYZE dynamic OPEN resolves USING and the cursor query in their own scopes") {
    withScriptCursors {
      val List(sessionVar, script) = evalBatch(
        """DECLARE dyn_v STRING;
          |BEGIN
          |  DECLARE c CURSOR FOR SELECT abs(dyn_v) AS n, :p AS arg FROM dyn_source;
          |  CREATE TEMP VIEW dyn_source AS SELECT 1 AS id;
          |  BEGIN
          |    DECLARE dyn_v BIGINT;
          |    EXECUTE IMMEDIATE 'OPEN c USING dyn_v AS p';
          |    EXECUTE IMMEDIATE 'EXECUTE IMMEDIATE ?' USING 'OPEN c USING dyn_v AS p';
          |  END;
          |END""".stripMargin)
      assert(sessionVar \ "analyze_success" === JBool(true), sessionVar)
      assert(script \ "analyze_success" === JBool(true), script)
      val List(_, _, _, direct, nestedOpen) = nested(script)
      Seq(direct, nestedOpen).foreach { open =>
        assert(open \ "statement_identifier" === JString("EXECUTE IMMEDIATE"))
        assert(open \ "source_table_references" === JArray(List(
          ref("system", "session", "dyn_source"))))
        assert(open \ "function_references" === JArray(List(ref("system", "builtin", "abs"))))
        assert(open \ "select_list" === typedColumns("n" -> jsonBigint, "arg" -> jsonString))
        assert(open \ "parameter_markers" === JNothing)
      }
    }
  }

  test("ANALYZE checks the cursor body for a dynamic OPEN but not for EXPLAIN") {
    withScriptCursors {
      val script = evalStatement(
        """BEGIN
          |  DECLARE c CURSOR FOR SELECT missing_col;
          |  EXPLAIN EXECUTE IMMEDIATE 'OPEN c';
          |  EXECUTE IMMEDIATE 'EXPLAIN OPEN c';
          |  EXECUTE IMMEDIATE 'OPEN c';
          |END""".stripMargin)
      val leaves = nested(script)
      assert(leaves.size === 4)
      assert(leaves.init.forall(_ \ "analyze_success" == JBool(true)), script)
      val open = leaves.last
      assert(script \ "analyze_success" === JBool(false))
      assert(errorClass(open) === JString("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION"), open)
      val ctx = queryContext(open)
      assert(ctx \ "objectType" === JString("CURSOR"))
      assert(ctx \ "objectName" === JString("c"))
      assert(ctx \ "startIndex" === JInt(8))
      assert(ctx \ "fragment" === JString("missing_col"))
    }
  }

  test("ANALYZE script EXECUTE IMMEDIATE hides script locals and allows session variable DDL") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val script = evalStatement(
        """BEGIN
          |  DECLARE x INT DEFAULT 1;
          |  EXECUTE IMMEDIATE 'SELECT x AS y';
          |  EXECUTE IMMEDIATE 'DECLARE OR REPLACE VARIABLE v INT';
          |  EXECUTE IMMEDIATE 'SELECT ? AS y' USING x;
          |  EXECUTE IMMEDIATE 'DROP TEMPORARY VARIABLE IF EXISTS v';
          |END""".stripMargin)
      val stmts = nested(script)
      assert(stmts(1) \ "analyze_success" === JBool(false), stmts(1))
      assert(stmts(2) \ "analyze_success" === JBool(true), stmts(2))
      assert(stmts(3) \ "analyze_success" === JBool(true), stmts(3))
      assert(stmts(3) \ "select_list" === typedColumns("y" -> jsonInt), stmts(3))
      assert(stmts(4) \ "analyze_success" === JBool(true), stmts(4))
    }
  }

  test("ANALYZE error indexes are code points relative to each statement") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val top = evalStatement(s"SELECT '$emoji' AS e, missing_col")
      val topCtx = queryContext(top)
      assert(topCtx \ "startIndex" === JInt(18))
      assert(topCtx \ "stopIndex" === JInt(28))
      assert(topCtx \ "fragment" === JString("missing_col"))

      val script = evalStatement(s"BEGIN SELECT '$emoji' AS e; SELECT missing_col; END")
      val failed = nested(script)(1)
      assert(failed \ "start" === JInt(24))
      val nestedCtx = queryContext(failed)
      assert(nestedCtx \ "objectType" === JString(""))
      assert(nestedCtx \ "startIndex" === JInt(8))
      assert(nestedCtx \ "stopIndex" === JInt(18))
      assert(nestedCtx \ "fragment" === JString("missing_col"))
    }
  }

  test("ANALYZE nested errors keep positions from an EXECUTE IMMEDIATE or view body") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      // These inner indexes also fall inside the outer statement's range in the script.
      val execute = evalStatement("BEGIN EXECUTE IMMEDIATE 'SELECT missing_col'; END")
      val executeCtx = queryContext(nested(execute).head)
      assert(executeCtx \ "objectType" === JString("EXECUTE IMMEDIATE"))
      assert(executeCtx \ "startIndex" === JInt(8))
      assert(executeCtx \ "stopIndex" === JInt(18))
      assert(executeCtx \ "fragment" === JString("missing_col"))

      val table = "parse_sql_ctx_base"
      val view = "parse_sql_ctx_view"
      withTable(table) {
        withView(view) {
          sql(s"CREATE TABLE $table (a INT) USING parquet")
          sql(s"CREATE VIEW $view AS SELECT * FROM $table")
          sql(s"DROP TABLE $table")
          val ctx = queryContext(nested(evalStatement(s"BEGIN SELECT * FROM $view; END")).head)
          assert(ctx \ "objectType" === JString("VIEW"))
          assert(ctx \ "objectName" === JString(s"spark_catalog.default.$view"))
          assert(ctx \ "startIndex" === JInt(15))
          assert(ctx \ "stopIndex" === JInt(14 + table.length))
          assert(ctx \ "fragment" === JString(table))
        }
      }
    }
  }

  test("ANALYZE does not attribute a shared CASE operand error to its WHEN value") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val script = evalStatement("BEGIN CASE missing_col WHEN 1 THEN SELECT 1; END CASE; END")
      val ctx = queryContext(nested(script).head)
      assert(ctx \ "fragment" === JString("missing_col"))
      assert(ctx \ "startIndex" === JNothing)
      assert(ctx \ "stopIndex" === JNothing)
    }
  }

  test("ANALYZE script conditions must be BOOLEAN") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val script = evalStatement(
        s"BEGIN IF 1 THEN SELECT '$emoji'; ELSEIF '$emoji' THEN SELECT 1; END IF; END")
      val statements = nested(script)
      Seq(statements.head -> "1", statements(2) -> s"'$emoji'").foreach { case (condition, text) =>
        assert(condition \ "analyze_success" === JBool(false))
        assert(errorClass(condition) === JString("INVALID_BOOLEAN_STATEMENT"))
        assert(condition \ "error" \ "messageParameters" \ "invalidStatement" === JString(text))
      }
    }
  }

  test("ANALYZE binds parameter markers in subqueries and CTEs") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val results = evalCall(
        """SELECT parse_sql(
          |  'SELECT (SELECT :p) AS x; WITH c AS (SELECT :p AS v) SELECT v FROM c',
          |  'ANALYZE',
          |  parameter_markers => array(named_struct('name', 'p', 'type', 'INT')))
          |""".stripMargin)
      assert(results.map(_ \ "analyze_success") === List(JBool(true), JBool(true)))
      assert(results(0) \ "select_list" === typedColumns("x" -> jsonInt))
      assert(results(1) \ "select_list" === typedColumns("v" -> jsonInt))
    }
  }

  test("ANALYZE OPEN reports the PATH owner of a bound routine name once") {
    withScriptCursors {
      val text =
        """BEGIN
          |  DECLARE x, y INT;
          |  DECLARE c CURSOR FOR SELECT IDENTIFIER(:f)(1) AS a, IDENTIFIER(:f)(2) AS b;
          |  OPEN c USING 'abs' AS f;
          |  FETCH c INTO x, y;
          |  CLOSE c;
          |  SELECT x, y;
          |END""".stripMargin
      checkAnswer(spark.sql(text), Row(1, 2))
      spark.udf.register("abs", (i: Int) => i.toLong)
      try {
        for {
          legacy <- Seq(false, true)
          (path, owner, dataType) <- Seq(
            ("system.builtin, system.session", "builtin", jsonInt),
            ("system.session, system.builtin", "session", jsonBigint))
        } {
          withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> legacy.toString) {
            val script = evalCall(s"SELECT parse_sql('${text.replace("'", "''")}', 'ANALYZE', " +
              s"current_path => '$path')").head
            assert(script \ "analyze_success" === JBool(true), script)
            val List(_, declaration, open, _, _, _) = nested(script)
            assert(declaration \ "function_references" === JNothing)
            assert(open \ "function_references" === JArray(List(ref("system", owner, "abs"))))
            assert(open \ "select_list" === typedColumns("a" -> dataType, "b" -> dataType))
          }
        }
      } finally {
        spark.sessionState.catalog.dropTempFunction("abs", ignoreIfNotExists = true)
      }
    }
  }

  test("ANALYZE OPEN distinguishes a bound table function from a bound column name") {
    withScriptCursors {
      val script = evalStatement(
        """BEGIN
          |  DECLARE c CURSOR FOR SELECT IDENTIFIER(:col) AS n FROM IDENTIFIER(:tvf)(abs(-2));
          |  OPEN c USING 'range' AS tvf, 'id' AS col;
          |END""".stripMargin)
      assert(script \ "analyze_success" === JBool(true), script)
      val open = nested(script).last
      assert(open \ "function_references" === JArray(List(
        ref("system", "builtin", "abs"), ref("system", "builtin", "range"))))
      assert(open \ "select_list" === typedColumns("n" -> jsonBigint))
    }
  }

  test("ANALYZE reports a supplied global temp relation under the global temp database") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val globalDb = spark.sessionState.conf.getConf(StaticSQLConf.GLOBAL_TEMP_DATABASE)
      val result = evalCall(
        s"SELECT parse_sql('SELECT a FROM $globalDb.parse_sql_gt; " +
          s"INSERT INTO $globalDb.parse_sql_gt SELECT 1', 'ANALYZE', " +
          s"relations => array(named_struct('name', '$globalDb.parse_sql_gt', 'schema', 'a INT')))")
      assert(result.head \ "source_table_references" === JArray(List(
        ref("spark_catalog", globalDb, "parse_sql_gt"))), result)
      assert(result(1) \ "analyze_success" === JBool(true), result)
      assert(result(1) \ "target_table_references" === JArray(List(
        ref("spark_catalog", globalDb, "parse_sql_gt"))), result)
    }
  }

  test("ANALYZE reports an INSERT target on a supplied relation") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val result = evalCall(
        "SELECT parse_sql('INSERT INTO parse_sql_ins SELECT 1, ''x''', 'ANALYZE', " +
          "relations => array(named_struct('name', 'parse_sql_ins', 'schema', 'a INT, b STRING')))")
      assert(result.head \ "analyze_success" === JBool(true), result)
      assert(result.head \ "target_table_references" === JArray(List(
        ref("spark_catalog", "default", "parse_sql_ins"))), result)
      assert(result.head \ "select_list" === typedColumns("a" -> jsonInt, "b" -> jsonString),
        result)
    }
  }

  test("ANALYZE qualifies an unqualified supplied relation with the call's schema") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withDatabase("parse_sql_rs") {
        sql("CREATE DATABASE parse_sql_rs")
        val result = evalCall(
          "SELECT parse_sql('SELECT a FROM parse_sql_rs_u', 'ANALYZE', " +
            "current_schema => 'parse_sql_rs', " +
            "relations => array(named_struct('name', 'parse_sql_rs_u', 'schema', 'a INT')))")
        assert(result.head \ "analyze_success" === JBool(true), result)
        assert(result.head \ "source_table_references" === JArray(List(
          ref("spark_catalog", "parse_sql_rs", "parse_sql_rs_u"))), result)
      }
    }
  }

  test("ANALYZE resolves a view body in the view's own schema") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withDatabase("parse_sql_vw_a", "parse_sql_vw_b") {
        sql("CREATE DATABASE parse_sql_vw_a")
        sql("CREATE DATABASE parse_sql_vw_b")
        sql("CREATE TABLE parse_sql_vw_a.t (a INT) USING parquet")
        sql("CREATE TABLE parse_sql_vw_b.t (a STRING) USING parquet")
        // The body names `t` unqualified, so it is created while parse_sql_vw_a is current.
        sql("USE parse_sql_vw_a")
        try {
          sql("CREATE VIEW v AS SELECT a FROM t")
        } finally {
          sql("USE default")
        }
        val result = evalCall(
          "SELECT parse_sql('SELECT a FROM parse_sql_vw_a.v', 'ANALYZE', " +
            "current_schema => 'parse_sql_vw_b')")
        assert(result.head \ "analyze_success" === JBool(true), result)
        assert(result.head \ "select_list" === typedColumns("a" -> jsonInt), result)
      }
    }
  }

  test("ANALYZE resolves an EXECUTE IMMEDIATE body under the call's schema") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withDatabase("parse_sql_ei_s") {
        sql("CREATE DATABASE parse_sql_ei_s")
        sql("CREATE TABLE parse_sql_ei_s.parse_sql_ei_t (a INT) USING parquet")
        withTable("parse_sql_ei_t") {
          sql("CREATE TABLE parse_sql_ei_t (a STRING) USING parquet")
          val result = evalCall(
            "SELECT parse_sql('EXECUTE IMMEDIATE ''SELECT a FROM parse_sql_ei_t''', " +
              "'ANALYZE', current_schema => 'parse_sql_ei_s')")
          assert(result.head \ "analyze_success" === JBool(true), result)
          // The default table is a STRING, so the INT type shows the call's schema was used.
          assert(result.head \ "select_list" === typedColumns("a" -> jsonInt), result)
        }
      }
    }
  }

  test("ANALYZE hides supplied locals from an EXECUTE IMMEDIATE body") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val overlay = "variables => array(named_struct('name', 'proc.p', 'type', 'INT'))"
      val direct = evalCall(s"SELECT parse_sql('SELECT proc.p AS x', 'ANALYZE', $overlay)")
      assert(direct.head \ "analyze_success" === JBool(true), direct)
      val dynamic = evalCall(
        s"SELECT parse_sql('EXECUTE IMMEDIATE ''SELECT proc.p AS x''', 'ANALYZE', $overlay)")
      assert(dynamic.head \ "analyze_success" === JBool(false), dynamic)
    }
  }

  test("ANALYZE shows session variables to an EXECUTE IMMEDIATE body") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val overlay = "variables => array(named_struct('name', 'v', 'type', 'INT'))"
      val dynamic = evalCall(
        s"SELECT parse_sql('EXECUTE IMMEDIATE ''SELECT v AS x''', 'ANALYZE', $overlay)")
      assert(dynamic.head \ "analyze_success" === JBool(true), dynamic)
      assert(dynamic.head \ "select_list" === typedColumns("x" -> jsonInt), dynamic)
    }
  }

  test("ANALYZE checks the REPLACE forms of an INSERT into a supplied relation") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val overlay = "relations => array(named_struct('name', 'parse_sql_rep', 'schema', 'a INT'))"
      def analyzeInsert(insert: String): JObject =
        evalCall(s"SELECT parse_sql('$insert', 'ANALYZE', $overlay)").head

      val where = analyzeInsert("INSERT INTO parse_sql_rep REPLACE WHERE a > 0 SELECT 1")
      assert(where \ "analyze_success" === JBool(true), where)

      val notBoolean = analyzeInsert("INSERT INTO parse_sql_rep REPLACE WHERE a SELECT 1")
      assert(notBoolean \ "analyze_success" === JBool(false), notBoolean)
      assert(errorClass(notBoolean) === JString("DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN"),
        notBoolean)

      val usingForm = analyzeInsert("INSERT INTO parse_sql_rep REPLACE USING (a) SELECT 1")
      assert(usingForm \ "analyze_success" === JBool(false), usingForm)
    }
  }

  test("ANALYZE types an INSERT with a static partition or BY NAME on a supplied relation") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString) {
      val inserts = evalCall(
        """SELECT parse_sql(
          | 'INSERT INTO parse_sql_part PARTITION (a = 42) SELECT true;
          |  INSERT INTO parse_sql_part BY NAME SELECT true AS b, 1 AS a',
          | 'ANALYZE', relations => array(named_struct(
          |   'name', 'parse_sql_part', 'schema', 'a BIGINT, b BOOLEAN')))""".stripMargin)
      assert(inserts.size === 2)
      inserts.foreach { insert =>
        assert(insert \ "analyze_success" === JBool(true), insert)
        assert(insert \ "select_list" === typedColumns("a" -> jsonBigint, "b" -> jsonBoolean))
      }
    }
  }

  test("ANALYZE does not let a supplied relation stand in for a catalog command target") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val overlay = "relations => array(named_struct('name', 'parse_sql_tgt', 'schema', 'a INT'))"
      val statements = Seq(
        "ALTER TABLE parse_sql_tgt RENAME COLUMN a TO b",
        "ALTER TABLE parse_sql_tgt ALTER COLUMN a TYPE BIGINT",
        "ALTER TABLE parse_sql_tgt DROP COLUMN IF EXISTS a",
        "CREATE INDEX idx ON TABLE parse_sql_tgt (a)",
        "ALTER TABLE parse_sql_tgt ADD CONSTRAINT c CHECK (a > 0)",
        "CACHE TABLE parse_sql_tgt",
        "UNCACHE TABLE parse_sql_tgt")
      statements.foreach { statement =>
        // The catalog has no parse_sql_tgt, so the target must not resolve to the overlay.
        val j = evalCall(s"SELECT parse_sql('$statement', 'ANALYZE', $overlay)").head
        assert(j \ "analyze_success" === JBool(false), j)
        assert(errorClass(j) === JString("TABLE_OR_VIEW_NOT_FOUND"), j)
      }
    }
  }

  test("ANALYZE binds markers inside EXPLAIN and DESCRIBE QUERY") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val explain = evalCall(
        "SELECT parse_sql('EXPLAIN SELECT ? AS x', 'ANALYZE', " +
          "parameter_markers => array(named_struct('name', '?', 'type', 'INT')))")
      assert(explain.head \ "analyze_success" === JBool(true), explain)
      val describe = evalCall(
        "SELECT parse_sql('DESCRIBE QUERY SELECT :p AS x', 'ANALYZE', " +
          "parameter_markers => array(named_struct('name', 'p', 'type', 'STRING')))")
      assert(describe.head \ "analyze_success" === JBool(true), describe)
    }
  }

  test("ANALYZE reports an invalid relation schema on each statement") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      Seq("a", "INT", "STRUCT<>").foreach { schema =>
        val result = evalCall(
          "SELECT parse_sql('SELECT 1; SELECT 2', 'ANALYZE', " +
            s"relations => array(named_struct('name', 'parse_sql_bad', 'schema', '$schema')))")
        assert(result.length === 2, result)
        result.foreach { j =>
          assert(j \ "parse_success" === JBool(true), j)
          assert(j \ "analyze_success" === JBool(false), j)
          assert(errorClass(j) === JString("INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT"), j)
          assert(j \ "error" \ "messageParameters" \ "invalidValue" === JString(s"'$schema'"))
        }
      }
    }
  }

  test("ANALYZE fails the outer query for a blank current_catalog") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val e = intercept[Exception] {
        spark.sql("SELECT parse_sql('SELECT 1', 'ANALYZE', current_catalog => ' ')").collect()
      }
      assert(e.getMessage.contains("PARSE_SQL_CONTEXT"), e.getMessage)
    }
  }

  test("ANALYZE rejects a column as a context argument") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val e = intercept[AnalysisException] {
        spark.sql("SELECT parse_sql('SELECT 1', 'ANALYZE', current_schema => c) " +
          "FROM VALUES ('s') AS t(c)").collect()
      }
      assert(e.getMessage.contains("current_schema"), e.getMessage)
    }
  }

  test("ANALYZE checks a REPLACE WHERE condition against the supplied relation's columns") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val overlay = "relations => array(named_struct('name', 'parse_sql_rw', " +
        "'schema', 'a INT, b STRING'))"
      def analyzeReplace(where: String): JObject = evalCall(
        s"SELECT parse_sql('INSERT INTO parse_sql_rw REPLACE WHERE $where SELECT 1, ''x''', " +
          s"'ANALYZE', $overlay)").head
      val valid = analyzeReplace("startswith(b, ''x'')")
      assert(valid \ "analyze_success" === JBool(true), valid)
      val unknownColumn = analyzeReplace("missing_col = 1")
      assert(unknownColumn \ "analyze_success" === JBool(false), unknownColumn)
      assert(errorClass(unknownColumn).values.toString.startsWith("UNRESOLVED_COLUMN"),
        unknownColumn)
      val unknownFunction = analyzeReplace("no_such_fn(b) = 1")
      assert(unknownFunction \ "analyze_success" === JBool(false), unknownFunction)
      assert(errorClass(unknownFunction).values.toString.startsWith("UNRESOLVED_ROUTINE"),
        unknownFunction)
      val subquery = analyzeReplace("a IN (SELECT 1)")
      assert(subquery \ "analyze_success" === JBool(false), subquery)
      assert(errorClass(subquery) === JString("UNSUPPORTED_FEATURE.OVERWRITE_BY_SUBQUERY"),
        subquery)
    }
  }

  test("ANALYZE reports a context type that cannot be built per statement") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val variables = evalCall(
        "SELECT parse_sql('SELECT 1; SELECT 2', 'ANALYZE', " +
          "variables => array(named_struct('name', 'v', 'type', 'DECIMAL(39, 0)')))")
      assert(variables.size === 2, variables)
      variables.foreach { statement =>
        assert(statement \ "analyze_success" === JBool(false), statement)
        assert(errorClass(statement) === JString("INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT"),
          statement)
      }
      val relations = evalCall(
        "SELECT parse_sql('SELECT 1; SELECT 2', 'ANALYZE', " +
          "relations => array(named_struct('name', 't', " +
          "'schema', 'STRUCT<a: DECIMAL(39, 0)>')))")
      assert(relations.size === 2, relations)
      relations.foreach { statement =>
        assert(errorClass(statement) === JString("INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT"),
          statement)
      }
    }
  }

  test("ANALYZE keeps a view body on the real table with the single-pass resolver") {
    withTable("parse_sql_sp_t") {
      withView("parse_sql_sp_v") {
        // The objects are created before the single-pass resolver is enabled, as it does not
        // support CREATE.
        sql("CREATE TABLE parse_sql_sp_t (a INT) USING parquet")
        sql("CREATE VIEW parse_sql_sp_v AS SELECT a FROM parse_sql_sp_t")
        withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
          val overlay = "relations => array(named_struct('name', 'parse_sql_sp_t', " +
            "'schema', 'b STRING'))"
          val result = evalCall(
            "SELECT parse_sql('SELECT b, a FROM parse_sql_sp_t JOIN parse_sql_sp_v " +
              s"ON true', 'ANALYZE', $overlay)").head
          assert(result \ "analyze_success" === JBool(true), result)
          assert(result \ "select_list" === typedColumns("b" -> jsonString, "a" -> jsonInt),
            result)
        }
      }
    }
  }

  test("ANALYZE with a persistent function of the call's schema leaves the session as it was") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withDatabase("parse_sql_pf_db") {
        sql("CREATE DATABASE parse_sql_pf_db")
        sql("CREATE FUNCTION parse_sql_pf_db.parse_sql_pf(x INT) RETURNS INT RETURN x + 1")
        val analyzed = evalCall(
          "SELECT parse_sql('SELECT parse_sql_pf(1) AS y', 'ANALYZE', " +
            "current_schema => 'parse_sql_pf_db')").head
        assert(analyzed \ "analyze_success" === JBool(true), analyzed)
        assert(spark.catalog.currentDatabase === "default")
        checkAnswer(sql("SELECT parse_sql_pf_db.parse_sql_pf(1)"), Row(2))
      }
    }
  }

  test("ANALYZE names a failing statement's supplied session relation as a session relation") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val overlay = "relations => array(named_struct('name', 'session.parse_sql_ss', " +
        "'schema', 'a INT'))"
      val failing = evalCall(
        s"SELECT parse_sql('SELECT missing_col FROM parse_sql_ss', 'ANALYZE', $overlay)").head
      assert(failing \ "analyze_success" === JBool(false), failing)
      assert(failing \ "source_table_references" === JArray(List(JArray(List(
        JString("system"), JString("session"), JString("parse_sql_ss"))))), failing)
      val insert = evalCall(
        s"SELECT parse_sql('INSERT INTO parse_sql_ss SELECT missing_col', 'ANALYZE', $overlay)")
        .head
      assert(insert \ "target_table_references" === JArray(List(JArray(List(
        JString("system"), JString("session"), JString("parse_sql_ss"))))), insert)
    }
  }

  test("ANALYZE reports a supplied relation name the catalog cannot hold per statement") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val results = evalCall(
        "SELECT parse_sql('SELECT 1; SELECT 2', 'ANALYZE', " +
          "relations => array(named_struct('name', 'spark_catalog.parse_sql_bad', " +
          "'schema', 'a INT')))")
      assert(results.size === 2, results)
      results.foreach { statement =>
        assert(errorClass(statement) === JString("INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT"),
          statement)
      }
    }
  }

  test("ANALYZE types a supplied global temp relation under a v2 current catalog") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      spark.conf.set("spark.sql.catalog.parse_sql_gtcat", classOf[InMemoryCatalog].getName)
      try {
        val overlay = "relations => array(named_struct('name', " +
          "'global_temp.parse_sql_ns.parse_sql_gt', 'schema', 'a INT'))"
        val result = evalCall(
          "SELECT parse_sql('SELECT a FROM global_temp.parse_sql_ns.parse_sql_gt', " +
            s"'ANALYZE', current_catalog => 'parse_sql_gtcat', $overlay)").head
        assert(result \ "analyze_success" === JBool(true), result)
        assert(result \ "select_list" === typedColumns("a" -> jsonInt), result)
      } finally {
        spark.sessionState.catalogManager.reset()
        spark.sessionState.conf.unsetConf("spark.sql.catalog.parse_sql_gtcat")
      }
    }
  }

  test("ANALYZE rejects time travel on a supplied temp view stand-in as the temp view does") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      Seq(
        ("session.parse_sql_tt", "SELECT a FROM system.session.parse_sql_tt VERSION AS OF 1"),
        ("session.parse_sql_tt", "SELECT a FROM session.parse_sql_tt VERSION AS OF 1"),
        ("session.parse_sql_tt", "SELECT a FROM parse_sql_tt VERSION AS OF 1"),
        ("global_temp.parse_sql_tt", "SELECT a FROM global_temp.parse_sql_tt VERSION AS OF 1")
      ).foreach { case (supplied, query) =>
        val overlay = s"relations => array(named_struct('name', '$supplied', 'schema', 'a INT'))"
        val result = evalCall(s"SELECT parse_sql('$query', 'ANALYZE', $overlay)").head
        assert(errorClass(result) === JString("UNSUPPORTED_FEATURE.TIME_TRAVEL"), result)
      }
    }
  }

  test("ANALYZE rejects STREAM reads on supplied temp view and persistent stand-ins") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      Seq(
        ("session.parse_sql_st", "SELECT a FROM STREAM system.session.parse_sql_st"),
        ("session.parse_sql_st", "SELECT a FROM STREAM session.parse_sql_st"),
        ("session.parse_sql_st", "SELECT a FROM STREAM parse_sql_st"),
        ("global_temp.parse_sql_st", "SELECT a FROM STREAM global_temp.parse_sql_st")
      ).foreach { case (supplied, query) =>
        val overlay = s"relations => array(named_struct('name', '$supplied', 'schema', 'a INT'))"
        val result = evalCall(s"SELECT parse_sql('$query', 'ANALYZE', $overlay)").head
        assert(errorClass(result) === JString("_LEGACY_ERROR_TEMP_1008"), result)
      }
      val persistent = "relations => array(named_struct('name', 'parse_sql_st_p', " +
        "'schema', 'a INT'))"
      val result = evalCall(
        s"SELECT parse_sql('SELECT a FROM STREAM parse_sql_st_p', 'ANALYZE', $persistent)").head
      assert(errorClass(result) === JString("UNSUPPORTED_FEATURE.TABLE_OPERATION"), result)
    }
  }

  test("ANALYZE rejects CHANGES reads on a supplied persistent or global temp stand-in") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      Seq(
        ("parse_sql_chg", "SELECT * FROM parse_sql_chg CHANGES FROM VERSION 0"),
        ("global_temp.parse_sql_chg",
          "SELECT * FROM global_temp.parse_sql_chg CHANGES FROM VERSION 0")
      ).foreach { case (supplied, query) =>
        val overlay = s"relations => array(named_struct('name', '$supplied', 'schema', 'a INT'))"
        val result = evalCall(s"SELECT parse_sql('$query', 'ANALYZE', $overlay)").head
        assert(errorClass(result) ===
          JString("UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE_ON_RELATION"), result)
      }
    }
  }

  test("ANALYZE rejects a write with time travel options to a supplied relation") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val overlay = "relations => array(named_struct('name', 'parse_sql_tw', 'schema', 'a INT'))"
      val result = evalCall(
        "SELECT parse_sql('INSERT INTO parse_sql_tw WITH (''versionAsOf'' = ''1'') SELECT 1', " +
          s"'ANALYZE', $overlay)").head
      assert(errorClass(result) === JString("UNSUPPORTED_FEATURE.TIME_TRAVEL"), result)
    }
  }

  test("ANALYZE with the single-pass resolver keeps a bare and a qualified name apart") {
    withTable("parse_sql_sp_c") {
      sql("CREATE TABLE parse_sql_sp_c (a INT) USING parquet")
      withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
        val overlay = "relations => array(named_struct('name', 'session.parse_sql_sp_c', " +
          "'schema', 'b STRING'))"
        val bareFirst = evalCall(
          "SELECT parse_sql('SELECT * FROM parse_sql_sp_c x JOIN " +
            s"spark_catalog.default.parse_sql_sp_c y ON true', 'ANALYZE', $overlay)").head
        assert(bareFirst \ "analyze_success" === JBool(true), bareFirst)
        assert(bareFirst \ "select_list" ===
          typedColumns("b" -> jsonString, "a" -> jsonInt), bareFirst)
        val qualifiedFirst = evalCall(
          "SELECT parse_sql('SELECT * FROM spark_catalog.default.parse_sql_sp_c y JOIN " +
            s"parse_sql_sp_c x ON true', 'ANALYZE', $overlay)").head
        assert(qualifiedFirst \ "select_list" ===
          typedColumns("a" -> jsonInt, "b" -> jsonString), qualifiedFirst)
      }
    }
  }

  test("ANALYZE takes a reserved context name passed in backquotes by name") {
    withDatabase("parse_sql_bq") {
      sql("CREATE DATABASE parse_sql_bq")
      sql("CREATE TABLE parse_sql_bq.parse_sql_bq_t (a INT) USING parquet")
      withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.ENFORCE_RESERVED_KEYWORDS.key -> "true") {
        val result = evalCall(
          "SELECT parse_sql('SELECT a FROM parse_sql_bq_t', 'ANALYZE', " +
            "`current_schema` => 'parse_sql_bq')").head
        assert(result \ "analyze_success" === JBool(true), result)
        assert(result \ "select_list" === typedColumns("a" -> jsonInt), result)
      }
    }
  }

  test("parse_sql with no context keeps the inferred IS NOT NULL on its statement column") {
    withTable("parse_sql_nn") {
      sql("CREATE TABLE parse_sql_nn (c STRING) USING parquet")
      withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
        val plan = sql(
          "SELECT c FROM parse_sql_nn WHERE contains(parse_sql(c), 'DROP')")
          .queryExecution.optimizedPlan
        val inferred = plan.collect {
          case f: org.apache.spark.sql.catalyst.plans.logical.Filter => f.constraints
        }.flatten.exists {
          case IsNotNull(a: Attribute) => a.name == "c"
          case _ => false
        }
        assert(inferred, plan)
      }
    }
  }

  test("ANALYZE restores the supplied relations when a failure escapes the call") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_leak") {
        sql("CREATE TABLE parse_sql_leak (a INT) USING parquet")
        sql("INSERT INTO parse_sql_leak VALUES (1)")
        spark.conf.set("spark.sql.catalog.parse_sql_fail",
          classOf[ParseSqlAnalyzeSuite.ParseSqlFailingCatalog].getName)
        try {
          val overlay = "relations => array(named_struct('name', 'parse_sql_leak', " +
            "'schema', 'b STRING'))"
          val failure = intercept[Exception] {
            spark.sql("SELECT parse_sql('SELECT a FROM parse_sql_fail.ns.t', 'ANALYZE', " +
              s"$overlay)").collect()
          }
          val root = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null)
            .toSeq.last
          assert(root.isInstanceOf[IllegalStateException], failure)
        } finally {
          spark.conf.unset("spark.sql.catalog.parse_sql_fail")
        }
        // The stand-in must not outlive the call: the real table reads as before.
        checkAnswer(sql("SELECT a FROM parse_sql_leak"), Row(1))
      }
    }
  }

  test("ANALYZE rejects a time-travel read of a supplied persistent stand-in") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val overlay =
        "relations => array(named_struct('name', 'parse_sql_tt_p', 'schema', 'b STRING'))"
      val result = evalCall(
        "SELECT parse_sql('SELECT * FROM parse_sql_tt_p VERSION AS OF 3', 'ANALYZE', " +
          s"$overlay)").head
      assert(errorClass(result) === JString("UNSUPPORTED_FEATURE.TIME_TRAVEL"), result)
    }
  }

  test("ANALYZE reports a repeated relation, variable or named marker on every statement") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val relations = "relations => array(named_struct('name', 't', 'schema', 'a INT'), " +
        "named_struct('name', 'spark_catalog.default.t', 'schema', 'b STRING'))"
      val byRelation = evalCall(s"SELECT parse_sql('SELECT 1; SELECT 2', 'ANALYZE', $relations)")
      assert(byRelation.size == 2, byRelation)
      byRelation.foreach { s =>
        assert(errorClass(s) === JString("INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT"), s)
      }

      // `v` and `system.session.v` name one session variable.
      val variables = "variables => array(named_struct('name', 'v', 'type', 'INT'), " +
        "named_struct('name', 'system.session.v', 'type', 'INT'))"
      val byVariable = evalCall(s"SELECT parse_sql('SELECT 1', 'ANALYZE', $variables)").head
      assert(errorClass(byVariable) === JString("INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT"),
        byVariable)

      val namedMarkers = "parameter_markers => array(named_struct('name', 'x', 'type', 'INT'), " +
        "named_struct('name', 'x', 'type', 'STRING'))"
      val byMarker = evalCall(s"SELECT parse_sql('SELECT :x', 'ANALYZE', $namedMarkers)").head
      assert(errorClass(byMarker) === JString("INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT"),
        byMarker)

      // Each `?` binds the next positional marker, so repeated `?` entries are valid.
      val positional = "parameter_markers => array(named_struct('name', '?', 'type', 'INT'), " +
        "named_struct('name', '?', 'type', 'STRING'))"
      val ok = evalCall(s"SELECT parse_sql('SELECT ? AS a, ? AS b', 'ANALYZE', $positional)").head
      assert(ok \ "analyze_success" === JBool(true), ok)
      assert(ok \ "select_list" === typedColumns("a" -> jsonInt, "b" -> jsonString), ok)
    }
  }

  test("ANALYZE names a supplied local by its last part in a one-part reference") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val proc = "variables => array(named_struct('name', 'proc.parm1', 'type', 'STRING'))"
      val hit = evalCall(s"SELECT parse_sql('SELECT parm1 AS x', 'ANALYZE', $proc)").head
      assert(hit \ "analyze_success" === JBool(true), hit)
      assert(hit \ "select_list" === typedColumns("x" -> jsonString), hit)

      // A supplied local is found before a session variable of the same name.
      sql("DECLARE VARIABLE parse_sql_ul_v INT DEFAULT 1")
      try {
        val lbl = "variables => array(named_struct('name', 'lbl.parse_sql_ul_v', 'type', 'STRING'))"
        val shadow = evalCall(
          s"SELECT parse_sql('SELECT parse_sql_ul_v AS x', 'ANALYZE', $lbl)").head
        assert(shadow \ "select_list" === typedColumns("x" -> jsonString), shadow)
      } finally {
        sql("DROP TEMPORARY VARIABLE parse_sql_ul_v")
      }

      val ambiguous = "variables => array(named_struct('name', 'a.p', 'type', 'INT'), " +
        "named_struct('name', 'b.p', 'type', 'INT'))"
      val amb = evalCall(s"SELECT parse_sql('SELECT p AS x', 'ANALYZE', $ambiguous)").head
      assert(errorClass(amb) === JString("AMBIGUOUS_REFERENCE"), amb)

      // EXECUTE IMMEDIATE payloads do not see supplied locals.
      val dynamic = evalCall(
        s"SELECT parse_sql('EXECUTE IMMEDIATE ''SELECT p AS x''', 'ANALYZE', $proc)").head
      assert(dynamic \ "analyze_success" === JBool(false), dynamic)
    }
  }

  test("ANALYZE overrides leave a current database dropped since USE unchanged") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE DATABASE parse_sql_gone")
      sql("USE parse_sql_gone")
      sql("DROP DATABASE parse_sql_gone CASCADE")
      try {
        val overrides = Seq("`current_path` => 'system.builtin'", "`current_schema` => 'default'")
        for (context <- overrides) {
          val r = evalCall(s"SELECT parse_sql('SELECT 1', 'ANALYZE', $context)").head
          assert(r \ "analyze_success" === JBool(true), r)
          assert(spark.catalog.currentDatabase === "parse_sql_gone")
          assert(!spark.sessionState.conf.getConf(SQLConf.PATH_ENABLED))
        }
      } finally {
        sql("USE default")
      }
    }
  }

  test("ANALYZE fails the outer query for a NULL or blank context entry") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val nullString = "CAST(NULL AS STRING)"
      Seq(
        ("relations", "named_struct('name', 't', 'schema', 'a INT'), NULL", "NULL"),
        ("relations", s"named_struct('name', $nullString, 'schema', 'a INT')", "NULL name"),
        ("relations", "named_struct('name', ' ', 'schema', 'a INT')", "' '"),
        ("relations", s"named_struct('name', 't', 'schema', $nullString)", "NULL schema"),
        ("relations", "named_struct('name', 't', 'schema', ' ')", "' '"),
        ("variables", s"named_struct('name', 'v', 'type', $nullString)", "NULL type"),
        ("parameter_markers", "named_struct('name', 'p', 'type', ' ')", "' '")
      ).foreach { case (param, entries, invalidValue) =>
        checkError(
          exception = intercept[SparkRuntimeException] {
            sql(s"SELECT parse_sql('SELECT 1', 'ANALYZE', $param => array($entries))").collect()
          },
          condition = "INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT",
          parameters = Map("functionName" -> "`parse_sql`", "parameter" -> s"`$param`",
            "invalidValue" -> invalidValue))
      }
    }
  }

  test("ANALYZE reads a metric view's source from the catalog, as a view body does") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_mv_src") {
        sql("CREATE TABLE parse_sql_mv_src (a INT, amount INT) USING parquet")
        sql(
          """CREATE VIEW parse_sql_mv WITH METRICS LANGUAGE YAML AS $$
            |version: "0.1"
            |source: parse_sql_mv_src
            |dimensions:
            |  - name: d
            |    expr: a
            |measures:
            |  - name: m
            |    expr: sum(amount)
            |$$""".stripMargin)
        try {
          val overlay = "relations => array(named_struct('name', 'parse_sql_mv_src', " +
            "'schema', 'a INT, amount STRING'))"
          val measure = evalCall(
            "SELECT parse_sql('SELECT MEASURE(m) AS x FROM parse_sql_mv', 'ANALYZE', " +
              s"$overlay)").head
          assert(measure \ "analyze_success" === JBool(true), measure)
          // The measure sums the table's INT column, not the supplied STRING stand-in.
          assert(measure \ "select_list" === typedColumns(
            "x" -> jsonBigint), measure)
          // Outside the view, the same name reads the supplied STRING column.
          val direct = evalCall(
            "SELECT parse_sql('SELECT amount AS y FROM parse_sql_mv_src', 'ANALYZE', " +
              s"$overlay)").head
          assert(direct \ "select_list" === typedColumns("y" -> jsonString), direct)
        } finally {
          sql("DROP VIEW parse_sql_mv")
        }
      }
    }
  }

  test("ANALYZE reads metric view subqueries in source, filter, measure and dimension") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      withTable("parse_sql_mv_fact", "parse_sql_mv_dim") {
        sql("CREATE TABLE parse_sql_mv_fact (k STRING, amount INT) USING parquet")
        sql("CREATE TABLE parse_sql_mv_dim (k STRING, v INT) USING parquet")
        val srcSubq =
          "SELECT k, amount FROM parse_sql_mv_fact " +
            "WHERE amount > (SELECT max(v) FROM parse_sql_mv_dim)"
        val views = Seq(
          "parse_sql_mv_src_subq" ->
            s"""version: "0.1"
              |source: "$srcSubq"
              |dimensions:
              |  - name: d
              |    expr: k
              |measures:
              |  - name: m
              |    expr: sum(amount)
              |""".stripMargin,
          "parse_sql_mv_flt_subq" ->
            """version: "0.1"
              |source: parse_sql_mv_fact
              |filter: "amount > (SELECT max(v) FROM parse_sql_mv_dim)"
              |dimensions:
              |  - name: d
              |    expr: k
              |measures:
              |  - name: m
              |    expr: sum(amount)
              |""".stripMargin,
          "parse_sql_mv_msr_subq" ->
            """version: "0.1"
              |source: parse_sql_mv_fact
              |dimensions:
              |  - name: d
              |    expr: k
              |measures:
              |  - name: m
              |    expr: "sum(amount) + (SELECT max(v) FROM parse_sql_mv_dim)"
              |""".stripMargin,
          "parse_sql_mv_dim_subq" ->
            """version: "0.1"
              |source: parse_sql_mv_fact
              |dimensions:
              |  - name: d
              |    expr: "(SELECT max(v) FROM parse_sql_mv_dim)"
              |measures:
              |  - name: m
              |    expr: sum(amount)
              |""".stripMargin
        )
        views.foreach { case (name, yaml) =>
          sql(s"CREATE VIEW $name WITH METRICS LANGUAGE YAML AS $$$$\n$yaml$$$$")
        }
        try {
          val overlay = "relations => array(named_struct('name', 'parse_sql_mv_dim', " +
            "'schema', 'k STRING, x INT'))"
          Seq(
            "SELECT MEASURE(m) AS r FROM parse_sql_mv_src_subq",
            "SELECT MEASURE(m) AS r FROM parse_sql_mv_flt_subq",
            "SELECT MEASURE(m) AS r FROM parse_sql_mv_msr_subq",
            "SELECT d AS r FROM parse_sql_mv_dim_subq GROUP BY d"
          ).foreach { q =>
            val res = evalCall(s"SELECT parse_sql('$q', 'ANALYZE', $overlay)").head
            assert(res \ "analyze_success" === JBool(true), s"$q => $res")
          }
          // Outside the metric view, the supplied schema eclipses parse_sql_mv_dim.
          val direct = evalCall(
            "SELECT parse_sql('SELECT max(v) FROM parse_sql_mv_dim', 'ANALYZE', " +
              s"$overlay)").head
          assert(direct \ "analyze_success" === JBool(false), direct)
          val JString(errClass) = direct \ "error" \ "errorClass"
          assert(errClass.startsWith("UNRESOLVED_COLUMN"), direct)
        } finally {
          views.foreach { case (name, _) => sql(s"DROP VIEW IF EXISTS $name") }
        }
      }
    }
  }

  test("ANALYZE INSERT static TIMESTAMP partition into a supplied relation") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val res = evalCall(
        """SELECT parse_sql(
          |  "INSERT INTO t PARTITION (ts = '2024-01-01 00:00:00') SELECT 1",
          |  'ANALYZE',
          |  relations => array(named_struct('name', 't', 'schema', 'a INT, ts TIMESTAMP')))
          |""".stripMargin).head
      assert(res \ "analyze_success" === JBool(true), res)
    }
  }

  test("ANALYZE reports supplied global_temp relation under spark_catalog even on failure") {
    withSQLConf(
      SQLConf.PARSE_SQL_ENABLED.key -> "true",
      "spark.sql.catalog.parse_sql_gt_cat" -> classOf[InMemoryCatalog].getName) {
      val overlay = "current_catalog => 'parse_sql_gt_cat', " +
        "relations => array(named_struct('name', 'global_temp.gv', 'schema', 'a INT'))"
      val ok = evalCall(
        s"SELECT parse_sql('SELECT a FROM global_temp.gv', 'ANALYZE', $overlay)").head
      val fail = evalCall(
        s"SELECT parse_sql('SELECT missing_col FROM global_temp.gv', 'ANALYZE', $overlay)").head
      assert(ok \ "analyze_success" === JBool(true), ok)
      assert(fail \ "analyze_success" === JBool(false), fail)
      val expected = JArray(List(JArray(List(
        JString("spark_catalog"), JString("global_temp"), JString("gv")))))
      assert(ok \ "source_table_references" === expected, ok)
      assert(fail \ "source_table_references" === expected, fail)
    }
  }

  test("ANALYZE CHANGES read is unaffected by a supplied session relation") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val base = evalCall(
        "SELECT parse_sql('SELECT * FROM missing_cdc_t CHANGES FROM VERSION 0', 'ANALYZE')").head
      val withSession = evalCall(
        "SELECT parse_sql('SELECT * FROM missing_cdc_t CHANGES FROM VERSION 0', 'ANALYZE', " +
          "relations => array(named_struct('name', 'session.missing_cdc_t', 'schema', 'a INT')))"
      ).head
      assert(withSession \ "analyze_success" === JBool(false), withSession)
      assert(withSession \ "error" \ "errorClass" === base \ "error" \ "errorClass", withSession)
      assert(withSession \ "error" \ "errorClass" !==
        JString("UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE_ON_RELATION"), withSession)
    }
  }

  test("ANALYZE repeated identity error message explains the duplicate") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val res = evalCall(
        "SELECT parse_sql('SELECT 1', 'ANALYZE', relations => array(" +
          "named_struct('name', 't', 'schema', 'a INT'), " +
          "named_struct('name', 'spark_catalog.default.t', 'schema', 'b STRING')))").head
      assert(res \ "analyze_success" === JBool(false), res)
      assert(res \ "error" \ "errorClass" ===
        JString("INVALID_PARAMETER_VALUE.PARSE_SQL_CONTEXT"), res)
      val JString(invalidVal) = res \ "error" \ "messageParameters" \ "invalidValue"
      assert(invalidVal.contains("'spark_catalog.default.t'"), invalidVal)
      assert(invalidVal.contains("has the same identity as an earlier entry"), invalidVal)
    }
  }

  test("ANALYZE hides script locals while resolving stored view and SQL function bodies") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> "false") {
      sql("DECLARE VARIABLE script_payload DEFAULT array(1)")
      try {
        withTempView("script_payload_v") {
          withUserDefinedFunction("script_payload_f" -> true) {
            sql("CREATE TEMPORARY VIEW script_payload_v AS SELECT size(script_payload) AS n")
            sql("CREATE TEMPORARY FUNCTION script_payload_f() RETURNS INT " +
              "RETURN size(script_payload)")
            Seq("false", "true").foreach { singlePass =>
              withSQLConf(
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
                SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
                val script = evalStatement(
                  """BEGIN
                    |  FOR r AS SELECT true AS script_payload DO
                    |    SELECT n FROM script_payload_v;
                    |    SELECT script_payload AS b;
                    |  END FOR;
                    |END""".stripMargin)
                assert(script \ "analyze_success" === JBool(true), script)
                assert(nested(script).tail.map(_ \ "select_list") === List(
                  typedColumns("n" -> jsonInt), typedColumns("b" -> jsonBoolean)))
              }
            }
            // SQL function expressions are not supported by the single-pass resolver.
            withSQLConf(
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
              SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
              val script = evalStatement(
                "BEGIN DECLARE script_payload BOOLEAN; SELECT script_payload_f() AS n; END")
              assert(script \ "analyze_success" === JBool(true), script)
              assert(nested(script).last \ "select_list" === typedColumns("n" -> jsonInt))
            }
          }
        }
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS script_payload")
      }
    }
  }

  test("ANALYZE resolves FOR locals and optional variables only under active script labels") {
    Seq("false", "true").foreach { singlePass =>
      withSQLConf(
          SQLConf.PARSE_SQL_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "false",
          SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_OPTIONAL_REFERENCE_RESOLUTION.key ->
            "true") {
        val script = evalStatement(
          """BEGIN
            |  lbl: BEGIN
            |    FOR r AS SELECT 1L AS x DO
            |      SELECT x AS bare, R.x AS qualified, LBL.missing? IS NULL AS a,
            |        R.missing? IS NULL AS b;
            |    END FOR;
            |  END lbl;
            |  SELECT lbl.missing? AS x;
            |END""".stripMargin)
        val statements = nested(script)
        assert(statements.init.forall(_ \ "analyze_success" == JBool(true)), statements)
        assert(statements(1) \ "select_list" ===
          typedColumns("bare" -> jsonBigint, "qualified" -> jsonBigint,
            "a" -> jsonBoolean, "b" -> jsonBoolean), statements)
        assert(errorClass(statements.last) === JString("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION"))
      }
    }
  }

  test("ANALYZE uses the interpreter's case normalization for script variables") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true", SQLConf.CASE_SENSITIVE.key -> "false") {
      // Dotless i compares equal to I under equalsIgnoreCase, but the interpreter keys variables
      // by their lowercased names, so these two names are distinct.
      val dotlessI = 0x131.toChar
      val script = evalStatement(
        s"BEGIN DECLARE I INT; SELECT i AS x; SELECT `$dotlessI` AS y; END")
      val statements = nested(script)
      assert(statements(1) \ "select_list" === typedColumns("x" -> jsonInt))
      assert(errorClass(statements.last) === JString("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION"))
    }
  }

  test("ANALYZE carries distinct normalized session variable keys through replace and drop") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true", SQLConf.CASE_SENSITIVE.key -> "false") {
      val dotlessI = 0x131.toChar
      val batch = evalBatch(
        s"""DECLARE I INT;
           |SELECT `$dotlessI` AS missing;
           |DECLARE `$dotlessI` STRING;
           |SELECT session.i AS latin, SYSTEM.SESSION.`$dotlessI` AS dotless;
           |DECLARE OR REPLACE i BIGINT;
           |SELECT I AS latin, `$dotlessI` AS dotless;
           |DROP TEMPORARY VARIABLE session.I;
           |SELECT `$dotlessI` AS remaining;
           |SELECT i AS dropped""".stripMargin)
      assert(batch.map(_ \ "analyze_success") === List(
        true, false, true, true, true, true, true, true, false).map(JBool(_)), batch)
      assert(batch(3) \ "select_list" === typedColumns("latin" -> jsonInt, "dotless" -> jsonString))
      assert(batch(5) \ "select_list" ===
        typedColumns("latin" -> jsonBigint, "dotless" -> jsonString))
      assert(batch(7) \ "select_list" === typedColumns("remaining" -> jsonString))
    }
  }

  test("ANALYZE matches supplied session keys exactly and named locals with the SQL resolver") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true", SQLConf.CASE_SENSITIVE.key -> "false") {
      val dotlessI = 0x131.toChar
      val result = evalCall(
        s"""SELECT parse_sql(
           | 'SELECT session.i AS latin, session.`$dotlessI` AS dotless, p.`$dotlessI` AS local_v;
           |  DROP TEMPORARY VARIABLE SYSteM.SESSION.I;
           |  SELECT session.`$dotlessI` AS remaining',
           | 'ANALYZE', variables => array(
           |   named_struct('name', 'I', 'type', 'INT'),
           |   named_struct('name', 'SYSTEM.SESSION.`$dotlessI`', 'type', 'STRING'),
           |   named_struct('name', 'p.I', 'type', 'BOOLEAN')))""".stripMargin)
      assert(result.forall(_ \ "analyze_success" == JBool(true)), result)
      assert(result.head \ "select_list" ===
        typedColumns("latin" -> jsonInt, "dotless" -> jsonString, "local_v" -> jsonBoolean))
      assert(result.last \ "select_list" === typedColumns("remaining" -> jsonString))
    }
  }

  test("ANALYZE checks the operation on a carried relation before requiring its schema") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      val local = "system.session.parse_sql_unknown"
      val global = s"${spark.sharedState.globalTempDB}.parse_sql_unknown"
      val table = "spark_catalog.default.parse_sql_unknown"
      val timeTravel = "UNSUPPORTED_FEATURE.TIME_TRAVEL"
      val changes = "UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE_ON_RELATION"
      val probes = Seq(
        s"SELECT * FROM $local VERSION AS OF 1" -> timeTravel,
        s"SELECT * FROM STREAM $local" -> "_LEGACY_ERROR_TEMP_1008",
        s"SELECT * FROM $global CHANGES FROM VERSION 0" -> changes,
        s"SELECT * FROM $table VERSION AS OF 1" -> timeTravel,
        s"SELECT * FROM STREAM $table" -> "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        s"SELECT * FROM $table CHANGES FROM VERSION 0" -> changes,
        s"INSERT INTO $table WITH ('timestampAsOf' = 'invalid') SELECT 1" -> timeTravel,
        s"SELECT * FROM $table" -> "UNABLE_TO_INFER_SCHEMA")
      val creates = Seq(
        "CREATE TEMP VIEW parse_sql_unknown USING parquet",
        "CREATE GLOBAL TEMP VIEW parse_sql_unknown USING parquet",
        s"CREATE TABLE $table USING parquet")
      val results = evalBatch((creates ++ probes.map(_._1)).mkString("; "))
      assert(results.take(creates.size).forall(_ \ "analyze_success" == JBool(true)), results)
      assert(results.drop(creates.size).map(errorClass) === probes.map(p => JString(p._2)), results)
    }
  }

  test("ANALYZE distinguishes a definite cursor name from a path-dependent cursor query") {
    withScriptCursors {
      val leaves = nested(evalStatement(
        """BEGIN
          |  DECLARE x INT;
          |  outer_lbl: BEGIN
          |    DECLARE c CURSOR FOR SELECT 9 AS n;
          |    BEGIN
          |      IF true THEN DECLARE c CURSOR FOR SELECT 1;
          |      ELSE DECLARE c CURSOR FOR SELECT 2; END IF;
          |      OPEN c;
          |      FETCH c INTO x;
          |      CLOSE c;
          |      OPEN outer_lbl.c;
          |      EXPLAIN OPEN c;
          |      IF true THEN DECLARE c CURSOR FOR SELECT 3; END IF;
          |    END;
          |  END outer_lbl;
          |END""".stripMargin))
      assert(leaves.filterNot(_ \ "analyze_success" == JBool(true)).map(errorClass) ===
        Seq(JString("PARSE_SQL_ANALYZE_AMBIGUOUS_CURSOR"), JString("CURSOR_ALREADY_EXISTS")))
      assert(errorClass(leaves(5)) === JString("PARSE_SQL_ANALYZE_AMBIGUOUS_CURSOR"))
      assert(leaves(5) \ "select_list" === JNothing)
      assert(leaves(8) \ "select_list" === typedColumns("n" -> jsonInt))
    }
  }

  test("ANALYZE does not assume an outer cursor when a conditional declaration shadows it") {
    withScriptCursors {
      val declare = "DECLARE c CURSOR FOR SELECT 2 AS inner_n"
      Seq(
        s"CASE WHEN false THEN $declare; END CASE",
        s"IF true THEN $declare; ELSE OPEN c; END IF",
        s"WHILE false DO $declare; END WHILE").foreach { conditional =>
        val leaves = nested(evalStatement(
          s"""BEGIN
             |  DECLARE x INT;
             |  DECLARE c CURSOR FOR SELECT 1 AS outer_n;
             |  lbl: BEGIN
             |    $conditional;
             |    OPEN c;
             |    FETCH c INTO x;
             |    CLOSE c;
             |    OPEN lbl.c;
             |  END lbl;
             |  OPEN c;
             |END""".stripMargin))
        assert(leaves.dropRight(5).forall(_ \ "analyze_success" == JBool(true)), leaves)
        if (conditional.contains("ELSE OPEN c")) {
          assert(leaves.dropRight(5).last \ "select_list" === typedColumns("outer_n" -> jsonInt))
        }
        val Seq(open, fetch, close, qualified, outside) = leaves.takeRight(5)
        assert(errorClass(open) === JString("PARSE_SQL_ANALYZE_AMBIGUOUS_CURSOR"), leaves)
        assert(open \ "select_list" === JNothing)
        assert(fetch \ "analyze_success" === JBool(true))
        assert(close \ "analyze_success" === JBool(true))
        assert(errorClass(qualified) === JString("CURSOR_NOT_FOUND"))
        assert(outside \ "select_list" === typedColumns("outer_n" -> jsonInt))
      }
    }
  }

  test("ANALYZE retains the possible new body of a conditionally duplicate cursor") {
    withScriptCursors {
      val leaves = nested(evalStatement(
        """BEGIN
          |  DECLARE x INT;
          |  DECLARE c CURSOR FOR SELECT 1 AS a;
          |  lbl: BEGIN
          |    IF true THEN
          |      IF false THEN DECLARE c CURSOR FOR SELECT 1 AS a; END IF;
          |      IF true THEN DECLARE c CURSOR FOR SELECT 2 AS b;
          |      ELSE DECLARE c CURSOR FOR SELECT 3 AS b; END IF;
          |      CLOSE lbl.c;
          |    END IF;
          |    OPEN c;
          |    FETCH c INTO x;
          |    CLOSE c;
          |    CLOSE lbl.c;
          |  END lbl;
          |END""".stripMargin))
      val ambiguous = JString("PARSE_SQL_ANALYZE_AMBIGUOUS_CURSOR")
      // Both redeclarations may be duplicates, but either leaves lbl.c definitely declared.
      val prefix = leaves.dropRight(4)
      val failed = prefix.filterNot(_ \ "analyze_success" == JBool(true))
      assert(failed.map(errorClass) === Seq(ambiguous, ambiguous))
      assert(prefix.last \ "analyze_success" === JBool(true))
      val Seq(open, fetch, close, qualified) = leaves.takeRight(4)
      assert(errorClass(open) === ambiguous)
      assert(open \ "select_list" === JNothing)
      assert(fetch \ "analyze_success" === JBool(true))
      assert(close \ "analyze_success" === JBool(true))
      // Repeated changes to c on the THEN path did not declare lbl.c on the missing ELSE path.
      assert(errorClass(qualified) === JString("CURSOR_NOT_FOUND"))
    }
  }

  test("ANALYZE cursor shadowing in a handler depends on the dispatch path") {
    withScriptCursors {
      val leaves = nested(evalStatement(
        """BEGIN
          |  DECLARE c CURSOR FOR SELECT 1;
          |  BEGIN
          |    DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN OPEN c; CLOSE c; END;
          |    SELECT raise_error(1) WHERE rand() < 0.5;
          |    IF true THEN DECLARE c CURSOR FOR SELECT 2;
          |    ELSE DECLARE c CURSOR FOR SELECT 2; END IF;
          |    SELECT raise_error(2);
          |  END;
          |END""".stripMargin))
      assert(errorClass(leaves(1)) === JString("PARSE_SQL_ANALYZE_AMBIGUOUS_CURSOR"))
      assert(leaves(1) \ "select_list" === JNothing)
      assert(leaves.drop(2).forall(_ \ "analyze_success" == JBool(true)), leaves)
    }
  }

  test("ANALYZE cannot qualify an anonymous FOR cursor with an empty label") {
    withScriptCursors {
      val script =
        """BEGIN
          |  FOR SELECT 1 AS x DO
          |    DECLARE c CURSOR FOR SELECT x;
          |    OPEN c;
          |    CLOSE ``.c;
          |  END FOR;
          |END""".stripMargin
      val leaves = nested(evalStatement(script))
      assert(leaves.init.forall(_ \ "analyze_success" == JBool(true)), leaves)
      assert(errorClass(leaves.last) === JString("CURSOR_NOT_FOUND"))
      assert(intercept[AnalysisException](spark.sql(script).collect()).getCondition ===
        "CURSOR_NOT_FOUND")
    }
  }
}

object ParseSqlAnalyzeSuite {

  /**
   * A catalog whose table loads fail with a plain exception rather than a Spark error, which
   * [[ParseSql]] ANALYZE does not catch per statement. The test uses it to check that the
   * supplied objects are restored when such an exception escapes the call.
   */
  class ParseSqlFailingCatalog extends InMemoryCatalog {
    override def loadTable(ident: Identifier): Table =
      throw new IllegalStateException("parse_sql test: catalog failure")
  }

  val calls = new AtomicInteger(0)

  object UnboundRecord extends UnboundProcedure {
    override def name: String = "record"
    override def description: String = "counts its invocations"
    override def bind(inputType: StructType): BoundProcedure = Record
  }

  object Record extends BoundProcedure {
    override def name: String = "record"
    override def description: String = "counts its invocations"
    override def isDeterministic: Boolean = false
    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("in1", DataTypes.IntegerType).build())
    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      calls.incrementAndGet()
      Collections.emptyIterator[Scan]()
    }
  }
}
