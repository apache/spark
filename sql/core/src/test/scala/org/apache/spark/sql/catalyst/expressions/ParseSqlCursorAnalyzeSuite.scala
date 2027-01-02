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

import org.apache.spark.SparkArithmeticException
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.internal.SQLConf

class ParseSqlCursorAnalyzeSuite extends ParseSqlAnalyzeSuiteBase {

  private def withScriptCursors(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.PARSE_SQL_ENABLED.key -> "true",
      SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
      SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false")(f)
  }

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

        val unbuildable = "BEGIN DECLARE c CURSOR FOR SELECT CAST(? AS DECIMAL(99, 0)) AS n; " +
          "OPEN c USING 1; SELECT 1 AS done; END"
        val parsedDecl = nested(evalStatement(unbuildable, "PARSE")).head
        assert(parsedDecl \ "parse_success" === JBool(true))
        assert(parsedDecl \ "parameter_markers" === JObject("unnamed_count" -> JInt(1)))
        assert(parsedDecl \ "select_list" === JNothing)
        val List(declare, open, done) = nested(evalStatement(unbuildable))
        assert(declare \ "analyze_success" === JBool(true))
        assert(open \ "analyze_success" === JBool(false))
        assert(errorClass(open) === JString("DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION"), open)
        assert(open \ "error" \ "messageParameters" \ "precision" === JString("99"))
        assert(done \ "select_list" === typedColumns("done" -> jsonInt))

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

  test("DECLARE CURSOR and OPEN with INTERVAL and TABLESAMPLE BUCKET markers") {
    withScriptCursors {
      withSQLConf(
          SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "false",
          SQLConf.LEGACY_INTERVAL_ENABLED.key -> "false") {
        val text =
          """BEGIN
            |  DECLARE i INTERVAL YEAR TO MONTH;
            |  DECLARE v INT;
            |  DECLARE c CURSOR FOR SELECT INTERVAL ? YEAR TO MONTH AS span, id
            |    FROM (SELECT 7 AS id) TABLESAMPLE (BUCKET ? OUT OF ?);
            |  OPEN c USING '1-2', 2, 2;
            |  FETCH c INTO i, v;
            |  CLOSE c;
            |  SELECT i = INTERVAL '1-2' YEAR TO MONTH, v;
            |END""".stripMargin
        val declare = nested(evalStatement(text, "PARSE"))(2)
        assert(declare \ "parameter_markers" === JObject("unnamed_count" -> JInt(3)))
        assert(declare \ "select_list" === JArray(List(
          JObject("name" -> ref("span")), JObject("name" -> ref("id")))))
        val analyzed = evalStatement(text)
        val interval = JObject("name" -> JString("interval"),
          "start_unit" -> JString("year"), "end_unit" -> JString("month"))
        assert(analyzed \ "analyze_success" === JBool(true), analyzed)
        assert(nested(analyzed)(3) \ "select_list" ===
          typedColumns("span" -> interval, "id" -> jsonInt))
        checkAnswer(spark.sql(text), Row(true, 7))
      }
    }
  }

  test("ANALYZE types a USING expression that fails when OPEN evaluates it") {
    withScriptCursors {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val text = "BEGIN DECLARE c CURSOR FOR SELECT ? AS n; OPEN c USING 1 DIV 0; END"
        val script = evalStatement(text)
        assert(script \ "analyze_success" === JBool(true), script)
        assert(nested(script).last \ "select_list" === typedColumns("n" -> jsonBigint))
        checkError(
          exception = intercept[SparkArithmeticException](spark.sql(text).collect()),
          condition = "DIVIDE_BY_ZERO",
          sqlState = Some("22012"),
          parameters = Map("config" -> "\"spark.sql.ansi.enabled\""),
          queryContext = Array(ExpectedContext("1 DIV 0")))
      }
    }
  }

  for (legacy <- Seq(false, true)) {
    test(s"ANALYZE OPEN preserves complex USING types without evaluation (legacy=$legacy)") {
      withScriptCursors {
        withSQLConf(
            SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> legacy.toString,
            SQLConf.ANSI_ENABLED.key -> "true") {
          val script = evalCall(
            """SELECT parse_sql('BEGIN
              |    DECLARE c CURSOR FOR SELECT :a AS a, :m AS m, :s AS s, :z AS z;
              |    OPEN c USING array(1) AS a, map(1, 2L) AS m, named_struct(''f'', 3) AS s,
              |      array(1 DIV 0) AS z;
              |    CLOSE c;
              |    OPEN c USING :xs AS a, :kv AS m, :rec AS s, NULL AS z;
              |  END', 'ANALYZE', parameter_markers => array(
              |    named_struct('name', 'xs', 'type', 'ARRAY<INT>'),
              |    named_struct('name', 'kv', 'type', 'MAP<INT, BIGINT>'),
              |    named_struct('name', 'rec', 'type', 'STRUCT<f: INT>')))""".stripMargin).head
          val List(_, open, _, nulls) = nested(script)
          assert(script \ "analyze_success" === JBool(true), script)
          val expected = evalStatement(
            "SELECT array(1) AS a, map(1, 2L) AS m, named_struct('f', 3) AS s, " +
              "array(1 DIV 0) AS z")
          assert(open \ "select_list" === expected \ "select_list")
          val expectedNulls = evalStatement(
            "SELECT CAST(NULL AS ARRAY<INT>) AS a, CAST(NULL AS MAP<INT, BIGINT>) AS m, " +
              "CAST(NULL AS STRUCT<f: INT>) AS s, NULL AS z")
          assert(nulls \ "select_list" === expectedNulls \ "select_list")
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

  test("PARSE and ANALYZE report a disabled DECLARE CURSOR on the enclosing script") {
    withSQLConf(
        SQLConf.PARSE_SQL_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "false") {
      val declare = "DECLARE c CURSOR FOR SELECT 1"
      Seq("PARSE", "ANALYZE").foreach { mode =>
        val script = evalStatement(s"BEGIN $declare; END", mode)
        assert(script \ "parse_success" === JBool(false), script)
        assert(script \ "analyze_success" === JNothing)
        assert(script \ "statements" === JNothing)
        assert(errorClass(script) === JString("UNSUPPORTED_FEATURE.SQL_CURSOR"))
        assert(queryContext(script) \ "fragment" === JString(declare))
      }
    }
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
          |  OPEN n USING nvl(NULL, 1) AS p;
          |END""".stripMargin)
      val List(declareN, declareP, unnamed, subquery, valid, replaceable) = nested(script)
      assert(Seq(declareN, declareP).forall(_ \ "analyze_success" == JBool(true)))
      assert(errorClass(unnamed) === JString("ALL_PARAMETERS_MUST_BE_NAMED"), unnamed)
      assert(errorClass(subquery) === JString("UNSUPPORTED_EXPR_FOR_PARAMETER"), subquery)
      assert(valid \ "select_list" === typedColumns("n" -> jsonInt), valid)
      // SPARK-63464: constant, although `nvl` does not report itself as foldable.
      assert(replaceable \ "analyze_success" === JBool(true), replaceable)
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

  test("ANALYZE distinguishes a definite cursor name from a path-dependent cursor query") {
    withScriptCursors {
      val text =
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
          |END""".stripMargin
      val leaves = nested(evalStatement(text))
      assert(leaves.filterNot(_ \ "analyze_success" == JBool(true)).map(errorClass) ===
        Seq(JString("PARSE_SQL_ANALYZE_AMBIGUOUS_CURSOR"), JString("CURSOR_ALREADY_EXISTS")))
      val open = leaves(5)
      assert(open \ "statement_identifier" === JString("OPEN"))
      assert(errorClass(open) === JString("PARSE_SQL_ANALYZE_AMBIGUOUS_CURSOR"))
      assert(open \ "error" \ "sqlState" === JString("0A000"))
      assert(open \ "error" \ "messageParameters" === JObject("cursorName" -> JString("`c`")))
      val ctx = queryContext(open)
      assert(ctx \ "fragment" === JString("OPEN c"))
      assert(ctx \ "startIndex" === JInt(1))
      assert(ctx \ "stopIndex" === JInt(6))
      assert(open \ "select_list" === JNothing)
      assert(leaves(8) \ "select_list" === typedColumns("n" -> jsonInt))

      // PARSE reports the OPEN syntax without choosing a declaration.
      val parsed = nested(evalStatement(text, "PARSE"))(5)
      assert(parsed \ "statement_identifier" === JString("OPEN"))
      assert(parsed \ "parse_success" === JBool(true))
      assert(parsed \ "analyze_success" === JNothing)
      assert(parsed \ "error" === JNothing)
      assert(parsed \ "select_list" === JNothing)
    }
  }

  test("ANALYZE does not assume an outer cursor when a conditional declaration shadows it") {
    withScriptCursors {
      val declare = "DECLARE c CURSOR FOR SELECT 2L AS inner_n"
      val inner = typedColumns("inner_n" -> jsonBigint)
      val outer = typedColumns("outer_n" -> jsonInt)
      Seq(
        s"CASE WHEN false THEN $declare; END CASE" -> Nil,
        s"IF true THEN $declare; ELSE OPEN c; END IF" -> List(outer),
        s"WHILE false DO $declare; END WHILE" -> Nil,
        s"REPEAT $declare; OPEN c; UNTIL true END REPEAT" -> List(inner),
        s"once: LOOP $declare; OPEN c; LEAVE once; END LOOP" -> List(inner)
      ).foreach { case (conditional, expectedOpens) =>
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
        val prefix = leaves.dropRight(5)
        assert(prefix.forall(_ \ "analyze_success" == JBool(true)), leaves)
        val opens = prefix.filter(_ \ "statement_identifier" == JString("OPEN"))
        assert(opens.map(_ \ "select_list") === expectedOpens, leaves)
        val Seq(open, fetch, close, qualified, outside) = leaves.takeRight(5)
        assert(errorClass(open) === JString("PARSE_SQL_ANALYZE_AMBIGUOUS_CURSOR"), leaves)
        assert(open \ "select_list" === JNothing)
        assert(fetch \ "analyze_success" === JBool(true))
        assert(close \ "analyze_success" === JBool(true))
        assert(errorClass(qualified) === JString("CURSOR_NOT_FOUND"))
        assert(outside \ "select_list" === outer)
      }
    }
  }

  test("ANALYZE visits a loop cursor declaration once; execution redeclares it on iteration two") {
    withScriptCursors {
      def script(iterations: Int): String =
        s"""BEGIN
           |  DECLARE i INT DEFAULT 0;
           |  WHILE i < $iterations DO
           |    DECLARE c CURSOR FOR SELECT i AS n;
           |    OPEN c;
           |    CLOSE c;
           |    SET i = i + 1;
           |  END WHILE;
           |  SELECT i AS iterations;
           |END""".stripMargin

      val analyzed = evalStatement(script(2))
      assert(analyzed \ "analyze_success" === JBool(true), analyzed)
      val opens = nested(analyzed).filter(_ \ "statement_identifier" == JString("OPEN"))
      assert(opens.map(_ \ "select_list") === List(typedColumns("n" -> jsonInt)))
      checkAnswer(spark.sql(script(1)), Row(1))
      checkError(
        exception = intercept[AnalysisException](spark.sql(script(2)).collect()),
        condition = "CURSOR_ALREADY_EXISTS",
        parameters = Map("cursorName" -> "`c`"))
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
      withSQLConf(SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key -> "true") {
        for (handler <- Seq("EXIT", "CONTINUE")) {
          val leaves = nested(evalStatement(
            s"""BEGIN
               |  CREATE TEMP VIEW parse_sql_handler_input AS SELECT 1 AS v;
               |  BEGIN
               |    DECLARE c CURSOR FOR SELECT 1;
               |    DECLARE h CURSOR FOR SELECT 1 AS outer_n;
               |    BEGIN
               |      DECLARE h CURSOR FOR SELECT count(v) AS n FROM parse_sql_handler_input;
               |      DECLARE $handler HANDLER FOR SQLEXCEPTION BEGIN
               |        DECLARE local_cur CURSOR FOR SELECT abs(-1) AS local_n;
               |        OPEN h;
               |        OPEN c;
               |        CLOSE c;
               |        OPEN local_cur;
               |      END;
               |      SELECT raise_error(1) WHERE rand() < 0.5;
               |      IF true THEN DECLARE c CURSOR FOR SELECT 2;
               |      ELSE DECLARE c CURSOR FOR SELECT 2; END IF;
               |      SELECT raise_error(2);
               |    END;
               |  END;
               |END""".stripMargin))
          val List(header, ambiguous, local) =
            leaves.filter(_ \ "statement_identifier" == JString("OPEN"))
          assert(leaves.filterNot(_ \ "analyze_success" == JBool(true)) === List(ambiguous))
          assert(errorClass(ambiguous) === JString("PARSE_SQL_ANALYZE_AMBIGUOUS_CURSOR"))
          assert(ambiguous \ "select_list" === JNothing)
          assert(header \ "select_list" === typedColumns("n" -> jsonBigint))
          assert(header \ "source_table_references" ===
            JArray(List(ref("system", "session", "parse_sql_handler_input"))))
          assert(header \ "function_references" === JArray(List(ref("system", "builtin", "count"))))
          assert(local \ "select_list" === typedColumns("local_n" -> jsonInt))
          assert(local \ "source_table_references" === JNothing)
          assert(local \ "function_references" === JArray(List(ref("system", "builtin", "abs"))))
        }
      }
    }
  }

  test("ANALYZE cannot qualify an anonymous FOR cursor with an empty label") {
    withScriptCursors {
      val script =
        """BEGIN
          |  FOR SELECT 1 AS x DO
          |    DECLARE c CURSOR FOR SELECT x AS n;
          |    OPEN c;
          |    CLOSE ``.c;
          |  END FOR;
          |END""".stripMargin
      val leaves = nested(evalStatement(script))
      assert(leaves.init.forall(_ \ "analyze_success" == JBool(true)), leaves)
      assert(leaves(2) \ "select_list" === typedColumns("n" -> jsonInt))
      assert(errorClass(leaves.last) === JString("CURSOR_NOT_FOUND"))
      assert(intercept[AnalysisException](spark.sql(script).collect()).getCondition ===
        "CURSOR_NOT_FOUND")
    }
  }
}
