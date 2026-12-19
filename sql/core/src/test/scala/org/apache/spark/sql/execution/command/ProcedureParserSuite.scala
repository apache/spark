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

import org.apache.spark.sql.catalyst.analysis.{AnalysisTest, PlanWithUnresolvedIdentifier, UnresolvedIdentifier}
import org.apache.spark.sql.catalyst.catalog.{LanguageSQL, StoredProcedureArg}
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.parser.{NamedParameterContext, ParseException, PositionalParameterContext}
import org.apache.spark.sql.catalyst.plans.logical.{CompoundBody, CreateProcedure, DropProcedure, SingleStatement}
import org.apache.spark.sql.exceptions.SqlScriptingException
import org.apache.spark.sql.execution.SparkSqlParser
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DoubleType, IntegerType, MapType, MetadataBuilder, StringType, StructField, StructType}

class ProcedureParserSuite extends AnalysisTest {
  private lazy val parser = new SparkSqlParser()

  private def parsePlan(sql: String) = {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
      parser.parsePlan(sql)
    }
  }

  private def parseProcedure(sql: String): CreateProcedure =
    parsePlan(sql).asInstanceOf[CreateProcedure]

  private def parseDropProcedure(sql: String): DropProcedure =
    parsePlan(sql).asInstanceOf[DropProcedure]

  private def intercept(sql: String, messages: String*): Unit =
    interceptParseException(parsePlan)(sql, messages: _*)()

  private def parsedBody(plan: CreateProcedure): CompoundBody = {
    val outer = parsePlan(s"BEGIN ${plan.codeLiteral.get}; END").asInstanceOf[CompoundBody]
    outer.collection.head.asInstanceOf[CompoundBody]
  }

  private def bodyStatements(plan: CreateProcedure): Seq[SingleStatement] =
    parsedBody(plan).collection.collect { case s: SingleStatement => s }

  test("SHOW CREATE and DESCRIBE PROCEDURE") {
    val unqualified = parsePlan("SHOW CREATE PROCEDURE proc")
      .asInstanceOf[ShowCreateProcedureCommand]
    assert(unqualified.child ==
      org.apache.spark.sql.catalyst.analysis.UnresolvedProcedure(Seq("proc")))
    val show = parsePlan("SHOW CREATE PROCEDURE catalog.schema.proc")
      .asInstanceOf[ShowCreateProcedureCommand]
    assert(show.child ==
      org.apache.spark.sql.catalyst.analysis.UnresolvedProcedure(
        Seq("catalog", "schema", "proc")))
    val describe = parsePlan("DESCRIBE PROCEDURE EXTENDED schema.proc")
      .asInstanceOf[DescribeProcedureCommand]
    assert(describe.isExtended)
    intercept("SHOW CREATE PROCEDURE")
    intercept("SHOW PROCEDURES LIKE 'p*'")
  }

  test("basic CREATE PROCEDURE") {
    val plan = parseProcedure("CREATE PROCEDURE p() BEGIN SELECT 1; END")
    assert(plan.child == UnresolvedIdentifier(Seq("p")))
    assert(plan.paramText.isEmpty && plan.paramSchema.isEmpty)
    assert(plan.codeLiteral.contains("BEGIN SELECT 1; END"))
    assert(bodyStatements(plan).length == 1)
    assert(plan.language == LanguageSQL)
    assert(plan.comment.isEmpty && plan.collation.isEmpty && plan.isDeterministic.isEmpty)
    assert(!plan.ignoreIfExists && !plan.replace)
  }

  test("CREATE SQL procedure plan with output parameters") {
    val sql = """CREATE PROCEDURE foo(IN x INT, OUT y INT, OUT z INT)
      |LANGUAGE SQL SQL SECURITY INVOKER AS BEGIN
      |  SET y = x + 1;
      |  SET z = x + 2;
      |END""".stripMargin
    val schema = StructType(Seq(
      StructField("x", IntegerType, true, new MetadataBuilder().putString("mode", "IN").build()),
      StructField("y", IntegerType, true, new MetadataBuilder().putString("mode", "OUT").build()),
      StructField("z", IntegerType, true, new MetadataBuilder().putString("mode", "OUT").build())))
    val body = """BEGIN
      |  SET y = x + 1;
      |  SET z = x + 2;
      |END""".stripMargin
    comparePlans(parseProcedure(sql), CreateProcedure(
      UnresolvedIdentifier(Seq("foo")), Some("IN x INT, OUT y INT, OUT z INT"), Some(schema),
      Some(body), None, None, None, LanguageSQL, ignoreIfExists = false, replace = false))
  }

  test("AS is optional and LANGUAGE SQL is the default") {
    val plan = parseProcedure("CREATE PROCEDURE p() LANGUAGE SQL AS BEGIN SELECT 1; END")
    assert(plan.language == LanguageSQL)
    assert(plan.codeLiteral.contains("BEGIN SELECT 1; END"))
    assert(bodyStatements(plan).length == 1)
  }

  test("empty procedure body") {
    Seq("BEGIN END", "BEGIN /* comment */ END").foreach { body =>
      val plan = parseProcedure(s"CREATE PROCEDURE p() $body")
      assert(plan.codeLiteral.contains(body))
      assert(bodyStatements(plan).isEmpty)
    }
  }

  test("multi-statement procedure body keeps the original SQL text") {
    val plan = parseProcedure(
      """CREATE PROCEDURE p()
        |BEGIN
        |  SET v = 1;
        |  SELECT v;
        |END""".stripMargin)
    assert(plan.codeLiteral.contains(
      """BEGIN
        |  SET v = 1;
        |  SELECT v;
        |END""".stripMargin))
    assert(bodyStatements(plan).length == 2)
  }

  test("nested BEGIN END block in the body") {
    val plan = parseProcedure(
      "CREATE PROCEDURE p() BEGIN IF TRUE THEN BEGIN SELECT 1; END; END IF; END")
    assert(plan.codeLiteral.contains("BEGIN IF TRUE THEN BEGIN SELECT 1; END; END IF; END"))
    assert(parsedBody(plan).collection.length == 1)
  }

  test("CREATE PROCEDURE with IF NOT EXISTS, OR REPLACE and qualified names") {
    val p = parseProcedure("CREATE PROCEDURE IF NOT EXISTS a.b.p() BEGIN SELECT 1; END")
    assert(p.child == UnresolvedIdentifier(Seq("a", "b", "p")))
    assert(p.ignoreIfExists && !p.replace)
    val replace = parseProcedure("CREATE OR REPLACE PROCEDURE p() BEGIN SELECT 1; END")
    assert(replace.replace && !replace.ignoreIfExists)
    intercept("CREATE OR REPLACE PROCEDURE IF NOT EXISTS p() BEGIN SELECT 1; END",
      "Cannot create a routine with both IF NOT EXISTS and REPLACE specified")
  }

  test("procedure parameter modes, defaults, comments and quoted names") {
    val plan = parseProcedure(
      """CREATE PROCEDURE p(
        |  IN a INT NOT NULL DEFAULT 1 + 2,
        |  OUT `b b` STRING NOT NULL COMMENT 'out param',
        |  INOUT c DOUBLE NOT NULL COMMENT 'inout param', d INT NOT NULL)
        |BEGIN SELECT 1; END""".stripMargin)
    assert(plan.paramText.get.contains("IN a INT NOT NULL DEFAULT 1 + 2"))
    val fields = plan.paramSchema.get.fields
    assert(fields.map(_.name).toSeq == Seq("a", "b b", "c", "d"))
    assert(fields.map(_.dataType).toSeq == Seq(IntegerType, StringType, DoubleType, IntegerType))
    assert(fields.forall(field => !field.nullable))
    assert(fields(0).metadata.getString(StoredProcedureArg.MODE).equalsIgnoreCase("IN"))
    assert(fields(0).metadata.getString(StoredProcedureArg.DEFAULT) == "1 + 2")
    assert(fields(1).metadata.getString(StoredProcedureArg.MODE).equalsIgnoreCase("OUT"))
    assert(fields(1).metadata.getString(StoredProcedureArg.COMMENT) == "out param")
    assert(fields(2).metadata.getString(StoredProcedureArg.MODE).equalsIgnoreCase("INOUT"))
    assert(fields(2).metadata.getString(StoredProcedureArg.COMMENT) == "inout param")
    assert(!fields(3).metadata.contains(StoredProcedureArg.MODE))
  }

  test("procedure parameters preserve NOT NULL for each mode") {
    Seq("" -> None, "IN " -> Some("IN"), "OUT " -> Some("OUT"),
      "INOUT " -> Some("INOUT")).foreach { case (mode, expectedMode) =>
      val field = parseProcedure(
        s"CREATE PROCEDURE p(${mode}a INT NOT NULL) BEGIN SELECT 1; END")
        .paramSchema.get.head
      assert(!field.nullable)
      expectedMode match {
        case Some(value) => assert(field.metadata.getString(StoredProcedureArg.MODE) == value)
        case None => assert(!field.metadata.contains(StoredProcedureArg.MODE))
      }
    }
  }

  test("parameter metadata uses the keys of the other StructFields") {
    val field = parseProcedure(
      "CREATE PROCEDURE p(IN a INT DEFAULT 1 + 2 COMMENT 'c') BEGIN SELECT 1; END")
      .paramSchema.get.head
    assert(Seq("mode", "default", "comment").forall(field.metadata.contains))
    assert(field.metadata.getString("mode") == "IN")
    assert(field.getDefault().contains("1 + 2"))
    assert(field.getComment().contains("c"))
    assert(field.metadata.getString(StoredProcedureArg.DEFAULT) == "1 + 2")
  }

  test("NOT NULL IN parameters cannot declare a NULL literal default") {
    Seq("", "IN ").foreach { mode =>
      val error = intercept[ParseException] {
        parsePlan(s"CREATE PROCEDURE p(${mode}a INT NOT NULL DEFAULT NULL) BEGIN END")
      }
      assert(error.getCondition == "PROCEDURE_CREATION_PARAMETER_NOT_NULL_DEFAULT")
      assert(error.getMessageParameters.get("parameterName") == "a")
    }
    parseProcedure("CREATE PROCEDURE p(a INT DEFAULT NULL) BEGIN END")
    parseProcedure("CREATE PROCEDURE p(a INT NOT NULL DEFAULT 1) BEGIN END")
  }

  test("OUT and INOUT parameters cannot declare defaults") {
    Seq("OUT", "INOUT").foreach { mode =>
      val error = intercept[ParseException] {
        parsePlan(s"CREATE PROCEDURE p($mode `a b` INT DEFAULT 1) BEGIN SELECT 1; END")
      }
      assert(error.getCondition == "PROCEDURE_CREATION_PARAMETER_OUT_INOUT_WITH_DEFAULT")
      assert(error.getMessageParameters.get("parameterName") == "a b")
      assert(error.getMessageParameters.get("parameterMode") == mode)
      val expected = s"The parameter a b is defined with parameter mode $mode.  " +
        "OUT and INOUT parameter cannot be omitted when invoking a routine and therefore do not " +
        "support a DEFAULT expression. To proceed, remove the DEFAULT clause or change the " +
        "parameter mode to IN."
      assert(error.getMessage.contains(expected))
    }
  }

  test("CREATE PROCEDURE requires SQL scripting") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "false",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
      val error = intercept[SqlScriptingException] {
        parser.parsePlan("CREATE PROCEDURE p() BEGIN SELECT 1; END")
      }
      assert(error.getCondition == "UNSUPPORTED_FEATURE.SQL_SCRIPTING")
    }
  }

  test("CREATE and DROP PROCEDURE require the SQL stored procedure flag") {
    assert(SQLConf.SQL_STORED_PROCEDURE_ENABLED.defaultValue.contains(false))
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "false") {
      Seq(
        "CREATE PROCEDURE p() BEGIN SELECT 1; END",
        "CREATE OR REPLACE PROCEDURE p() BEGIN SELECT 1; END",
        "DROP PROCEDURE p",
        "DROP PROCEDURE IF EXISTS p").foreach { statement =>
        val error = intercept[SqlScriptingException] {
          parser.parsePlan(statement)
        }
        assert(error.getCondition == "PROCEDURE_NOT_SUPPORTED", statement)
        assert(error.getSqlState == "0A000", statement)
        assert(error.getMessageParameters.isEmpty, statement)
        // The message does not advertise the internal configuration.
        assert(!error.getMessage.contains(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key), statement)
      }
    }
  }

  test("SHOW CREATE PROCEDURE and DESCRIBE PROCEDURE EXTENDED require the flag") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "false") {
      Seq(
        "SHOW CREATE PROCEDURE p",
        "DESCRIBE PROCEDURE EXTENDED p",
        "DESC PROCEDURE EXTENDED s.p").foreach { statement =>
        val error = intercept[SqlScriptingException] { parser.parsePlan(statement) }
        assert(error.getCondition == "PROCEDURE_NOT_SUPPORTED", statement)
      }
      // The statements for procedures of catalogs parse as before.
      assert(parser.parsePlan("DESCRIBE PROCEDURE s.p").isInstanceOf[DescribeProcedureCommand])
      assert(parser.parsePlan("SHOW PROCEDURES IN s").isInstanceOf[ShowProceduresCommand])
    }
  }

  test("supported procedure characteristics") {
    val plan = parseProcedure(
      """CREATE OR REPLACE PROCEDURE p(a INT DEFAULT 0)
        |LANGUAGE SQL COMMENT 'my proc' NOT DETERMINISTIC MODIFIES SQL DATA
        |SQL SECURITY INVOKER BEGIN SELECT a; END""".stripMargin)
    assert(plan.language == LanguageSQL)
    assert(plan.comment.contains("my proc"))
    assert(plan.isDeterministic.contains(false))
    assert(plan.paramSchema.get.head.metadata.getString(StoredProcedureArg.DEFAULT) == "0")
    assert(bodyStatements(plan).length == 1)
  }

  test("unsupported procedure characteristics") {
    Seq(
      "LANGUAGE JAVA" -> "CREATE PROCEDURE ... LANGUAGE JAVA",
      "SPECIFIC p2" -> "CREATE PROCEDURE ... SPECIFIC",
      "NO SQL" -> "CREATE PROCEDURE ... LANGUAGE SQL ... NO SQL",
      "CONTAINS SQL" -> "CREATE PROCEDURE ... CONTAINS SQL",
      "READS SQL DATA" -> "CREATE PROCEDURE ... READS SQL DATA",
      "DETERMINISTIC" -> "CREATE PROCEDURE ... LANGUAGE SQL ... DETERMINISTIC",
      "RETURNS NULL ON NULL INPUT" -> "CREATE PROCEDURE ... RETURNS NULL ON NULL INPUT",
      "CALLED ON NULL INPUT" -> "CREATE PROCEDURE ... CALLED ON NULL INPUT"
    ).foreach { case (clause, expected) =>
      intercept(s"CREATE PROCEDURE p() $clause BEGIN SELECT 1; END", expected)
    }
    val definer = intercept[ParseException] {
      parsePlan("CREATE PROCEDURE p() SQL SECURITY DEFINER BEGIN SELECT 1; END")
    }
    assert(definer.getCondition == "INVALID_STATEMENT_OR_CLAUSE")
    assert(definer.getSqlState == "42601")
    assert(definer.getMessage.contains(
      "CREATE PROCEDURE ... LANGUAGE SQL ... SQL SECURITY DEFINER"))
  }

  test("DEFAULT COLLATION characteristic") {
    withSQLConf(SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true") {
      val plan = parseProcedure(
        "CREATE PROCEDURE p() DEFAULT COLLATION UTF8_LCASE BEGIN SELECT 1; END")
      assert(plan.collation.contains("UTF8_LCASE"))
    }
  }

  test("duplicate procedure characteristics") {
    Seq(
      "LANGUAGE SQL LANGUAGE SQL" -> "LANGUAGE",
      "DETERMINISTIC NOT DETERMINISTIC" -> "DETERMINISTIC",
      "CONTAINS SQL READS SQL DATA" -> "SQL DATA ACCESS",
      "COMMENT 'a' COMMENT 'b'" -> "COMMENT",
      "SQL SECURITY INVOKER SQL SECURITY DEFINER" -> "SECURITY RIGHTS",
      "DEFAULT COLLATION UTF8_LCASE DEFAULT COLLATION UNICODE" -> "DEFAULT COLLATION"
    ).foreach { case (clauses, name) =>
      intercept(s"CREATE PROCEDURE p() $clauses BEGIN SELECT 1; END",
        s"Found duplicate clauses: $name")
    }
  }

  test("procedure body and valid parameter types are required") {
    intercept("CREATE PROCEDURE p()", "Syntax error")
    intercept("CREATE PROCEDURE p() BEGIN SELECT 1 END", "Syntax error")
    intercept("CREATE PROCEDURE p(a STRUCT<i>) BEGIN SELECT 1; END", "Syntax error")
    intercept("CREATE PROCEDURE p(a INT NULL) BEGIN SELECT 1; END", "Syntax error")
  }

  test("DROP PROCEDURE") {
    val plan = parseDropProcedure("DROP PROCEDURE p")
    assert(plan.child == UnresolvedIdentifier(Seq("p")) && !plan.ifExists)
    val qualified = parseDropProcedure("DROP PROCEDURE a.b.p")
    assert(qualified.child == UnresolvedIdentifier(Seq("a", "b", "p")))
    assert(parseDropProcedure("DROP PROCEDURE IF EXISTS p").ifExists)
  }

  test("DROP PROCEDURE with an IDENTIFIER() name stays a DropProcedure") {
    val plan = parseDropProcedure("DROP PROCEDURE IDENTIFIER('p' || '1')")
    assert(plan.child.isInstanceOf[PlanWithUnresolvedIdentifier])
    // A literal name is resolved by the parser.
    assert(parseDropProcedure("DROP PROCEDURE IDENTIFIER('s.p')").child ==
      UnresolvedIdentifier(Seq("s", "p")))
  }

  test("LEAVE and ITERATE cannot use a label outside the procedure body") {
    Seq("LEAVE", "ITERATE").foreach { statement =>
      val error = intercept[SqlScriptingException] {
        parsePlan(
          s"""BEGIN
             |  lbl: LOOP
             |    CREATE PROCEDURE p() LANGUAGE SQL SQL SECURITY INVOKER AS
             |    BEGIN $statement lbl; END;
             |    LEAVE lbl;
             |  END LOOP lbl;
             |END""".stripMargin)
      }
      assert(error.getCondition == "INVALID_LABEL_USAGE.DOES_NOT_EXIST")
    }
  }

  test("LEAVE and ITERATE can use a label declared inside the procedure body") {
    Seq("LEAVE", "ITERATE").foreach { statement =>
      val plan = parseProcedure(
        s"CREATE PROCEDURE p() BEGIN lbl: LOOP $statement lbl; END LOOP lbl; END")
      assert(plan.child == UnresolvedIdentifier(Seq("p")))
      // The procedure body has its own label scope, even when the enclosing script reuses a name.
      parsePlan(
        s"""BEGIN
           |  lbl: LOOP
           |    CREATE PROCEDURE p() BEGIN lbl: LOOP $statement lbl; END LOOP lbl; END;
           |    LEAVE lbl;
           |  END LOOP lbl;
           |END""".stripMargin)
    }
  }

  test("legacy constants-only substitution rejects parameter markers in the procedure body") {
    withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "true") {
      Seq(
        "SELECT :v",
        "SELECT ?",
        "IF :v > 1 THEN SELECT 1; END IF",
        "WHILE ? < 3 DO SELECT 1; END WHILE",
        "BEGIN SELECT 1; BEGIN SELECT :v; END; END",
        "BEGIN DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN SELECT :v; END; SELECT 1; END"
      ).foreach { statement =>
        val error = intercept[ParseException] {
          parsePlan(s"CREATE PROCEDURE p() BEGIN $statement; END")
        }
        assert(error.getCondition ==
          "UNSUPPORTED_FEATURE.PARAMETER_MARKER_IN_UNEXPECTED_STATEMENT", statement)
        assert(error.getMessageParameters.get("statement") == "the body of CREATE PROCEDURE")
      }
    }
  }

  test("legacy constants-only substitution checks a long procedure body iteratively") {
    withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "true") {
      // A chain this long is folded in a loop by the AST builder, but nests one parse tree level
      // per operator, so a recursive walk of the body would exhaust the stack.
      val chain = Seq.fill(50000)("1 = 1").mkString(" AND ")
      Seq("AND", "OR").foreach { op =>
        val longChain = chain.replace("AND", op)
        val plan = parseProcedure(s"CREATE PROCEDURE p() BEGIN SELECT $longChain; END")
        assert(plan.codeLiteral.get.contains(longChain))
        // A marker at the end of the chain is still found.
        val sql = s"CREATE PROCEDURE p() BEGIN SELECT $longChain $op :v; END"
        checkError(
          exception = intercept[ParseException](parsePlan(sql)),
          condition = "UNSUPPORTED_FEATURE.PARAMETER_MARKER_IN_UNEXPECTED_STATEMENT",
          parameters = Map("statement" -> "the body of CREATE PROCEDURE"),
          context = ExpectedContext(fragment = sql, start = 0, stop = sql.length - 1))
      }
    }
  }

  test("legacy constants-only substitution keeps cursor markers bound at OPEN") {
    withSQLConf(
        SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "true",
        SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
      val plan = parseProcedure(
        """CREATE PROCEDURE p() BEGIN
          |  DECLARE c CURSOR FOR SELECT :v;
          |  OPEN c USING 7 AS v;
          |  CLOSE c;
          |END""".stripMargin)
      assert(plan.codeLiteral.get.contains(":v"))
    }
  }

  test("parameter markers in the procedure body are substituted in the default mode") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true",
        SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "false") {
      val named = parser.parsePlanWithParameters(
        "CREATE PROCEDURE p() BEGIN SELECT :v; END",
        NamedParameterContext(Map("v" -> Literal(7)))).asInstanceOf[CreateProcedure]
      assert(!named.codeLiteral.get.contains(":v") && named.codeLiteral.get.contains("7"))
      val positional = parser.parsePlanWithParameters(
        "CREATE PROCEDURE p() BEGIN SELECT ?; END",
        PositionalParameterContext(Seq(Literal(7)))).asInstanceOf[CreateProcedure]
      assert(!positional.codeLiteral.get.contains("?") && positional.codeLiteral.get.contains("7"))
    }
  }

  test("CREATE PROCEDURE with an IDENTIFIER() name stays a CreateProcedure") {
    val plan = parseProcedure(
      "CREATE PROCEDURE IDENTIFIER('p' || '1')() BEGIN SELECT 1; END")
    assert(plan.child.isInstanceOf[PlanWithUnresolvedIdentifier])
    // A literal name is resolved by the parser.
    assert(parseProcedure("CREATE PROCEDURE IDENTIFIER('s.p')() BEGIN SELECT 1; END").child ==
      UnresolvedIdentifier(Seq("s", "p")))
  }

  test("parameter data types use the catalyst type parser") {
    val plan = parseProcedure(
      "CREATE PROCEDURE p(a ARRAY<INT>, b MAP<STRING, INT>, c STRUCT<x: INT>) " +
        "BEGIN SELECT 1; END")
    assert(plan.paramSchema.get.fields.map(_.dataType).toSeq == Seq(
      ArrayType(IntegerType), MapType(StringType, IntegerType), StructType.fromDDL("x INT")))
  }
}
