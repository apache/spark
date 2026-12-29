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

package org.apache.spark.sql.scripting

import scala.collection.mutable.ListBuffer

import org.apache.spark.{SparkArithmeticException, SparkConf, SparkException, SparkRuntimeException}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, SqlScriptingContextManager}
import org.apache.spark.sql.catalyst.catalog.SQLStoredProcedureVariableDefinition
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal, VariableReference}
import org.apache.spark.sql.catalyst.plans.logical.CompoundBody
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter.Mode
import org.apache.spark.sql.errors.DataTypeErrors.toSQLId
import org.apache.spark.sql.exceptions.SqlScriptingException
import org.apache.spark.sql.execution.CommandExecutionMode
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * SQL Scripting interpreter tests.
 * Output from the parser is provided to the interpreter.
 * Output from the interpreter (iterator over executable statements) is then checked - statements
 *   are executed and output DataFrames are compared with expected outputs.
 */
class SqlScriptingExecutionSuite extends SharedSparkSession {

  protected override def beforeAll(): Unit = {
    super.beforeAll()
    conf.setConf(SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED, true)
  }

  protected override def afterAll(): Unit = {
    conf.unsetConf(SQLConf.SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED.key)
    super.afterAll()
  }

  // Tests setup
  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(SQLConf.ANSI_ENABLED.key, "true")
  }

  // Helpers
  private def runSqlScript(
      sqlText: String,
      args: Map[String, Expression] = Map.empty): Seq[Array[Row]] = {
    val compoundBody = spark.sessionState.sqlParser.parsePlan(sqlText).asInstanceOf[CompoundBody]

    val sse = new SqlScriptingExecution(compoundBody, spark, args)
    sse.withContextManager {
      val result: ListBuffer[Array[Row]] = ListBuffer.empty

      var df = sse.getNextResult
      while (df.isDefined) {
        // Collect results from the current DataFrame.
        sse.withErrorHandling {
          result.append(df.get.collect())
        }
        df = sse.getNextResult
      }
      result.toSeq
    }
  }

  private def verifySqlScriptResult(sqlText: String, expected: Seq[Seq[Row]]): Unit = {
    val result = runSqlScript(sqlText)
    assert(result.length == expected.length)
    result.zip(expected).foreach {
      case (actualAnswer, expectedAnswer) =>
        assert(actualAnswer.sameElements(expectedAnswer))
    }
  }

  private def procedureSpec(
      mode: Mode,
      value: Int,
      target: Option[VariableReference] = None,
      procedure: FunctionIdentifier = FunctionIdentifier("proc")): SqlStoredProcedureFrameSpec = {
    val identifier = Identifier.of(Array("proc"), "p")
    val parameter = SQLStoredProcedureVariableDefinition(identifier, "0", Literal(value), mode)
    SqlStoredProcedureFrameSpec(
      procedure, "proc", Map("p" -> parameter),
      target.map(t => Map("p" -> t)).getOrElse(Map.empty))
  }

  private def sessionTarget(name: String): VariableReference = {
    val manager = spark.sessionState.catalogManager.tempVariableManager
    val resolved = manager.qualify(name)
    VariableReference(Seq(name), resolved.catalog, resolved.identifier,
      manager.get(Seq(name)).get, canFold = false)
  }

  private def procedureBody(text: String): CompoundBody =
    spark.sessionState.sqlParser.parsePlan(text).asInstanceOf[CompoundBody]

  private def runProcedure(text: String, spec: SqlStoredProcedureFrameSpec): Array[Row] = {
    val result = SqlScriptingExecution.executeSqlStoredProcedure(spark, procedureBody(text), spec)
    Dataset.ofRows(spark, result).collect()
  }

  private def appendProcedure(text: String, spec: SqlStoredProcedureFrameSpec): Unit = {
    val context = SqlScriptingContextManager.get().get.getContext
      .asInstanceOf[SqlScriptingExecutionContext]
    val plan = SqlScriptingInterpreter(spark).buildExecutionPlan(
      procedureBody(text), Map.empty, context)
    SqlScriptingExecution.appendStoredProcedureFrame(spark, context, plan, spec)
  }

  private def drain(sse: SqlScriptingExecution): Seq[Seq[Row]] = {
    val results = ListBuffer.empty[Seq[Row]]
    var df = sse.getNextResult
    while (df.isDefined) {
      sse.withErrorHandling { results += df.get.collect().toSeq }
      df = sse.getNextResult
    }
    results.toSeq
  }

  test("procedure nesting counts procedure frames and enforces the hard cap") {
    assert(SQLConf.SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT.defaultValue.contains(64))
    // The error names the procedure as a quoted identifier with every part of its name.
    val procedures = Seq(
      FunctionIdentifier("proc") -> "`proc`",
      FunctionIdentifier("proc", Some("db"), Some("cat")) -> "`cat`.`db`.`proc`")
    val limits = Seq((2, 2), (0, 64), (-1, 64), (128, 64))
    for ((configured, expected) <- limits; (procedure, quoted) <- procedures) {
      withSQLConf(SQLConf.SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT.key -> configured.toString) {
        val context = new SqlScriptingExecutionContext
        val body = procedureBody("BEGIN SELECT 1; END")
        val interpreter = SqlScriptingInterpreter(spark)
        def plan(): CompoundBodyExec = interpreter.buildExecutionPlan(body, Map.empty, context)
        val spec = procedureSpec(Mode.IN, 0, procedure = procedure)
        (0 until expected).foreach { index =>
          SqlScriptingExecution.appendStoredProcedureFrame(spark, context, plan(), spec)
          if (index == 0) {
            val handler = new SqlScriptingExecutionFrame(
              plan(), SqlScriptingFrameType.CONTINUE_HANDLER, Some("handler"))
            handler.invokedFrom = Some(context.currentFrame)
            context.frames.append(handler)
          }
        }
        val size = context.frames.size
        checkError(
          exception = intercept[SparkException] {
            SqlScriptingExecution.appendStoredProcedureFrame(spark, context, plan(), spec)
          },
          condition = "SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT_EXCEEDED",
          sqlState = "54000",
          parameters = Map("procedureName" -> quoted, "limit" -> expected.toString))
        assert(context.frames.size == size)
      }
    }
  }

  test("procedure parameter scope and session variables") {
    sql("DECLARE OR REPLACE VARIABLE frame_session INT DEFAULT 10")
    try {
      val rows = runProcedure(
        "BEGIN SET proc.p = proc.p + 1; " +
          "SET session.frame_session = session.frame_session + proc.p; " +
          "SELECT proc.p, session.frame_session; END",
        procedureSpec(Mode.IN, 3))
      assert(rows.toSeq == Seq(Row(4, 14)))
      checkAnswer(sql("SELECT session.frame_session"), Row(14))
    } finally {
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_session")
    }
  }

  test("procedure body can declare a local with the parameter name") {
    val rows = runProcedure(
      "BEGIN DECLARE p INT DEFAULT 9; SELECT p, proc.p; END",
      procedureSpec(Mode.IN, 3))
    assert(rows.toSeq == Seq(Row(9, 3)))
    checkError(
      exception = intercept[AnalysisException] {
        runProcedure("BEGIN DECLARE OR REPLACE p = 9; END", procedureSpec(Mode.IN, 3))
      },
      condition = "INVALID_VARIABLE_DECLARATION.REPLACE_LOCAL_VARIABLE",
      parameters = Map("varName" -> "`p`"))
  }

  test("procedure hides caller locals and can update session variables") {
    sql("DECLARE OR REPLACE VARIABLE frame_shared INT DEFAULT 5")
    try {
      val caller = procedureBody(
        "BEGIN DECLARE frame_shared INT DEFAULT 1; SELECT 100; SELECT frame_shared; END")
      val sse = new SqlScriptingExecution(caller, spark, Map.empty)
      sse.withContextManager {
        assert(sse.getNextResult.get.collect().toSeq == Seq(Row(100)))
        appendProcedure("BEGIN SET frame_shared = frame_shared + 1; SELECT frame_shared; END",
          procedureSpec(Mode.IN, 0))
        assert(drain(sse) == Seq(Seq(Row(6)), Seq(Row(1))))
      }
      checkAnswer(sql("SELECT frame_shared"), Row(6))
    } finally {
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_shared")
    }
  }

  test("procedure output is written back only after a successful body") {
    sql("DECLARE OR REPLACE VARIABLE frame_output INT DEFAULT 1")
    try {
      val target = sessionTarget("frame_output")
      val spec = procedureSpec(Mode.INOUT, 3, Some(target))
      val execution = new SqlScriptingExecution(
        procedureBody("BEGIN SET p = 8; SELECT p; END"), spark, Map.empty, Some(spec))
      execution.withContextManager {
        val context = SqlScriptingContextManager.get().get.getContext
          .asInstanceOf[SqlScriptingExecutionContext]
        val frame = context.currentFrame
        assert(execution.getNextResult.get.collect().toSeq == Seq(Row(8)))
        assert(frame.scopes.head.variables("p").currentValue.value == 8)
        assert(frame.scopes.head.variables("p")
          .asInstanceOf[SQLStoredProcedureVariableDefinition].paramType == Mode.INOUT)
        assert(frame.setOutputParameters)
        assert(execution.getNextResult.isEmpty)
        assert(frame.scopes.head.variables("p").currentValue.value == 8)
      }
      checkAnswer(sql("SELECT frame_output"), Row(8))
      sql("SET VAR frame_output = 1")
      intercept[SparkArithmeticException] {
        runProcedure("BEGIN SET p = 8; SELECT 1 / 0; END", spec)
      }
      checkAnswer(sql("SELECT frame_output"), Row(1))
    } finally {
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_output")
    }
  }

  test("procedure output can update a caller local variable") {
    val caller = procedureBody(
      "BEGIN DECLARE caller_output INT DEFAULT 1; SELECT 100; SELECT caller_output; END")
    val sse = new SqlScriptingExecution(caller, spark, Map.empty)
    sse.withContextManager {
      assert(sse.getNextResult.get.collect().toSeq == Seq(Row(100)))
      val manager = SqlScriptingContextManager.get().get.getVariableManager.get
      val resolved = manager.qualify("caller_output")
      val target = VariableReference(Seq("caller_output"), resolved.catalog, resolved.identifier,
        manager.get(Seq("caller_output")).get, canFold = false)
      appendProcedure("BEGIN SET p = 9; END", procedureSpec(Mode.OUT, 0, Some(target)))
      assert(drain(sse) == Seq(Seq(Row(9))))
    }
  }

  test("a failed procedure writes back none of its output parameters") {
    sql("DECLARE OR REPLACE VARIABLE frame_output_a INT DEFAULT 1")
    sql("DECLARE OR REPLACE VARIABLE frame_output_b INT DEFAULT 2")
    try {
      val p = SQLStoredProcedureVariableDefinition(
        Identifier.of(Array("proc"), "p"), "0", Literal(0), Mode.OUT)
      val q = SQLStoredProcedureVariableDefinition(
        Identifier.of(Array("proc"), "q"), "0", Literal(0), Mode.INOUT)
      val spec = SqlStoredProcedureFrameSpec(FunctionIdentifier("proc"), "proc",
        Map("p" -> p, "q" -> q), Map(
          "p" -> sessionTarget("frame_output_a"), "q" -> sessionTarget("frame_output_b")))
      intercept[SparkArithmeticException] {
        runProcedure("BEGIN SET p = 8; SET q = 9; SELECT 1 / 0; END", spec)
      }
      checkAnswer(sql("SELECT frame_output_a, frame_output_b"), Row(1, 2))
    } finally {
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_output_a")
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_output_b")
    }
  }

  test("a missing procedure output target leaves other targets unchanged") {
    Seq(("frame_output_a", "frame_output_b", 2),
      ("frame_output_b", "frame_output_a", 1)).foreach { case (removed, retained, expected) =>
      sql("DECLARE OR REPLACE VARIABLE frame_output_a INT DEFAULT 1")
      sql("DECLARE OR REPLACE VARIABLE frame_output_b INT DEFAULT 2")
      sql("DECLARE OR REPLACE VARIABLE frame_effect INT DEFAULT 0")
      try {
        val p = SQLStoredProcedureVariableDefinition(
          Identifier.of(Array("proc"), "p"), "0", Literal(0), Mode.OUT)
        val q = SQLStoredProcedureVariableDefinition(
          Identifier.of(Array("proc"), "q"), "0", Literal(0), Mode.OUT)
        val spec = SqlStoredProcedureFrameSpec(FunctionIdentifier("proc"), "proc",
          Map("p" -> p, "q" -> q), Map(
            "p" -> sessionTarget("frame_output_a"), "q" -> sessionTarget("frame_output_b")))
        sql(s"DROP TEMPORARY VARIABLE $removed")
        val error = intercept[AnalysisException] {
          runProcedure("BEGIN SET p = 8; SET q = 9; SET session.frame_effect = 1; END", spec)
        }
        assert(error.getCondition == "UNRESOLVED_VARIABLE")
        checkAnswer(sql(s"SELECT session.$retained, session.frame_effect"), Row(expected, 1))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_output_a")
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_output_b")
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_effect")
      }
    }
  }

  test("procedure handlers preserve successful writeback") {
    sql("DECLARE OR REPLACE VARIABLE frame_output INT DEFAULT 1")
    try {
      val body = """
        |BEGIN
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO SET p = 7;
        |  SELECT 1 / 0;
        |  SELECT p;
        |END
        |""".stripMargin
      val spec = procedureSpec(Mode.OUT, 0, Some(sessionTarget("frame_output")))
      assert(runProcedure(body, spec).toSeq == Seq(Row(7)))
      checkAnswer(sql("SELECT frame_output"), Row(7))
    } finally {
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_output")
    }
  }

  test("procedure FETCH preserves output parameter mode for writeback") {
    withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
      sql("DECLARE OR REPLACE VARIABLE frame_output INT DEFAULT 1")
      try {
        val body = """
          |BEGIN
          |  DECLARE c CURSOR FOR SELECT 42;
          |  OPEN c;
          |  FETCH c INTO p;
          |  CLOSE c;
          |END
          |""".stripMargin
        val spec = procedureSpec(Mode.OUT, 0, Some(sessionTarget("frame_output")))
        assert(runProcedure(body, spec).isEmpty)
        checkAnswer(sql("SELECT frame_output"), Row(42))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_output")
      }
    }
  }

  test("procedure errors unwind to caller handlers without output writeback") {
    sql("DECLARE OR REPLACE VARIABLE frame_output INT DEFAULT 1")
    try {
      Seq("CONTINUE", "EXIT").foreach { handlerType =>
        val caller = procedureBody(s"""
          |BEGIN
          |  DECLARE flag INT DEFAULT 0;
          |  BEGIN
          |    DECLARE $handlerType HANDLER FOR SQLEXCEPTION SET flag = 3;
          |    SELECT 100;
          |    SELECT 200;
          |  END;
          |  SELECT flag;
          |END
          |""".stripMargin)
        val sse = new SqlScriptingExecution(caller, spark, Map.empty)
        sse.withContextManager {
          assert(sse.getNextResult.get.collect().toSeq == Seq(Row(100)))
          appendProcedure("BEGIN SET p = 9; SELECT 1 / 0; END",
            procedureSpec(Mode.INOUT, 3, Some(sessionTarget("frame_output"))))
          val rows = drain(sse)
          val expected = if (handlerType == "CONTINUE") {
            Seq(Seq(Row(200)), Seq(Row(3)))
          } else {
            Seq(Seq(Row(3)))
          }
          assert(rows == expected)
        }
        checkAnswer(sql("SELECT frame_output"), Row(1))
      }
    } finally {
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_output")
    }
  }

  test("caller NOT FOUND handler unwinds a procedure frame") {
    withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
      sql("DECLARE OR REPLACE VARIABLE frame_output INT DEFAULT 1")
      try {
        val caller = procedureBody("""
          |BEGIN
          |  DECLARE flag INT DEFAULT 0;
          |  DECLARE CONTINUE HANDLER FOR NOT FOUND SET flag = 3;
          |  SELECT 100;
          |  SELECT flag;
          |END
          |""".stripMargin)
        val sse = new SqlScriptingExecution(caller, spark, Map.empty)
        sse.withContextManager {
          assert(sse.getNextResult.get.collect().toSeq == Seq(Row(100)))
          appendProcedure("""
            |BEGIN
            |  DECLARE c CURSOR FOR SELECT 9;
            |  OPEN c;
            |  FETCH c INTO p;
            |  FETCH c INTO p;
            |END
            |""".stripMargin,
            procedureSpec(Mode.INOUT, 3, Some(sessionTarget("frame_output"))))
          assert(drain(sse) == Seq(Seq(Row(3))))
        }
        checkAnswer(sql("SELECT frame_output"), Row(1))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_output")
      }
    }
  }

  test("a completed EXIT handler does not leave a block that reuses its label") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE c INT DEFAULT 0;
        |  BEGIN
        |    DECLARE EXIT HANDLER FOR CAST_INVALID_INPUT
        |      clash: BEGIN SET c = c + 1; END;
        |    BEGIN
        |      DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |      BEGIN
        |        clash: BEGIN SELECT CAST('bad' AS INT); END;
        |        SET c = c + 10;
        |      END;
        |      SELECT 1 / 0;
        |    END;
        |  END;
        |  SELECT c;
        |END
        |""".stripMargin
    verifySqlScriptResult(sqlScript, Seq(Seq(Row(1))))
  }

  test("a completed CONTINUE handler does not leave a block that reuses its label") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE c INT DEFAULT 0;
        |  DECLARE CONTINUE HANDLER FOR CAST_INVALID_INPUT
        |    clash: BEGIN SET c = c + 1; END;
        |  BEGIN
        |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |    BEGIN
        |      DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |      BEGIN
        |        SELECT CAST('bad' AS INT);
        |        SET c = c + 10;
        |      END;
        |      clash: BEGIN SELECT 1 / 0; END;
        |      SET c = c + 100;
        |    END;
        |    SELECT 1 / 0;
        |  END;
        |  SELECT c;
        |END
        |""".stripMargin
    verifySqlScriptResult(sqlScript, Seq(Seq(Row(11))))
  }

  test("a completed CONTINUE handler does not interrupt a conditional of a suspended invoker") {
    // Both handlers are invoked from the script frame. The EXIT handler is suspended in a
    // conditional while the CONTINUE handler completes: only the EXIT handler's frame, which
    // raised the condition, resumes, and the EXIT handler still leaves its block afterwards.
    val sqlScript =
      """
        |BEGIN
        |  DECLARE c INT DEFAULT 0;
        |  DECLARE CONTINUE HANDLER FOR CAST_INVALID_INPUT SET c = c + 1;
        |  b: BEGIN
        |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |    BEGIN
        |      SELECT CAST('bad' AS INT);
        |      SET c = c + 10;
        |    END;
        |    IF 1 / 0 = 0 THEN SET c = c + 100; END IF;
        |    SET c = c + 1000;
        |  END;
        |  SELECT c;
        |END
        |""".stripMargin
    verifySqlScriptResult(sqlScript, Seq(Seq(Row(11))))
  }

  test("a completed CONTINUE handler does not abandon the frame an inner EXIT handler resumes") {
    // The inner EXIT handler is invoked from the outer handler's frame and the CONTINUE handler
    // from the script frame, so the CONTINUE completion crosses the outer handler's frame while
    // the inner EXIT handler is active above it. That frame resumes after the nested block.
    val sqlScript =
      """
        |BEGIN
        |  DECLARE c INT DEFAULT 0;
        |  DECLARE CONTINUE HANDLER FOR CAST_INVALID_INPUT SET c = c + 1;
        |  b: BEGIN
        |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |    BEGIN
        |      blk: BEGIN
        |        DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |        BEGIN
        |          SELECT CAST('bad' AS INT);
        |          SET c = c + 10;
        |        END;
        |        SELECT 1 / 0;
        |      END;
        |      SET c = c + 100;
        |    END;
        |    SELECT 1 / 0;
        |  END;
        |  SELECT c;
        |END
        |""".stripMargin
    verifySqlScriptResult(sqlScript, Seq(Seq(Row(111))))
  }

  test("an EXIT handler that abandons a CONTINUE handler keeps its LEAVE") {
    // The EXIT handler's completion leaves the frame of the CONTINUE handler it abandons. The
    // evaluation state of the FOR query and of the case variable stays set after the failed
    // evaluation, so interrupting the invoker when the abandoned frame pops would drop the LEAVE.
    val conditionals = Seq(
      "FOR r AS SELECT CAST('bad' AS INT) AS x DO SET c = c + 100; END FOR;",
      "CASE CAST('bad' AS INT) WHEN 1 THEN SET c = c + 100; END CASE;",
      "IF CAST('bad' AS INT) = 1 THEN SET c = c + 100; END IF;")
    conditionals.foreach { conditional =>
      val sqlScript =
        s"""
          |BEGIN
          |  DECLARE c INT DEFAULT 0;
          |  outer_blk: BEGIN
          |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SET c = c + 10;
          |    inner_blk: BEGIN
          |      DECLARE CONTINUE HANDLER FOR CAST_INVALID_INPUT
          |      BEGIN
          |        SELECT 1 / 0;
          |        SET c = c + 1;
          |      END;
          |      $conditional
          |      SET c = c + 1000;
          |    END;
          |    SET c = c + 10000;
          |  END;
          |  SELECT c;
          |END
          |""".stripMargin
      verifySqlScriptResult(sqlScript, Seq(Seq(Row(10))))
    }
  }

  test("a completed CONTINUE handler restores the handler scope of a running EXIT handler") {
    // Both casts are raised in the body of the innermost EXIT handler. The CONTINUE handler that
    // handles the first one completes while that EXIT handler is still running, so the second cast
    // must again skip the block that declares the EXIT handler and its sibling CONTINUE handler 3.
    // Each handler appends its own digit to the counter.
    val sqlScript =
      """
        |BEGIN
        |  DECLARE c INT DEFAULT 0;
        |  DECLARE CONTINUE HANDLER FOR CAST_INVALID_INPUT SET c = 10 * c + 1;
        |  BEGIN
        |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN
        |      DECLARE CONTINUE HANDLER FOR CAST_INVALID_INPUT SET c = 10 * c + 2;
        |      BEGIN
        |        DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN
        |          SELECT CAST('bad' AS INT);
        |          SELECT CAST('bad' AS INT);
        |        END;
        |        DECLARE CONTINUE HANDLER FOR CAST_INVALID_INPUT SET c = 10 * c + 3;
        |        SELECT 1 / 0;
        |      END;
        |    END;
        |    SELECT 1 / 0;
        |  END;
        |  SELECT c;
        |END
        |""".stripMargin
    verifySqlScriptResult(sqlScript, Seq(Seq(Row(22))))
  }

  test("a completed CONTINUE handler skips the conditional that raised its condition") {
    val conditionals = Seq(
      "IF CAST('bad' AS INT) = 1 THEN SET c = c + 100; END IF;",
      "WHILE CAST('bad' AS INT) = 1 DO SET c = c + 100; END WHILE;",
      "CASE CAST('bad' AS INT) WHEN 1 THEN SET c = c + 100; END CASE;",
      "FOR r AS SELECT CAST('bad' AS INT) AS x DO SET c = c + 100; END FOR;")
    conditionals.foreach { conditional =>
      val sqlScript =
        s"""
          |BEGIN
          |  DECLARE c INT DEFAULT 0;
          |  BEGIN
          |    DECLARE CONTINUE HANDLER FOR CAST_INVALID_INPUT SET c = c + 1;
          |    $conditional
          |    SET c = c + 1000;
          |  END;
          |  SELECT c;
          |END
          |""".stripMargin
      verifySqlScriptResult(sqlScript, Seq(Seq(Row(1001))))
    }
  }

  test("a handler resolves a local that shadows a parameter before the parameter") {
    sql("DECLARE OR REPLACE VARIABLE frame_in INT DEFAULT 4")
    sql("DECLARE OR REPLACE VARIABLE frame_seen INT DEFAULT 0")
    try {
      val x = SQLStoredProcedureVariableDefinition(
        Identifier.of(Array("proc"), "x"), "0", Literal(4), Mode.INOUT)
      val seen = SQLStoredProcedureVariableDefinition(
        Identifier.of(Array("proc"), "seen"), "0", Literal(0), Mode.OUT)
      val spec = SqlStoredProcedureFrameSpec(FunctionIdentifier("proc"), "proc",
        Map("x" -> x, "seen" -> seen),
        Map("x" -> sessionTarget("frame_in"), "seen" -> sessionTarget("frame_seen")))
      val body = """
        |BEGIN
        |  DECLARE x INT DEFAULT 10;
        |  BEGIN
        |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |      BEGIN SET seen = x; SET x = 9; SET proc.x = 7; END;
        |    SELECT 1 / 0;
        |  END;
        |  SELECT x;
        |END
        |""".stripMargin
      // The handler reads and assigns the local through the bare name, the parameter only
      // through its qualified name.
      assert(runProcedure(body, spec).toSeq == Seq(Row(9)))
      checkAnswer(sql("SELECT frame_in, frame_seen"), Row(7, 10))
    } finally {
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_in")
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_seen")
    }
  }

  test("a caller NOT FOUND handler unwinds the procedure before it runs") {
    withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
      sql("DECLARE OR REPLACE VARIABLE frame_output INT DEFAULT 1")
      try {
        val caller = procedureBody("""
          |BEGIN
          |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SELECT 1 AS outer_handler;
          |  BEGIN
          |    DECLARE CONTINUE HANDLER FOR NOT FOUND SELECT 1 / 0;
          |    SELECT 100;
          |  END;
          |END
          |""".stripMargin)
        val sse = new SqlScriptingExecution(caller, spark, Map.empty)
        sse.withContextManager {
          assert(sse.getNextResult.get.collect().toSeq == Seq(Row(100)))
          appendProcedure("""
            |BEGIN
            |  DECLARE c CURSOR FOR SELECT 9;
            |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SELECT 2 AS callee_handler;
            |  OPEN c;
            |  FETCH c INTO p;
            |  FETCH c INTO p;
            |END
            |""".stripMargin,
            procedureSpec(Mode.INOUT, 3, Some(sessionTarget("frame_output"))))
          // The error of the caller's handler is not visible to the unwound procedure.
          assert(drain(sse) == Seq(Seq(Row(1))))
        }
        checkAnswer(sql("SELECT frame_output"), Row(1))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_output")
      }
    }
  }

  test("a session output target replaced with another type during the call is rejected") {
    sql("DECLARE OR REPLACE VARIABLE frame_a INT DEFAULT 1")
    sql("DECLARE OR REPLACE VARIABLE frame_b INT DEFAULT 2")
    try {
      val p = SQLStoredProcedureVariableDefinition(
        Identifier.of(Array("proc"), "p"), "0", Literal(0), Mode.OUT)
      val q = SQLStoredProcedureVariableDefinition(
        Identifier.of(Array("proc"), "q"), "0", Literal(0), Mode.OUT)
      val spec = SqlStoredProcedureFrameSpec(FunctionIdentifier("proc"), "proc",
        Map("p" -> p, "q" -> q),
        Map("p" -> sessionTarget("frame_a"), "q" -> sessionTarget("frame_b")))
      val error = intercept[SparkException] {
        runProcedure(
          """
            |BEGIN
            |  SET p = 1000;
            |  SET q = 2000;
            |  EXECUTE IMMEDIATE 'DECLARE OR REPLACE VARIABLE session.frame_a TINYINT DEFAULT 9';
            |END
            |""".stripMargin, spec)
      }
      assert(error.getCondition == "VARIABLE_TYPE_CHANGED")
      // Nothing was written: the replaced variable is untouched and the other target keeps its
      // value.
      checkAnswer(sql("SELECT typeof(frame_a), frame_a, frame_b"), Row("tinyint", 9, 2))
    } finally {
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_a")
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_b")
    }
  }

  test("a session output target replaced with the same type keeps its new default") {
    sql("DECLARE OR REPLACE VARIABLE frame_a INT DEFAULT 1")
    try {
      val spec = procedureSpec(Mode.OUT, 0, Some(sessionTarget("frame_a")))
      runProcedure(
        """
          |BEGIN
          |  SET p = 1000;
          |  EXECUTE IMMEDIATE 'DECLARE OR REPLACE VARIABLE session.frame_a INT DEFAULT 5';
          |END
          |""".stripMargin, spec)
      checkAnswer(sql("SELECT frame_a"), Row(1000))
      sql("SET VAR frame_a = DEFAULT")
      checkAnswer(sql("SELECT frame_a"), Row(5))
    } finally {
      sql("DROP TEMPORARY VARIABLE IF EXISTS frame_a")
    }
  }

  // Plans a FETCH of a cursor into the session variables, redeclares them, then runs the plan.
  private def fetchIntoRedeclared(
      query: String,
      targets: String,
      redeclare: Seq[String]): Unit = {
    val body = procedureBody(s"BEGIN DECLARE c CURSOR FOR $query; OPEN c; SELECT 0; END")
    val sse = new SqlScriptingExecution(body, spark, Map.empty)
    sse.withContextManager {
      assert(sse.getNextResult.get.collect().toSeq == Seq(Row(0)))
      val fetch = spark.sessionState.sqlParser.parsePlan(s"FETCH c INTO $targets")
      val planned = spark.sessionState.executePlan(fetch, CommandExecutionMode.SKIP).executedPlan
      // A scripting context rejects DECLARE OR REPLACE of a session variable except from
      // EXECUTE IMMEDIATE.
      redeclare.foreach(text => sql(s"EXECUTE IMMEDIATE '${text.replace("'", "''")}'"))
      planned.executeCollect()
    }
  }

  test("SET VAR of two session variables writes nothing when either is replaced by another type") {
    // The planned SET VAR assigns the two variables in order. Whichever one is replaced, the
    // other keeps its value: the type check of every target runs before any of them is assigned.
    Seq("frame_a", "frame_b").foreach { replaced =>
      val kept = if (replaced == "frame_a") "frame_b" else "frame_a"
      sql("DECLARE OR REPLACE VARIABLE frame_a INT DEFAULT 1")
      sql("DECLARE OR REPLACE VARIABLE frame_b INT DEFAULT 2")
      try {
        val plan = spark.sessionState.sqlParser.parsePlan(
          "SET VAR (session.frame_a, session.frame_b) = (SELECT 10, 20)")
        val planned = spark.sessionState.executePlan(plan, CommandExecutionMode.SKIP).executedPlan
        sql(s"DECLARE OR REPLACE VARIABLE session.$replaced TINYINT DEFAULT 9")
        val error = intercept[SparkException](planned.executeCollect())
        assert(error.getCondition == "VARIABLE_TYPE_CHANGED", replaced)
        val keptValue = if (kept == "frame_a") 1 else 2
        checkAnswer(
          sql(s"SELECT $kept, typeof($replaced), $replaced"),
          Row(keptValue, "tinyint", 9))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_a")
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_b")
      }
    }
  }

  test("FETCH INTO a session variable replaced with another type is rejected") {
    withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
      sql("DECLARE OR REPLACE VARIABLE frame_a INT DEFAULT 1")
      sql("DECLARE OR REPLACE VARIABLE frame_b INT DEFAULT 2")
      sql("DECLARE OR REPLACE VARIABLE frame_s STRUCT<x: INT, y: INT> DEFAULT struct(1, 2)")
      try {
        // Separate variables: none of them changes.
        val error = intercept[SparkException] {
          fetchIntoRedeclared("SELECT 10, 20", "session.frame_a, session.frame_b",
            Seq("DECLARE OR REPLACE VARIABLE session.frame_b TINYINT DEFAULT 9"))
        }
        assert(error.getCondition == "VARIABLE_TYPE_CHANGED")
        checkAnswer(sql("SELECT frame_a, typeof(frame_b), frame_b"), Row(1, "tinyint", 9))
        // A single STRUCT variable.
        val structError = intercept[SparkException] {
          fetchIntoRedeclared("SELECT 10, 20", "session.frame_s",
            Seq("DECLARE OR REPLACE VARIABLE session.frame_s STRING DEFAULT 'a'"))
        }
        assert(structError.getCondition == "VARIABLE_TYPE_CHANGED")
        checkAnswer(sql("SELECT typeof(frame_s), frame_s"), Row("string", "a"))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_a")
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_b")
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_s")
      }
    }
  }

  test("FETCH INTO a session variable replaced with the same type keeps its new default") {
    withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
      sql("DECLARE OR REPLACE VARIABLE frame_a INT DEFAULT 1")
      sql("DECLARE OR REPLACE VARIABLE frame_s STRUCT<x: INT, y: INT> DEFAULT struct(1, 2)")
      try {
        fetchIntoRedeclared("SELECT 10", "session.frame_a",
          Seq("DECLARE OR REPLACE VARIABLE session.frame_a INT DEFAULT 5"))
        checkAnswer(sql("SELECT frame_a"), Row(10))
        sql("SET VAR frame_a = DEFAULT")
        checkAnswer(sql("SELECT frame_a"), Row(5))
        fetchIntoRedeclared("SELECT 10, 20", "session.frame_s",
          Seq("DECLARE OR REPLACE VARIABLE session.frame_s STRUCT<x: INT, y: INT> " +
            "DEFAULT struct(7, 8)"))
        checkAnswer(sql("SELECT frame_s.x, frame_s.y"), Row(10, 20))
        sql("SET VAR frame_s = DEFAULT")
        checkAnswer(sql("SELECT frame_s.x, frame_s.y"), Row(7, 8))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_a")
        sql("DROP TEMPORARY VARIABLE IF EXISTS frame_s")
      }
    }
  }

  // Handler tests
  test("EXIT handlers leave on each loop iteration and consecutive blocks") {
    val loop = """
      |BEGIN
      |  DECLARE c INT DEFAULT 0;
      |  FOR r AS (SELECT * FROM VALUES (1), (2) t(x)) DO
      |    lbl: BEGIN
      |      DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SET c = c + 1;
      |      SELECT 1 / 0;
      |      SET c = c + 100;
      |    END;
      |  END FOR;
      |  SELECT c;
      |END
      |""".stripMargin
    verifySqlScriptResult(loop, Seq(Seq(Row(2))))
    val blocks = """
      |BEGIN
      |  DECLARE c INT DEFAULT 0;
      |  BEGIN
      |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SET c = c + 1;
      |    SELECT 1 / 0;
      |    SET c = c + 100;
      |  END;
      |  BEGIN
      |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SET c = c + 1;
      |    SELECT 1 / 0;
      |    SET c = c + 100;
      |  END;
      |  SELECT c;
      |END
      |""".stripMargin
    verifySqlScriptResult(blocks, Seq(Seq(Row(2))))
  }

  test("generic handlers survive later declarations") {
    withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
      val script = """
        |BEGIN
        |  DECLARE c INT DEFAULT 0;
        |  DECLARE cur CURSOR FOR SELECT 1 WHERE false;
        |  DECLARE CONTINUE HANDLER FOR NOT FOUND SET c = c + 1;
        |  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SET c = c + 10;
        |  DECLARE CONTINUE HANDLER FOR CAST_INVALID_INPUT SET c = c + 100;
        |  OPEN cur;
        |  FETCH cur INTO c;
        |  SELECT 1 / 0;
        |  SELECT c;
        |END
        |""".stripMargin
      verifySqlScriptResult(script, Seq(Seq(Row(11))))
    }
  }

  test("handler lookup includes intermediate handler frames during EXIT unwind") {
    val script = """
      |BEGIN
      |  DECLARE c INT DEFAULT 0;
      |  BEGIN
      |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
      |    BEGIN
      |      DECLARE EXIT HANDLER FOR CAST_INVALID_INPUT SET c = c + 10;
      |      BEGIN
      |        DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
      |        BEGIN
      |          SELECT CAST('bad' AS INT);
      |          SET c = c + 1000;
      |        END;
      |        SELECT 1 / 0;
      |      END;
      |      SET c = c + 100;
      |    END;
      |    SELECT 1 / 0;
      |    SET c = c + 10000;
      |  END;
      |  SELECT c;
      |END
      |""".stripMargin
    verifySqlScriptResult(script, Seq(Seq(Row(10))))
  }

  test("handler lookup skips handlers suspended outside the current handler's scope") {
    val script = """
      |BEGIN
      |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SELECT 1;
      |  BEGIN
      |    DECLARE EXIT HANDLER FOR CAST_INVALID_INPUT SELECT 1 / 0;
      |    BEGIN
      |      DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
      |      BEGIN
      |        DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SELECT 2;
      |        SELECT CAST('bad' AS INT);
      |      END;
      |      SELECT 1 / 0;
      |    END;
      |  END;
      |END
      |""".stripMargin
    // The division in the CAST handler is not enclosed by the handler that returns 2: only the
    // outermost handler can catch it.
    verifySqlScriptResult(script, Seq(Seq(Row(1))))
  }

  test("a handler declared in a handler body does not handle an error its own body raises") {
    // The nested handler is skipped when lookup returns to its frame: the second division goes to
    // the handler of the outer block. A nested handler that caught its own error again would run
    // twice, and the script would return 120; the statement adding 1000 runs in neither case.
    val script = """
      |BEGIN
      |  DECLARE c INT DEFAULT 0;
      |  outer_blk: BEGIN
      |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SET c = c + 1;
      |    BEGIN
      |      DECLARE EXIT HANDLER FOR CAST_INVALID_INPUT
      |      BEGIN
      |        BEGIN
      |          DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
      |          BEGIN
      |            SET c = c + 10;
      |            IF c < 15 THEN SELECT 1 / 0; END IF;
      |          END;
      |          SELECT 1 / 0;
      |        END;
      |        SET c = c + 100;
      |      END;
      |      SELECT CAST('bad' AS INT);
      |      SET c = c + 1000;
      |    END;
      |  END;
      |  SELECT c;
      |END
      |""".stripMargin
    verifySqlScriptResult(script, Seq(Seq(Row(11))))
  }

  test("nested EXIT handler completions leave the block of the first one to complete") {
    // The completions of the handlers of the middle and inner blocks target the script frame
    // after the first one, which leaves the outer block. They do not replace its LEAVE.
    val script = """
      |BEGIN
      |  DECLARE c INT DEFAULT 0;
      |  BEGIN
      |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SET c = c + 1;
      |    BEGIN
      |      DECLARE EXIT HANDLER FOR CAST_INVALID_INPUT SELECT 1 / 0;
      |      BEGIN
      |        DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SELECT CAST('bad' AS INT);
      |        SELECT 1 / 0;
      |      END;
      |      SET c = c + 10;
      |    END;
      |    SET c = c + 100;
      |  END;
      |  SELECT c;
      |END
      |""".stripMargin
    verifySqlScriptResult(script, Seq(Seq(Row(1))))
  }

  test("an error raised by a handler in a procedure reaches the handler of the caller") {
    val caller = procedureBody("""
      |BEGIN
      |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO SELECT 1 AS caller_handler;
      |  SELECT 100;
      |  SELECT 200;
      |END
      |""".stripMargin)
    val sse = new SqlScriptingExecution(caller, spark, Map.empty)
    sse.withContextManager {
      assert(sse.getNextResult.get.collect().toSeq == Seq(Row(100)))
      appendProcedure("""
        |BEGIN
        |  DECLARE EXIT HANDLER FOR CAST_INVALID_INPUT SELECT 1 / 0;
        |  SELECT CAST('bad' AS INT);
        |END
        |""".stripMargin, procedureSpec(Mode.IN, 0))
      assert(drain(sse) == Seq(Seq(Row(1))))
    }
  }

  test("handler frame exit cleans up its open cursors") {
    withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
      val body = procedureBody("""
        |BEGIN
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    DECLARE cur CURSOR FOR SELECT 1;
        |    OPEN cur;
        |    SELECT 10;
        |  END;
        |  SELECT 1 / 0;
        |  SELECT 20;
        |END
        |""".stripMargin)
      val execution = new SqlScriptingExecution(body, spark, Map.empty)
      execution.withContextManager {
        val failed = execution.getNextResult.get
        execution.withErrorHandling { failed.collect() }
        assert(execution.getNextResult.get.collect().toSeq == Seq(Row(10)))
        val context = SqlScriptingContextManager.get().get.getContext
          .asInstanceOf[SqlScriptingExecutionContext]
        val scope = context.currentFrame.scopes.last
        assert(scope.cursorStates("cur").isInstanceOf[CursorOpened])
        assert(drain(execution) == Seq(Seq(Row(20))))
        assert(scope.cursorStates("cur") == CursorClosed)
      }
    }
  }

  test("duplicate EXIT/EXIT handler for the same condition") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE duplicate_condition CONDITION FOR SQLSTATE '12345';
        |  DECLARE flag INT = -1;
        |  DECLARE EXIT HANDLER FOR duplicate_condition
        |  BEGIN
        |    SET flag = 1;
        |  END;
        |  DECLARE EXIT HANDLER FOR duplicate_condition
        |  BEGIN
        |    SET flag = 2;
        |  END;
        |  SELECT 1/0;
        |  SELECT flag;
        |END
        |""".stripMargin
    checkError(
      exception = intercept[SqlScriptingException] {
        verifySqlScriptResult(sqlScript, Seq.empty)
      },
      condition = "DUPLICATE_EXCEPTION_HANDLER.CONDITION",
      parameters = Map("condition" -> "DUPLICATE_CONDITION"))
  }

  test("duplicate EXIT/CONTINUE handler for the same condition") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE duplicate_condition CONDITION FOR SQLSTATE '12345';
        |  DECLARE flag INT = -1;
        |  DECLARE EXIT HANDLER FOR duplicate_condition
        |  BEGIN
        |    SET flag = 1;
        |  END;
        |  DECLARE CONTINUE HANDLER FOR duplicate_condition
        |  BEGIN
        |    SET flag = 2;
        |  END;
        |  SELECT 1/0;
        |  SELECT flag;
        |END
        |""".stripMargin
    checkError(
      exception = intercept[SqlScriptingException] {
        verifySqlScriptResult(sqlScript, Seq.empty)
      },
      condition = "DUPLICATE_EXCEPTION_HANDLER.CONDITION",
      parameters = Map("condition" -> "DUPLICATE_CONDITION"))
  }

  test("duplicate CONTINUE/EXIT handler for the same condition") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE duplicate_condition CONDITION FOR SQLSTATE '12345';
        |  DECLARE flag INT = -1;
        |  DECLARE CONTINUE HANDLER FOR duplicate_condition
        |  BEGIN
        |    SET flag = 1;
        |  END;
        |  DECLARE EXIT HANDLER FOR duplicate_condition
        |  BEGIN
        |    SET flag = 2;
        |  END;
        |  SELECT 1/0;
        |  SELECT flag;
        |END
        |""".stripMargin
    checkError(
      exception = intercept[SqlScriptingException] {
        verifySqlScriptResult(sqlScript, Seq.empty)
      },
      condition = "DUPLICATE_EXCEPTION_HANDLER.CONDITION",
      parameters = Map("condition" -> "DUPLICATE_CONDITION"))
  }

  test("duplicate CONTINUE/CONTINUE handler for the same condition") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE duplicate_condition CONDITION FOR SQLSTATE '12345';
        |  DECLARE flag INT = -1;
        |  DECLARE CONTINUE HANDLER FOR duplicate_condition
        |  BEGIN
        |    SET flag = 1;
        |  END;
        |  DECLARE CONTINUE HANDLER FOR duplicate_condition
        |  BEGIN
        |    SET flag = 2;
        |  END;
        |  SELECT 1/0;
        |  SELECT flag;
        |END
        |""".stripMargin
    checkError(
      exception = intercept[SqlScriptingException] {
        verifySqlScriptResult(sqlScript, Seq.empty)
      },
      condition = "DUPLICATE_EXCEPTION_HANDLER.CONDITION",
      parameters = Map("condition" -> "DUPLICATE_CONDITION"))
  }

  test("duplicate EXIT/EXIT handler for the same sqlState") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE flag INT = -1;
        |  DECLARE EXIT HANDLER FOR SQLSTATE '12345'
        |  BEGIN
        |    SET flag = 1;
        |  END;
        |  DECLARE EXIT HANDLER FOR SQLSTATE '12345'
        |  BEGIN
        |    SET flag = 2;
        |  END;
        |  SELECT 1/0;
        |  SELECT flag;
        |END
        |""".stripMargin
    checkError(
      exception = intercept[SqlScriptingException] {
        verifySqlScriptResult(sqlScript, Seq.empty)
      },
      condition = "DUPLICATE_EXCEPTION_HANDLER.SQLSTATE",
      parameters = Map("sqlState" -> "12345"))
  }

  test("duplicate EXIT/CONTINUE handler for the same sqlState") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE flag INT = -1;
        |  DECLARE EXIT HANDLER FOR SQLSTATE '12345'
        |  BEGIN
        |    SET flag = 1;
        |  END;
        |  DECLARE CONTINUE HANDLER FOR SQLSTATE '12345'
        |  BEGIN
        |    SET flag = 2;
        |  END;
        |  SELECT 1/0;
        |  SELECT flag;
        |END
        |""".stripMargin
    checkError(
      exception = intercept[SqlScriptingException] {
        verifySqlScriptResult(sqlScript, Seq.empty)
      },
      condition = "DUPLICATE_EXCEPTION_HANDLER.SQLSTATE",
      parameters = Map("sqlState" -> "12345"))
  }

  test("duplicate CONTINUE/EXIT handler for the same sqlState") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE flag INT = -1;
        |  DECLARE CONTINUE HANDLER FOR SQLSTATE '12345'
        |  BEGIN
        |    SET flag = 1;
        |  END;
        |  DECLARE EXIT HANDLER FOR SQLSTATE '12345'
        |  BEGIN
        |    SET flag = 2;
        |  END;
        |  SELECT 1/0;
        |  SELECT flag;
        |END
        |""".stripMargin
    checkError(
      exception = intercept[SqlScriptingException] {
        verifySqlScriptResult(sqlScript, Seq.empty)
      },
      condition = "DUPLICATE_EXCEPTION_HANDLER.SQLSTATE",
      parameters = Map("sqlState" -> "12345"))
  }

  test("duplicate CONTINUE/CONTINUE handler for the same sqlState") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE flag INT = -1;
        |  DECLARE CONTINUE HANDLER FOR SQLSTATE '12345'
        |  BEGIN
        |    SET flag = 1;
        |  END;
        |  DECLARE CONTINUE HANDLER FOR SQLSTATE '12345'
        |  BEGIN
        |    SET flag = 2;
        |  END;
        |  SELECT 1/0;
        |  SELECT flag;
        |END
        |""".stripMargin
    checkError(
      exception = intercept[SqlScriptingException] {
        verifySqlScriptResult(sqlScript, Seq.empty)
      },
      condition = "DUPLICATE_EXCEPTION_HANDLER.SQLSTATE",
      parameters = Map("sqlState" -> "12345"))
  }

  test("Specific condition takes precedence over sqlState") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE flag INT = -1;
        |  BEGIN
        |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    DECLARE EXIT HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 2;
        |    END;
        |    SELECT 1/0;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("Innermost handler takes precedence over other handlers") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE flag INT = -1;
        |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SELECT flag;
        |    SET flag = 1;
        |  END;
        |  BEGIN
        |    DECLARE EXIT HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 2;
        |    END;
        |    SELECT 1/0;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(2))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("exit handler - exit resolve in the same block") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  scope_to_exit: BEGIN
        |    DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    SELECT 2;
        |    SELECT 3;
        |    SELECT 1/0;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(2)),    // select
      Seq(Row(3)),    // select
      Seq(Row(-1)),   // select flag
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - continue after the statement that caused the exception") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SELECT flag;
        |    SET flag = 1;
        |  END;
        |  SELECT 2;
        |  SELECT 3;
        |  SELECT 1/0;
        |  SELECT 4;
        |  SELECT 5;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(2)),    // select
      Seq(Row(3)),    // select
      Seq(Row(-1)),   // select flag
      Seq(Row(4)),    // select
      Seq(Row(5)),    // select
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - Exception in FOR loop query evaluation") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE i = 0;
        |  DECLARE handled = 0;
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |    SET handled = handled + 1;
        |
        |  WHILE i < 2 DO
        |    SET i = i + 1;
        |    FOR o AS SELECT 1/0 DO
        |      SELECT 1;
        |    END FOR;
        |  END WHILE;
        |
        |  SELECT handled;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(2)))
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - WHILE loop with exception in IF condition") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE i INT DEFAULT 0;
        |  DECLARE s INT DEFAULT 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |    SELECT 22;
        |
        |  WHILE i < 2 DO
        |    SET i = i + 1;
        |
        |    IF (1/0)==1 THEN
        |      SET s = s + 5;
        |    END IF;
        |  END WHILE;
        |
        |  SELECT i, s;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(22)),  // handler executed on first iteration
      Seq(Row(22)),  // handler executed on second iteration
      Seq(Row(2, 0)) // final select: i=2, s=0 (never incremented)
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - REPEAT loop with exception in IF condition") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE i INT DEFAULT 0;
        |  DECLARE s INT DEFAULT 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |    SELECT 22;
        |
        |  REPEAT
        |    SET i = i + 1;
        |
        |    IF (1/0)==1 THEN
        |      SET s = s + 5;
        |    END IF;
        |  UNTIL i >= 2
        |  END REPEAT;
        |
        |  SELECT i, s;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(22)),  // handler executed on first iteration
      Seq(Row(22)),  // handler executed on second iteration
      Seq(Row(2, 0)) // final select: i=2, s=0 (never incremented)
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - WHILE loop with zero division before IF") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE i INT DEFAULT 0;
        |  DECLARE s INT DEFAULT 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SELECT 22;
        |  END;
        |
        |  WHILE i < 2 DO
        |    SET i = i + 1;
        |
        |    SELECT 1/0;
        |
        |    IF 1==1 THEN
        |      SET s = s + 5;
        |    END IF;
        |  END WHILE;
        |
        |  SELECT i, s;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(22)),   // handler executed on first iteration
      Seq(Row(22)),   // handler executed on second iteration
      Seq(Row(2, 10)) // final select: i=2, s=10 (incremented twice)
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - REPEAT loop with zero division before IF") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE i INT DEFAULT 0;
        |  DECLARE s INT DEFAULT 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SELECT 22;
        |  END;
        |
        |  REPEAT
        |    SET i = i + 1;
        |
        |    SELECT 1/0;
        |
        |    IF 1==1 THEN
        |      SET s = s + 5;
        |    END IF;
        |  UNTIL i >= 2
        |  END REPEAT;
        |
        |  SELECT i, s;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(22)),   // handler executed on first iteration
      Seq(Row(22)),   // handler executed on second iteration
      Seq(Row(2, 10)) // final select: i=2, s=10 (incremented twice)
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - FOR loop with exception in IF condition") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE s INT DEFAULT 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |    SELECT 22;
        |
        |  FOR i AS VALUES (1), (2) DO
        |    SELECT 1;
        |    IF (1/0)==1 THEN
        |      SET s = s + 5;
        |    END IF;
        |  END FOR;
        |
        |  SELECT s;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1)),   // SELECT 1 on first iteration
      Seq(Row(22)),  // handler executed on first iteration
      Seq(Row(1)),   // SELECT 1 on second iteration
      Seq(Row(22)),  // handler executed on second iteration
      Seq(Row(0))    // final select: i=2, s=0 (never incremented)
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - FOR loop with zero division before IF") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE s INT DEFAULT 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SELECT 22;
        |  END;
        |
        |  FOR i AS VALUES (1), (2) DO
        |    SELECT 1;
        |    SELECT 1/0;
        |
        |    IF 1==1 THEN
        |      SET s = s + 5;
        |    END IF;
        |  END FOR;
        |
        |  SELECT 10;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1)),   // SELECT 1 on first iteration
      Seq(Row(22)),  // handler executed on first iteration
      Seq(Row(1)),   // SELECT 1 on second iteration
      Seq(Row(22)),  // handler executed on second iteration
      Seq(Row(10))   // final select: s=10 (incremented twice)
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - zero division before FOR loop") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE s INT DEFAULT 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SELECT 22;
        |  END;
        |
        |  SELECT 1/0;
        |
        |  FOR i AS VALUES (1), (2) DO
        |    SELECT 1;
        |    IF 1==1 THEN
        |      SET s = s + 5;
        |    END IF;
        |  END FOR;
        |
        |  SELECT s;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(22)),  // handler executed
      Seq(Row(1)),   // SELECT 1 on first iteration
      Seq(Row(1)),   // SELECT 1 on second iteration
      Seq(Row(10))   // final select: s=10 (incremented twice)
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - zero division before simple case") {
    withTable("t") {
      val commands =
        """
          |BEGIN
          |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
          |  BEGIN
          |    SELECT 22;
          |  END;
          |
          |  CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |  INSERT INTO t VALUES (1, 'a', 1.0);
          |  INSERT INTO t VALUES (2, 'b', 2.0);
          |
          |  SELECT 1/0;
          |  CASE (SELECT COUNT(*) FROM t)
          |   WHEN 1 THEN
          |     SELECT 42;
          |   WHEN 3 THEN
          |     SELECT 43;
          |   ELSE
          |     SELECT 44;
          |  END CASE;
          |END
          |""".stripMargin
      val expected = Seq(
        Seq(Row(22)),  // handler executed
        Seq(Row(44))
      )
      verifySqlScriptResult(commands, expected)
    }
  }

  test("continue handler - zero division before searched case") {
    val commands =
      """
        |BEGIN
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SELECT 22;
        |  END;
        |
        |  SELECT 1/0;
        |
        |  CASE
        |    WHEN 1 = (SELECT 2) THEN
        |      SELECT 1;
        |    WHEN 2 = 2 THEN
        |      SELECT 42;
        |    WHEN (SELECT * FROM t) THEN
        |      SELECT * FROM b;
        |  END CASE;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(22)),  // handler executed
      Seq(Row(42))
    )
    verifySqlScriptResult(commands, expected)
  }

  test("handler - exit resolve in outer block") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  l1: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    SELECT 2;
        |    SELECT 3;
        |    l2: BEGIN
        |      SELECT 4;
        |      SELECT 1/0;
        |      SELECT 5;
        |    END;
        |    SELECT 6;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(2)),    // select
      Seq(Row(3)),    // select
      Seq(Row(4)),    // select
      Seq(Row(-1)),   // select flag
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("handler - chained handlers for different exceptions") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  l1: BEGIN
        |    DECLARE EXIT HANDLER FOR UNRESOLVED_COLUMN.WITHOUT_SUGGESTION
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 2;
        |    END;
        |    l2: BEGIN
        |      DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |      BEGIN
        |        SELECT flag;
        |        SET flag = 1;
        |        select X; -- select non existing variable
        |        SELECT 2;
        |      END;
        |      SELECT 5;
        |      SELECT 1/0; -- divide by zero
        |      SELECT 6;
        |    END;
        |  END;
        |
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(5)),    // select
      Seq(Row(-1)),   // select flag from handler in l2
      Seq(Row(1)),    // select flag from handler in l1
      Seq(Row(2))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("handler - double chained handlers") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  l1: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 2;
        |    END;
        |    l2: BEGIN
        |      DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |      BEGIN
        |        SELECT flag;
        |        SET flag = 1;
        |        SELECT 1/0;
        |        SELECT 2;
        |      END;
        |      SELECT 5;
        |      SELECT 1/0;
        |      SELECT 6;
        |    END;
        |  END;
        |
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(5)),    // select
      Seq(Row(-1)),   // select flag from handler in l2
      Seq(Row(1)),    // select flag from handler in l1
      Seq(Row(2))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("handler - triple chained handlers") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  l1: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 3;
        |    END;
        |    l2: BEGIN
        |      DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |      BEGIN
        |        SELECT flag;
        |        SET flag = 2;
        |        SELECT 1/0;
        |        SELECT 2;
        |      END;
        |
        |      l3: BEGIN
        |        DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |        BEGIN
        |          SELECT flag;
        |          SET flag = 1;
        |          SELECT 1/0;
        |          SELECT 2;
        |        END;
        |
        |        SELECT 5;
        |        SELECT 1/0;
        |        SELECT 6;
        |      END;
        |    END;
        |  END;
        |
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(5)),    // select
      Seq(Row(-1)),   // select flag from handler in l3
      Seq(Row(1)),    // select flag from handler in l2
      Seq(Row(2)),    // select flag from handler in l1
      Seq(Row(3))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("handler in handler") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  lbl_0: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |      lbl_1: BEGIN
        |        DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |        lbl_2: BEGIN
        |          SELECT flag;
        |          SET flag = 2;
        |        END;
        |
        |        SELECT flag;
        |        SET flag = 1;
        |        SELECT 1/0;
        |        SELECT 2;
        |      END;
        |
        |      SELECT 5;
        |      SELECT 1/0;
        |      SELECT 6;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(5)),    // select
      Seq(Row(-1)),   // select flag from outer handler
      Seq(Row(1)),    // select flag from inner handler
      Seq(Row(2))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("triple nested handler") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  lbl_0: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |    lbl_1: BEGIN
        |      DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |      lbl_2: BEGIN
        |        DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |        lbl_3: BEGIN
        |          SELECT flag; -- third select flag (2)
        |          SET flag = 3;
        |        END;
        |
        |        SELECT flag; -- second select flag (1)
        |        SET flag = 2;
        |        SELECT 1/0; -- third error will be thrown here
        |        SELECT 2;
        |      END;
        |
        |      SELECT flag; -- first select flag (-1)
        |      SET flag = 1;
        |      SELECT 1/0; -- second error will be thrown here
        |      SELECT 2;
        |    END;
        |
        |    SELECT 5;
        |    SELECT 1/0;  -- first error will be thrown here
        |    SELECT 6;
        |  END;
        |  SELECT flag; -- fourth select flag (3)
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(5)),    // select
      Seq(Row(-1)),   // select flag in handler
      Seq(Row(1)),    // select flag in handler
      Seq(Row(2)),    // select flag in handler
      Seq(Row(3))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("handler - exit catch-all in the same block") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE flag INT = -1;
        |  l1: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    SELECT 2;
        |    SELECT 3;
        |    l2: BEGIN
        |      DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |      BEGIN
        |        SELECT flag;
        |        SET flag = 2;
        |      END;
        |      SELECT 4;
        |      SELECT 1/0;
        |      SELECT 5;
        |    END;
        |    SELECT 6;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(2)),    // select
      Seq(Row(3)),    // select
      Seq(Row(4)),    // select
      Seq(Row(-1)),   // select flag
      Seq(Row(6)),    // select
      Seq(Row(2))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("handler with condition and sqlState with equal string value") {
    // This test is intended to verify that the condition and sqlState are not
    // treated equally if they have the same string value. Conditions are prioritized
    // over sqlStates when choosing most appropriate Error Handler.
    val sqlScript1 =
      """
        |BEGIN
        |  DECLARE flag INT = -1;
        |  DECLARE `22012` CONDITION FOR SQLSTATE '12345';
        |  DECLARE EXIT HANDLER FOR `22012`
        |  BEGIN
        |    SET flag = 1;
        |  END;
        |  SELECT 1/0;
        |  SELECT flag;
        |END
        |""".stripMargin
    checkError(
      exception = intercept[SparkArithmeticException] {
        verifySqlScriptResult(sqlScript1, Seq.empty)
      },
      condition = "DIVIDE_BY_ZERO",
      parameters = Map("config" -> "\"spark.sql.ansi.enabled\""),
      queryContext = Array(ExpectedContext("", "", 159, 161, "1/0")))

    val sqlScript2 =
      """
        |BEGIN
        |  DECLARE flag INT = -1;
        |  BEGIN
        |    DECLARE `22012` CONDITION FOR SQLSTATE '12345';
        |    DECLARE EXIT HANDLER FOR `22012`
        |    BEGIN
        |      SET flag = 1;
        |    END;
        |
        |    DECLARE EXIT HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SET flag = 2;
        |    END;
        |
        |    SELECT 1/0;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected2 = Seq(Seq(Row(2))) // select flag from the outer body
    verifySqlScriptResult(sqlScript2, expected = expected2)

    val sqlScript3 =
      """
        |BEGIN
        |  DECLARE flag INT = -1;
        |  BEGIN
        |    DECLARE `22012` CONDITION FOR SQLSTATE '12345';
        |    DECLARE EXIT HANDLER FOR `22012`, SQLSTATE '22012'
        |    BEGIN
        |      SET flag = 1;
        |    END;
        |
        |    SELECT 1/0;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected3 = Seq(Seq(Row(1))) // select flag from the outer body
    verifySqlScriptResult(sqlScript3, expected = expected3)
  }

  test("handler - no appropriate handler is defined") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SELECT 1; -- this will not execute
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException] {
        verifySqlScriptResult(sqlScript, Seq.empty)
      },
      condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
      parameters = Map("objectName" -> toSQLId("flag")),
      queryContext = Array(ExpectedContext("", "", 112, 115, "flag")))
  }

  test("invalid sqlState in handler declaration") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE EXIT HANDLER FOR SQLSTATE 'X22012'
        |  BEGIN
        |    SELECT 1;
        |  END;
        |END
        |""".stripMargin
    checkError(
      exception = intercept[SqlScriptingException] {
        verifySqlScriptResult(sqlScript, Seq.empty)
      },
      condition = "INVALID_SQLSTATE",
      parameters = Map("sqlState" -> "X22012"))
  }

  test("handler - correct handler is chosen based on the full error condition") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE EXIT HANDLER FOR UNRESOLVED_COLUMN
        |  BEGIN
        |    SELECT 1;
        |  END;
        |  DECLARE EXIT HANDLER FOR UNRESOLVED_COLUMN.WITHOUT_SUGGESTION
        |  BEGIN
        |    SELECT 2;
        |  END;
        |  DECLARE EXIT HANDLER FOR UNRESOLVED_COLUMN.WITH_SUGGESTION
        |  BEGIN
        |    SELECT 3;
        |  END;
        |  SELECT X;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(2)) // select
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("handler - full condition takes precedence before main error class") {
    withTable("t") {
      val sqlScript =
        """
          |BEGIN
          |  DECLARE EXIT HANDLER FOR UNRESOLVED_COLUMN
          |  BEGIN
          |    SELECT 1;
          |  END;
          |  DECLARE EXIT HANDLER FOR UNRESOLVED_COLUMN.WITH_SUGGESTION
          |  BEGIN
          |    SELECT 2;
          |  END;
          |  CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |  SELECT d FROM t;
          |END
          |""".stripMargin
      val expected = Seq(
        Seq(Row(2)) // select
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("handler - catch the main error class without subclass") {
    withTable("t") {
      val sqlScript =
        """
          |BEGIN
          |  DECLARE EXIT HANDLER FOR UNRESOLVED_COLUMN
          |  BEGIN
          |    SELECT 1;
          |  END;
          |  CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |  SELECT d FROM t;
          |END
          |""".stripMargin
      val expected = Seq(
        Seq(Row(1)) // select
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("exit handler - exit resolve when if condition fails") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  scope_to_exit: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    IF 1 > 1/0 THEN
        |      SELECT 10;
        |    END IF;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - continue when if condition fails") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  BEGIN
        |    DECLARE CONTINUE HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    IF 1 > 1/0 THEN
        |      SELECT 10;
        |    ELSEIF (1 = 1) THEN
        |      SELECT 11;
        |    ELSE
        |      SELECT 12;
        |    END IF;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(4)),    // select
      Seq(Row(5)),    // select
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("exit handler - exit resolve when simple case variable computation fails") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  scope_to_exit: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    CASE 1/0
        |      WHEN flag THEN SELECT 10;
        |    END CASE;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - continue when simple case variable computation fails") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  BEGIN
        |    DECLARE CONTINUE HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    CASE 1/0
        |      WHEN flag THEN SELECT 10;
        |      WHEN 1 THEN SELECT 11;
        |      ELSE SELECT 12;
        |    END CASE;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(4)),    // select
      Seq(Row(5)),    // select
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - continue when exception happens in simple case body") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  DECLARE VARIABLE x INT = 1;
        |  DECLARE CONTINUE HANDLER FOR SQLSTATE '22012'
        |  BEGIN
        |    SELECT 22;
        |    SET flag = 1;
        |  END;
        |
        |  CASE x
        |    WHEN flag THEN
        |      SELECT 10;
        |    WHEN 1 THEN
        |      SELECT 11;
        |      SELECT 1/0;
        |      SELECT 33;
        |    ELSE
        |      SELECT 12;
        |  END CASE;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(11)),
      Seq(Row(22)),
      Seq(Row(33)),
      Seq(Row(1))
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("exit handler - exit resolve when simple case condition computation fails") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  scope_to_exit: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    CASE flag
        |      WHEN 1/0 THEN SELECT 10;
        |    END CASE;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - continue when simple case condition computation fails") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  BEGIN
        |    DECLARE CONTINUE HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    CASE flag
        |      WHEN 1/0 THEN SELECT 10;
        |      WHEN -1 THEN SELECT 11;
        |      WHEN 1 THEN SELECT 12;
        |      ELSE SELECT 13;
        |    END CASE;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(4)),    // select
      Seq(Row(5)),    // select
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("exit handler - exit resolve when simple case condition types are mismatch") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  scope_to_exit: BEGIN
        |    DECLARE EXIT HANDLER FOR CAST_INVALID_INPUT
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    CASE flag
        |      WHEN 'teststr' THEN SELECT 10;
        |    END CASE;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - continue when simple case condition types are mismatch") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  BEGIN
        |    DECLARE CONTINUE HANDLER FOR CAST_INVALID_INPUT
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    CASE flag
        |      WHEN 'teststr' THEN SELECT 10;
        |      WHEN -1 THEN SELECT 11;
        |      WHEN 1 THEN SELECT 12;
        |      ELSE SELECT 13;
        |    END CASE;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(4)),    // select
      Seq(Row(5)),    // select
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("exit handler - exit resolve when searched case condition fails") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  scope_to_exit: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    CASE
        |      WHEN flag = 1/0 THEN SELECT 10;
        |    END CASE;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - continue when searched case condition fails") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  BEGIN
        |    DECLARE CONTINUE HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    CASE
        |      WHEN flag = 1/0 THEN SELECT 10;
        |      WHEN 1 = 1 THEN SELECT 11;
        |      ELSE SELECT 12;
        |    END CASE;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(4)),    // select
      Seq(Row(5)),    // select
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("exit handler - exit resolve when while condition fails") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  scope_to_exit: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    WHILE 1 > 1/0 DO
        |      SELECT 10;
        |    END WHILE;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - continue when while condition fails") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  BEGIN
        |    DECLARE CONTINUE HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    WHILE 1 > 1/0 DO
        |      SELECT 10;
        |    END WHILE;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(4)),    // select
      Seq(Row(5)),    // select
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - continue when select fails in REPEAT statement") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  BEGIN
        |    DECLARE CONTINUE HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    SELECT 2;
        |    REPEAT
        |      SELECT 3;
        |    UNTIL
        |      1 = 1/0
        |    END REPEAT;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(2)),    // select
      Seq(Row(3)),    // select
      Seq(Row(-1)),   // select flag
      Seq(Row(4)),    // select
      Seq(Row(5)),    // select
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("exit handler - exit resolve when select fails in FOR statement") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  scope_to_exit: BEGIN
        |    DECLARE EXIT HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    FOR iter AS (SELECT 1/0) DO
        |      SELECT 10;
        |    END FOR;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - continue when select fails in FOR statement") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  BEGIN
        |    DECLARE CONTINUE HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    FOR iter AS (SELECT 1/0) DO
        |      SELECT 10;
        |    END FOR;
        |    SELECT 4;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(4)),    // select
      Seq(Row(5)),    // select
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - continue when select fails inside FOR statement body") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE flag INT = -1;
        |  BEGIN
        |    DECLARE CONTINUE HANDLER FOR SQLSTATE '22012'
        |    BEGIN
        |      SELECT flag;
        |      SET flag = 1;
        |    END;
        |    FOR iter AS SELECT 1 DO
        |      SELECT 1/0;
        |      SELECT 4;
        |    END FOR;
        |    SELECT 5;
        |  END;
        |  SELECT flag;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(-1)),   // select flag
      Seq(Row(4)),    // select
      Seq(Row(5)),    // select
      Seq(Row(1))     // select flag from the outer body
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - should continue loop after handling error inside WHILE body") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE x, y = 1;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SET y = -1;
        |  END;
        |
        |  WHILE x < 5 DO
        |    SET x = x + 1;
        |    SET y = y / (x - 3);
        |    SELECT x, y;
        |  END WHILE;
        |
        |  SELECT x, y;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(2, -1)),
      Seq(Row(3, -1)),
      Seq(Row(4, -1)),
      Seq(Row(5, 0)),
      Seq(Row(5, 0))
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - should continue loop after handling error inside REPEAT body") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE x, y = 1;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SET y = -1;
        |  END;
        |
        |  REPEAT
        |    SET x = x + 1;
        |    SET y = y / (x - 3);
        |    SELECT x, y;
        |  UNTIL
        |    x >= 5
        |  END REPEAT;
        |
        |  SELECT x AS final_x, y AS final_y;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(2, -1)),  // iteration 1: y = 1 / -1 = -1
      Seq(Row(3, -1)),  // iteration 2: y = -1 / 0 handler sets y = -1
      Seq(Row(4, -1)),  // iteration 3: y = -1 / 1 = -1
      Seq(Row(5, 0)),   // iteration 4: y = -1 / 2 = 0
      Seq(Row(5, 0))    // final select
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - should continue loop after handling error inside FOR body") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE y = 1;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SET y = -1;
        |  END;
        |
        |  FOR iter AS SELECT 1 AS val UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4
        |               UNION ALL SELECT 5 DO
        |    SET y = y / (iter.val - 3);
        |    SELECT iter.val, y;
        |  END FOR;
        |
        |  SELECT y AS final_y;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1, 0)),   // iteration 1: y = 1 / -2 = 0
      Seq(Row(2, 0)),   // iteration 2: y = 0 / -1 = 0
      Seq(Row(3, -1)),  // iteration 3: y = 0 / 0 handler sets y = -1
      Seq(Row(4, -1)),  // iteration 4: y = -1 / 1 = -1
      Seq(Row(5, 0)),   // iteration 5: y = -1 / 2 = 0
      Seq(Row(0))       // final select
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - should continue after handling error inside IF body") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE x = 1;
        |  DECLARE handled = 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SET handled = 1;
        |  END;
        |
        |  IF x = 1 THEN
        |    SELECT 1 / 0;  -- This will throw divide by zero
        |    SELECT 999;     -- This should execute after handler
        |  END IF;
        |
        |  SELECT handled;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(999)),  // SELECT 999 executed after handler
      Seq(Row(1))     // handled = 1
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - should continue after handling error inside ELSEIF body") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE x = 2;
        |  DECLARE handled = 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SET handled = 1;
        |  END;
        |
        |  IF x = 1 THEN
        |    SELECT 100;
        |  ELSEIF x = 2 THEN
        |    SELECT 1 / 0;  -- This will throw divide by zero
        |    SELECT 888;     -- This should execute after handler
        |  ELSE
        |    SELECT 200;
        |  END IF;
        |
        |  SELECT handled;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(888)),  // SELECT 888 executed after handler
      Seq(Row(1))     // handled = 1
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - should continue after handling error inside ELSE body") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE x = 3;
        |  DECLARE handled = 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SET handled = 1;
        |  END;
        |
        |  IF x = 1 THEN
        |    SELECT 100;
        |  ELSEIF x = 2 THEN
        |    SELECT 200;
        |  ELSE
        |    SELECT 1 / 0;  -- This will throw divide by zero
        |    SELECT 777;     -- This should execute after handler
        |  END IF;
        |
        |  SELECT handled;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(777)),  // SELECT 777 executed after handler
      Seq(Row(1))     // handled = 1
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - should continue after handling error inside SEARCHED CASE body") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE x = 2;
        |  DECLARE handled = 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SET handled = 1;
        |  END;
        |
        |  CASE
        |    WHEN x = 1 THEN SELECT 100;
        |    WHEN x = 2 THEN
        |      SELECT 1 / 0;  -- This will throw divide by zero
        |      SELECT 666;     -- This should execute after handler
        |    ELSE SELECT 200;
        |  END CASE;
        |
        |  SELECT handled;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(666)),  // SELECT 666 executed after handler
      Seq(Row(1))     // handled = 1
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - should continue after handling error inside SIMPLE CASE body") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE x = 2;
        |  DECLARE handled = 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SET handled = 1;
        |  END;
        |
        |  CASE x
        |    WHEN 1 THEN SELECT 100;
        |    WHEN 2 THEN
        |      SELECT 1 / 0;  -- This will throw divide by zero
        |      SELECT 555;     -- This should execute after handler
        |    ELSE SELECT 200;
        |  END CASE;
        |
        |  SELECT handled;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(555)),  // SELECT 555 executed after handler
      Seq(Row(1))     // handled = 1
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - nested WHILE loops with error in inner loop") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE outer = 0;
        |  DECLARE inner = 0;
        |  DECLARE handled = 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SET handled = handled + 1;
        |  END;
        |
        |  WHILE outer < 2 DO
        |    SET outer = outer + 1;
        |    SET inner = 0;
        |    WHILE inner < 3 DO
        |      SET inner = inner + 1;
        |      IF outer = 1 AND inner = 2 THEN
        |        SELECT 1 / 0;  -- Error in inner loop, iteration 2
        |      END IF;
        |      SELECT outer, inner, handled;
        |    END WHILE;
        |  END WHILE;
        |
        |  SELECT outer AS final_outer, handled AS final_handled;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1, 1, 0)),  // outer=1, inner=1, no error yet
      Seq(Row(1, 2, 1)),  // outer=1, inner=2, error handled
      Seq(Row(1, 3, 1)),  // outer=1, inner=3, continuing
      Seq(Row(2, 1, 1)),  // outer=2, inner=1
      Seq(Row(2, 2, 1)),  // outer=2, inner=2, no error this time
      Seq(Row(2, 3, 1)),  // outer=2, inner=3
      Seq(Row(2, 1))      // final select
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - nested REPEAT loops with error in inner loop") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE outer = 0;
        |  DECLARE inner = 0;
        |  DECLARE handled = 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SET handled = handled + 1;
        |  END;
        |
        |  REPEAT
        |    SET outer = outer + 1;
        |    SET inner = 0;
        |    REPEAT
        |      SET inner = inner + 1;
        |      IF outer = 2 AND inner = 1 THEN
        |        SELECT 1 / 0;  -- Error in inner loop
        |      END IF;
        |      SELECT outer, inner, handled;
        |    UNTIL inner >= 2
        |    END REPEAT;
        |  UNTIL outer >= 2
        |  END REPEAT;
        |
        |  SELECT outer AS final_outer, handled AS final_handled;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1, 1, 0)),  // outer=1, inner=1
      Seq(Row(1, 2, 0)),  // outer=1, inner=2
      Seq(Row(2, 1, 1)),  // outer=2, inner=1, error handled
      Seq(Row(2, 2, 1)),  // outer=2, inner=2
      Seq(Row(2, 1))      // final select
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("continue handler - nested FOR loops with error in inner loop") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE handled = 0;
        |
        |  DECLARE CONTINUE HANDLER FOR DIVIDE_BY_ZERO
        |  BEGIN
        |    SET handled = handled + 1;
        |  END;
        |
        |  FOR o AS SELECT 1 AS val UNION ALL SELECT 2 DO
        |    FOR i AS SELECT 1 AS val UNION ALL SELECT 2 UNION ALL SELECT 3 DO
        |      IF o.val = 1 AND i.val = 3 THEN
        |        SELECT 1 / 0;  -- Error in inner loop
        |      END IF;
        |      SELECT o.val AS outer, i.val AS inner, handled;
        |    END FOR;
        |  END FOR;
        |
        |  SELECT handled AS final_handled;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1, 1, 0)),  // o=1, i=1
      Seq(Row(1, 2, 0)),  // o=1, i=2
      Seq(Row(1, 3, 1)),  // o=1, i=3, error handled
      Seq(Row(2, 1, 1)),  // o=2, i=1
      Seq(Row(2, 2, 1)),  // o=2, i=2
      Seq(Row(2, 3, 1)),  // o=2, i=3
      Seq(Row(1))         // final select
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("exit handler body without BEGIN-END propagates error properly") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |    INSERT INTO test_table_non_existing VALUES(1, 2, 3);
        |
        |  SELECT 1/0;
        |END
        |""".stripMargin
    val exception = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty)
    }
    checkError(
      exception = exception,
      condition = "TABLE_OR_VIEW_NOT_FOUND",
      sqlState = Some("42P01"),
      parameters = Map("relationName" -> toSQLId("test_table_non_existing")),
      context = ExpectedContext(
        fragment = "test_table_non_existing",
        start = 63,
        stop = 85)
    )
  }

  test("continue handler body without BEGIN-END propagates error properly") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION
        |    INSERT INTO test_table_non_existing VALUES(1, 2, 3);
        |
        |  SELECT 1/0;
        |END
        |""".stripMargin
    val exception = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty)
    }
    checkError(
      exception = exception,
      condition = "TABLE_OR_VIEW_NOT_FOUND",
      sqlState = Some("42P01"),
      parameters = Map("relationName" -> toSQLId("test_table_non_existing")),
      context = ExpectedContext(
        fragment = "test_table_non_existing",
        start = 67,
        stop = 89)
    )
  }

  test("exit handler body without BEGIN-END executes properly") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |    SELECT 1;
        |
        |  SELECT 1/0;
        |  SELECT 2;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(1)))
    verifySqlScriptResult(sqlScript, expected)
  }

  test("continue handler body without BEGIN-END executes properly") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION
        |    SELECT 1;
        |
        |  SELECT 1/0;
        |  SELECT 2;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1)), // select from handler
      Seq(Row(2)) // select
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  // Tests
  test("multi statement - simple") {
    withTable("t") {
      val sqlScript =
        """
          |BEGIN
          |CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |INSERT INTO t VALUES (1, 'a', 1.0);
          |SELECT a, b FROM t WHERE a = 12;
          |SELECT a FROM t;
          |END
          |""".stripMargin
      val expected = Seq(
        Seq.empty[Row], // select
        Seq(Row(1)) // select
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("multi statement - count") {
    withTable("t") {
      val sqlScript =
        """
          |BEGIN
          |CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |INSERT INTO t VALUES (1, 'a', 1.0);
          |INSERT INTO t VALUES (1, 'a', 1.0);
          |SELECT
          | CASE WHEN COUNT(*) > 10 THEN true
          | ELSE false
          | END AS MoreThanTen
          |FROM t;
          |END
          |""".stripMargin
      val expected = Seq(Seq(Row(false)))
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("session vars - set and read (SET)") {
    val sqlScript =
      """
        |BEGIN
        |DECLARE var = 1;
        |SET var = var + 1;
        |SELECT var;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(2)))
    verifySqlScriptResult(sqlScript, expected)
  }

  test("session vars - set and read scoped") {
    val sqlScript =
      """
        |BEGIN
        | BEGIN
        |   DECLARE var = 1;
        |   SELECT var;
        | END;
        | BEGIN
        |   DECLARE var = 2;
        |   SELECT var;
        | END;
        | BEGIN
        |   DECLARE var = 3;
        |   SET var = var + 1;
        |   SELECT var;
        | END;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1)), // select
      Seq(Row(2)), // select
      Seq(Row(4)) // select
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("if") {
    val commands =
      """
        |BEGIN
        | IF 1=1 THEN
        |   SELECT 42;
        | END IF;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(42)))
    verifySqlScriptResult(commands, expected)
  }

  test("if nested") {
    val commands =
      """
        |BEGIN
        | IF 1=1 THEN
        |   IF 2=1 THEN
        |     SELECT 41;
        |   ELSE
        |     SELECT 42;
        |   END IF;
        | END IF;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(42)))
    verifySqlScriptResult(commands, expected)
  }

  test("if else going in if") {
    val commands =
      """
        |BEGIN
        | IF 1=1
        | THEN
        |   SELECT 42;
        | ELSE
        |   SELECT 43;
        | END IF;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(42)))
    verifySqlScriptResult(commands, expected)
  }

  test("if elseif going in elseif") {
    val commands =
      """
        |BEGIN
        |  IF 1=2
        |  THEN
        |    SELECT 42;
        |  ELSEIF 1=1
        |  THEN
        |    SELECT 43;
        |  ELSE
        |    SELECT 44;
        |  END IF;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(43)))
    verifySqlScriptResult(commands, expected)
  }

  test("if else going in else") {
    val commands =
      """
        |BEGIN
        | IF 1=2
        | THEN
        |   SELECT 42;
        | ELSE
        |   SELECT 43;
        | END IF;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(43)))
    verifySqlScriptResult(commands, expected)
  }

  test("if elseif going in else") {
    val commands =
      """
        |BEGIN
        |  IF 1=2
        |  THEN
        |    SELECT 42;
        |  ELSEIF 1=3
        |  THEN
        |    SELECT 43;
        |  ELSE
        |    SELECT 44;
        |  END IF;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(44)))
    verifySqlScriptResult(commands, expected)
  }

  test("if with count") {
    withTable("t") {
      val commands =
        """
          |BEGIN
          |CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |INSERT INTO t VALUES (1, 'a', 1.0);
          |INSERT INTO t VALUES (1, 'a', 1.0);
          |IF (SELECT COUNT(*) > 2 FROM t) THEN
          |   SELECT 42;
          | ELSE
          |   SELECT 43;
          | END IF;
          |END
          |""".stripMargin
      val expected = Seq(Seq(Row(43)))
      verifySqlScriptResult(commands, expected)
    }
  }

  test("if elseif with count") {
    withTable("t") {
      val commands =
        """
          |BEGIN
          |  CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |  INSERT INTO t VALUES (1, 'a', 1.0);
          |  INSERT INTO t VALUES (1, 'a', 1.0);
          |  IF (SELECT COUNT(*) > 2 FROM t) THEN
          |    SELECT 42;
          |  ELSEIF (SELECT COUNT(*) > 1 FROM t) THEN
          |    SELECT 43;
          |  ELSE
          |    SELECT 44;
          |  END IF;
          |END
          |""".stripMargin
      val expected = Seq(Seq(Row(43)))
      verifySqlScriptResult(commands, expected)
    }
  }

  test("searched case") {
    val commands =
      """
        |BEGIN
        | CASE
        |   WHEN 1 = 1 THEN
        |     SELECT 42;
        | END CASE;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(42)))
    verifySqlScriptResult(commands, expected)
  }

  test("searched case nested") {
    val commands =
      """
        |BEGIN
        | CASE
        |   WHEN 1=1 THEN
        |   CASE
        |    WHEN 2=1 THEN
        |     SELECT 41;
        |   ELSE
        |     SELECT 42;
        |   END CASE;
        | END CASE;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(42)))
    verifySqlScriptResult(commands, expected)
  }

  test("searched case second case") {
    val commands =
      """
        |BEGIN
        | CASE
        |   WHEN 1 = (SELECT 2) THEN
        |     SELECT 1;
        |   WHEN 2 = 2 THEN
        |     SELECT 42;
        |   WHEN (SELECT * FROM t) THEN
        |     SELECT * FROM b;
        | END CASE;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(42)))
    verifySqlScriptResult(commands, expected)
  }

  test("searched case going in else") {
    val commands =
      """
        |BEGIN
        | CASE
        |   WHEN 2 = 1 THEN
        |     SELECT 1;
        |   WHEN 3 IN (1,2) THEN
        |     SELECT 2;
        |   ELSE
        |     SELECT 43;
        | END CASE;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(43)))
    verifySqlScriptResult(commands, expected)
  }

  test("searched case with count") {
    withTable("t") {
      val commands =
        """
          |BEGIN
          |CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |INSERT INTO t VALUES (1, 'a', 1.0);
          |INSERT INTO t VALUES (1, 'a', 1.0);
          |CASE
          | WHEN (SELECT COUNT(*) > 2 FROM t) THEN
          |   SELECT 42;
          | ELSE
          |   SELECT 43;
          | END CASE;
          |END
          |""".stripMargin
      val expected = Seq(Seq(Row(43)))
      verifySqlScriptResult(commands, expected)
    }
  }

  test("searched case else with count") {
    withTable("t") {
      val commands =
        """
          |BEGIN
          |  CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |  INSERT INTO t VALUES (1, 'a', 1.0);
          |  INSERT INTO t VALUES (1, 'a', 1.0);
          |  CASE
          |  WHEN (SELECT COUNT(*) > 2 FROM t) THEN
          |   SELECT 42;
          |  WHEN (SELECT COUNT(*) > 1 FROM t) THEN
          |   SELECT 43;
          |  ELSE
          |    SELECT 44;
          |  END CASE;
          |END
          |""".stripMargin
      val expected = Seq(Seq(Row(43)))
      verifySqlScriptResult(commands, expected)
    }
  }

  test("searched case no cases matched no else") {
    val commands =
      """
        |BEGIN
        | CASE
        |   WHEN 1 = 2 THEN
        |     SELECT 42;
        |   WHEN 1 = 3 THEN
        |     SELECT 43;
        | END CASE;
        |END
        |""".stripMargin
    val expected = Seq.empty
    verifySqlScriptResult(commands, expected)
  }

  test("simple case") {
    val commands =
      """
        |BEGIN
        | CASE 1
        |   WHEN 1 THEN
        |     SELECT 42;
        | END CASE;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(42)))
    verifySqlScriptResult(commands, expected)
  }

  test("simple case nested") {
    val commands =
      """
        |BEGIN
        | CASE 1
        |   WHEN 1 THEN
        |   CASE 2
        |    WHEN (SELECT 3) THEN
        |     SELECT 41;
        |   ELSE
        |     SELECT 42;
        |   END CASE;
        | END CASE;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(42)))
    verifySqlScriptResult(commands, expected)
  }

  test("simple case second case") {
    val commands =
      """
        |BEGIN
        | CASE (SELECT 2)
        |   WHEN 1 THEN
        |     SELECT 1;
        |   WHEN 2 THEN
        |     SELECT 42;
        |   WHEN (SELECT * FROM t) THEN
        |     SELECT * FROM b;
        | END CASE;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(42)))
    verifySqlScriptResult(commands, expected)
  }

  test("simple case going in else") {
    val commands =
      """
        |BEGIN
        | CASE 1
        |   WHEN 2 THEN
        |     SELECT 1;
        |   WHEN 3 THEN
        |     SELECT 2;
        |   ELSE
        |     SELECT 43;
        | END CASE;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(43)))
    verifySqlScriptResult(commands, expected)
  }

  test("simple case with count") {
    withTable("t") {
      val commands =
        """
          |BEGIN
          |CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |INSERT INTO t VALUES (1, 'a', 1.0);
          |INSERT INTO t VALUES (1, 'a', 1.0);
          |CASE (SELECT COUNT(*) FROM t)
          | WHEN 1 THEN
          |   SELECT 41;
          | WHEN 2 THEN
          |   SELECT 42;
          | ELSE
          |   SELECT 43;
          | END CASE;
          |END
          |""".stripMargin
      val expected = Seq(Seq(Row(42)))
      verifySqlScriptResult(commands, expected)
    }
  }

  test("simple case else with count") {
    withTable("t") {
      val commands =
        """
          |BEGIN
          |  CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |  INSERT INTO t VALUES (1, 'a', 1.0);
          |  INSERT INTO t VALUES (2, 'b', 2.0);
          |  CASE (SELECT COUNT(*) FROM t)
          |   WHEN 1 THEN
          |     SELECT 42;
          |   WHEN 3 THEN
          |     SELECT 43;
          |   ELSE
          |     SELECT 44;
          |  END CASE;
          |END
          |""".stripMargin
      val expected = Seq(Seq(Row(44)))
      verifySqlScriptResult(commands, expected)
    }
  }

  test("simple case no cases matched no else") {
    val commands =
      """
        |BEGIN
        | CASE 1
        |   WHEN 2 THEN
        |     SELECT 42;
        |   WHEN 3 THEN
        |     SELECT 43;
        | END CASE;
        |END
        |""".stripMargin
    val expected = Seq.empty
    verifySqlScriptResult(commands, expected)
  }

  test("simple case compare with null") {
    withTable("t") {
      val commands =
        """
          |BEGIN
          |  CREATE TABLE t (a INT) USING parquet;
          |  CASE (SELECT COUNT(*) FROM t)
          |   WHEN 1 THEN
          |     SELECT 42;
          |   ELSE
          |     SELECT 43;
          |  END CASE;
          |END
          |""".stripMargin
      val expected = Seq(Seq(Row(43)))
      verifySqlScriptResult(commands, expected)
    }
  }

  test("while") {
    val commands =
      """
        |BEGIN
        | DECLARE i = 0;
        | WHILE i < 3 DO
        |   SELECT i;
        |   SET i = i + 1;
        | END WHILE;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(0)), // select i
      Seq(Row(1)), // select i
      Seq(Row(2)) // select i
    )
    verifySqlScriptResult(commands, expected)
  }

  test("while: not entering body") {
    val commands =
      """
        |BEGIN
        | DECLARE i = 3;
        | WHILE i < 3 DO
        |   SELECT i;
        |   SET i = i + 1;
        | END WHILE;
        |END
        |""".stripMargin
    val expected = Seq.empty
    verifySqlScriptResult(commands, expected)
  }

  test("nested while") {
    val commands =
      """
        |BEGIN
        | DECLARE i = 0;
        | DECLARE j = 0;
        | WHILE i < 2 DO
        |   SET j = 0;
        |   WHILE j < 2 DO
        |     SELECT i, j;
        |     SET j = j + 1;
        |   END WHILE;
        |   SET i = i + 1;
        | END WHILE;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(0, 0)), // select i, j
      Seq(Row(0, 1)), // select i, j
      Seq(Row(1, 0)), // select i, j
      Seq(Row(1, 1)) // select i, j
    )
    verifySqlScriptResult(commands, expected)
  }

  test("while with count") {
    withTable("t") {
      val commands =
        """
          |BEGIN
          |CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |WHILE (SELECT COUNT(*) < 2 FROM t) DO
          |  SELECT 42;
          |  INSERT INTO t VALUES (1, 'a', 1.0);
          |END WHILE;
          |END
          |""".stripMargin
      val expected = Seq(
        Seq(Row(42)), // select
        Seq(Row(42)) // select
      )
      verifySqlScriptResult(commands, expected)
    }
  }

  test("repeat") {
    val commands =
      """
        |BEGIN
        | DECLARE i = 0;
        | REPEAT
        |   SELECT i;
        |   SET i = i + 1;
        | UNTIL
        |   i = 3
        | END REPEAT;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(0)), // select i
      Seq(Row(1)), // select i
      Seq(Row(2)) // select i
    )
    verifySqlScriptResult(commands, expected)
  }

  test("repeat: enters body only once") {
    val commands =
      """
        |BEGIN
        | DECLARE i = 3;
        | REPEAT
        |   SELECT i;
        |   SET i = i + 1;
        | UNTIL
        |   1 = 1
        | END REPEAT;
        |END
        |""".stripMargin

    val expected = Seq(Seq(Row(3)))
    verifySqlScriptResult(commands, expected)
  }

  test("nested repeat") {
    val commands =
      """
        |BEGIN
        | DECLARE i = 0;
        | DECLARE j = 0;
        | REPEAT
        |   SET j = 0;
        |   REPEAT
        |     SELECT i, j;
        |     SET j = j + 1;
        |   UNTIL j >= 2
        |   END REPEAT;
        |   SET i = i + 1;
        | UNTIL i >= 2
        | END REPEAT;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(0, 0)), // select i, j
      Seq(Row(0, 1)), // select i, j
      Seq(Row(1, 0)), // select i, j
      Seq(Row(1, 1)) // select i, j
    )
    verifySqlScriptResult(commands, expected)
  }

  test("repeat with count") {
    withTable("t") {
      val commands =
        """
          |BEGIN
          |CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
          |REPEAT
          |  SELECT 42;
          |  INSERT INTO t VALUES (1, 'a', 1.0);
          |UNTIL (SELECT COUNT(*) >= 2 FROM t)
          |END REPEAT;
          |END
          |""".stripMargin

      val expected = Seq(
        Seq(Row(42)), // select
        Seq(Row(42)) // select
      )
      verifySqlScriptResult(commands, expected)
    }
  }

  test("leave compound block") {
    val sqlScriptText =
      """
        |BEGIN
        |  lbl: BEGIN
        |    SELECT 1;
        |    LEAVE lbl;
        |    SELECT 2;
        |  END;
        |END""".stripMargin
    val expected = Seq(Seq(Row(1)))
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("leave while loop") {
    val sqlScriptText =
      """
        |BEGIN
        |  lbl: WHILE 1 = 1 DO
        |    SELECT 1;
        |    LEAVE lbl;
        |  END WHILE;
        |END""".stripMargin
    val expected = Seq(Seq(Row(1)))
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("leave repeat loop") {
    val sqlScriptText =
      """
        |BEGIN
        |  lbl: REPEAT
        |    SELECT 1;
        |    LEAVE lbl;
        |  UNTIL 1 = 2
        |  END REPEAT;
        |END""".stripMargin
    val expected = Seq(Seq(Row(1)))
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("iterate while loop") {
    val sqlScriptText =
      """
        |BEGIN
        |  DECLARE x INT;
        |  SET x = 0;
        |  lbl: WHILE x < 2 DO
        |    SET x = x + 1;
        |    ITERATE lbl;
        |    SET x = x + 2;
        |  END WHILE;
        |  SELECT x;
        |END""".stripMargin
    val expected = Seq(Seq(Row(2)))
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("iterate repeat loop") {
    val sqlScriptText =
      """
        |BEGIN
        |  DECLARE x INT;
        |  SET x = 0;
        |  lbl: REPEAT
        |    SET x = x + 1;
        |    ITERATE lbl;
        |    SET x = x + 2;
        |  UNTIL x > 1
        |  END REPEAT;
        |  SELECT x;
        |END""".stripMargin
    val expected = Seq(Seq(Row(2)))
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("leave outer loop from nested repeat loop") {
    val sqlScriptText =
      """
        |BEGIN
        |  lbl: REPEAT
        |    lbl2: REPEAT
        |      SELECT 1;
        |      LEAVE lbl;
        |    UNTIL 1 = 2
        |    END REPEAT;
        |  UNTIL 1 = 2
        |  END REPEAT;
        |END""".stripMargin
    val expected = Seq(Seq(Row(1)))
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("leave outer loop from nested while loop") {
    val sqlScriptText =
      """
        |BEGIN
        |  lbl: WHILE 1 = 1 DO
        |    lbl2: WHILE 2 = 2 DO
        |      SELECT 1;
        |      LEAVE lbl;
        |    END WHILE;
        |  END WHILE;
        |END""".stripMargin
    val expected = Seq(Seq(Row(1)))
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("iterate outer loop from nested while loop") {
    val sqlScriptText =
      """
        |BEGIN
        |  DECLARE x INT;
        |  SET x = 0;
        |  lbl: WHILE x < 2 DO
        |    SET x = x + 1;
        |    lbl2: WHILE 2 = 2 DO
        |      SELECT 1;
        |      ITERATE lbl;
        |    END WHILE;
        |  END WHILE;
        |  SELECT x;
        |END""".stripMargin
    val expected = Seq(
      Seq(Row(1)), // select 1
      Seq(Row(1)), // select 1
      Seq(Row(2)) // select x
    )
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("nested compounds in loop - leave in inner compound") {
    val sqlScriptText =
      """
        |BEGIN
        |  DECLARE x INT;
        |  SET x = 0;
        |  lbl: WHILE x < 2 DO
        |    SET x = x + 1;
        |    BEGIN
        |      SELECT 1;
        |      lbl2: BEGIN
        |        SELECT 2;
        |        LEAVE lbl2;
        |        SELECT 3;
        |      END;
        |    END;
        |  END WHILE;
        |  SELECT x;
        |END""".stripMargin
    val expected = Seq(
      Seq(Row(1)), // select 1
      Seq(Row(2)), // select 2
      Seq(Row(1)), // select 1
      Seq(Row(2)), // select 2
      Seq(Row(2)) // select x
    )
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("iterate outer loop from nested repeat loop") {
    val sqlScriptText =
      """
        |BEGIN
        |  DECLARE x INT;
        |  SET x = 0;
        |  lbl: REPEAT
        |    SET x = x + 1;
        |    lbl2: REPEAT
        |      SELECT 1;
        |      ITERATE lbl;
        |    UNTIL 1 = 2
        |    END REPEAT;
        |  UNTIL x > 1
        |  END REPEAT;
        |  SELECT x;
        |END""".stripMargin
    val expected = Seq(
      Seq(Row(1)), // select 1
      Seq(Row(1)), // select 1
      Seq(Row(2)) // select x
    )
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("loop statement with leave") {
    val sqlScriptText =
      """
        |BEGIN
        |  DECLARE x INT;
        |  SET x = 0;
        |  lbl: LOOP
        |    SET x = x + 1;
        |    SELECT x;
        |    IF x > 2
        |    THEN
        |     LEAVE lbl;
        |    END IF;
        |  END LOOP;
        |  SELECT x;
        |END""".stripMargin
    val expected = Seq(
      Seq(Row(1)), // select x
      Seq(Row(2)), // select x
      Seq(Row(3)), // select x
      Seq(Row(3)) // select x
    )
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("nested loop statement with leave") {
    val commands =
      """
        |BEGIN
        | DECLARE x = 0;
        | DECLARE y = 0;
        | lbl1: LOOP
        |   SET y = 0;
        |   lbl2: LOOP
        |     SELECT x, y;
        |     SET y = y + 1;
        |     IF y >= 2 THEN
        |       LEAVE lbl2;
        |     END IF;
        |   END LOOP;
        |   SET x = x + 1;
        |   IF x >= 2 THEN
        |     LEAVE lbl1;
        |   END IF;
        | END LOOP;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(0, 0)), // select x, y
      Seq(Row(0, 1)), // select x, y
      Seq(Row(1, 0)), // select x, y
      Seq(Row(1, 1)) // select x, y
    )
    verifySqlScriptResult(commands, expected)
  }

  test("iterate loop statement") {
    val sqlScriptText =
      """
        |BEGIN
        |  DECLARE x INT;
        |  SET x = 0;
        |  lbl: LOOP
        |    SET x = x + 1;
        |    IF x > 1 THEN
        |     LEAVE lbl;
        |    END IF;
        |    ITERATE lbl;
        |    SET x = x + 2;
        |  END LOOP;
        |  SELECT x;
        |END""".stripMargin
    val expected = Seq(Seq(Row(2)))
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("leave outer loop from nested loop statement") {
    val sqlScriptText =
      """
        |BEGIN
        |  lbl: LOOP
        |    lbl2: LOOP
        |      SELECT 1;
        |      LEAVE lbl;
        |    END LOOP;
        |  END LOOP;
        |END""".stripMargin
    // Execution immediately leaves the outer loop after SELECT,
    //   so we expect only a single row in the result set.
    val expected = Seq(Seq(Row(1)))
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("iterate outer loop from nested loop statement") {
    val sqlScriptText =
      """
        |BEGIN
        |  DECLARE x INT;
        |  SET x = 0;
        |  lbl: LOOP
        |    SET x = x + 1;
        |    IF x > 2 THEN
        |     LEAVE lbl;
        |    END IF;
        |    lbl2: LOOP
        |      SELECT 1;
        |      ITERATE lbl;
        |      SET x = 10;
        |    END LOOP;
        |  END LOOP;
        |  SELECT x;
        |END""".stripMargin
    val expected = Seq(
      Seq(Row(1)), // select 1
      Seq(Row(1)), // select 1
      Seq(Row(3)) // select x
    )
    verifySqlScriptResult(sqlScriptText, expected)
  }

  test("local variable") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SELECT localVar;
        |    SELECT lbl.localVar;
        |  END;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(1)), // select localVar
      Seq(Row(1)) // select lbl.localVar
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - nested compounds") {
    val sqlScript =
      """
        |BEGIN
        |  lbl1: BEGIN
        |    DECLARE localVar = 1;
        |    lbl2: BEGIN
        |      DECLARE localVar = 2;
        |      SELECT localVar;
        |      SELECT lbl1.localVar;
        |      SELECT lbl2.localVar;
        |    END;
        |  END;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(2)), // select localVar
      Seq(Row(1)), // select lbl1.localVar
      Seq(Row(2)) // select lbl2.localVar
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - resolved over session variable") {
    withSessionVariable("localVar") {
      spark.sql("DECLARE VARIABLE localVar = 1")

      val sqlScript =
        """
          |BEGIN
          |  lbl: BEGIN
          |    DECLARE localVar = 5;
          |    SELECT localVar;
          |  END;
          |END
          |""".stripMargin

      val expected = Seq(
        Seq(Row(5)) // select localVar
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("local variable - resolved over session variable nested") {
    withSessionVariable("localVar") {
      spark.sql("DECLARE VARIABLE localVar = 1")

      val sqlScript =
        """
          |BEGIN
          |  SELECT localVar;
          |  lbl: BEGIN
          |    DECLARE localVar = 5;
          |    SELECT localVar;
          |  END;
          |END
          |""".stripMargin

      val expected = Seq(
        Seq(Row(1)), // select localVar
        Seq(Row(5)) // select localVar
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("local variable - session variable resolved over local if fully qualified") {
    withSessionVariable("localVar") {
      spark.sql("DECLARE VARIABLE localVar = 1")

      val sqlScript =
        """
          |BEGIN
          |  lbl: BEGIN
          |    DECLARE localVar = 5;
          |    SELECT system.session.localVar;
          |    SELECT localVar;
          |  END;
          |END
          |""".stripMargin

      val expected = Seq(
        Seq(Row(1)), // select system.session.localVar
        Seq(Row(5)) // select localVar
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("local variable - session variable resolved over local if qualified with session.varname") {
    withSessionVariable("localVar") {
      spark.sql("DECLARE VARIABLE localVar = 1")

      val sqlScript =
        """
          |BEGIN
          |  lbl: BEGIN
          |    DECLARE localVar = 5;
          |    SELECT session.localVar;
          |    SELECT localVar;
          |  END;
          |END
          |""".stripMargin

      val expected = Seq(
        Seq(Row(1)), // select system.session.localVar
        Seq(Row(5)) // select localVar
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("local variable - case insensitive name") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SELECT LOCALVAR;
        |  END;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(1)) // select LOCALVAR
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - case sensitive name") {
    val e = intercept[AnalysisException] {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> true.toString) {
        val sqlScript =
          """
            |BEGIN
            |  lbl: BEGIN
            |    DECLARE localVar = 1;
            |    SELECT LOCALVAR;
            |  END;
            |END
            |""".stripMargin

        verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
      }
    }
    checkError(
      exception = e,
      condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
      sqlState = "42703",
      parameters = Map("objectName" -> toSQLId("LOCALVAR")),
      context = ExpectedContext(
        fragment = "LOCALVAR",
        start = 57,
        stop = 64)
    )
  }

  test("local variable - case insensitive label") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SELECT LBL.localVar;
        |  END;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(1)) // select LBL.localVar
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - case sensitive label") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SELECT LBL.localVar;
        |  END;
        |END
        |""".stripMargin

    val e = intercept[AnalysisException] {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> true.toString) {
        verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
      }
    }

    checkError(
      exception = e,
      condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
      sqlState = "42703",
      parameters = Map("objectName" -> toSQLId("LBL.localVar")),
      context = ExpectedContext(
        fragment = "LBL.localVar",
        start = 57,
        stop = 68)
    )
  }

  test("local variable - leaves scope unqualified") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SELECT localVar;
        |  END;
        |  SELECT localVar;
        |END
        |""".stripMargin

    val e = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
    }

    checkError(
      exception = e,
      condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
      sqlState = "42703",
      parameters = Map("objectName" -> toSQLId("localVar")),
      context = ExpectedContext(fragment = "localVar", start = 83, stop = 90)
    )
  }

  test("local variable - leaves scope qualified") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SELECT lbl.localVar;
        |  END;
        |  SELECT lbl.localVar;
        |END
        |""".stripMargin

    val e = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
    }

    checkError(
      exception = e,
      condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
      sqlState = "42703",
      parameters = Map("objectName" -> toSQLId("lbl.localVar")),
      context = ExpectedContext(fragment = "lbl.localVar", start = 87, stop = 98)
    )
  }

  test("local variable - leaves inner scope") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE localVar = 1;
        |  lbl: BEGIN
        |    DECLARE localVar = 2;
        |    SELECT localVar;
        |  END;
        |  SELECT localVar;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(2)), // select localVar
      Seq(Row(1)) // select localVar
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - inner inner scope -> inner scope -> session var") {
    withSessionVariable("localVar") {
      spark.sql("DECLARE VARIABLE localVar = 0")

      val sqlScript =
        """
          |BEGIN
          |  lbl1: BEGIN
          |    DECLARE localVar = 1;
          |    lbl: BEGIN
          |       DECLARE localVar = 2;
          |       SELECT localVar;
          |    END;
          |    SELECT localVar;
          |  END;
          |  SELECT localVar;
          |END
          |""".stripMargin

      val expected = Seq(
        Seq(Row(2)), // select localVar
        Seq(Row(1)), // select localVar
        Seq(Row(0)) // select localVar
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("local variable - declare - qualified") {
      val sqlScript =
        """
          |BEGIN
          |  lbl: BEGIN
          |    DECLARE lbl.localVar = 1;
          |    SELECT lbl.localVar;
          |  END;
          |END
          |""".stripMargin

    val e = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
    }

    checkError(
      exception = e,
      condition = "INVALID_VARIABLE_DECLARATION.QUALIFIED_LOCAL_VARIABLE",
      sqlState = "42K0M",
      parameters = Map("varName" -> toSQLId("lbl.localVar"))
    )
  }

  test("local variable - declare - declare or replace") {
      val sqlScript =
        """
          |BEGIN
          |  lbl: BEGIN
          |    DECLARE OR REPLACE localVar = 1;
          |    SELECT localVar;
          |  END;
          |END
          |""".stripMargin

    val e = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
    }

    checkError(
      exception = e,
      condition = "INVALID_VARIABLE_DECLARATION.REPLACE_LOCAL_VARIABLE",
      sqlState = "42K0M",
      parameters = Map("varName" -> toSQLId("localVar"))
    )
  }

  test("local variable - declare - duplicate names") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    DECLARE localVar = 2;
        |    SELECT lbl.localVar;
        |  END;
        |END
        |""".stripMargin

    val e = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
    }

    checkError(
      exception = e,
      condition = "VARIABLE_ALREADY_EXISTS",
      sqlState = "42723",
      parameters = Map("variableName" -> toSQLId("lbl.localvar"))
    )
  }

  // Variables cannot be dropped within SQL scripts.
  test("local variable - drop") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE localVar = 1;
        |  SELECT localVar;
        |  DROP TEMPORARY VARIABLE localVar;
        |END
        |""".stripMargin
    val e = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
    }
    checkError(
      exception = e,
      condition = "UNSUPPORTED_FEATURE.SQL_SCRIPTING_DROP_TEMPORARY_VARIABLE",
      parameters = Map.empty
    )
  }

  test("drop variable - drop - too many nameparts") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SELECT localVar;
        |    DROP TEMPORARY VARIABLE a.b.c.d;
        |  END;
        |END
        |""".stripMargin
    val e = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
    }
    checkError(
      exception = e,
      condition = "UNSUPPORTED_FEATURE.SQL_SCRIPTING_DROP_TEMPORARY_VARIABLE",
      parameters = Map.empty
    )
  }

  test("local variable - drop session variable without EXECUTE IMMEDIATE") {
    withSessionVariable("localVar") {
      spark.sql("DECLARE VARIABLE localVar = 0")

      val sqlScript =
      """
        |BEGIN
        |  DECLARE localVar = 1;
        |  SELECT system.session.localVar;
        |  DROP TEMPORARY VARIABLE system.session.localVar;
        |  SELECT system.session.localVar;
        |END
        |""".stripMargin
      val e = intercept[AnalysisException] {
        verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
      }
      checkError(
        exception = e,
        condition = "UNSUPPORTED_FEATURE.SQL_SCRIPTING_DROP_TEMPORARY_VARIABLE",
        parameters = Map.empty
      )
    }
  }

  test("local variable - drop session variable with EXECUTE IMMEDIATE") {
    withSessionVariable("localVar") {
      spark.sql("DECLARE VARIABLE localVar = 0")

      val sqlScript =
      """
        |BEGIN
        |  DECLARE localVar = 1;
        |  SELECT system.session.localVar;
        |  EXECUTE IMMEDIATE 'DROP TEMPORARY VARIABLE localVar';
        |  SELECT system.session.localVar;
        |END
        |""".stripMargin
      val e = intercept[AnalysisException] {
        verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
      }
      checkError(
        exception = e,
        condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
        sqlState = "42703",
        parameters = Map("objectName" -> toSQLId("system.session.localVar")),
        context = ExpectedContext(
          fragment = "system.session.localVar",
          start = 130,
          stop = 152)
      )
    }
  }

  test("local variable - set - qualified") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SELECT lbl.localVar;
        |    SET lbl.localVar = 5;
        |    SELECT lbl.localVar;
        |  END;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(1)), // select lbl.localVar
      Seq(Row(5)) // select lbl.localVar
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - set - unqualified") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SELECT localVar;
        |    SET localVar = 5;
        |    SELECT localVar;
        |  END;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(1)), // select localVar
      Seq(Row(5)) // select localVar
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - set - set unqualified select qualified") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SELECT lbl.localVar;
        |    SET localVar = 5;
        |    SELECT lbl.localVar;
        |  END;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(1)), // select lbl.localVar
      Seq(Row(5)) // select lbl.localVar
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - set - nested") {
    val sqlScript =
      """
        |BEGIN
        | lbl1: BEGIN
        |   DECLARE localVar = 1;
        |   lbl2: BEGIN
        |     DECLARE localVar = 2;
        |     SELECT localVar;
        |     SELECT lbl1.localVar;
        |     SELECT lbl2.localVar;
        |     SET lbl1.localVar = 5;
        |     SELECT lbl1.localVar;
        |   END;
        | END;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(2)), // select localVar
      Seq(Row(1)), // select lbl1.localVar
      Seq(Row(2)), // select lbl2.localVar
      Seq(Row(5)) // select lbl1.localVar
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - set - case insensitive name") {
    val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SET LOCALVAR = 5;
        |    SELECT localVar;
        |  END;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row(5)) // select localVar
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - set - case sensitive name") {
    val e = intercept[AnalysisException] {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> true.toString) {
        val sqlScript =
          """
            |BEGIN
            |  lbl: BEGIN
            |    DECLARE localVar = 1;
            |    SET LOCALVAR = 5;
            |    SELECT localVar;
            |  END;
            |END
            |""".stripMargin

        verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
      }
    }

    checkError(
      exception = e,
      condition = "UNRESOLVED_VARIABLE",
      sqlState = "42883",
      parameters = Map(
        "variableName" -> toSQLId("LOCALVAR"),
        "searchPath" ->
          "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"),
      context = ExpectedContext("LOCALVAR", 54, 61)
    )
  }

  test("local variable - set - session variable") {
    withSessionVariable("localVar") {
      spark.sql("DECLARE VARIABLE localVar = 0").collect()

      val sqlScript =
      """
        |BEGIN
        |  SELECT localVar;
        |  SET localVar = 1;
        |  SELECT localVar;
        |END
        |""".stripMargin
      val expected = Seq(
        Seq(Row(0)), // select localVar
        Seq(Row(1)) // select localVar
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("local variable - set - duplicate assignment") {
    val sqlScript =
      """
        |BEGIN
        |  lbl1: BEGIN
        |    DECLARE localVar = 1;
        |    lbl2: BEGIN
        |      SELECT localVar;
        |      SET (localVar, lbl1.localVar) = (select 1, 2);
        |    END;
        |  END;
        |END
        |""".stripMargin

    val e = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
    }

    checkError(
      exception = e,
      condition = "DUPLICATE_ASSIGNMENTS",
      sqlState = "42701",
      parameters = Map("nameList" -> toSQLId("localvar"))
    )
  }

  test("local variable - set - no duplicate assignment error with session var") {
    withSessionVariable("localVar") {
      spark.sql("DECLARE localVar = 0")

      val sqlScript =
      """
        |BEGIN
        |  lbl: BEGIN
        |    DECLARE localVar = 1;
        |    SET (localVar, session.localVar) = (select 2, 3);
        |    SELECT localVar;
        |    SELECT session.localVar;
        |  END;
        |END
        |""".stripMargin
      val expected = Seq(
        Seq(Row(2)), // select localVar
        Seq(Row(3)) // select session.localVar
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("local variable - set - duplicate assignment of session vars") {
    withSessionVariable("sessionVar") {
      spark.sql("DECLARE sessionVar = 0")

      val sqlScript =
      """
        |BEGIN
        |  lbl1: BEGIN
        |    SET (sessionVar, session.sessionVar) = (select 1, 2);
        |  END;
        |END
        |""".stripMargin
      val e = intercept[AnalysisException] {
        verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
      }

      checkError(
        exception = e,
        condition = "DUPLICATE_ASSIGNMENTS",
        sqlState = "42701",
        parameters = Map("nameList" -> toSQLId("sessionvar"))
      )
    }
  }

  test("local variable - execute immediate using local var") {
    withSessionVariable("testVar") {
      spark.sql("DECLARE testVar = 0")
      val sqlScript =
        """
          |BEGIN
          |  DECLARE testVar = 5;
          |  EXECUTE IMMEDIATE 'SELECT ?' USING testVar;
          |END
          |""".stripMargin
      val expected = Seq(
        Seq(Row(5)) // select testVar
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("local variable - execute immediate into local var") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE localVar = 1;
        |  SELECT localVar;
        |  EXECUTE IMMEDIATE 'SELECT 5' INTO localVar;
        |  SELECT localVar;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1)), // select localVar
      Seq(Row(5)) // select localVar
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - execute immediate can't access local var") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE localVar = 5;
        |  EXECUTE IMMEDIATE 'SELECT localVar';
        |END
        |""".stripMargin
    val e = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
    }

    checkError(
      exception = e,
      condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
      sqlState = "42703",
      parameters = Map("objectName" -> toSQLId("localVar")),
      context = ExpectedContext(
        objectType = "EXECUTE IMMEDIATE",
        objectName = "",
        startIndex = 7,
        stopIndex = 14,
        fragment = "localVar")
    )
  }

  test("local variable - execute immediate create session var") {
    withSessionVariable("sessionVar") {
      val sqlScript =
        """
          |BEGIN
          |  EXECUTE IMMEDIATE 'DECLARE sessionVar = 5';
          |  SELECT system.session.sessionVar;
          |  SELECT sessionVar;
          |END
          |""".stripMargin
      val expected = Seq(
        Seq(Row(5)), // select system.session.sessionVar
        Seq(Row(5)) // select sessionVar
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("local variable - execute immediate create qualified session var") {
    withSessionVariable("sessionVar") {
    val sqlScript =
      """
        |BEGIN
        |  EXECUTE IMMEDIATE 'DECLARE system.session.sessionVar = 5';
        |  SELECT system.session.sessionVar;
        |  SELECT sessionVar;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(5)), // select system.session.sessionVar
      Seq(Row(5)) // select sessionVar
    )
    verifySqlScriptResult(sqlScript, expected)
      }
  }

  test("local variable - execute immediate set session var") {
    withSessionVariable("testVar") {
      spark.sql("DECLARE testVar = 0")
      val sqlScript =
        """
          |BEGIN
          |  DECLARE testVar = 1;
          |  SELECT system.session.testVar;
          |  SELECT testVar;
          |  EXECUTE IMMEDIATE 'SET VARIABLE testVar = 5';
          |  SELECT system.session.testVar;
          |  SELECT testVar;
          |END
          |""".stripMargin
      val expected = Seq(
        Seq(Row(0)), // select system.session.testVar
        Seq(Row(1)), // select testVar
        Seq(Row(5)), // select system.session.testVar
        Seq(Row(1)) // select testVar
      )
      verifySqlScriptResult(sqlScript, expected)
    }
  }

  test("local variable - handlers - triple chained handlers") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE VARIABLE varOuter INT = 0;
        |  l1: BEGIN
        |    DECLARE VARIABLE varL1 INT = 1;
        |    DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |    BEGIN
        |      SELECT varOuter;
        |      SELECT varL1;
        |    END;
        |    l2: BEGIN
        |      DECLARE VARIABLE varL2 = 2;
        |      DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |      BEGIN
        |        SELECT varOuter;
        |        SELECT varL1;
        |        SELECT varL2;
        |        SELECT 1/0;
        |      END;
        |      l3: BEGIN
        |        DECLARE VARIABLE varL3 = 3;
        |        DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |        BEGIN
        |          SELECT varOuter;
        |          SELECT varL1;
        |          SELECT varL2;
        |          SELECT varL3;
        |          SELECT 1/0;
        |        END;
        |        SELECT 5;
        |        SELECT 1/0;
        |        SELECT 6;
        |      END;
        |    END;
        |  END;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(5)),
      Seq(Row(0)),
      Seq(Row(1)),
      Seq(Row(2)),
      Seq(Row(3)),
      Seq(Row(0)),
      Seq(Row(1)),
      Seq(Row(2)),
      Seq(Row(0)),
      Seq(Row(1))
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("local variable - multiple variables declared at once") {
    val sqlScript =
      """
        |BEGIN
        |  lbl1: BEGIN
        |    DECLARE localVar1, localVar2, localVar3, localVar4 = 1;
        |    SELECT localVar1;
        |    SELECT lbl1.localVar1;
        |    SELECT localVar2;
        |    SELECT lbl1.localVar2;
        |    SELECT localVar3;
        |    SELECT lbl1.localVar3;
        |    SELECT localVar4;
        |    SELECT lbl1.localVar4;
        |  END;
        |END
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1)), // select localVar1
      Seq(Row(1)), // select lbl1.localVar1
      Seq(Row(1)), // select localVar2
      Seq(Row(1)), // select lbl1.localVar2
      Seq(Row(1)), // select localVar3
      Seq(Row(1)), // select lbl1.localVar3
      Seq(Row(1)), // select localVar4
      Seq(Row(1)) // select lbl1.localVar4
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("local variable - same variable declared twice within same DECLARE statement") {
    val sqlScript =
      """
        |BEGIN
        |  lbl1: BEGIN
        |    DECLARE var1, vAr1 = 23;
        |  END;
        |END
        |""".stripMargin

    val e = intercept[AnalysisException] {
      verifySqlScriptResult(sqlScript, Seq.empty[Seq[Row]])
    }
    checkError(
      exception = e,
      condition = "DUPLICATE_VARIABLE_NAME_INSIDE_DECLARE",
      parameters = Map("variableName" -> toSQLId("lbl1.var1"))
    )
  }

  test("local variable - same variable declared twice within same DECLARE OR REPLACE statement") {
    val sqlScript =
      """
        |DECLARE OR REPLACE var1, vAr1 = 23
        |""".stripMargin

    val e = intercept[AnalysisException] {
      spark.sql(sqlScript)
    }
    checkError(
      exception = e,
      condition = "DUPLICATE_VARIABLE_NAME_INSIDE_DECLARE",
      parameters = Map("variableName" -> toSQLId("system.session.var1"))
    )
  }

  test("local variable - variable declared via IDENTIFIER construct," +
    "as well as a regular variable within the same DECLARE") {
    val sqlScript =
      """
        |BEGIN
        |  lbl1: BEGIN
        |    DECLARE proxy = "var1";
        |    DECLARE IDENTIFIER(proxy), var2 = 3;
        |    SELECT proxy;
        |    SELECT lbl1.proxy;
        |    SELECT var1;
        |    SELECT lbl1.var1;
        |    SELECT var2;
        |    SELECT lbl1.var2;
        |  END;
        |END
        |""".stripMargin

    val expected = Seq(
      Seq(Row("var1")), // select proxy
      Seq(Row("var1")), // select lbl1.proxy
      Seq(Row(3)), // select var1
      Seq(Row(3)), // select lbl1.var1
      Seq(Row(3)), // select var2
      Seq(Row(3)) // select lbl1.var2
    )
    verifySqlScriptResult(sqlScript, expected)
  }

  test("Exception handler in a FOR loop - with condition") {
    withTable("t") {
      withView("v") {
        val sqlScript =
          """
            |BEGIN
            |  DECLARE cnt = 0;
            |  CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
            |  CREATE VIEW v AS SELECT a, b FROM t WHERE c > 0;
            |  FOR tables AS (SELECT * FROM VALUES ('v'), ('v') AS tbl(name)) DO
            |    lbl: BEGIN
            |      DECLARE EXIT HANDLER FOR EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE
            |         BEGIN SET cnt = cnt + 1; END;
            |      ALTER TABLE IDENTIFIER(tables.name) DEFAULT COLLATION UTF8_LCASE;
            |    END;
            |  END FOR;
            |  SELECT cnt;
            |END
            |""".stripMargin
        val expected = Seq(
          Seq(Row(2)) // select cnt
        )
        verifySqlScriptResult(sqlScript, expected)
      }
    }
  }

  test("Exception handler in a FOR loop - with SQL state") {
    withTable("t") {
      withView("v") {
        val sqlScript =
          """
            |BEGIN
            |  DECLARE cnt = 0;
            |  CREATE TABLE t (a INT, b STRING, c DOUBLE) USING parquet;
            |  CREATE VIEW v AS SELECT a, b FROM t WHERE c > 0;
            |  FOR tables AS (SELECT * FROM VALUES ('v'), ('v') AS tbl(name)) DO
            |    BEGIN
            |      DECLARE EXIT HANDLER FOR SQLSTATE '42809'
            |         BEGIN SET cnt = cnt + 1; END;
            |      ALTER TABLE IDENTIFIER(tables.name) DEFAULT COLLATION UTF8_LCASE;
            |    END;
            |  END FOR;
            |  SELECT cnt;
            |END
            |""".stripMargin
        val expected = Seq(
          Seq(Row(2)) // select cnt
        )
        verifySqlScriptResult(sqlScript, expected)
      }
    }
  }

  test("Exception in a last statement in if/else") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |  BEGIN
        |    SELECT 1;
        |  END;
        |  IF true THEN
        |    SELECT 1/0;
        |  END IF;
        |  SELECT 2;
        |END;
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1))     // select 1
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("Exception in a last statement in simple case") {
    val commands =
      """
        |BEGIN
        |  DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |  BEGIN
        |    SELECT 1;
        |  END;
        |  CASE 1
        |    WHEN 1 THEN
        |      SELECT 1/0;
        |  END CASE;
        |  SELECT 2;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(1)))
    verifySqlScriptResult(commands, expected)
  }

  test("Exception in a last statement in searched case") {
    val commands =
      """
        |BEGIN
        |  DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |  BEGIN
        |    SELECT 1;
        |  END;
        |  CASE
        |    WHEN 1=1 THEN
        |      SELECT 1/0;
        |  END CASE;
        |  SELECT 2;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(1)))
    verifySqlScriptResult(commands, expected)
  }

  test("Exception in a last statement in - while") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE i INT DEFAULT 0;
        |  DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |  BEGIN
        |    SELECT 1;
        |  END;
        |  WHILE i < 2 DO
        |    SELECT 1/0;
        |  END WHILE;
        |  SELECT 2;
        |END;
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1))     // select 1
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("Exception in a last statement in - repeat") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE i INT DEFAULT 0;
        |  DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |  BEGIN
        |    SELECT 1;
        |  END;
        |  REPEAT
        |    SELECT 1/0;
        |  UNTIL i = 2
        |  END REPEAT;
        |  SELECT 2;
        |END;
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1))     // select 1
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("Exception in a last statement in loop") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |  BEGIN
        |    SELECT 1;
        |  END;
        |  LOOP
        |    SELECT 1/0;
        |  END LOOP;
        |  SELECT 2;
        |END;
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1))     // select 1
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("Exception in a last statement in for") {
    val sqlScript =
      """
        |BEGIN
        |  DECLARE i INT DEFAULT 0;
        |  DECLARE EXIT HANDLER FOR SQLEXCEPTION
        |  BEGIN
        |    SELECT 1;
        |  END;
        |  FOR row AS (SELECT * FROM VALUES (1), (2), (3) AS tbl(i)) DO
        |    SELECT 1/0;
        |  END FOR;
        |  SELECT 2;
        |END;
        |""".stripMargin
    val expected = Seq(
      Seq(Row(1))     // select 1
    )
    verifySqlScriptResult(sqlScript, expected = expected)
  }

  test("SPARK-63364: SET keeps a NULL in array elements and map values") {
    // The type of the variables comes from their defaults, which have no NULL.
    val script =
      """
        |BEGIN
        |  DECLARE r, r2 = array(1);
        |  DECLARE m = map('k', 1);
        |  DECLARE n = array(named_struct('a', map('k', array(1))));
        |  SET (r, r2) = (SELECT array(CAST(NULL AS INT)), array(2));
        |  SET m = map('k', CAST(NULL AS INT));
        |  SET n = array(named_struct('a', map('k', array(CAST(NULL AS INT)))));
        |  SELECT c, c IS NULL, coalesce(c, -1), r2 FROM (SELECT explode(r) AS c);
        |  SELECT value, value IS NULL, coalesce(value, -1) FROM (SELECT explode(m));
        |  SELECT c, c IS NULL, coalesce(c, -1) FROM (SELECT explode(n[0].a['k']) AS c);
        |  SET r = DEFAULT;
        |  SELECT r;
        |END
        |""".stripMargin
    verifySqlScriptResult(script, Seq(
      Seq(Row(null, true, -1, Seq(2))),
      Seq(Row(null, true, -1)),
      Seq(Row(null, true, -1)),
      Seq(Row(Seq(1)))))
  }

  test("SPARK-63364: a declared type is used as written, whatever the default is") {
    // The optimizer removes the cast of such a default to the declared type.
    Seq(
      ("ARRAY<DOUBLE>", "array(rand())", "array(c)", Seq(1.5D)),
      ("MAP<STRING, DOUBLE>", "map('k', rand())", "map('k', c)", Map("k" -> 1.5D)),
      ("STRUCT<a: DOUBLE>", "named_struct('a', rand())", "named_struct('a', c)", Row(1.5D))
    ).foreach { case (dataType, default, value, expected) =>
      def script(filter: String): String =
        s"""
           |BEGIN
           |  DECLARE v $dataType = $default;
           |  SET v = (SELECT $value FROM VALUES (1.5D), (NULL) AS t(c) WHERE $filter);
           |  SELECT v;
           |END
           |""".stripMargin
      withClue(s"$dataType: ") {
        verifySqlScriptResult(script("c IS NOT NULL"), Seq(Seq(Row(expected))))
        val withNull = expected match {
          case _: Seq[_] => Seq(null)
          case _: Map[_, _] => Map("k" -> null)
          case _ => Row(null)
        }
        verifySqlScriptResult(script("c IS NULL"), Seq(Seq(Row(withNull))))
      }
    }
  }

  test("SPARK-63364: SET of a FOR variable keeps a NULL in a nested value") {
    val script =
      """
        |BEGIN
        |  FOR SELECT named_struct('a', 1) AS s, array(1) AS r DO
        |    SET s = named_struct('a', CAST(NULL AS INT));
        |    SET r = array(CAST(NULL AS INT));
        |    SELECT coalesce(s.a, -1), exists(r, x -> x IS NULL);
        |  END FOR;
        |END
        |""".stripMargin
    verifySqlScriptResult(script, Seq(Seq(Row(-1, true))))
  }

  test("SPARK-63364: legacy setting that keeps NOT NULL nested values in inferred types") {
    val declare = "DECLARE v = named_struct('a', 1); %s"
    val loop = "FOR SELECT named_struct('a', 1) AS v DO %s END FOR;"
    val arrayAndMap = "DECLARE v = named_struct('r', array(1), 'm', map('k', 1)); %s"
    val cast = "SELECT CAST(v AS STRUCT<a: INT NOT NULL>);"

    // Each script with the path of the NULL that it assigns.
    val assignNull = Seq(
      declare.format("SET v = named_struct('a', CAST(NULL AS INT)); SELECT v.a;") -> "\nv\na\n",
      loop.format("SET v = named_struct('a', CAST(NULL AS INT)); SELECT v.a;") -> "\nv\na\n",
      declare.format(
        "EXECUTE IMMEDIATE 'SELECT named_struct(''a'', CAST(NULL AS INT))' INTO v; " +
          "SELECT v.a;") -> "\nv\na\n",
      arrayAndMap.format(
        "SET v = named_struct('r', array(CAST(NULL AS INT)), 'm', map('k', 1)); " +
          "SELECT v.r[0];") -> "\nv\nr\nelement\n",
      arrayAndMap.format(
        "SET v = named_struct('r', array(1), 'm', map('k', CAST(NULL AS INT))); " +
          "SELECT v.m['k'];") -> "\nv\nm\nvalue\n")

    withSQLConf(SQLConf.LEGACY_KEEP_NESTED_NOT_NULL_IN_INFERRED_VARIABLE_TYPE.key -> "true") {
      Seq(declare, loop).foreach { script =>
        verifySqlScriptResult(s"BEGIN ${script.format(cast)} END", Seq(Seq(Row(Row(1)))))
      }
      assignNull.foreach { case (script, path) =>
        withClue(s"$script: ") {
          checkError(
            exception = intercept[SparkRuntimeException] {
              runSqlScript(s"BEGIN $script END")
            },
            condition = "NOT_NULL_ASSERT_VIOLATION",
            parameters = Map("walkedTypePath" -> path))
        }
      }
    }

    withSQLConf(SQLConf.LEGACY_KEEP_NESTED_NOT_NULL_IN_INFERRED_VARIABLE_TYPE.key -> "false") {
      Seq(declare, loop).foreach { script =>
        val e = intercept[AnalysisException] {
          runSqlScript(s"BEGIN ${script.format(cast)} END")
        }
        assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", script)
      }
      assignNull.foreach { case (script, _) =>
        withClue(s"$script: ") {
          verifySqlScriptResult(s"BEGIN $script END", Seq(Seq(Row(null))))
        }
      }
    }
  }

  test("Integer literal column in FOR query") {
    val sqlScript1 =
      """
        |BEGIN
        |  FOR SELECT 1 DO
        |    SELECT 2;
        |  END FOR;
        |END
        |""".stripMargin
    verifySqlScriptResult(sqlScript1, Seq(Seq(Row(2))))

    val sqlScript2 =
      """
        |BEGIN
        |  FOR x AS SELECT 1 DO
        |    SELECT x.`1`;
        |  END FOR;
        |END
        |""".stripMargin
    verifySqlScriptResult(sqlScript2, Seq(Seq(Row(1))))
  }

  test("Column with space in FOR query") {
    val sqlScript1 =
      """
        |BEGIN
        |  FOR SELECT 1 AS `Space Column` DO
        |    SELECT `Space Column`;
        |  END FOR;
        |END
        |""".stripMargin
    val expected = Seq(Seq(Row(1)))
    verifySqlScriptResult(sqlScript1, expected)

    val sqlScript2 =
      """
        |BEGIN
        |  FOR x AS SELECT 1 AS `Space Column` DO
        |    SELECT x.`Space Column`;
        |  END FOR;
        |END
        |""".stripMargin
    verifySqlScriptResult(sqlScript2, expected)
  }

  test("FOR query referencing table with space") {
    withTable("test_tbl") {
      sql("CREATE TABLE test_tbl (`Space Column` INT) USING parquet")
      sql("INSERT INTO test_tbl VALUES (1)")
      val sqlScript1 =
      """
        |BEGIN
        |  FOR SELECT * FROM test_tbl DO
        |    SELECT `Space Column`;
        |  END FOR;
        |END
        |""".stripMargin
      val expected = Seq(Seq(Row(1)))
      verifySqlScriptResult(sqlScript1, expected)

      val sqlScript2 =
      """
        |BEGIN
        |  FOR x AS SELECT * FROM test_tbl DO
        |    SELECT x.`Space Column`;
        |  END FOR;
        |END
        |""".stripMargin
      verifySqlScriptResult(sqlScript2, expected)
    }
  }
}
