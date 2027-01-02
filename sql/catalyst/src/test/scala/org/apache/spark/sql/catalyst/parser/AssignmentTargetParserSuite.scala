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

package org.apache.spark.sql.catalyst.parser

import org.apache.spark.sql.catalyst.analysis.{AnalysisTest, AssignmentNameStep, AssignmentPathStep, AssignmentSubscriptStep, UnresolvedAssignmentTarget, UnresolvedAttribute, UnresolvedExtractValue, UnsetAssignmentValue}
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, Expression, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, CompoundBody, LogicalPlan, MergeIntoTable, Project, SetVariable, SingleStatement, UpdateAction, UpdateTable}
import org.apache.spark.sql.internal.SQLConf

/** Tests how assignment targets and the keyword `UNSET` are parsed. */
class AssignmentTargetParserSuite extends AnalysisTest {
  import CatalystSqlParser._

  private def testEnabled(name: String)(f: => Unit): Unit = test(name) {
    withSQLConf(SQLConf.ASSIGNMENT_TARGETS_ENABLED.key -> "true")(f)
  }

  private def target(nameParts: String*)(steps: AssignmentPathStep*): UnresolvedAssignmentTarget =
    UnresolvedAssignmentTarget(nameParts, steps)

  private def subscript(child: Expression, text: String): AssignmentPathStep =
    AssignmentSubscriptStep(child, text)

  private def name(name: String): AssignmentPathStep = AssignmentNameStep(name)

  /** The targets and values of a statement with one list of assignments. */
  private def assignments(plan: LogicalPlan): Seq[(Expression, Expression)] = plan match {
    case SetVariable(targets, Project(values, _)) =>
      targets.zip(values.map {
        case Alias(child, _) => child
        case other => other
      })
    case update: UpdateTable => update.assignments.map(a => (a.key, a.value))
    case merge: MergeIntoTable =>
      (merge.matchedActions ++ merge.notMatchedBySourceActions).flatMap {
        case UpdateAction(_, assignments, _) => assignments.map(a => (a.key, a.value))
        case other => fail(s"Unexpected action: $other")
      }
    case other => fail(s"Unexpected plan: $other")
  }

  /** Runs a check for an assignment list in every statement that takes one. */
  private def checkAssignments(list: String)(expected: (Expression, Expression)*): Unit = {
    val statements = Seq(
      s"SET VAR $list",
      s"SET VARIABLE $list",
      s"UPDATE t SET $list WHERE true",
      s"MERGE INTO t USING u ON t.i = u.i WHEN MATCHED THEN UPDATE SET $list",
      s"MERGE INTO t USING u ON t.i = u.i WHEN NOT MATCHED BY SOURCE THEN UPDATE SET $list")
    statements.foreach { statement =>
      withClue(s"$statement: ")(assert(assignments(parsePlan(statement)) === expected))
    }
    withClue(s"script with $list: ") {
      assert(assignments(parseScriptStatement(s"SET $list")) === expected)
    }
  }

  private def parseScriptStatement(statement: String): LogicalPlan =
    parsePlan(s"BEGIN $statement; END").asInstanceOf[CompoundBody].collection match {
      case Seq(single: SingleStatement) => single.parsedPlan
      case other => fail(s"Unexpected script body: $other")
    }

  private def checkUnsetPlacementError(statement: String): Unit = withClue(s"$statement: ") {
    val e = parseException(parsePlan)(statement)
    assert(e.getCondition === "UNSET_PLACEMENT_INVALID")
    assert(e.getSqlState === "42608")
    assert(e.getMessageParameters.isEmpty)
  }

  private def checkSyntaxError(statement: String): Unit = withClue(s"$statement: ") {
    assert(parseException(parsePlan)(statement).getCondition === "PARSE_SYNTAX_ERROR")
  }

  testEnabled("a target that is only a name stays an attribute") {
    checkAssignments("a = 1, b.c = 2, t.`x y`.z = 3")(
      UnresolvedAttribute(Seq("a")) -> Literal(1),
      UnresolvedAttribute(Seq("b", "c")) -> Literal(2),
      UnresolvedAttribute(Seq("t", "x y", "z")) -> Literal(3))
  }

  testEnabled("subscripts and the names after them are steps") {
    checkAssignments("arr[0] = 1, t.m['k'] = 2, s.arr[i + 1].f.`g h`['x'][2] = 3")(
      target("arr")(subscript(Literal(0), "0")) -> Literal(1),
      target("t", "m")(subscript(Literal("k"), "'k'")) -> Literal(2),
      target("s", "arr")(
        subscript(Add(UnresolvedAttribute(Seq("i")), Literal(1)), "i + 1"),
        name("f"),
        name("g h"),
        subscript(Literal("x"), "'x'"),
        subscript(Literal(2), "2")) -> Literal(3))
  }

  testEnabled("subscripts can have subscripts") {
    checkAssignments("arr[idx[0]] = m['k']")(
      target("arr")(subscript(
        UnresolvedExtractValue(UnresolvedAttribute(Seq("idx")), Literal(0)), "idx[0]")) ->
        UnresolvedExtractValue(UnresolvedAttribute(Seq("m")), Literal("k")))
  }

  testEnabled("the SQL text of a target is the text as written, with quoted identifiers") {
    Seq(
      "s['a']" -> "`s`['a']",
      "x.arr[(SELECT 0)]" -> "`x`.`arr`[(SELECT 0)]",
      "cfg.stages[ CAST(NULL AS INT) ].opts['k']" ->
        "`cfg`.`stages`[CAST(NULL AS INT)].`opts`['k']"
    ).foreach { case (written, expected) =>
      val Seq((key, _)) = assignments(parsePlan(s"UPDATE t SET $written = 1"))
      assert(key.sql === expected)
    }
  }

  testEnabled("IDENTIFIER names the start of a target or a field") {
    checkAssignments(
      "IDENTIFIER('s.arr')[0] = 1, IDENTIFIER('s').a = 2, arr[0].IDENTIFIER('f') = 3")(
      target("s", "arr")(subscript(Literal(0), "0")) -> Literal(1),
      UnresolvedAttribute(Seq("s", "a")) -> Literal(2),
      target("arr")(subscript(Literal(0), "0"), name("f")) -> Literal(3))
  }

  testEnabled("the query form takes targets") {
    val expected = Seq(
      UnresolvedAttribute(Seq("a")),
      UnresolvedAttribute(Seq("s", "f")),
      target("m")(subscript(Literal("k"), "'k'")))
    val statement = "(a, s.f, m['k']) = (SELECT 1, 2, 3)"
    Seq(parsePlan(s"SET VAR $statement"), parseScriptStatement(s"SET $statement")).foreach {
      case SetVariable(targets, _) => assert(targets === expected)
      case other => fail(s"Unexpected plan: $other")
    }
  }

  testEnabled("UNSET as the whole value is the keyword") {
    checkAssignments("m['k'] = UNSET, m.k = unset, x = Unset")(
      target("m")(subscript(Literal("k"), "'k'")) -> UnsetAssignmentValue(),
      target("m", "k")() -> UnsetAssignmentValue(),
      target("x")() -> UnsetAssignmentValue())
  }

  testEnabled("a quoted or qualified unset is a name") {
    checkAssignments("m['k'] = `unset`, a = `unset` + 1, b = unset.f, c = t.unset")(
      target("m")(subscript(Literal("k"), "'k'")) -> UnresolvedAttribute(Seq("unset")),
      UnresolvedAttribute(Seq("a")) -> Add(UnresolvedAttribute(Seq("unset")), Literal(1)),
      UnresolvedAttribute(Seq("b")) -> UnresolvedAttribute(Seq("unset", "f")),
      UnresolvedAttribute(Seq("c")) -> UnresolvedAttribute(Seq("t", "unset")))
    // A target, a subscript and the other clauses do not take the keyword.
    assert(assignments(parsePlan("UPDATE t SET unset = 1, arr[unset] = 2 WHERE unset > 0")) === Seq(
      UnresolvedAttribute(Seq("unset")) -> Literal(1),
      target("arr")(subscript(UnresolvedAttribute(Seq("unset")), "unset")) -> Literal(2)))
  }

  testEnabled("UNSET inside an expression or a select list is an error") {
    val values = Seq("UNSET + 1", "coalesce(UNSET, 1)", "(UNSET)", "CASE WHEN a THEN UNSET END")
    values.foreach { value =>
      checkUnsetPlacementError(s"SET VAR m['k'] = $value")
      checkUnsetPlacementError(s"UPDATE t SET m['k'] = $value")
      checkUnsetPlacementError(
        s"MERGE INTO t USING u ON t.i = u.i WHEN MATCHED THEN UPDATE SET m['k'] = $value")
      checkUnsetPlacementError(s"BEGIN SET m['k'] = $value; END")
    }
    Seq(
      "SELECT UNSET",
      "SELECT UNSET AS u",
      "(SELECT UNSET)",
      "SELECT 1 UNION ALL SELECT UNSET",
      "WITH q AS (SELECT 1) SELECT UNSET FROM q",
      "FROM t SELECT UNSET",
      "VALUES (UNSET)",
      "VALUES (1, 2), (3, UNSET)",
      "TABLE t |> SELECT UNSET",
      "SELECT UNSET |> LIMIT 1",
      "SELECT UNSET |> EXTEND 1 AS b",
      "SELECT 1 |> EXTEND UNSET",
      "SELECT 1 AS a |> SET a = UNSET",
      "SELECT 1 AS a |> EVAL a = UNSET",
      "TABLE t |> AGGREGATE max(UNSET)",
      "SELECT 1 |> UNION ALL (SELECT UNSET)").foreach { query =>
      checkUnsetPlacementError(s"SET VAR (m['k']) = ($query)")
    }
    // The source of the query can have a column of that name.
    parsePlan("SET VAR (m['k']) = (SELECT `unset` FROM (SELECT unset FROM t))")
    Seq("SELECT 1", "AGGREGATE count(*)", "DROP unset", "SET unset = 1").foreach { operator =>
      parsePlan(s"SET VAR (m['k']) = (SELECT unset, a FROM t |> $operator)")
    }
    // A value that MERGE inserts is not assigned to a target.
    parsePlan(
      "MERGE INTO t USING u ON t.i = u.i WHEN NOT MATCHED THEN INSERT (i) VALUES (unset)")
    parsePlan("SET VAR m['k'] = (SELECT max(unset) FROM t)")
  }

  testEnabled("unset is a name in a lambda function that has a parameter of that name") {
    parsePlan("SET VAR a = transform(arr, unset -> unset + 1)")
    parsePlan("SET VAR a = transform(arr, (x, UNSET) -> x + unset)")
    checkUnsetPlacementError("SET VAR a = transform(arr, x -> UNSET)")
    checkUnsetPlacementError("SET VAR a = transform(UNSET, unset -> unset + 1)")
  }

  testEnabled("other statements do not take parts of values as targets") {
    checkSyntaxError("EXECUTE IMMEDIATE 'SELECT 1' INTO arr[0]")
    checkSyntaxError("INSERT INTO t (id, arr[0]) VALUES (9, 1)")
    checkSyntaxError("MERGE INTO t USING u ON t.i = u.i " +
      "WHEN NOT MATCHED THEN INSERT (i, arr[0]) VALUES (1, 2)")
    checkSyntaxError("BEGIN DECLARE c CURSOR FOR SELECT 1; FETCH c INTO arr[0]; END")
  }

  testEnabled("assignments keep their order in an UPDATE") {
    val update = parsePlan("UPDATE t SET arr[1] = 1, a = 2, arr[0] = 3").asInstanceOf[UpdateTable]
    assert(update.assignments.map { case Assignment(key, _) => key.sql } ===
      Seq("`arr`[1]", "a", "`arr`[0]"))
  }

  test("the feature is off by default") {
    assert(!SQLConf.ASSIGNMENT_TARGETS_ENABLED.defaultValue.get)
  }

  test("without the feature, subscripts are an error and unset is a name") {
    withSQLConf(SQLConf.ASSIGNMENT_TARGETS_ENABLED.key -> "false") {
      Seq(
        "SET VAR arr[0] = 1",
        "SET VAR (a, arr[0]) = (SELECT 1, 2)",
        "UPDATE t SET arr[0] = 1",
        "MERGE INTO t USING u ON t.i = u.i WHEN MATCHED THEN UPDATE SET arr[0] = 1",
        "BEGIN SET arr[0] = 1; END").foreach { statement =>
        withClue(s"$statement: ") {
          val e = parseException(parsePlan)(statement)
          assert(e.getCondition === "FEATURE_NOT_ENABLED")
          assert(e.getMessageParameters.get("configKey") === "spark.sql.assignmentTargets.enabled")
        }
      }
      checkAssignments("a = UNSET, b = unset + 1")(
        UnresolvedAttribute(Seq("a")) -> UnresolvedAttribute(Seq("UNSET")),
        UnresolvedAttribute(Seq("b")) -> Add(UnresolvedAttribute(Seq("unset")), Literal(1)))
      parsePlan("SET VAR (a) = (SELECT UNSET)")
    }
  }
}
