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

package org.apache.spark.sql

import org.scalactic.source.Position
import org.scalatest.Tag

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, ExpressionSet}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Project}
import org.apache.spark.sql.catalyst.trees.TreePattern.OUTER_REFERENCE
import org.apache.spark.sql.catalyst.util.AUTO_GENERATED_ALIAS
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Lateral column alias base suite with LCA off, extended by LateralColumnAliasSuite with LCA on.
 * Should test behaviors remaining the same no matter LCA conf is on or off.
 */
class LateralColumnAliasSuiteBase extends SharedSparkSession {
  // by default the tests in this suites run with LCA off
  val lcaEnabled: Boolean = false
  override protected def test(testName: String, testTags: Tag*)(testFun: => Any)
                             (implicit pos: Position): Unit = {
    super.test(testName, testTags: _*) {
      withSQLConf(SQLConf.LATERAL_COLUMN_ALIAS_IMPLICIT_ENABLED.key -> lcaEnabled.toString) {
        testFun
      }
    }
  }

  protected val testTable: String = "employee"

  override def beforeAll(): Unit = {
    super.beforeAll()
    sql(
      s"""
         |CREATE TABLE $testTable (
         |  dept INTEGER,
         |  name String,
         |  salary INTEGER,
         |  bonus INTEGER,
         |  properties STRUCT<joinYear INTEGER, mostRecentEmployer STRING>)
         |USING orc
         |""".stripMargin)
    sql(
      s"""
         |INSERT INTO $testTable VALUES
         |  (1, 'amy', 10000, 1000, named_struct('joinYear', 2019, 'mostRecentEmployer', 'A')),
         |  (2, 'alex', 12000, 1200, named_struct('joinYear', 2017, 'mostRecentEmployer', 'A')),
         |  (1, 'cathy', 9000, 1200, named_struct('joinYear', 2020, 'mostRecentEmployer', 'B')),
         |  (2, 'david', 10000, 1300, named_struct('joinYear', 2019, 'mostRecentEmployer', 'C')),
         |  (6, 'jen', 12000, 1200, named_struct('joinYear', 2018, 'mostRecentEmployer', 'D'))
         |""".stripMargin)
  }

  override def afterAll(): Unit = {
    try {
      sql(s"DROP TABLE IF EXISTS $testTable")
    } finally {
      super.afterAll()
    }
  }

  protected def withLCAOff(f: => Unit): Unit = {
    withSQLConf(SQLConf.LATERAL_COLUMN_ALIAS_IMPLICIT_ENABLED.key -> "false") {
      f
    }
  }
  protected def withLCAOn(f: => Unit): Unit = {
    withSQLConf(SQLConf.LATERAL_COLUMN_ALIAS_IMPLICIT_ENABLED.key -> "true") {
      f
    }
  }

  test("Lateral alias conflicts with table column - Project") {
    checkAnswer(
      sql(
        "select salary * 2 as salary, salary * 2 + bonus as " +
          s"new_income from $testTable where name = 'amy'"),
      Row(20000, 21000))

    checkAnswer(
      sql(
        "select salary * 2 as salary, (salary + bonus) * 3 - (salary + bonus) as " +
          s"new_income from $testTable where name = 'amy'"),
      Row(20000, 22000))

    checkAnswer(
      sql(s"SELECT named_struct('joinYear', 2022) AS properties, properties.joinYear " +
        s"FROM $testTable WHERE name = 'amy'"),
      Row(Row(2022), 2019))

    checkAnswer(
      sql(s"SELECT named_struct('name', 'someone') AS $testTable, $testTable.name " +
        s"FROM $testTable WHERE name = 'amy'"),
      Row(Row("someone"), "amy"))

    // CTE table
    checkAnswer(
      sql(
        s"""
           |WITH temp_table(x, y) AS (SELECT 1, 2)
           |SELECT 100 AS x, x + 1
           |FROM temp_table
           |""".stripMargin
      ),
      Row(100, 2))
  }

  test("Lateral alias conflicts with table column - Aggregate") {
    checkAnswer(
      sql(
        s"""
           |SELECT
           |  sum(salary) AS salary,
           |  sum(bonus) AS bonus,
           |  avg(salary) AS avg_s,
           |  avg(salary + bonus) AS avg_t
           |FROM $testTable GROUP BY dept ORDER BY dept
           |""".stripMargin),
      Row(19000, 2200, 9500.0, 10600.0) ::
        Row(22000, 2500, 11000.0, 12250.0) ::
        Row(12000, 1200, 12000.0, 13200.0) ::
        Nil)

    checkAnswer(
      sql(s"SELECT avg(bonus) AS dept, dept, avg(salary) " +
        s"FROM $testTable GROUP BY dept ORDER BY dept"),
      Row(1100, 1, 9500.0) :: Row(1250, 2, 11000) :: Row(1200, 6, 12000) :: Nil
    )

    checkAnswer(
      sql("SELECT named_struct('joinYear', 2022) AS properties, min(properties.joinYear) " +
        s"FROM $testTable GROUP BY dept ORDER BY dept"),
      Row(Row(2022), 2019) :: Row(Row(2022), 2017) :: Row(Row(2022), 2018) :: Nil)

    checkAnswer(
      sql(s"SELECT named_struct('salary', 20000) AS $testTable, avg($testTable.salary) " +
        s"FROM $testTable GROUP BY dept ORDER BY dept"),
      Row(Row(20000), 9500) :: Row(Row(20000), 11000) :: Row(Row(20000), 12000) :: Nil)

    // CTE table
    checkAnswer(
      sql(
        s"""
           |WITH temp_table(x, y) AS (SELECT 1, 2)
           |SELECT 100 AS x, x + 1
           |FROM temp_table
           |GROUP BY x
           |""".stripMargin),
      Row(100, 2))
  }
}

/**
 * Lateral column alias base with LCA on.
 */
class LateralColumnAliasSuite extends LateralColumnAliasSuiteBase {
  // by default the tests in this suites run with LCA on
  override val lcaEnabled: Boolean = true

  // mark special testcases test both LCA on and off
  protected def testOnAndOff(testName: String, testTags: Tag*)(testFun: => Any)
                            (implicit pos: Position): Unit = {
    super.test(testName, testTags: _*)(testFun)
  }

  private def checkDuplicatedAliasErrorHelper(
      query: String, parameters: Map[String, String]): Unit = {
    checkError(
      exception = intercept[AnalysisException] {sql(query)},
      condition = "AMBIGUOUS_LATERAL_COLUMN_ALIAS",
      sqlState = "42702",
      parameters = parameters
    )
  }

  private def checkLCAUnsupportedInWindowErrorHelper(
      query: String, lca: String, windowExprRegex: String): Unit = {
    checkErrorMatchPVals(
      exception = intercept[AnalysisException] {sql(query)},
      condition = "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW",
      parameters = Map("lca" -> lca, "windowExpr" -> windowExprRegex)
    )
  }

  private def checkAnswerWhenOnAndExceptionWhenOff(
      query: String, expectedAnswerLCAOn: Seq[Row]): Unit = {
    withLCAOn { checkAnswer(sql(query), expectedAnswerLCAOn) }
    withLCAOff {
      assert(intercept[AnalysisException]{ sql(query) }
        .getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION")
    }
  }

  private def checkSameError(
      q1: String,
      q2: String,
      condition: String,
      errorParams: Map[String, String]): Unit = {
    val e1 = intercept[AnalysisException] { sql(q1) }
    val e2 = intercept[AnalysisException] { sql(q2) }
    assert(e1.getCondition == condition)
    assert(e2.getCondition == condition)
    errorParams.foreach { case (k, v) =>
      assert(e1.messageParameters.get(k).exists(_ == v))
      assert(e2.messageParameters.get(k).exists(_ == v))
    }
  }

  testOnAndOff("Lateral alias basics - Project") {
    checkAnswerWhenOnAndExceptionWhenOff(
      s"select dept as d, d + 1 as e from $testTable where name = 'amy'",
      Row(1, 2) :: Nil)

    checkAnswerWhenOnAndExceptionWhenOff(
      s"select salary * 2 as new_salary, new_salary + bonus from $testTable where name = 'amy'",
      Row(20000, 21000) :: Nil)
    checkAnswerWhenOnAndExceptionWhenOff(
      s"select salary * 2 as new_salary, new_salary + bonus * 2 as new_income from $testTable" +
        s" where name = 'amy'",
      Row(20000, 22000) :: Nil)

    checkAnswerWhenOnAndExceptionWhenOff(
      "select salary * 2 as new_salary, (new_salary + bonus) * 3 - new_salary * 2 as " +
        s"new_income from $testTable where name = 'amy'",
      Row(20000, 23000) :: Nil)

    // should referring to the previously defined LCA
    checkAnswerWhenOnAndExceptionWhenOff(
      s"SELECT salary * 1.5 AS d, d, 10000 AS d FROM $testTable WHERE name = 'jen'",
      Row(18000, 18000, 10000) :: Nil)

    // LCA and conflicted table column mixed
    checkAnswerWhenOnAndExceptionWhenOff(
      "select salary * 2 as salary, (salary + bonus) * 2 as bonus, " +
        s"salary + bonus as prev_income, prev_income + bonus + salary from $testTable" +
        " where name = 'amy'",
      Row(20000, 22000, 11000, 22000) :: Nil)
  }

  testOnAndOff("Lateral alias basics - Aggregate") {
    // doesn't support lca used in aggregation functions
    withLCAOn(
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT 10000 AS lca, count(lca) FROM $testTable GROUP BY dept")
        },
        condition = "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_FUNC",
        sqlState = "0A000",
        parameters = Map(
          "lca" -> "`lca`",
          "aggFunc" -> "\"count(lateralAliasReference(lca))\""
        )))
    withLCAOn(
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT dept AS lca, avg(lca) FROM $testTable GROUP BY dept")
        },
        condition = "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_FUNC",
        sqlState = "0A000",
        parameters = Map(
          "lca" -> "`lca`",
          "aggFunc" -> "\"avg(lateralAliasReference(lca))\""
        )))
    // doesn't support nested aggregate expressions
    withLCAOn(
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT sum(salary) AS a, avg(a) FROM $testTable")
        },
        condition = "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_FUNC",
        sqlState = "0A000",
        parameters = Map(
          "lca" -> "`a`",
          "aggFunc" -> "\"avg(lateralAliasReference(a))\""
        )))

    // literal as LCA, used in various cases of expressions
    checkAnswerWhenOnAndExceptionWhenOff(
        s"""
           |SELECT
           |  10000 AS baseline_salary,
           |  baseline_salary * 1.5,
           |  baseline_salary + dept * 10000,
           |  baseline_salary + avg(bonus)
           |FROM $testTable
           |GROUP BY dept
           |ORDER BY dept
           |""".stripMargin,
      Row(10000, 15000.0, 20000, 11100.0) ::
        Row(10000, 15000.0, 30000, 11250.0) ::
        Row(10000, 15000.0, 70000, 11200.0) :: Nil
    )

    // grouping attribute as LCA, used in various cases of expressions
    checkAnswerWhenOnAndExceptionWhenOff(
        s"""
           |SELECT
           |  salary + 1000 AS new_salary,
           |  new_salary - 1000 AS prev_salary,
           |  new_salary - salary,
           |  new_salary - avg(salary)
           |FROM $testTable
           |GROUP BY salary
           |ORDER BY salary
           |""".stripMargin,
      Row(10000, 9000, 1000, 1000.0) ::
        Row(11000, 10000, 1000, 1000.0) ::
        Row(13000, 12000, 1000, 1000.0) :: Nil
    )

    // aggregate expression as LCA, used in various cases of expressions
    checkAnswerWhenOnAndExceptionWhenOff(
        s"""
           |SELECT
           |  sum(salary) AS dept_salary_sum,
           |  sum(bonus) AS dept_bonus_sum,
           |  dept_salary_sum * 1.5,
           |  concat(string(dept_salary_sum), ': dept', string(dept)),
           |  dept_salary_sum + sum(bonus),
           |  dept_salary_sum + dept_bonus_sum,
           |  avg(salary * 1.5 + 10000 + bonus * 1.0) AS avg_total,
           |  avg_total
           |FROM $testTable
           |GROUP BY dept
           |ORDER BY dept
           |""".stripMargin,
      Row(19000, 2200, 28500.0, "19000: dept1", 21200, 21200, 25350, 25350) ::
        Row(22000, 2500, 33000.0, "22000: dept2", 24500, 24500, 27750, 27750) ::
        Row(12000, 1200, 18000.0, "12000: dept6", 13200, 13200, 29200, 29200) ::
        Nil
    )
    checkAnswerWhenOnAndExceptionWhenOff(
      s"SELECT sum(salary) AS s, s + sum(bonus) AS total FROM $testTable",
      Row(53000, 58900) :: Nil
    )

    // grouping expression are correctly recognized and pushed down
    checkAnswer(
      sql(
        s"""
           |SELECT dept AS a, dept + 10 AS b, avg(salary) + dept, avg(salary) AS c,
           |       c + dept, avg(salary + dept), count(dept)
           |FROM $testTable GROUP BY dept ORDER BY dept
           |""".stripMargin),
      Row(1, 11, 9501, 9500, 9501, 9501, 2) ::
        Row(2, 12, 11002, 11000, 11002, 11002, 2) ::
        Row(6, 16, 12006, 12000, 12006, 12006, 1) :: Nil)

    // two grouping expressions
    checkAnswer(
      sql(
        s"""
           |SELECT dept + salary, avg(salary) + dept, avg(bonus) AS c, c + salary + dept,
           |       avg(bonus) + salary
           |FROM $testTable GROUP BY dept, salary  HAVING dept = 2 ORDER BY dept, salary
           |""".stripMargin
      ),
      Row(10002, 10002, 1300, 11302, 11300) :: Row(12002, 12002, 1200, 13202, 13200) :: Nil
    )

    // LCA and conflicted table column mixed
    checkAnswerWhenOnAndExceptionWhenOff(
      s"""
         |SELECT
         |  sum(salary) AS salary,
         |  sum(bonus) AS bonus,
         |  avg(salary) AS avg_s,
         |  avg(salary + bonus) AS avg_t,
         |  avg_s + avg_t
         |FROM $testTable GROUP BY dept ORDER BY dept
         |""".stripMargin,
      Row(19000, 2200, 9500.0, 10600.0, 20100.0) ::
        Row(22000, 2500, 11000.0, 12250.0, 23250.0) ::
        Row(12000, 1200, 12000.0, 13200.0, 25200.0) :: Nil)
  }

  test("Duplicated lateral alias names - Project") {
    // Has duplicated names but not referenced is fine
    checkAnswer(
      sql(s"SELECT salary AS d, bonus AS d FROM $testTable WHERE name = 'jen'"),
      Row(12000, 1200)
    )
    checkAnswer(
      sql(s"SELECT salary AS d, d, 10000 AS d FROM $testTable WHERE name = 'jen'"),
      Row(12000, 12000, 10000)
    )
    checkAnswer(
      sql(s"SELECT salary * 1.5 AS d, d, 10000 AS d FROM $testTable WHERE name = 'jen'"),
      Row(18000, 18000, 10000)
    )
    checkAnswer(
      sql(s"SELECT salary + 1000 AS new_salary, new_salary * 1.0 AS new_salary " +
        s"FROM $testTable WHERE name = 'jen'"),
      Row(13000, 13000.0))

    // Referencing duplicated names raises error
    checkDuplicatedAliasErrorHelper(
      s"SELECT salary * 1.5 AS d, d, 10000 AS d, d + 1 FROM $testTable",
      parameters = Map("name" -> "`d`", "n" -> "2")
    )
    checkDuplicatedAliasErrorHelper(
      s"SELECT 10000 AS d, d * 1.0, salary * 1.5 AS d, d FROM $testTable",
      parameters = Map("name" -> "`d`", "n" -> "2")
    )
    checkDuplicatedAliasErrorHelper(
      s"SELECT salary AS d, d + 1 AS d, d + 1 AS d FROM $testTable",
      parameters = Map("name" -> "`d`", "n" -> "2")
    )
    checkDuplicatedAliasErrorHelper(
      s"SELECT salary * 1.5 AS d, d, bonus * 1.5 AS d, d + d FROM $testTable",
      parameters = Map("name" -> "`d`", "n" -> "2")
    )

    checkAnswer(
      sql(
        s"""
           |SELECT salary * 1.5 AS salary, salary, 10000 AS salary, salary
           |FROM $testTable
           |WHERE name = 'jen'
           |""".stripMargin),
      Row(18000, 12000, 10000, 12000)
    )
  }

  test("Duplicated lateral alias names - Aggregate") {
    // Has duplicated names but not referenced is fine
    checkAnswer(
      sql(s"SELECT dept AS d, name AS d FROM $testTable GROUP BY dept, name ORDER BY dept, name"),
      Row(1, "amy") :: Row(1, "cathy") :: Row(2, "alex") :: Row(2, "david") :: Row(6, "jen") :: Nil
    )
    checkAnswer(
      sql(s"SELECT dept AS d, d, 10 AS d FROM $testTable GROUP BY dept ORDER BY dept"),
      Row(1, 1, 10) :: Row(2, 2, 10) :: Row(6, 6, 10) :: Nil
    )
    checkAnswer(
      sql(s"SELECT sum(salary * 1.5) AS d, d, 10 AS d FROM $testTable GROUP BY dept ORDER BY dept"),
      Row(28500, 28500, 10) :: Row(33000, 33000, 10) :: Row(18000, 18000, 10) :: Nil
    )
    checkAnswer(
      sql(
        s"""
           |SELECT sum(salary * 1.5) AS d, d, d + sum(bonus) AS d
           |FROM $testTable
           |GROUP BY dept
           |ORDER BY dept
           |""".stripMargin),
      Row(28500, 28500, 30700) :: Row(33000, 33000, 35500) :: Row(18000, 18000, 19200) :: Nil
    )

    // Referencing duplicated names raises error
    checkDuplicatedAliasErrorHelper(
      s"SELECT dept * 2.0 AS d, d, 10000 AS d, d + 1 FROM $testTable GROUP BY dept",
      parameters = Map("name" -> "`d`", "n" -> "2")
    )
    checkDuplicatedAliasErrorHelper(
      s"SELECT 10000 AS d, d * 1.0, dept * 2.0 AS d, d FROM $testTable GROUP BY dept",
      parameters = Map("name" -> "`d`", "n" -> "2")
    )
    checkDuplicatedAliasErrorHelper(
      s"SELECT avg(salary) AS d, d * 1.0, avg(bonus * 1.5) AS d, d FROM $testTable GROUP BY dept",
      parameters = Map("name" -> "`d`", "n" -> "2")
    )
    checkDuplicatedAliasErrorHelper(
      s"SELECT dept AS d, d + 1 AS d, d + 1 AS d FROM $testTable GROUP BY dept",
      parameters = Map("name" -> "`d`", "n" -> "2")
    )

    checkAnswer(
      sql(s"""
             |SELECT avg(salary * 1.5) AS salary, sum(salary), dept AS salary, avg(salary)
             |FROM $testTable
             |GROUP BY dept
             |HAVING dept = 6
             |""".stripMargin),
      Row(18000, 12000, 6, 12000)
    )
  }

  testOnAndOff("Lateral alias conflicts with OuterReference - Project") {
    // an attribute can both be resolved as LCA and OuterReference
    val query1 =
      s"""
         |SELECT *
         |FROM range(1, 7)
         |WHERE (
         |  SELECT id2
         |  FROM (SELECT 1 AS id, id + 1 AS id2)) > 5
         |ORDER BY id
         |""".stripMargin
    withLCAOff { checkAnswer(sql(query1), Row(5) :: Row(6) :: Nil) }
    withLCAOn { checkAnswer(sql(query1), Seq.empty) }

    // an attribute can only be resolved as LCA
    val query2 =
      s"""
         |SELECT *
         |FROM range(1, 7)
         |WHERE (
         |  SELECT id2
         |  FROM (SELECT 1 AS id1, id1 + 1 AS id2)) > 5
         |""".stripMargin
    withLCAOff {
      checkError(
        exception = intercept[AnalysisException] {
          sql(query2)
        },
        condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
        sqlState = "42703",
        parameters = Map("objectName" -> s"`id1`"),
        context = ExpectedContext(
          fragment = "id1",
          start = 73,
          stop = 75))
    }
    withLCAOn { checkAnswer(sql(query2), Seq.empty) }

    // an attribute should only be resolved as OuterReference
    val query3 =
      s"""
         |SELECT *
         |FROM range(1, 7) outer_table
         |WHERE (
         |  SELECT id2
         |  FROM (SELECT 1 AS id, outer_table.id + 1 AS id2)) > 5
         |""".stripMargin
    withLCAOff { checkAnswer(sql(query3), Row(5) :: Row(6) :: Nil) }
    withLCAOn { checkAnswer(sql(query3), Row(5) :: Row(6) :: Nil) }

    // a bit complex subquery that the id + 1 is first wrapped with OuterReference
    // test if lca rule strips the OuterReference and resolves to lateral alias
    val query4 =
    s"""
       |SELECT *
       |FROM range(1, 7)
       |WHERE (
       |  SELECT id2
       |  FROM (SELECT dept * 2.0 AS id, id + 1 AS id2 FROM $testTable)) > 5
       |ORDER BY id
       |""".stripMargin
    withLCAOff {
      val exception = intercept[SparkRuntimeException] {
        sql(query4).collect()
      }
      checkError(
        exception,
        condition = "SCALAR_SUBQUERY_TOO_MANY_ROWS"
      )
    }
    withLCAOn {
      val analyzedPlan = sql(query4).queryExecution.analyzed
      assert(!analyzedPlan.containsPattern(OUTER_REFERENCE))
      // but running it triggers exception
      // checkAnswer(sql(query4), Range(1, 7).map(Row(_)))
    }
  }
  // TODO: more tests on LCA in subquery

  test("Lateral alias conflicts with OuterReference - Aggregate") {
    // test if lca rule strips the OuterReference and resolves to lateral alias
    val query =
      s"""
         |SELECT *
         |FROM range(1, 7)
         |WHERE (
         |  SELECT id2
         |  FROM (SELECT avg(salary * 1.0) AS id, id + 1 AS id2 FROM $testTable GROUP BY dept)) > 5
         |""".stripMargin
    val analyzedPlan = sql(query).queryExecution.analyzed
    assert(!analyzedPlan.containsPattern(OUTER_REFERENCE))
  }

  test("Lateral alias of a complex type") {
    // test both Project and Aggregate
    val querySuffixes = Seq("", s"FROM $testTable GROUP BY dept HAVING dept = 6")
    querySuffixes.foreach { querySuffix =>
      checkAnswer(
        sql(s"SELECT named_struct('a', 1) AS foo, foo.a + 1 AS bar, bar + 1 $querySuffix"),
        Row(Row(1), 2, 3))
      checkAnswer(
        sql("SELECT named_struct('a', named_struct('b', 1)) AS foo, foo.a.b + 1 AS bar " +
          s"$querySuffix"),
        Row(Row(Row(1)), 2))

      checkAnswer(
        sql(s"SELECT array(1, 2, 3) AS foo, foo[1] AS bar, bar + 1 $querySuffix"),
        Row(Seq(1, 2, 3), 2, 3))
      checkAnswer(
        sql("SELECT array(array(1, 2), array(1, 2, 3), array(100)) AS foo, foo[2][0] + 1 AS bar " +
            s"$querySuffix"),
          Row(Seq(Seq(1, 2), Seq(1, 2, 3), Seq(100)), 101))
      checkAnswer(
        sql("SELECT array(named_struct('a', 1), named_struct('a', 2)) AS foo, foo[0].a + 1 AS bar" +
            s" $querySuffix"),
          Row(Seq(Row(1), Row(2)), 2))

      checkAnswer(
        sql(s"SELECT map('a', 1, 'b', 2) AS foo, foo['b'] AS bar, bar + 1 $querySuffix"),
        Row(Map("a" -> 1, "b" -> 2), 2, 3))
    }

    checkAnswer(
      sql("SELECT named_struct('s', salary * 1.0) AS foo, foo.s + 1 AS bar, bar + 1 " +
        s"FROM $testTable WHERE dept = 1 ORDER BY name"),
      Row(Row(10000), 10001, 10002) :: Row(Row(9000), 9001, 9002) :: Nil)

    checkAnswer(
      sql(s"SELECT properties AS foo, foo.joinYear AS bar, bar + 1 " +
        s"FROM $testTable GROUP BY properties HAVING properties.mostRecentEmployer = 'B'"),
      Row(Row(2020, "B"), 2020, 2021))

    checkAnswer(
      sql(s"SELECT named_struct('avg_salary', avg(salary)) AS foo, foo.avg_salary + 1 AS bar " +
        s"FROM $testTable GROUP BY dept ORDER BY dept"),
      Row(Row(9500), 9501) :: Row(Row(11000), 11001) :: Row(Row(12000), 12001) :: Nil)

    // test Window
    checkLCAUnsupportedInWindowErrorHelper(
      "select named_struct('s', salary * 1.0) as foo, " +
        s"sum(foo.s) over (partition by dept order by bonus) from $testTable",
      lca = "`foo`.`s`", windowExprRegex = "\"sum.*\"")
    checkLCAUnsupportedInWindowErrorHelper(
      "select named_struct('s', named_struct('b', sum(salary) * 1.0)) as foo, " +
        s"rank() over (partition by foo.s.b order by avg(bonus)) from $testTable group by dept",
      lca = "`foo`.`s`.`b`", windowExprRegex = "\"RANK.*\"")
    checkLCAUnsupportedInWindowErrorHelper(
      "select dept, array(array(1, 2), array(1, 2, 3), array(100)) as foo, " +
        s"rank() over (partition by foo[2][0] order by dept) from $testTable where dept in (1, 6)",
      lca = "`foo`", windowExprRegex = "\"RANK.*\"")
    checkLCAUnsupportedInWindowErrorHelper(
      "select dept, array(named_struct('a', 1), named_struct('a', 2)) as foo, " +
        s"sum(foo[0].a + 1) over (partition by min(bonus) order by dept) " +
        s"from $testTable group by dept",
      lca = "`foo`", windowExprRegex = "\"sum.*\"")
    checkLCAUnsupportedInWindowErrorHelper(
      s"SELECT dept, map('a', 1, 'b', 2) AS foo, foo['b'] AS bar, bar + 1, " +
        s"rank() over (partition by max(bonus) order by bar)" +
        s"from $testTable group by dept",
      lca = "`bar`", windowExprRegex = "\"RANK.*\"")
  }

  test("Lateral alias reference works with having and order by") {
    // order by is resolved by an attribute in project / aggregate
    // this is not in the scope of lateral alias feature but things already supported
    checkAnswer(
      sql(s"SELECT properties AS new_properties, new_properties.joinYear AS new_join_year " +
        s"FROM $testTable WHERE dept = 1 ORDER BY new_join_year DESC"),
      Row(Row(2020, "B"), 2020) :: Row(Row(2019, "A"), 2019) :: Nil
    )
    checkAnswer(
      sql(s"SELECT avg(bonus) AS avg_bonus, avg_bonus * 1.0 AS new_avg_bonus, avg(salary) " +
        s"FROM $testTable GROUP BY dept ORDER BY new_avg_bonus"),
      Row(1100, 1100, 9500.0) :: Row(1200, 1200, 12000) :: Row(1250, 1250, 11000) :: Nil
    )
    checkAnswer(
      sql(s"SELECT avg(bonus) AS dept, dept, avg(salary) AS a, a + 10 AS b " +
        s"FROM $testTable GROUP BY dept ORDER BY dept"),
      Row(1100, 1, 9500, 9510) :: Row(1250, 2, 11000, 11010) :: Row(1200, 6, 12000, 12010) :: Nil
    )
    // order by is resolved by aggregate's child
    checkAnswer(
      sql(s"SELECT avg(bonus) AS dept, dept, avg(salary) AS a, a + 10 AS b " +
        s"FROM $testTable GROUP BY dept ORDER BY max(name)"),
      Row(1100, 1, 9500, 9510) :: Row(1250, 2, 11000, 11010) :: Row(1200, 6, 12000, 12010) :: Nil
    )
    checkAnswer(
      sql(s"SELECT avg(bonus) AS dept, dept, avg(salary) AS a, a " + // no extra calculation
        s"FROM $testTable GROUP BY dept ORDER BY dept"),
      Row(1100, 1, 9500, 9500) :: Row(1250, 2, 11000, 11000) :: Row(1200, 6, 12000, 12000) :: Nil
    )
    checkAnswer(
      sql(s"SELECT dept as a, a " + // even no extra function resolution
        s"FROM $testTable GROUP BY dept ORDER BY max(name)"),
      Row(1, 1) :: Row(2, 2) :: Row(6, 6) :: Nil
    )
    checkAnswer(
      sql("SELECT dept, avg(salary) AS a, a + 10 FROM employee GROUP BY dept ORDER BY max(name)"),
      Row(1, 9500, 9510) :: Row(2, 11000, 11010) :: Row(6, 12000, 12010) :: Nil
    )
    checkAnswer(
      sql("SELECT dept, avg(salary) AS a, a + 10 AS b " +
        "FROM employee GROUP BY dept ORDER BY max(name)"),
      Row(1, 9500, 9510) :: Row(2, 11000, 11010) :: Row(6, 12000, 12010) :: Nil
    )
    checkAnswer(
      sql("SELECT dept, avg(salary) AS a, a + cast(10 as double) AS b " +
        "FROM employee GROUP BY dept ORDER BY max(name)"),
      Row(1, 9500, 9510) :: Row(2, 11000, 11010) :: Row(6, 12000, 12010) :: Nil
    )

    // having cond is resolved by aggregate's child
    checkAnswer(
      sql(s"SELECT avg(bonus) AS dept, dept, avg(salary) AS a, a + 10 AS b " +
        s"FROM $testTable GROUP BY dept HAVING max(name) = 'david'"),
      Row(1250, 2, 11000, 11010) :: Nil
    )
    checkAnswer(
      sql("SELECT dept, avg(salary) AS a, a + 10 " +
        "FROM employee GROUP BY dept HAVING max(bonus) > 1200"),
      Row(2, 11000, 11010) :: Nil
    )
    checkAnswer(
      sql("SELECT dept, avg(salary) AS a, a + 10 AS b " +
        "FROM employee GROUP BY dept HAVING max(bonus) > 1200"),
      Row(2, 11000, 11010) :: Nil
    )
    checkAnswer(
      sql("SELECT dept, avg(salary) AS a, a + cast(10 as double) AS b " +
        "FROM employee GROUP BY dept HAVING max(bonus) > 1200"),
      Row(2, 11000, 11010) :: Nil
    )
    // having cond is resolved by aggregate itself
    checkAnswer(
      sql(s"SELECT avg(bonus) AS a, a FROM $testTable GROUP BY dept HAVING a > 1200"),
      Row(1250, 1250) :: Nil
    )
  }

  test("Lateral alias chaining") {
    // Project
    checkAnswer(
      sql(
        s"""
           |SELECT bonus * 1.1 AS new_bonus, salary + new_bonus AS new_base,
           |       new_base * 1.1 AS new_total, new_total - new_base AS r,
           |       new_total - r
           |FROM $testTable WHERE name = 'cathy'
           |""".stripMargin),
      Row(1320, 10320, 11352, 1032, 10320)
    )

    checkAnswer(
      sql("SELECT 1 AS a, a + 1 AS b, b - 1, b + 1 AS c, c + 1 AS d, d - a AS e, e + 1"),
      Row(1, 2, 1, 3, 4, 3, 4)
    )

    // Aggregate
    checkAnswer(
      sql(
        s"""
           |SELECT
           |  dept,
           |  sum(salary) AS salary_sum,
           |  salary_sum + sum(bonus) AS salary_total,
           |  salary_total * 1.5 AS new_total,
           |  new_total - salary_sum
           |FROM $testTable
           |GROUP BY dept
           |ORDER BY dept
           |""".stripMargin),
      Row(1, 19000, 21200, 31800.0, 12800.0) ::
        Row(2, 22000, 24500, 36750.0, 14750.0) ::
        Row(6, 12000, 13200, 19800.0, 7800.0) :: Nil
    )
  }

  test("non-deterministic expression as LCA is evaluated only once") {
    val querySuffixes = Seq(s"FROM $testTable", s"FROM $testTable GROUP BY dept")
    querySuffixes.foreach { querySuffix =>
      sql(s"SELECT dept, rand(0) AS r, r $querySuffix").collect().toSeq.foreach { row =>
        assert(QueryTest.compare(row(1), row(2)))
      }
      sql(s"SELECT dept + rand(0) AS r, r $querySuffix").collect().toSeq.foreach { row =>
        assert(QueryTest.compare(row(0), row(1)))
      }
    }
    sql(s"SELECT avg(salary) + rand(0) AS r, r ${querySuffixes(1)}").collect().toSeq.foreach {
      row => assert(QueryTest.compare(row(0), row(1)))
    }
  }

  test("Case insensitive lateral column alias") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkAnswer(
        sql(s"SELECT salary AS new_salary, New_Salary + 1 FROM $testTable WHERE name = 'jen'"),
        Row(12000, 12001))
      checkAnswer(
        sql(
          s"""
             |SELECT avg(salary) AS AVG_SALARY, avg_salary + avg(bonus)
             |FROM $testTable
             |GROUP BY dept
             |HAVING dept = 1
             |""".stripMargin),
        Row(9500, 10600))
    }
  }

  test("Attribute cannot be resolved by LCA remain unresolved") {
    checkError(
      exception = intercept[AnalysisException] {
        sql(s"SELECT dept AS d, d AS new_dept, new_dep + 1 AS newer_dept FROM $testTable")
      },
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = "42703",
      parameters = Map("objectName" -> s"`new_dep`",
        "proposal" -> "`dept`, `name`, `bonus`, `salary`, `properties`"),
      context = ExpectedContext(
        fragment = "new_dep",
        start = 33,
        stop = 39))

    checkError(
      exception = intercept[AnalysisException] {
        sql(s"SELECT count(name) AS cnt, cnt + 1, count(unresovled) FROM $testTable GROUP BY dept")
      },
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = "42703",
      parameters = Map("objectName" -> s"`unresovled`",
        "proposal" -> "`name`, `bonus`, `dept`, `properties`, `salary`"),
      context = ExpectedContext(
        fragment = "unresovled",
        start = 42,
        stop = 51))

    checkError(
      exception = intercept[AnalysisException] {
        sql(s"SELECT * FROM range(1, 7) WHERE (" +
          s"SELECT id2 FROM (SELECT 1 AS id, other_id + 1 AS id2)) > 5")
      },
      condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
      sqlState = "42703",
      parameters = Map("objectName" -> s"`other_id`"),
      context = ExpectedContext(
        fragment = "other_id",
        start = 66,
        stop = 73))
  }

  test("Pushed-down aggregateExpressions should have no duplicates") {
    val query = s"""
       |SELECT dept, avg(salary) AS a, a + avg(bonus), dept + 1,
       |       concat(string(dept), string(avg(bonus))), avg(salary)
       |FROM $testTable
       |GROUP BY dept
       |HAVING dept = 2
       |""".stripMargin
    val analyzedPlan = sql(query).queryExecution.analyzed
    analyzedPlan.collect {
      case Aggregate(_, aggregateExpressions, _, _) =>
        val extracted = aggregateExpressions.collect {
          case Alias(child, _) => child
          case a: Attribute => a
        }
        val expressionSet = ExpressionSet(extracted)
        assert(
          extracted.size == expressionSet.size,
          "The pushed-down aggregateExpressions in Aggregate should have no duplicates " +
            s"after extracted from Alias. Current aggregateExpressions: $aggregateExpressions")
    }
  }

  test("Aggregate expressions not eligible to lift up, throws same error as inline") {
    def checkSameMissingAggregationError(q1: String, q2: String, expressionParam: String): Unit = {
      checkSameError(q1, q2, "MISSING_AGGREGATION", Map("expression" -> expressionParam))
    }

    val groupBySeg = s"FROM $testTable GROUP BY dept"
    val windowSeg = s", rank(avg(salary)) over (partition by dept order by avg(bonus))"
    Seq("", windowSeg).foreach { windowExpr =>
      checkSameMissingAggregationError(
        s"SELECT dept AS a, dept, salary $windowExpr $groupBySeg",
        s"SELECT dept AS a, a,    salary $windowExpr $groupBySeg",
        "\"salary\""
      )
      checkSameMissingAggregationError(
        s"SELECT dept AS a, dept + salary $windowExpr $groupBySeg",
        s"SELECT dept AS a, a    + salary $windowExpr $groupBySeg",
        "\"salary\""
      )
      checkSameMissingAggregationError(
        s"SELECT avg(salary) AS a, avg(salary) + bonus $windowExpr $groupBySeg",
        s"SELECT avg(salary) AS a, a           + bonus $windowExpr $groupBySeg",
        "\"bonus\""
      )
      checkSameMissingAggregationError(
        s"SELECT dept AS a, dept, avg(salary) + bonus + 10 $windowExpr $groupBySeg",
        s"SELECT dept AS a, a,    avg(salary) + bonus + 10 $windowExpr $groupBySeg",
        "\"bonus\""
      )
    }
    checkSameMissingAggregationError(
      s"SELECT avg(salary) AS a, avg(salary), dept FROM $testTable GROUP BY dept + 10",
      s"SELECT avg(salary) AS a, a,           dept FROM $testTable GROUP BY dept + 10",
      "\"dept\""
    )
    checkSameMissingAggregationError(
      s"SELECT avg(salary) AS a, avg(salary) + dept + 10 FROM $testTable GROUP BY dept + 10",
      s"SELECT avg(salary) AS a, a           + dept + 10 FROM $testTable GROUP BY dept + 10",
      "\"dept\""
    )
    checkError(
      exception = intercept[AnalysisException] { sql(
        "SELECT dept AS a, dept, " +
          s"(SELECT count(col) FROM VALUES (1), (2) AS data(col) WHERE col = dept) $groupBySeg") },
      condition = "SCALAR_SUBQUERY_IS_IN_GROUP_BY_OR_AGGREGATE_FUNCTION",
      parameters = Map("sqlExpr" -> "\"scalarsubquery(dept)\""),
      context = ExpectedContext(
        fragment = "(SELECT count(col) FROM VALUES (1), (2) AS data(col) WHERE col = dept)",
        start = 24,
        stop = 93)
    )
    checkError(
      exception = intercept[AnalysisException] { sql(
        "SELECT dept AS a, a, " +
          s"(SELECT count(col) FROM VALUES (1), (2) AS data(col) WHERE col = dept) $groupBySeg"
      ) },
      condition = "SCALAR_SUBQUERY_IS_IN_GROUP_BY_OR_AGGREGATE_FUNCTION",
      parameters = Map("sqlExpr" -> "\"scalarsubquery(dept)\""),
      context = ExpectedContext(
        fragment = "(SELECT count(col) FROM VALUES (1), (2) AS data(col) WHERE col = dept)",
        start = 21,
        stop = 90)
    )

    // one exception: no longer throws NESTED_AGGREGATE_FUNCTION but UNSUPPORTED_FEATURE
    Seq("", windowSeg).foreach { windowExpr =>
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT avg(salary) AS a, avg(a) $windowExpr $groupBySeg")
        },
        condition = "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_FUNC",
        sqlState = "0A000",
        parameters = Map("lca" -> "`a`", "aggFunc" -> "\"avg(lateralAliasReference(a))\"")
      )
    }
  }

  test("Leaf expression as aggregate expressions should be eligible to lift up") {
    // literal
    sql(s"select 1, avg(salary) as m, m + 1 from $testTable group by dept")
      .queryExecution.assertAnalyzed()
    // leaf expression current_date, now and etc
    sql(s"select current_date(), max(salary) as m, m + 1 from $testTable group by dept")
      .queryExecution.assertAnalyzed()
    sql("select dateadd(month, 5, current_date()), min(salary) as m, m + 1 as n " +
      s"from $testTable group by dept").queryExecution.assertAnalyzed()
    sql(s"select now() as n, dateadd(day, -1, n) from $testTable group by name")
      .queryExecution.assertAnalyzed()
  }

  test("Aggregate expressions containing no aggregate or grouping expressions still resolves") {
    // Note these queries are without HAVING, otherwise during resolution the grouping or aggregate
    // functions in having will be added to Aggregate by rule ResolveAggregateFunctions
    checkAnswer(
      sql("SELECT named_struct('a', named_struct('b', 1)) AS foo, foo.a.b + 1 AS bar " +
        s"FROM $testTable GROUP BY dept"),
      Row(Row(Row(1)), 2) :: Row(Row(Row(1)), 2) :: Row(Row(Row(1)), 2) :: Nil)

    checkAnswer(
      sql(s"select 1 as a, a + 1 from $testTable group by dept"),
      Row(1, 2) :: Row(1, 2) :: Row(1, 2) :: Nil)

    checkAnswer(
      sql(s"select 1 as a, a, rank() over(partition by 1 order by 1) " +
        s"from $testTable group by dept"),
      Row(1, 1, 1) :: Row(1, 1, 1) :: Row(1, 1, 1) :: Nil)
  }

  test("Lateral alias basics - Window on Project") {
    // non-window expressions as lca, used in non-window expressions
    checkAnswer(
      sql(
        "select name, dept as d, d, rank() over " +
          s"(partition by dept order by salary) as rank from $testTable where dept in (1, 6)"),
      Row("amy", 1, 1, 2) :: Row("cathy", 1, 1, 1) :: Row("jen", 6, 6, 1) :: Nil)
    checkAnswer(
      sql(
        "select name, dept as d, d * 1.0, sum(salary) over " +
          s"(partition by dept order by salary) from $testTable where dept in (1, 6)"),
      Row("amy", 1, 1.0, 19000) :: Row("cathy", 1, 1.0, 9000) :: Row("jen", 6, 6.0, 12000) :: Nil)
    checkAnswer(
      sql("select name, properties.joinYear as jy, jy - 2017, sum(salary) over " +
        s"(partition by dept order by properties.joinYear) from $testTable where dept in (2, 6)"),
      Row("alex", 2017, 0, 12000) :: Row("david", 2019, 2, 22000) ::
        Row("jen", 2018, 1, 12000) :: Nil
    )

    // non-window expressions as lca, used in window expressions
    checkLCAUnsupportedInWindowErrorHelper(
      "select name, dept as d, rank() over " +
        s"(partition by d order by salary) as rank from $testTable where dept in (1, 6)",
      lca = "`d`", windowExprRegex = "\"RANK.*\"")
    checkLCAUnsupportedInWindowErrorHelper(
      "select name, dept as d, d * 1.0, salary as s, sum(salary) over " +
        s"(partition by d order by s) from $testTable where dept in (1, 6)",
      lca = "`d`", windowExprRegex = "\"sum.*\"")
    checkLCAUnsupportedInWindowErrorHelper(
      "select name, dept as d, d * 1.0, salary as s, sum(s) over " +
        s"(partition by d order by s) from $testTable where dept in (1, 6)",
      lca = "`s`", windowExprRegex = "\"sum.*\"")
    checkLCAUnsupportedInWindowErrorHelper(
      "select name, properties.joinYear as jy, min(jy) over " +
        s"(partition by dept order by salary) from $testTable where dept in (2, 6)",
      lca = "`jy`", windowExprRegex = "\"min.*\"")
    checkLCAUnsupportedInWindowErrorHelper(
      "select name, properties.joinYear as jy, sum(salary) over " +
        s"(partition by dept order by jy) from $testTable where dept in (2, 6)",
      lca = "`jy`", windowExprRegex = "\"sum.*\"")
    // this is initially not supported
    checkError(
      exception = intercept[ParseException] {
        sql("select name, dept, 1 as n, rank() over " +
          "(partition by dept order by salary rows between n preceding and current row) as rank " +
          s"from $testTable where dept in (1, 6)")
      },
      condition = "INVALID_SQL_SYNTAX.INVALID_WINDOW_FRAME_BOUND",
      parameters = Map.empty,
      context = ExpectedContext(fragment = "n preceding", start = 87, stop = 97)
    )

    // window expressions as lca, used in non-window expressions
    checkAnswer(
      sql(
        "select name, dept, rank() over (partition by dept order by salary) as rank, rank " +
          s"from $testTable where dept in (2, 6)"),
      Row("alex", 2, 2, 2) :: Row("david", 2, 1, 1) :: Row("jen", 6, 1, 1) :: Nil)
    checkAnswer(
      sql(
        "select name, dept, rank() over (partition by dept order by salary) as rank, rank * 1.0 " +
          s"from $testTable where dept in (2, 6)"),
      Row("alex", 2, 2, 2.0) :: Row("david", 2, 1, 1.0) :: Row("jen", 6, 1, 1.0) :: Nil)

    // window expressions as lca, used in window expressions
    checkLCAUnsupportedInWindowErrorHelper(
      "select name, dept, rank() over (partition by dept order by salary) as rank, " +
        "rank() over (partition by dept order by rank DESC) as new_rank " +
        s"from $testTable",
      lca = "`rank`", windowExprRegex = "\"RANK.*\"")
    checkLCAUnsupportedInWindowErrorHelper(
      "select name, dept, rank() over (partition by dept order by salary) as rank, " +
        "rank() over (partition by rank order by salary) as new_rank " +
        s"from $testTable",
      lca = "`rank`", windowExprRegex = "\"RANK.*\"")
    checkLCAUnsupportedInWindowErrorHelper(
      "select name, dept, rank() over (partition by dept order by salary) as rank, " +
        "sum(rank) over (partition by dept order by rank) as new_rank " +
        s"from $testTable",
      lca = "`rank`", windowExprRegex = "\"sum.*\"")

    // all together
    checkLCAUnsupportedInWindowErrorHelper(
      "select name as n, n, dept as d, d * 1.5 as new_d, properties.joinYear as jy, " +
        "rank() over (partition by new_d order by salary) as rank, " +
        "rank + 1.0, " +
        "min(salary) over (partition by rank order by new_d) as min, " +
        "sum(rank) over (partition by min order by n) as sum, " +
        "min(jy - 2017) over (partition by rank order by dept) " +
        s"from $testTable",
      lca = "`new_d`", windowExprRegex = "\"RANK.*\"")
  }

  test("Lateral alias basics - Window on Aggregate") {
    // TODO(anchovyu): When having is supported, re-enable the tests
    // Also not that Aggregate + Window + Sort originally doesn't work, for example,
    //  select dept, sum(sum(salary)) over (partition by dept order by sum(salary)) as sum_sum
    //  from $testTable group by dept order by sum(bonus)
    //  this query without LCA doesn't analyze
    Seq("", "where properties.joinYear > 2015").foreach { whereSeg =>
      Seq("" /* , "having dept < 10", "having sum(bonus) < 3000" */ ).foreach { havingSeg =>
        // non-window expressions as lca, used in non-window expressions
        checkAnswer( // literal as lca
          sql(
            "select 1 as n, n as n1, n1 * 1.5, dept, " +
            "sum(sum(salary)) over (partition by dept order by sum(salary)) as sum_sum " +
            s"from $testTable $whereSeg group by dept $havingSeg"
          ),
          Row(1, 1, 1.5, 1, 19000) :: Row(1, 1, 1.5, 2, 22000) :: Row(1, 1, 1.5, 6, 12000) :: Nil
        )
        checkAnswer( // group by expression as lca
          sql(
            "select dept as d, d, " +
            "rank() over (partition by dept order by avg(salary)) as rank " +
            s"from $testTable $whereSeg group by dept $havingSeg"
          ),
          Row(1, 1, 1) :: Row(2, 2, 1) :: Row(6, 6, 1) :: Nil
        )
        checkAnswer( // aggregate expression as lca
          sql(
            "select dept, sum(bonus) as s, s + sum(salary),  " +
            "rank() over (partition by dept order by avg(salary)) as rank " +
            s"from $testTable $whereSeg group by dept $havingSeg"
          ),
          Row(1, 2200, 21200, 1) :: Row(2, 2500, 24500, 1) :: Row(6, 1200, 13200, 1) :: Nil
        )
        checkAnswer( // struct field as lca
          sql(
            "select dept as d, d, d * 1.5, d as d1, d1, properties.joinYear as jy, jy - 2017, " +
            "sum(avg(bonus)) over (partition by properties.joinYear order by dept) as sum_avg " +
            s"from $testTable $whereSeg group by dept, properties.joinYear $havingSeg"
          ),
          Row(1, 1, 1.5, 1, 1, 2019, 2, 1000) :: Row(1, 1, 1.5, 1, 1, 2020, 3, 1200) ::
          Row(2, 2, 3, 2, 2, 2017, 0, 1200) :: Row(2, 2, 3, 2, 2, 2019, 2, 2300) ::
          Row(6, 6, 9, 6, 6, 2018, 1, 1200) :: Nil
        )

        // non-window expressions as lca, used in window expression
        checkLCAUnsupportedInWindowErrorHelper(
          "select dept as d, rank() over (partition by d order by avg(salary)) as rank " +
            s"from $testTable $whereSeg group by dept $havingSeg",
          lca = "`d`", windowExprRegex = "\"RANK.*\"")
        checkLCAUnsupportedInWindowErrorHelper(
          "select dept as d, sum(salary) as s, avg(s) over (partition by d order by s) " +
            s"from $testTable $whereSeg group by dept $havingSeg",
          lca = "`s`", windowExprRegex = "\"avg.*\"")
        checkLCAUnsupportedInWindowErrorHelper(
          "select dept as d, sum(salary) as s, avg(s) over (partition by s order by d) " +
            s"from $testTable $whereSeg group by dept $havingSeg",
          lca = "`s`", windowExprRegex = "\"avg.*\"")
        checkLCAUnsupportedInWindowErrorHelper(
          "select dept as d, properties.joinYear as jy, avg(bonus) as a, " +
            "sum(a) over (partition by jy order by d) " +
            s"from $testTable $whereSeg group by dept, properties.joinYear $havingSeg",
          lca = "`a`", windowExprRegex = "\"sum.*\"")
        checkLCAUnsupportedInWindowErrorHelper(
          "select dept as d, properties.joinYear as jy, avg(bonus) as a, " +
            "sum(a) over (partition by a order by jy) " +
            s"from $testTable $whereSeg group by dept, properties.joinYear $havingSeg",
          lca = "`a`", windowExprRegex = "\"sum.*\"")

        // window expressions as lca, used in window expression
        checkLCAUnsupportedInWindowErrorHelper(
          "select dept, properties.joinYear, " +
            "sum(avg(bonus)) over (partition by properties.joinYear order by dept) as sum_avg, " +
            "sum(sum_avg) over (partition by dept order by sum_avg) " +
            s"from $testTable $whereSeg group by dept, properties.joinYear $havingSeg",
          lca = "`sum_avg`", windowExprRegex = "\"sum.*\"")
        checkLCAUnsupportedInWindowErrorHelper(
          "select dept, properties.joinYear, " +
            "sum(avg(bonus)) over (partition by properties.joinYear order by dept) as sum_avg, " +
            "min(properties.joinYear) over (partition by sum_avg order by dept) " +
            s"from $testTable $whereSeg group by dept, properties.joinYear $havingSeg",
          lca = "`sum_avg`", windowExprRegex = "\"min.*\"")

        // window expression as lca, used in non-window expression
        checkAnswer(
          sql(
            "select dept, properties.joinYear, " +
            "sum(avg(bonus)) over (partition by properties.joinYear order by dept) as sum_avg, " +
            "sum_avg * 1.0 as sum_avg1, sum_avg1 + dept " +
            s"from $testTable $whereSeg group by dept, properties.joinYear $havingSeg"
          ),
          Row(1, 2019, 1000, 1000, 1001) :: Row(1, 2020, 1200, 1200, 1201) ::
          Row(2, 2017, 1200, 1200, 1202) :: Row(2, 2019, 2300, 2300, 2302) ::
          Row(6, 2018, 1200, 1200, 1206) :: Nil
        )
      }
    }
  }

  test("Lateral alias basics - Window on Aggregate with Having") {
    // TODO(anchovyu): Remove this tese case and re-enable the "Window on Aggregate" when having
    //  is supported
    Seq( "having dept < 10", "having sum(bonus) < 3000").foreach { havingSuffix =>
      Seq(
        "select 1 as n, n as n1, n1 * 1.5, dept, " +
          "sum(sum(salary)) over (partition by dept order by sum(salary)) as sum_sum " +
          s"from $testTable group by dept $havingSuffix",
        "select dept as d, d, " +
          "rank() over (partition by dept order by avg(salary)) as rank " +
          s"from $testTable group by dept $havingSuffix",
        "select dept, sum(bonus) as s, s + sum(salary),  " +
          "rank() over (partition by dept order by avg(salary)) as rank " +
          s"from $testTable group by dept $havingSuffix",
        "select dept as d, d, d * 1.5, d as d1, d1, properties.joinYear as jy, jy - 2017, " +
          "sum(avg(bonus)) over (partition by properties.joinYear order by dept) as sum_avg " +
          s"from $testTable group by dept, properties.joinYear $havingSuffix",
        "select dept, properties.joinYear, " +
          "sum(avg(bonus)) over (partition by properties.joinYear order by dept) as sum_avg, " +
          "sum_avg * 1.0 as sum_avg1, sum_avg1 + dept " +
          s"from $testTable group by dept, properties.joinYear $havingSuffix"
      ).foreach { query =>
        assert(intercept[AnalysisException](sql(query)).getCondition ==
          "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_WITH_WINDOW_AND_HAVING")
      }
    }
  }

  test("Lateral alias basics - Window negative tests") {
    // use aggregate function in project queries
    checkSameError(
      s"select dept as d, dept, rank() over (partition by dept order by avg(salary)) " +
        s"from $testTable",
      s"select dept as d, d,    rank() over (partition by dept order by avg(salary)) " +
        s"from $testTable",
      condition = "MISSING_GROUP_BY",
      errorParams = Map.empty
    )
    checkSameError(
      "select salary as s, salary, sum(sum(salary)) over (partition by dept order by salary) " +
        s"from $testTable",
      "select salary as s, s,      sum(sum(salary)) over (partition by dept order by salary) " +
        s"from $testTable",
      condition = "MISSING_GROUP_BY",
      errorParams = Map.empty
    )

    // non group by or non aggregate function in Aggregate queries negative cases are covered in
    // "Aggregate expressions not eligible to lift up, throws same error as inline".
  }

  test("Still resolves when Aggregate with LCA is not the direct child of Having") {
    // Previously there was a limitation of lca that it can't resolve the query when it satisfies
    // all the following criteria:
    //  1) the main (outer) query has having clause
    //  2) there is a window expression in the query
    //  3) in the same SELECT list as the window expression in 2), there is an lca
    // Though [UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_WITH_WINDOW_AND_HAVING] is
    // still not supported, after SPARK-44714, a lot other limitations are
    // lifted because it allows to resolve LCA when the query has UnresolvedHaving but its direct
    // child does not contain an LCA.
    // Testcases in this test focus on this change regarding enablement of resolution.

    // CTE definition contains window and LCA; outer query contains having
    checkAnswer(
      sql(
        s"""
           |with w as (
           |  select name, dept, salary, rank() over (partition by dept order by salary) as r, r
           |  from $testTable
           |)
           |select dept
           |from w
           |group by dept
           |having max(salary) > 10000
           |""".stripMargin),
      Row(2) :: Row(6) :: Nil
    )
    checkAnswer(
      sql(
        s"""
           |with w as (
           |  select name, dept, salary, rank() over (partition by dept order by salary) as r, r
           |  from $testTable
           |)
           |select dept as d, d
           |from w
           |group by dept
           |having max(salary) > 10000
           |""".stripMargin),
      Row(2, 2) :: Row(6, 6) :: Nil
    )
    checkAnswer(
      sql(
        s"""
           |with w as (
           |  select name, dept, salary, rank() over (partition by dept order by salary) as r, r
           |  from $testTable
           |)
           |select dept as d
           |from w
           |group by dept
           |having d = 2
           |""".stripMargin),
      Row(2) :: Nil
    )

    // inner subquery contains window and LCA; outer query contains having
    checkAnswer(
      sql(
        s"""
          |SELECT
          |  dept
          |FROM
          |   (
          |    select
          |      name, dept, salary, rank() over (partition by dept order by salary) as r,
          |      1 as a, a + 1 as e
          |    FROM
          |      $testTable
          |  ) AS inner_t
          |GROUP BY
          |  dept
          |HAVING max(salary) > 10000
          |""".stripMargin),
      Row(2) :: Row(6) :: Nil
    )
    checkAnswer(
      sql(
        s"""
           |SELECT
           |  dept as d, d
           |FROM
           |   (
           |    select
           |      name, dept, salary, rank() over (partition by dept order by salary) as r,
           |      1 as a, a + 1 as e
           |    FROM
           |      $testTable
           |  ) AS inner_t
           |GROUP BY
           |  dept
           |HAVING max(salary) > 10000
           |""".stripMargin),
      Row(2, 2) :: Row(6, 6) :: Nil
    )
    checkAnswer(
      sql(
        s"""
           |SELECT
           |  dept as d
           |FROM
           |   (
           |    select
           |      name, dept, salary, rank() over (partition by dept order by salary) as r,
           |      1 as a, a + 1 as e
           |    FROM
           |      $testTable
           |  ) AS inner_t
           |GROUP BY
           |  dept
           |HAVING d = 2
           |""".stripMargin),
      Row(2) :: Nil
    )
  }

  test("LCA internal error should have lower priority") {
    // in this query, the 'order by Freq DESC' error should be the top error surfaced to users
    checkError(
      exception = intercept[AnalysisException] {
        sql(
          """
            |WITH group_counts AS (
            |  SELECT id, count(*) as Freq, CASE WHEN Freq <= 10 THEN "1" ELSE "2" END AS Group
            |  FROM values (123) as data(id)
            |  GROUP BY id
            |)
            |SELECT Group, count(*) * 100.0 / (select count(*) from group_counts) AS Percentage
            |FROM group_counts
            |Group BY Group
            |ORDER BY Freq DESC;
            |""".stripMargin
        )
      },
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = "42703",
      parameters = Map(
        "objectName" -> "`Freq`",
        "proposal" -> "`Percentage`, `group_counts`.`Group`"
      ),
      context = ExpectedContext(
        fragment = "Freq",
        start = 280,
        stop = 283)
    )

    // the states are cleared - a subsequent correct query should succeed
    sql("select 1 as a, a").queryExecution.assertAnalyzed()
  }

  test("LateralColumnAlias with Generate") {
    checkAnswer(
      sql("WITH cte AS (SELECT EXPLODE(ARRAY(1, 2, 3)) AS c1, c1) SELECT * FROM cte"),
      Row(1, 1) :: Row(2, 2) :: Row(3, 3) :: Nil
    )
    checkAnswer(
      sql(
        s"""
           |SELECT
           |  explode(split(name , ',')) AS new_name,
           |  new_name like 'a%'
           |FROM $testTable
           |""".stripMargin),
      Row("alex", true) :: Row("amy", true) :: Row("cathy", false) ::
        Row("david", false) :: Row("jen", false) :: Nil
    )
  }

  testOnAndOff("Lateral column alias as generator input without aggregation") {
    withTempView("events") {
      sql(
        """
          |CREATE TEMPORARY VIEW events AS SELECT * FROM VALUES
          |  (1, 'A,B', '{"items":[{"k":"A"},{"k":"B"}]}'),
          |  (2, 'C', '{"items":[{"k":"C"}]}')
          |  AS t(event_id, tags, payload)
          |""".stripMargin)

      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT event_id, lower(tags) AS tag_text, explode(split(tag_text, ',')) AS tag " +
          "FROM events",
        Row(1, "a,b", "a") :: Row(1, "a,b", "b") :: Row(2, "c", "c") :: Nil)
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT event_id, split(tags, ',') AS tag_list, explode(tag_list) AS tag FROM events",
        Row(1, Seq("A", "B"), "A") :: Row(1, Seq("A", "B"), "B") ::
          Row(2, Seq("C"), "C") :: Nil)
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT split(tags, ',') AS tag_list, posexplode(tag_list) AS (pos, tag) FROM events",
        Row(Seq("A", "B"), 0, "A") :: Row(Seq("A", "B"), 1, "B") ::
          Row(Seq("C"), 0, "C") :: Nil)
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT event_id, CASE WHEN event_id = 1 THEN split(tags, ',') END AS tag_list, " +
          "explode_outer(tag_list) AS tag FROM events",
        Row(1, Seq("A", "B"), "A") :: Row(1, Seq("A", "B"), "B") :: Row(2, null, null) :: Nil)
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT event_id, from_json(payload, 'items ARRAY<STRUCT<k: STRING>>') AS j, " +
          "inline(j.items) FROM events",
        Row(1, Row(Seq(Row("A"), Row("B"))), "A") ::
          Row(1, Row(Seq(Row("A"), Row("B"))), "B") ::
          Row(2, Row(Seq(Row("C"))), "C") :: Nil)
      checkAnswerWhenOnAndExceptionWhenOff(
        "WITH cte AS (SELECT event_id, split(tags, ',') AS tag_list, explode(tag_list) AS tag " +
          "FROM events) SELECT event_id, tag FROM cte",
        Row(1, "A") :: Row(1, "B") :: Row(2, "C") :: Nil)
      // An alias also referenced after the generator reads the same pushed-down value.
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT event_id AS a, a * 10 AS b, explode(array(a, b)) AS v, b + 1 AS c FROM events",
        Row(1, 10, 1, 11) :: Row(1, 10, 10, 11) :: Row(2, 20, 2, 21) :: Row(2, 20, 20, 21) :: Nil)
      // An alias that the generator reads only through another alias is pushed down too.
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT event_id AS a, a * 10 AS b, explode(array(b)) AS v FROM events",
        Row(1, 10, 10) :: Row(2, 20, 20) :: Nil)
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT lower(tags) AS t, split(t, ',') AS l, explode(l) AS tag FROM events",
        Row("a,b", Seq("a", "b"), "a") :: Row("a,b", Seq("a", "b"), "b") ::
          Row("c", Seq("c"), "c") :: Nil)
      // An alias that the generator does not read stays in the SELECT list, also when another
      // item or a later generator reads it.
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT 1 AS a, 2 AS b, explode(array(a)) AS x, b + 1 AS c FROM events",
        Row(1, 2, 1, 3) :: Row(1, 2, 1, 3) :: Nil)
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT split(tags, ',') AS l, upper(tags) AS u, explode(l) AS x, " +
          "explode(array(u)) AS y FROM events",
        Row(Seq("A", "B"), "A,B", "A", "A,B") :: Row(Seq("A", "B"), "A,B", "B", "A,B") ::
          Row(Seq("C"), "C", "C", "C") :: Nil)
      // Two generators, both or only the second one reading a lateral alias.
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT split(tags, ',') AS l, explode(l) AS x, explode(array(size(l))) AS y FROM events",
        Row(Seq("A", "B"), "A", 2) :: Row(Seq("A", "B"), "B", 2) :: Row(Seq("C"), "C", 1) :: Nil)
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT split(tags, ',') AS l, explode(array(0)) AS z, explode(l) AS x FROM events",
        Row(Seq("A", "B"), 0, "A") :: Row(Seq("A", "B"), 0, "B") :: Row(Seq("C"), 0, "C") :: Nil)
      // A nondeterministic alias is evaluated once per input row, so the generator input and the
      // SELECT-list column see the same value.
      checkAnswerWhenOnAndExceptionWhenOff(
        "SELECT count(*), count_if(r = v) FROM " +
          "(SELECT rand() AS r, explode(array(r, r)) AS v FROM range(10))",
        Row(20, 20) :: Nil)
    }
  }

  test("Lateral column alias read by a generator: no reference before the alias") {
    // References that a lateral column alias never satisfies, to an alias defined later in the
    // SELECT list or from a subquery, fail as they do in the SELECT list without the generator.
    Seq(
      "SELECT a, 1 AS a, explode(array(a)) AS col",
      "SELECT a AS z, 1 AS a, explode(array(a)) AS col",
      "SELECT explode(array(a)) AS y, 1 AS a, explode(array(a)) AS x",
      "SELECT transform(array(1L, 2), x -> x + a) AS t, 1 AS a, explode(array(a)) AS col",
      "SELECT (SELECT count(*) FROM range(3) WHERE id = a) AS m, 1 AS a, explode(array(a)) AS col",
      "SELECT 1 AS a, (SELECT count(*) FROM range(3) WHERE id = a) AS m, explode(array(a)) AS col"
    ).foreach { query =>
      val e = intercept[AnalysisException](sql(query))
      assert(e.getCondition.startsWith("UNRESOLVED_COLUMN."), e.getMessage)
      assert(e.messageParameters.get("objectName").contains("`a`"), e.getMessage)
    }
    // The columns that hold the aliases below the generator are never proposed.
    val e = intercept[AnalysisException](sql("SELECT a AS z, 1 AS a, explode(array(a)) AS col"))
    assert(e.getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION", e.getMessage)
    assert(e.messageParameters.get("proposal").contains("`col`"), e.getMessage)
    // A lambda function after the alias reads it, and a lambda function before the alias reads its
    // own parameter, also when the higher-order function that takes the lambda reads the
    // generator output.
    checkAnswer(
      sql("SELECT 1 AS a, explode(array(array(a))) AS arr, transform(arr, x -> x + a) AS t"),
      Row(1, Seq(1), Seq(2)))
    checkAnswer(
      sql("SELECT transform(array(10), a -> a + 1) AS t, 1 AS a, explode(array(a)) AS col"),
      Row(Seq(11), 1, 1))
    checkAnswer(
      sql("SELECT transform(x, a -> a + 1) AS t, 1 AS a, explode(array(array(a))) AS x"),
      Row(Seq(2), 1, Seq(1)))
    // A subquery reads its own columns.
    checkAnswer(
      sql("SELECT 1 AS id, (SELECT max(id) FROM range(3)) AS m, explode(array(id)) AS col"),
      Row(1, 2L, 1))
  }

  test("Lateral column alias read by a generator: references resolved after the generator") {
    // A reference that resolves only once the generator is extracted, from an IDENTIFIER clause
    // whose argument needs a cast or from the body of a lambda function passed to a higher-order
    // function that reads the generator output, resolves as in the SELECT list without the
    // generator.
    val identifierBefore =
      "SELECT IDENTIFIER(substr('ab', 1Y, 1Y)) AS z, 1 AS a, explode(array(a)) AS col"
    val e = intercept[AnalysisException](sql(identifierBefore))
    assert(e.getCondition.startsWith("UNRESOLVED_COLUMN."), e.getMessage)
    assert(e.messageParameters.get("objectName").contains("`a`"), e.getMessage)
    withSessionVariable("a") {
      sql("DECLARE VARIABLE a INT DEFAULT 5")
      checkAnswer(sql(identifierBefore), Row(5, 1, 1))
      checkAnswer(
        sql("SELECT transform(x, y -> y + a) AS t, 1 AS a, explode(array(array(a))) AS x"),
        Row(Seq(6), 1, Seq(1)))
    }
    // A name that no column below the generator has resolves as in the SELECT list without the
    // generator.
    withSessionVariable("_lca_a") {
      sql("DECLARE VARIABLE _lca_a INT DEFAULT 5")
      checkAnswer(
        sql("SELECT transform(x, y -> y + _lca_a) AS t, 1 AS a, explode(array(array(a))) AS x"),
        Row(Seq(6), 1, Seq(1)))
    }
    Seq(
      "SELECT _lca_a AS z, 1 AS a, explode(array(a)) AS col",
      "SELECT 1 AS a, explode(array(a)) AS col ORDER BY _lca_a"
    ).foreach { query =>
      val unresolved = intercept[AnalysisException](sql(query))
      assert(unresolved.getCondition.startsWith("UNRESOLVED_COLUMN."), unresolved.getMessage)
      assert(unresolved.messageParameters.get("objectName").contains("`_lca_a`"),
        unresolved.getMessage)
    }
    checkAnswer(sql("SELECT 1 AS a, explode(array(a)) AS _lca_a, _lca_a + 1 AS b"), Row(1, 1, 2))
    // Such a reference to two preceding aliases with the same name is ambiguous.
    checkDuplicatedAliasErrorHelper(
      "SELECT 1 AS a, explode(array(array(a))) AS arr, 2 AS a, transform(arr, x -> x + a) AS t",
      Map("name" -> "`a`", "n" -> "2"))
    checkDuplicatedAliasErrorHelper(
      "SELECT 1 AS a, explode(array(a)) AS x, 2 AS a, IDENTIFIER(substr('ab', 1Y, 1Y)) AS z",
      Map("name" -> "`a`", "n" -> "2"))
  }

  test("Lateral column alias read by a generator: SELECT items without an alias") {
    import org.apache.spark.sql.functions.{array, col, explode, lit}
    // A bare reference to the generator output, or to a misspelled column, resolves or fails as in
    // the query with the alias written out.
    checkAnswer(sql("SELECT 1 AS a, explode(array(a)) AS col, col"), Row(1, 1, 1))
    checkAnswer(
      sql("SELECT id, array(id) AS arr, explode(arr) AS x, x FROM VALUES (1), (2) AS t(id)"),
      Row(1, Seq(1), 1, 1) :: Row(2, Seq(2), 2, 2) :: Nil)
    checkAnswer(
      spark.range(1).select(lit(1).as("a"), explode(array(col("a"))).as("x"), col("x")),
      Row(1, 1, 1))
    // A reference to an alias that the generator reads is named as written and is the alias's own
    // column, as in the SELECT list without the generator, and an item named after the generator
    // is extracted is named from the reference as written. The alias spelled `A` matches the
    // references `a` only with case-insensitive name resolution.
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      Seq("a", "A").foreach { alias =>
        val reread = sql(s"SELECT 1 AS $alias, explode(array(a)) AS col, a")
        checkAnswer(reread, Row(1, 1, 1))
        assert(reread.columns.toSeq == Seq(alias, "col", "a"))
        val rereadByDataFrame =
          spark.range(1).select(lit(1).as(alias), explode(array(col("a"))).as("x"), col("a"))
        checkAnswer(rereadByDataFrame, Row(1, 1, 1))
        assert(rereadByDataFrame.columns.toSeq == Seq(alias, "x", "a"))
        val named =
          sql(s"SELECT 1 AS $alias, explode(array(a)) AS col, transform(array(a), y -> y)")
        checkAnswer(named, Row(1, 1, Seq(1)))
        assert(named.columns.last ==
          "transform(array(a), lambdafunction(namedlambdavariable(), namedlambdavariable()))")
      }
    }
    // Later references to such an item resolve to it, and it reads the value that the generator
    // reads, also for a nondeterministic alias.
    checkAnswer(sql("SELECT 1 AS a, explode(array(a)) AS col, a ORDER BY a"), Row(1, 1, 1))
    checkAnswer(sql("SELECT a FROM (SELECT 1 AS a, explode(array(a)) AS col, a)"), Row(1))
    checkAnswer(
      sql("SELECT id, count(*) OVER () AS cnt, explode(array(cnt)) AS col, cnt " +
        "FROM VALUES (1), (2) AS t(id) QUALIFY cnt > 1"),
      Row(1, 2, 2, 2) :: Row(2, 2, 2, 2) :: Nil)
    checkAnswer(
      sql("SELECT count(*), count_if(r = v) FROM " +
        "(SELECT rand() AS r, explode(array(r, r)) AS v, r FROM range(10))"),
      Row(20, 20))
    Seq(
      "SELECT 1 AS a, explode(array(a)) AS col, bogus" -> "`bogus`",
      "SELECT id, array(id) AS arr, explode(arr) AS x, idd FROM VALUES (1), (2) AS t(id)" -> "`idd`"
    ).foreach { case (query, column) =>
      val e = intercept[AnalysisException](sql(query))
      assert(e.getCondition.startsWith("UNRESOLVED_COLUMN."), e.getMessage)
      assert(e.messageParameters.get("objectName").contains(column), e.getMessage)
    }
  }

  test("Lateral column alias read by a generator: alias that the generator may not evaluate") {
    import org.apache.spark.SparkArithmeticException
    // The alias `r` fails for the input row id = 1 with ANSI mode. A generator that is not outer
    // and reads it only where it does not evaluate it for that row, which it expands to no row,
    // returns the rows of the query with the alias written out, in which nothing fails.
    val from = "FROM VALUES (1), (2) AS t(id)"
    val r = "10 / (id - 1)"
    def query(generator: String): String = s"SELECT id, $r AS r, $generator AS x $from"
    Seq("true", "false").foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled) {
        Seq(
          // An untaken CASE WHEN branch, the right operand of AND, an IN list after a matching
          // value and the lambda function of a higher-order function over an empty array.
          "explode(CASE WHEN id > 1 THEN array(%s) END)" -> Row(2, 10.0, 10.0),
          "explode(IF(id > 1 AND %s > 0, array(id), array()))" -> Row(2, 10.0, 2),
          "explode(IF(id IN (1, %s), array(), array(id)))" -> Row(2, 10.0, 2),
          "explode(transform(IF(id > 1, array(id), array()), y -> y + %s))" -> Row(2, 10.0, 12.0)
        ).foreach { case (generator, expected) =>
          checkAnswer(sql(query(generator.format("r"))), expected)
          checkAnswer(sql(query(generator.format("r"))), sql(query(generator.format(r))))
        }
        // An alias that the generator reads where it always evaluates it, here the CASE WHEN
        // condition, is evaluated below the generator, and the alias read in the branch reads it.
        checkAnswer(
          sql(s"SELECT id, id - 1 AS d, 10 / d AS r, explode(CASE WHEN d > 0 THEN array(r) END) " +
            s"AS x $from"),
          Row(2, 1, 10.0, 10.0))
        // Another item that reads the alias reads it as in the query with the alias written out.
        checkAnswer(
          sql(s"SELECT id, $r AS r, explode(CASE WHEN id > 1 THEN array(r) END) AS x, " +
            s"r + 1 AS s $from"),
          Row(2, 10.0, 10.0, 11.0))
        // A cast guarded by the generator argument.
        checkAnswer(
          sql("SELECT s, CAST(s AS INT) AS n, explode(IF(s RLIKE '^[0-9]+$', sequence(1, n), " +
            "array())) AS i FROM VALUES ('2'), ('x') AS t(s)"),
          Row("2", 2, 1) :: Row("2", 2, 2) :: Nil)
      }
    }
    // An outer generator outputs a row for every input row, on which the SELECT list evaluates the
    // alias, so the query fails, or returns rows, as the query with the alias written out does.
    val outerGenerator = "explode_outer(CASE WHEN id > 1 THEN array(%s) END)"
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      Seq(outerGenerator.format("r"), outerGenerator.format(r)).foreach { generator =>
        val e = intercept[SparkArithmeticException](sql(query(generator)).collect())
        assert(e.getCondition == "DIVIDE_BY_ZERO", e.getMessage)
      }
    }
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      checkAnswer(
        sql(query(outerGenerator.format("r"))),
        Row(1, null, null) :: Row(2, 10.0, 10.0) :: Nil)
    }
    // A nondeterministic alias read only in a branch is evaluated once per input row below the
    // generator, so the generator and the SELECT list see the same value, also when the generator
    // reads it twice and outputs two rows for each input row it reads it for.
    checkAnswer(
      sql("SELECT count(*), count_if(r = x) FROM (SELECT id, rand() AS r, " +
        "explode(IF(id % 2 = 0, array(r, r), array())) AS x FROM range(10))"),
      Row(10, 10))
  }

  test("Lateral column alias read by a generator: window function and another generator") {
    import org.apache.spark.sql.functions.{array, col, count, explode, lit}
    // The window function is evaluated below the generator that reads it, so whether it saw the
    // rows of another generator in the SELECT list would depend on which one is extracted first.
    val from = "FROM VALUES (1), (2) AS t(id)"
    def checkWindowAliasError(query: String, lca: String, generatorExpr: String): Unit = {
      checkError(
        exception = intercept[AnalysisException](sql(query)),
        condition =
          "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GENERATOR_WITH_WINDOW_AND_ANOTHER_GENERATOR",
        sqlState = "0A000",
        parameters = Map("lca" -> lca, "generatorExpr" -> generatorExpr))
    }
    Seq(
      s"SELECT count(*) OVER () AS c, explode(array(c)) AS x, explode(array(1L, 2L)) AS z $from",
      s"SELECT count(*) OVER () AS c, explode(array(c)) AS x, explode(array(1L, 2)) AS z $from",
      s"SELECT count(*) OVER () AS c, explode(array(1L, 2L)) AS z, explode(array(c)) AS x $from",
      s"SELECT count(*) OVER () AS c, explode(array(c)) AS x, explode(array(x)) AS z $from",
      // The generator extracted first reads another lateral column alias.
      s"SELECT 1 AS a, count(*) OVER () AS c, explode(array(a, a)) AS x, explode(array(c)) AS y " +
        from
    ).foreach(checkWindowAliasError(_, "`c`", "\"explode(array(c))\""))
    // The error names only the aliases with a window function, also when the generator reads them
    // through another alias or a struct field.
    checkWindowAliasError(
      s"SELECT 1 AS a, count(*) OVER () AS c, explode(array(a, c)) AS x, " +
        s"explode(array(1, 2)) AS y $from",
      "`c`", "\"explode(array(a, c))\"")
    checkWindowAliasError(
      s"SELECT count(*) OVER () AS c, c + 1 AS d, explode(array(d)) AS x, " +
        s"explode(array(1L, 2L)) AS z $from",
      "`c`", "\"explode(array(d))\"")
    checkWindowAliasError(
      s"SELECT named_struct('f', count(*) OVER ()) AS w, explode(array(w.f)) AS x, " +
        s"explode(array(1, 2)) AS y $from",
      "`w`", "\"explode(array(w.f))\"")
    // Several such aliases are listed in the order of the SELECT list.
    checkWindowAliasError(
      s"SELECT count(*) OVER () AS c, sum(id) OVER () AS s, explode(array(s, c)) AS x, " +
        s"explode(array(1, 2)) AS y $from",
      "`c`, `s`", "\"explode(array(s, c))\"")
    // Also when the generator extracted first reads a hidden column of a USING join or a
    // metadata column.
    checkWindowAliasError(
      "SELECT count(*) OVER () AS c, explode(array(t1.c1, t2.c1)) AS z, " +
        "explode(array(c, c)) AS x FROM (VALUES (1), (2)) AS t1(c1) " +
        "FULL OUTER JOIN (VALUES (2), (3)) AS t2(c1) USING (c1)",
      "`c`", "\"explode(array(c, c))\"")
    withTable("files") {
      spark.range(3).write.format("parquet").saveAsTable("files")
      checkWindowAliasError(
        "SELECT count(*) OVER () AS c, explode(array(_metadata.file_size, 0L)) AS z, " +
          "explode(array(c, c)) AS x FROM files",
        "`c`", "\"explode(array(c, c))\"")
    }
    // With one generator in the SELECT list, the window function sees the input rows, also when
    // they come from a generator in FROM.
    checkAnswer(
      sql(s"SELECT count(*) OVER () AS c, explode(array(c)) AS x $from"),
      Row(2, 2) :: Row(2, 2) :: Nil)
    Seq("explode(array(1, 2))", "UNNEST(array(1, 2))").foreach { generatorInFrom =>
      checkAnswer(
        sql(s"SELECT count(*) OVER () AS c, explode(array(c)) AS x FROM $generatorInFrom"),
        Row(2, 2) :: Row(2, 2) :: Nil)
    }
    checkAnswer(
      sql(s"SELECT count(*) OVER () AS c, explode(array(c)) AS x $from " +
        "LATERAL VIEW explode(array(1, 2)) lv AS w"),
      Seq.fill(4)(Row(4, 4)))
    checkAnswer(
      sql("SELECT count(*) OVER () AS c, explode(array(c)) AS x " +
        "FROM (SELECT explode(array(1, 2)) AS v) AS u"),
      Row(2, 2) :: Row(2, 2) :: Nil)
    checkAnswer(
      spark.range(2).select(explode(array(lit(1), lit(2))).as("v"))
        .select(count(lit(1)).over().as("c"), explode(array(col("c"))).as("x")),
      Seq.fill(4)(Row(4, 4)))
    // A window function in a subquery sees the rows of the subquery.
    checkAnswer(
      sql("SELECT (SELECT max(id) OVER () FROM range(3) LIMIT 1) AS m, explode(array(m)) AS x, " +
        "explode(array(1, 2)) AS y"),
      Row(2, 2, 1) :: Row(2, 2, 2) :: Nil)
  }

  test("Lateral column alias read by a generator: window function and another window function") {
    // The window function that the generator reads is evaluated below the generator, over the
    // input rows, and another window function of the SELECT list would be evaluated above it, over
    // the generated rows, so identical window functions would return different values.
    val from = "FROM VALUES (1), (2) AS t(id)"
    def checkWindowAliasError(query: String, lca: String, generatorExpr: String): Unit = {
      checkError(
        exception = intercept[AnalysisException](sql(query)),
        condition = "UNSUPPORTED_FEATURE." +
          "LATERAL_COLUMN_ALIAS_IN_GENERATOR_WITH_WINDOW_AND_ANOTHER_WINDOW_FUNCTION",
        sqlState = "0A000",
        parameters = Map("lca" -> lca, "generatorExpr" -> generatorExpr))
    }
    // The other window function before or after the alias, with or without an alias of its own,
    // and within another expression.
    Seq(
      s"SELECT count(*) OVER () AS c1, explode(array(c1, c1)) AS x, count(*) OVER () AS c2 $from",
      s"SELECT sum(id) OVER () AS s, count(*) OVER () AS c1, explode(array(c1, c1)) AS x $from",
      s"SELECT count(*) OVER () AS c1, explode(array(c1, c1)) AS x, rank() OVER (ORDER BY id) " +
        from,
      s"SELECT count(*) OVER () AS c1, explode(array(c1, c1)) AS x, 1 + sum(id) OVER () AS s " +
        from
    ).foreach(checkWindowAliasError(_, "`c1`", "\"explode(array(c1, c1))\""))
    // Also when the generator reads the window function through another alias.
    checkWindowAliasError(
      s"SELECT count(*) OVER () AS c, c + 1 AS d, explode(array(d)) AS x, sum(id) OVER () AS s " +
        from,
      "`c`", "\"explode(array(d))\"")
    // A window function in a scalar subquery sees the rows of the subquery, and one in QUALIFY the
    // rows that the SELECT list outputs.
    checkAnswer(
      sql(s"SELECT count(*) OVER () AS c, explode(array(c)) AS x, " +
        s"(SELECT max(id) OVER () FROM range(3) LIMIT 1) AS m $from"),
      Row(2, 2, 2) :: Row(2, 2, 2) :: Nil)
    checkAnswer(
      sql(s"SELECT id, count(*) OVER () AS c, explode(array(c, c)) AS x $from " +
        "QUALIFY sum(id) OVER () = 6"),
      Seq.fill(2)(Row(1, 2, 2)) ++ Seq.fill(2)(Row(2, 2, 2)))
  }

  test("Lateral column alias read by a generator: window function read in a subquery") {
    // The column of a window function alias that a generator reads does not hold the window mark,
    // so an enclosing SELECT list over such a subquery or CTE extracts its own generator.
    val inner = "SELECT count(*) OVER () AS c, explode(array(c)) AS x FROM VALUES (1), (2) AS t(id)"
    Seq(
      s"SELECT c, explode(array(x)) AS y FROM ($inner)",
      s"WITH s AS ($inner) SELECT c, explode(array(x)) AS y FROM s"
    ).foreach { query =>
      checkAnswer(sql(query), Row(2, 2) :: Row(2, 2) :: Nil)
    }
  }

  test("Lateral column alias read by a generator: window function check when a rule rebuilds " +
    "the SELECT list") {
    import org.apache.spark.sql.catalyst.QueryPlanningTracker
    import org.apache.spark.sql.catalyst.analysis.Analyzer
    import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
    import org.apache.spark.sql.catalyst.rules.Rule
    // A rule that builds the SELECT list's Project anew from its project list and child, outside
    // a tree transform that copies tags, keeps none of the old node's tags. The check still knows
    // which generators were extracted from the SELECT list before.
    object RebuildRootProject extends Rule[LogicalPlan] {
      override def apply(plan: LogicalPlan): LogicalPlan = plan match {
        case p: Project => Project(p.projectList, p.child)
        case other => other
      }
    }
    val analyzer = new Analyzer(spark.sessionState.catalogManager) {
      override val extendedResolutionRules: Seq[Rule[LogicalPlan]] = Seq(RebuildRootProject)
    }
    val from = "FROM VALUES (1), (2) AS t(id)"
    Seq(
      s"SELECT count(*) OVER () AS c, explode(array(1L, 2L)) AS z, explode(array(c)) AS x $from",
      s"SELECT count(*) OVER () AS c, explode(array(c)) AS x, explode(array(x)) AS z $from"
    ).foreach { query =>
      checkError(
        exception = intercept[AnalysisException] {
          analyzer.executeAndCheck(
            spark.sessionState.sqlParser.parsePlan(query), new QueryPlanningTracker)
        },
        condition =
          "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GENERATOR_WITH_WINDOW_AND_ANOTHER_GENERATOR",
        sqlState = "0A000",
        parameters = Map("lca" -> "`c`", "generatorExpr" -> "\"explode(array(c))\""))
    }
  }

  test("Lateral column alias read by a generator: correlated subqueries") {
    withTempView("t") {
      sql("CREATE TEMPORARY VIEW t AS SELECT * FROM VALUES (1), (2) AS t(c)")
      // A generator that reads a lateral column alias and an outer reference returns the rows of
      // the query with the alias written out.
      Seq(
        "SELECT * FROM t, LATERAL (SELECT 10 AS k, explode(array(k, t.c)) AS x)" ->
          (Row(1, 10, 10) :: Row(1, 10, 1) :: Row(2, 10, 10) :: Row(2, 10, 2) :: Nil),
        "SELECT c, (SELECT max(x) FROM (SELECT 10 AS k, explode(array(k, t.c)) AS x)) AS m " +
          "FROM t" -> (Row(1, 10) :: Row(2, 10) :: Nil),
        "SELECT * FROM t WHERE EXISTS (SELECT 10 AS k, explode(array(k, t.c)) AS x)" ->
          (Row(1) :: Row(2) :: Nil),
        "SELECT * FROM t WHERE c IN " +
          "(SELECT x FROM (SELECT 10 AS k, explode(array(k, t.c)) AS x))" ->
          (Row(1) :: Row(2) :: Nil)
      ).foreach { case (query, expected) =>
        checkAnswer(sql(query), expected)
        checkAnswer(sql(query.replace("array(k, t.c)", "array(10, t.c)")), expected)
      }
      // An outer reference in the alias, and a generator over a table.
      checkAnswer(
        sql("SELECT * FROM t, LATERAL (SELECT t.c AS k, explode(array(k, 10)) AS x)"),
        Row(1, 1, 1) :: Row(1, 1, 10) :: Row(2, 2, 2) :: Row(2, 2, 10) :: Nil)
      checkAnswer(
        sql("SELECT * FROM t, LATERAL " +
          "(SELECT id AS k, explode(array(k, t.c)) AS x FROM range(2))"),
        Row(1, 0, 0) :: Row(1, 0, 1) :: Row(1, 1, 1) :: Row(1, 1, 1) ::
          Row(2, 0, 0) :: Row(2, 0, 2) :: Row(2, 1, 1) :: Row(2, 1, 2) :: Nil)
      // A name resolved after the generator is extracted, here in a lambda function that reads
      // its output, matches the column of the subquery and not the outer column that the
      // generator reads.
      checkAnswer(
        sql("SELECT * FROM t, LATERAL (SELECT 10 AS k, explode(array(array(k, t.c))) AS arr, " +
          "transform(arr, y -> y + c) AS z FROM VALUES (99) AS u(c))"),
        Row(1, 10, Seq(10, 1), Seq(109, 100)) :: Row(2, 10, Seq(10, 2), Seq(109, 101)) :: Nil)
    }
  }

  test("Lateral column alias read by a generator: no marks after analysis") {
    import org.apache.spark.sql.catalyst.expressions.AttributeReference
    import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
    import org.apache.spark.sql.catalyst.util.{GENERATOR_EXTRACTED_FROM_SELECT_LIST, HIDDEN_FROM_NAME_LOOKUP, WINDOW_ALIAS_BELOW_GENERATOR}
    import org.apache.spark.sql.types.Metadata
    val markKeys = Seq(
      HIDDEN_FROM_NAME_LOOKUP, WINDOW_ALIAS_BELOW_GENERATOR, GENERATOR_EXTRACTED_FROM_SELECT_LIST)
    def marked(metadata: Metadata): Boolean = markKeys.exists(metadata.contains)
    // The plan, the plans of its subqueries, and the queries that analyzed commands keep outside
    // their children.
    def allPlans(plan: LogicalPlan): Seq[LogicalPlan] = plan +: (plan.children ++
      plan.subqueries ++ plan.innerChildren.collect { case p: LogicalPlan => p }).flatMap(allPlans)
    def checkNoMarks(plan: LogicalPlan): Unit = {
      val marks = allPlans(plan).flatMap(_.expressions).flatMap(_.collect {
        case a: Alias if a.explicitMetadata.exists(marked) ||
            a.nonInheritableMetadataKeys.exists(markKeys.contains) => a
        case a: AttributeReference if marked(a.metadata) => a
      })
      assert(marks.isEmpty, s"Marks left in the analyzed plan:\n$plan")
    }
    def checkAnswerWithoutMarks(query: String, expected: Seq[Row]): Unit = {
      val df = sql(query)
      checkAnswer(df, expected)
      checkNoMarks(df.queryExecution.analyzed)
    }
    // Only the last batch of the analyzer cleans a plan that ResolveUnresolvedHaving resolves.
    val from = "FROM (SELECT 1 AS b, explode(array(b, 2)) AS a)"
    checkAnswerWithoutMarks(
      s"SELECT explode(array(a)) AS col, a $from GROUP BY a HAVING a IS NOT NULL",
      Row(1, 1) :: Row(2, 2) :: Nil)
    checkAnswerWithoutMarks(
      s"SELECT explode(array(a)) AS col, count(*) OVER () AS cnt, a $from GROUP BY a " +
        "HAVING a IS NOT NULL",
      Row(1, 2, 1) :: Row(2, 2, 2) :: Nil)
    checkAnswerWithoutMarks(s"SELECT b, a $from", Row(1, 1) :: Row(1, 2) :: Nil)
    // Window function aliases, extracted with and without a generator that reads them, and an
    // outer reference that a generator reads.
    checkAnswerWithoutMarks(
      "SELECT count(*) OVER () AS c, explode(array(c)) AS x FROM VALUES (1), (2) AS t(id)",
      Row(2, 2) :: Row(2, 2) :: Nil)
    checkAnswerWithoutMarks(
      "SELECT count(*) OVER () AS c, explode(array(1)) AS x FROM VALUES (1), (2) AS t(id)",
      Row(2, 1) :: Row(2, 1) :: Nil)
    checkAnswerWithoutMarks(
      "SELECT * FROM VALUES (1), (2) AS t(c), " +
        "LATERAL (SELECT 10 AS k, explode(array(k, t.c)) AS x)",
      Row(1, 10, 10) :: Row(1, 10, 1) :: Row(2, 10, 10) :: Row(2, 10, 2) :: Nil)
    // Commands whose query HandleSpecialCommand takes out of their children, where the last batch
    // of the analyzer does not reach it.
    withTempView("c", "v") {
      val query = "SELECT 'a,b' AS t, explode(split(t, ',')) AS tag"
      checkNoMarks(sql(s"CACHE TABLE c AS $query").queryExecution.analyzed)
      checkNoMarks(sql(s"CREATE TEMPORARY VIEW v AS $query").queryExecution.analyzed)
      Seq("c", "v").foreach { view =>
        checkAnswer(spark.table(view), Row("a,b", "a") :: Row("a,b", "b") :: Nil)
      }
    }
  }

  test("Lateral column alias read by a generator: mark removal does not walk a plan again") {
    import org.apache.spark.sql.catalyst.analysis.RemoveHiddenFromNameLookupMarks
    import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Explode}
    import org.apache.spark.sql.catalyst.plans.logical.{Generate, LeafNode}
    import org.apache.spark.sql.catalyst.rules.{RuleId, RuleIdCollection}
    import org.apache.spark.sql.types.{ArrayType, IntegerType}
    // The analyzer runs the rule once before HandleSpecialCommand and once at its end, also when
    // the rule removes marks.
    Seq(
      "SELECT 'a,b' AS t, explode(split(t, ',')) AS tag",
      "SELECT count(*) OVER () AS c, explode(array(1, 2)) AS x",
      "SELECT * FROM VALUES (array(1, 2)) AS t(arr) LATERAL VIEW explode(arr) lv AS x"
    ).foreach { query =>
      val rules = sql(query).queryExecution.tracker.rules
      assert(rules(RemoveHiddenFromNameLookupMarks.ruleName).numInvocations == 2, query)
    }
    // The rule marks the operators that it leaves unchanged, so that its next run skips them.
    // TreeNode keeps that mark protected, so a relation of the test exposes it.
    case class ProbeRelation(output: Seq[Attribute]) extends LeafNode {
      def isIneffective(ruleId: RuleId): Boolean = isRuleIneffective(ruleId)
    }
    val arr = AttributeReference("arr", ArrayType(IntegerType))()
    val relation = ProbeRelation(arr :: Nil)
    val plan = Generate(
      Explode(arr), Nil, outer = false, None, AttributeReference("x", IntegerType)() :: Nil,
      relation)
    assert(RemoveHiddenFromNameLookupMarks(plan) eq plan)
    assert(relation.isIneffective(
      RuleIdCollection.getRuleId(RemoveHiddenFromNameLookupMarks.ruleName)))
  }

  test("Lateral column alias read by a generator: QUALIFY") {
    // The window function that the generator reads is one of the SELECT list.
    val query = "SELECT id, count(*) OVER () AS c, explode(array(c)) AS x " +
      "FROM VALUES (1), (2) AS t(id) QUALIFY "
    checkAnswer(sql(query + "c > 1"), Row(1, 2, 2) :: Row(2, 2, 2) :: Nil)
    checkAnswer(sql(query + "c > 2"), Nil)
    // Also when the SELECT list aggregates, which evaluates its window functions below the
    // generator.
    checkAnswer(
      sql("SELECT explode(array(1, 2, 3)) AS col, count(*) OVER () AS c, count(*) AS n " +
        "QUALIFY c > 0"),
      Row(1, 1, 1) :: Row(2, 1, 1) :: Row(3, 1, 1) :: Nil)
    // A window function of a subquery in FROM is not one of the SELECT list.
    val e = intercept[AnalysisException](sql(
      "SELECT w, x FROM (SELECT count(*) OVER () AS w FROM VALUES (1) AS t(id)) AS s " +
        "LATERAL VIEW explode(array(1)) lv AS x QUALIFY w > 0"))
    assert(e.getCondition == "QUALIFY_REQUIRES_WINDOW_FUNCTION", e.getMessage)
  }

  test("Lateral column alias read by a generator: column metadata") {
    // The output schema is the one of the query with the alias written out.
    withTempView("tbl") {
      sql("CREATE TEMPORARY VIEW tbl (c COMMENT 'the c column') AS " +
        "SELECT * FROM VALUES ('x') AS t(c)")
      Seq(
        "SELECT c AS s, inline(array(named_struct('k', s))) FROM tbl" ->
          "SELECT c AS s, inline(array(named_struct('k', c))) FROM tbl",
        "SELECT c AS s, explode(array(named_struct('k', s))) AS x FROM tbl" ->
          "SELECT c AS s, explode(array(named_struct('k', c))) AS x FROM tbl",
        "SELECT c AS s, s AS t, explode(array(t)) AS x FROM tbl" ->
          "SELECT c AS s, c AS t, explode(array(c)) AS x FROM tbl",
        // Aliases defined through other aliases.
        "SELECT c AS s, s AS t, inline(array(named_struct('k', t))) FROM tbl" ->
          "SELECT c AS s, c AS t, inline(array(named_struct('k', c))) FROM tbl",
        "SELECT c AS r, r AS s, s AS t, inline(array(named_struct('k', t))) FROM tbl" ->
          "SELECT c AS r, c AS s, c AS t, inline(array(named_struct('k', c))) FROM tbl"
      ).foreach { case (query, writtenOut) =>
        assert(sql(query).schema == sql(writtenOut).schema)
      }
      Seq(
        "SELECT c AS s, inline(array(named_struct('k', s))) FROM tbl",
        "SELECT c AS s, s AS t, inline(array(named_struct('k', t))) FROM tbl"
      ).foreach { query =>
        assert(sql(query).schema("k").getComment().contains("the c column"))
      }
    }
    withTable("chars") {
      sql("CREATE TABLE chars (c CHAR(5)) USING parquet")
      Seq(
        "SELECT c AS s, s AS t, explode(array(t)) AS x FROM chars" ->
          "SELECT c AS s, c AS t, explode(array(c)) AS x FROM chars",
        "SELECT c AS s, s AS t, explode(array(named_struct('k', t))) AS x FROM chars" ->
          "SELECT c AS s, c AS t, explode(array(named_struct('k', c))) AS x FROM chars"
      ).foreach { case (query, writtenOut) =>
        assert(sql(query).schema == sql(writtenOut).schema)
      }
    }
    // The files that such a query writes have columns that can be read by name, also when the
    // alias is a constant.
    Seq(
      "SELECT lower(s) AS t, explode(split(t, ',')) AS tag FROM VALUES ('A,B') AS v(s)",
      "SELECT 'a,b' AS t, explode(split(t, ',')) AS tag"
    ).foreach { query =>
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        sql(query).write.parquet(path)
        checkAnswer(spark.read.parquet(path).select("t", "tag"),
          Row("a,b", "a") :: Row("a,b", "b") :: Nil)
      }
    }
  }

  test("Order in inner project lists should respect original project list order") {
    val plan = sql("SELECT 0 AS a, 1 AS b, b AS c, a AS d").queryExecution.analyzed
    plan match {
      case Project(outerProjectList, Project(innerProjectList, _)) =>
        assert(outerProjectList.map(_.name) == Seq("a", "b", "c", "d"))
        assert(innerProjectList.map(_.name) == Seq("a", "b"))
    }
  }

  test("SPARK-53674: Strip metadata from lateral reference of complex type column") {
    val schema = sql("SELECT array(1,2,3) AS a, a[1]").queryExecution.analyzed.schema
    assert(!schema("a").metadata.contains(AUTO_GENERATED_ALIAS))
    assert(schema("lateralAliasReference(a)[1]").metadata.contains(AUTO_GENERATED_ALIAS))
  }
}
