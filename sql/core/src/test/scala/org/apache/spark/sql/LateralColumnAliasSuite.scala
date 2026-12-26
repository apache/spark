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
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Exists, ExpressionSet, SubExprUtils}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, Project}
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

  test("Outer aggregates in a HAVING subquery with lateral column aliases") {
    // The lateral alias resolution rewrites the Aggregate under a resolved HAVING Filter into
    // Projects over the Aggregate. An aggregate of the outer query in a correlated subquery of the
    // HAVING condition must still be resolved, so that every query returns the result of the same
    // query with its lateral aliases written out.
    val t = "VALUES (1100), (1250) AS t(th)"
    Seq(
      // (SELECT list, the SELECT list with its lateral aliases written out, HAVING, result)
      ("dept, count(*) AS cnt, cnt > 1 AS multi",
        "dept, count(*) AS cnt, count(*) > 1 AS multi",
        s"EXISTS (SELECT 1 FROM $t WHERE t.th > max($testTable.bonus))",
        Row(1, 2, true) :: Row(6, 1, false) :: Nil),
      ("dept, count(*) AS cnt, cnt > 1 AS multi",
        "dept, count(*) AS cnt, count(*) > 1 AS multi",
        s"NOT EXISTS (SELECT 1 FROM $t WHERE t.th > max($testTable.bonus))",
        Row(2, 2, true) :: Nil),
      ("dept, count(*) AS cnt, cnt > 1 AS multi",
        "dept, count(*) AS cnt, count(*) > 1 AS multi",
        s"(SELECT count(*) FROM $t WHERE t.th >= min($testTable.bonus)) = 1",
        Row(2, 2, true) :: Row(6, 1, false) :: Nil),
      ("dept, count(*) AS cnt, cnt > 1 AS multi",
        "dept, count(*) AS cnt, count(*) > 1 AS multi",
        s"max(bonus) + 50 IN (SELECT th FROM $t WHERE t.th > min($testTable.bonus))",
        Row(1, 2, true) :: Row(6, 1, false) :: Nil),
      ("dept, count(*) AS cnt, cnt > 1 AS multi",
        "dept, count(*) AS cnt, count(*) > 1 AS multi",
        s"EXISTS (SELECT 1 FROM $t " +
          s"WHERE t.th BETWEEN min($testTable.bonus) AND max($testTable.bonus))",
        Row(1, 2, true) :: Row(2, 2, true) :: Nil),
      // The outer aggregate in the subquery is also aliased and referenced in the SELECT list.
      ("dept, max(bonus) AS mb, mb + 100 AS mb100",
        "dept, max(bonus) AS mb, max(bonus) + 100 AS mb100",
        s"EXISTS (SELECT 1 FROM $t WHERE t.th > max($testTable.bonus))",
        Row(1, 1200, 1300) :: Row(6, 1200, 1300) :: Nil),
      // Chained lateral aliases.
      ("dept, count(*) AS cnt, cnt + 1 AS c1, c1 > 2 AS big",
        "dept, count(*) AS cnt, count(*) + 1 AS c1, count(*) + 1 > 2 AS big",
        s"EXISTS (SELECT 1 FROM $t WHERE t.th > max($testTable.bonus))",
        Row(1, 2, 3, true) :: Row(6, 1, 2, false) :: Nil),
      // A lateral alias that renames a lateral alias computed by the Project below it.
      ("dept, count(*) AS cnt, cnt + 1 AS c1, c1 AS c2",
        "dept, count(*) AS cnt, count(*) + 1 AS c1, count(*) + 1 AS c2",
        s"EXISTS (SELECT 1 FROM $t WHERE t.th > max($testTable.bonus))",
        Row(1, 2, 3, 3) :: Row(6, 1, 2, 2) :: Nil),
      // The subquery also references a grouping column, which the SELECT list renames.
      ("dept AS d, count(*) AS cnt, cnt > 1 AS multi",
        "dept AS d, count(*) AS cnt, count(*) > 1 AS multi",
        s"EXISTS (SELECT 1 FROM $t " +
          s"WHERE t.th > max($testTable.bonus) AND $testTable.dept < 6)",
        Row(1, 2, true) :: Nil),
      // The outer aggregate reads only a grouping column, which the SELECT list outputs.
      ("dept, count(*) AS cnt, cnt > 1 AS multi",
        "dept, count(*) AS cnt, count(*) > 1 AS multi",
        s"EXISTS (SELECT 1 FROM VALUES (1), (6) AS s(x) WHERE s.x > max($testTable.dept))",
        Row(1, 2, true) :: Row(2, 2, true) :: Nil)
    ).foreach { case (selectList, inlineSelectList, having, expected) =>
      def query(list: String): String =
        s"SELECT $list FROM $testTable GROUP BY dept HAVING $having"
      checkAnswer(sql(query(inlineSelectList)), expected)
      // Pin the fixed-point analyzer, whose UpdateOuterReferences this checks; the single-pass
      // analyzer does not resolve these lateral alias queries yet.
      withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
        checkAnswer(sql(query(selectList)), expected)
      }
    }
  }

  test("Outer aggregates in a HAVING subquery with lateral column aliases - unaffected queries") {
    // Pin the fixed-point analyzer, whose UpdateOuterReferences must leave these queries
    // unchanged; the single-pass analyzer resolves the first three.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      // A HAVING subquery that references a grouping column, not an aggregate, of the outer
      // query.
      checkAnswer(
        sql(s"SELECT dept, count(*) AS cnt, cnt > 1 AS multi FROM $testTable GROUP BY dept " +
          s"HAVING EXISTS (SELECT 1 FROM VALUES (1), (6) AS s(d) WHERE s.d = $testTable.dept)"),
        Row(1, 2, true) :: Row(6, 1, false) :: Nil)
      // An uncorrelated HAVING subquery compared with a lateral alias that renames a lateral
      // alias computed by the Project below it.
      checkAnswer(
        sql(s"SELECT dept, count(*) AS cnt, cnt + 1 AS c1, c1 AS c2 FROM $testTable " +
          "GROUP BY dept HAVING c2 > (SELECT 2)"),
        Row(1, 2, 3, 3) :: Row(2, 2, 3, 3) :: Nil)
      // A WHERE subquery over the result of an aggregation with lateral column aliases.
      checkAnswer(
        sql(s"SELECT * FROM (SELECT dept, count(*) AS cnt, cnt > 1 AS multi FROM $testTable " +
          "GROUP BY dept) agg WHERE EXISTS (SELECT 1 FROM VALUES (2) AS s(c) " +
          "WHERE s.c = agg.cnt)"),
        Row(1, 2, true) :: Row(2, 2, true) :: Nil)
      // An outer aggregate in a WHERE subquery of a query without aggregation is still invalid.
      val e = intercept[AnalysisException] {
        sql(s"SELECT dept, bonus AS b, b + 1 FROM $testTable WHERE EXISTS " +
          s"(SELECT 1 FROM VALUES (1100) AS t(th) WHERE t.th > max($testTable.bonus))")
      }
      assert(e.getCondition == "INVALID_WHERE_CONDITION")
    }
  }

  test("Outer aggregates in a HAVING subquery with lateral column aliases - grouping sets") {
    // ROLLUP, CUBE and GROUPING SETS put an Expand under the Aggregate whose outputs the Projects
    // of the lateral alias rewrite carry. An outer aggregate in a HAVING subquery must still be
    // pointed at the output of that Aggregate, so that every query returns the rows of its
    // written-out form, also for the grand total row, where k is null. The subqueries reference
    // no grouping column of the outer query; the queries that still fail include ones that do.
    withTempView("sales", "thresholds") {
      sql("CREATE TEMPORARY VIEW sales AS SELECT * FROM VALUES ('a', 1), ('a', 5), ('b', 2), " +
        "('b', 3), ('c', 7) AS sales(k, v)")
      sql("CREATE TEMPORARY VIEW thresholds AS " +
        "SELECT * FROM VALUES (4), (2), (6) AS thresholds(th)")
      // max(v) is 5, 3 and 7 for a, b and c, and 7 for the grand total, whose count(*) is 5.
      Seq(
        // (GROUP BY, SELECT list, the SELECT list with its lateral aliases written out, HAVING,
        // result)
        ("ROLLUP(k)",
          "k, count(*) AS cnt, cnt > 1 AS multi",
          "k, count(*) AS cnt, count(*) > 1 AS multi",
          "EXISTS (SELECT 1 FROM thresholds WHERE thresholds.th <= max(sales.v) - 2)",
          Row("a", 2, true) :: Row("c", 1, false) :: Row(null, 5, true) :: Nil),
        // The outer aggregate is also aliased and referenced in the SELECT list. The grand total
        // row is dropped.
        ("CUBE(k)",
          "k, max(v) AS mv, mv > 4 AS big",
          "k, max(v) AS mv, max(v) > 4 AS big",
          "EXISTS (SELECT 1 FROM thresholds WHERE thresholds.th = max(sales.v) + 1)",
          Row("a", 5, true) :: Row("b", 3, false) :: Nil),
        // A lateral alias over grouping(k), and a scalar subquery.
        ("GROUPING SETS ((k), ())",
          "k, grouping(k) AS g, count(*) AS cnt, cnt + g AS cg",
          "k, grouping(k) AS g, count(*) AS cnt, count(*) + grouping(k) AS cg",
          "(SELECT count(*) FROM thresholds WHERE thresholds.th < max(sales.v)) = 3",
          Row("c", 0, 1, 1) :: Row(null, 1, 5, 6) :: Nil),
        // The HAVING condition also calls grouping(k), which drops the grand total row.
        ("GROUPING SETS ((k), ())",
          "k, count(*) AS cnt, cnt > 1 AS multi",
          "k, count(*) AS cnt, count(*) > 1 AS multi",
          "EXISTS (SELECT 1 FROM thresholds WHERE thresholds.th <= max(sales.v) - 2) AND " +
            "grouping(k) = 0",
          Row("a", 2, true) :: Row("c", 1, false) :: Nil)
      ).foreach { case (groupBy, selectList, inlineSelectList, having, expected) =>
        def query(list: String): String =
          s"SELECT $list FROM sales GROUP BY $groupBy HAVING $having"
        checkAnswer(sql(query(inlineSelectList)), expected)
        // Pin the fixed-point analyzer, whose UpdateOuterReferences this checks; the single-pass
        // analyzer does not resolve these lateral alias queries yet.
        withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
          checkAnswer(sql(query(selectList)), expected)
        }
      }
    }
  }

  test("Outer aggregates in a HAVING subquery with lateral column aliases - FILTER and DISTINCT " +
    "aggregates") {
    // An outer aggregate in a HAVING subquery must be pointed only at the output of the aggregate
    // with the same FILTER clause and DISTINCT flag. In the first two queries, the subquery
    // references a plain aggregate that the SELECT list holds only with a FILTER clause or with
    // DISTINCT, and the plain aggregate is added to the Aggregate after them. In the last two, it
    // references the aggregate with the FILTER clause or with DISTINCT, which the SELECT list
    // holds after the plain aggregate. So a match that ignored the FILTER clause or DISTINCT
    // would find the wrong aggregate first, and each query would return other rows.
    withTempView("sales", "thresholds") {
      // Group a holds the value 1 twice, so that count(DISTINCT v) differs from count(v).
      sql("CREATE TEMPORARY VIEW sales AS SELECT * FROM VALUES ('a', 1), ('a', 1), ('a', 5), " +
        "('b', 2), ('b', 3), ('c', 7) AS sales(k, v)")
      sql("CREATE TEMPORARY VIEW thresholds AS " +
        "SELECT * FROM VALUES (4), (2), (6) AS thresholds(th)")
      // For a, b and c, max(v) is 5, 3 and 7, max(v) FILTER (WHERE v < 5) is 1, 3 and null,
      // count(v) is 3, 2 and 1, and count(DISTINCT v) is 2, 2 and 1.
      val filtered = "max(v) FILTER (WHERE v < 5)"
      Seq(
        // (SELECT list, the SELECT list with its lateral aliases written out, HAVING, result)
        (s"k, $filtered AS mf, coalesce(mf, 0) + 1 AS mf1",
          s"k, $filtered AS mf, coalesce($filtered, 0) + 1 AS mf1",
          "EXISTS (SELECT 1 FROM thresholds WHERE thresholds.th <= max(sales.v))",
          Row("a", 1, 2) :: Row("b", 3, 4) :: Row("c", null, 1) :: Nil),
        ("k, count(DISTINCT v) AS cd, cd + 1 AS cd1",
          "k, count(DISTINCT v) AS cd, count(DISTINCT v) + 1 AS cd1",
          "EXISTS (SELECT 1 FROM thresholds WHERE thresholds.th = count(sales.v) + 1)",
          Row("a", 2, 3) :: Row("c", 1, 2) :: Nil),
        (s"k, max(v) AS m, $filtered AS mf, m + coalesce(mf, 0) AS s",
          s"k, max(v) AS m, $filtered AS mf, max(v) + coalesce($filtered, 0) AS s",
          "EXISTS (SELECT 1 FROM thresholds " +
            "WHERE thresholds.th = (max(sales.v) FILTER (WHERE sales.v < 5)) * 2)",
          Row("a", 5, 1, 6) :: Row("b", 3, 3, 6) :: Nil),
        ("k, count(v) AS c, count(DISTINCT v) AS cd, c + cd AS s",
          "k, count(v) AS c, count(DISTINCT v) AS cd, count(v) + count(DISTINCT v) AS s",
          "EXISTS (SELECT 1 FROM thresholds WHERE thresholds.th = count(DISTINCT sales.v) + 2)",
          Row("a", 3, 2, 5) :: Row("b", 2, 2, 4) :: Nil)
      ).foreach { case (selectList, inlineSelectList, having, expected) =>
        def query(list: String): String = s"SELECT $list FROM sales GROUP BY k HAVING $having"
        checkAnswer(sql(query(inlineSelectList)), expected)
        // Pin the fixed-point analyzer, whose UpdateOuterReferences this checks; the single-pass
        // analyzer does not resolve these lateral alias queries yet.
        withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
          checkAnswer(sql(query(selectList)), expected)
        }
      }
    }
  }

  test("Outer aggregates in a HAVING subquery with the outer reference updates above an " +
    "Aggregate disabled") {
    // With the configuration off, the analyzer handles HAVING subqueries as in earlier releases:
    // the lateral alias query keeps max(outer(sales.v)), the written-out GROUP BY dept * 10
    // query keeps the outer attribute dept, which the Aggregate does not output, and a HAVING
    // Filter directly over the Aggregate still points an outer aggregate at its output.
    withTempView("sales", "thresholds", "t") {
      sql("CREATE TEMPORARY VIEW sales AS SELECT * FROM VALUES ('a', 1), ('a', 5), ('b', 2), " +
        "('b', 3), ('c', 7) AS sales(k, v)")
      sql("CREATE TEMPORARY VIEW thresholds AS " +
        "SELECT * FROM VALUES (4), (2), (6) AS thresholds(th)")
      sql("CREATE TEMPORARY VIEW t AS SELECT * FROM VALUES (1, 10), (1, 20), (2, 30), (3, 40) " +
        "AS t(dept, v)")
      val lateralAlias = "SELECT k, count(*) AS cnt, cnt > 1 AS multi FROM sales GROUP BY k " +
        "HAVING EXISTS (SELECT 1 FROM thresholds WHERE thresholds.th <= max(sales.v))"
      val writtenOut = "SELECT dept * 10 AS d10, count(*) AS cnt FROM t GROUP BY dept * 10 " +
        "HAVING EXISTS (SELECT 1 FROM VALUES (10), (20) AS s(x) WHERE s.x = t.dept * 10)"
      val direct = "SELECT dept FROM t GROUP BY dept " +
        "HAVING EXISTS (SELECT 1 FROM VALUES (15), (35) AS s(x) WHERE s.x > max(t.v))"
      // Pin the fixed-point analyzer, whose UpdateOuterReferences this checks with the
      // configuration on and off; the single-pass analyzer does not resolve the first two queries.
      withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
        checkAnswer(sql(lateralAlias),
          Row("a", 2, true) :: Row("b", 2, true) :: Row("c", 1, false) :: Nil)
        checkAnswer(sql(writtenOut), Row(10, 2) :: Row(20, 1) :: Nil)
        val directPlan = sql(direct).queryExecution.analyzed
        withSQLConf(SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "false") {
          val lateralAliasError = intercept[AnalysisException](sql(lateralAlias))
          assert(lateralAliasError.getCondition === "INVALID_WHERE_CONDITION")
          assert(lateralAliasError.getMessageParameters.get("expressionList") ===
            "max(outer(sales.v))")
          val writtenOutError = intercept[AnalysisException](sql(writtenOut))
          assert(writtenOutError.getCondition ===
            "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT")
          val directDf = sql(direct)
          checkAnswer(directDf, Row(1) :: Row(2) :: Nil)
          val (exists, aggregate) = directDf.queryExecution.analyzed.collectFirst {
            case Filter(e: Exists, a: Aggregate) => (e, a)
          }.get
          assert(exists.outerAttrs === SubExprUtils.getOuterReferences(exists.plan))
          assert(exists.outerAttrs.forall {
            case a: Attribute => aggregate.outputSet.contains(a)
            case _ => false
          })
          comparePlans(directDf.queryExecution.analyzed, directPlan, checkAnalysis = false)
        }
      }
    }
  }

  test("Outer reference to a grouping expression in a HAVING subquery with lateral column " +
    "aliases") {
    // The outer reference `employee.dept * 10` equals the grouping expression that d10 carries
    // above the Aggregate. d10 is an ordinary alias, which the lateral column alias rewrite places
    // in a Project above the Aggregate because r references the lateral alias cnt. The reference
    // stays as written, because the Project directly under the HAVING Filter also outputs dept,
    // so column pruning can drop d10 when an enclosing query does not select it.
    val exists =
      s"EXISTS (SELECT 1 FROM VALUES (10), (20) AS s(x) WHERE s.x = $testTable.dept * 10)"
    def outerAttrNames(df: DataFrame): Seq[String] = {
      val subquery = df.queryExecution.analyzed.collect {
        case f: Filter => f.condition.collect { case e: Exists => e }
      }.flatten.head
      assert(subquery.outerAttrs === SubExprUtils.getOuterReferences(subquery.plan))
      subquery.outerAttrs.map(_.asInstanceOf[Attribute].name)
    }
    // The decorrelated join of the subquery in the optimized plan of `df`.
    def join(df: DataFrame): Join =
      df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
    // The columns of its left input that the condition of the decorrelated join reads.
    def joinInputs(df: DataFrame): Seq[String] = {
      val j = join(df)
      j.condition.get.references.filter(j.left.outputSet.contains).map(_.name).toSeq
    }
    def query(select: String, item: String): String =
      s"SELECT $select FROM (SELECT dept, dept * 10 AS d10, count(*) AS cnt, $item AS r " +
        s"FROM $testTable GROUP BY dept, dept * 10 HAVING $exists)"
    // Pin the fixed-point analyzer, whose UpdateOuterReferences these assertions check; the
    // single-pass analyzer also resolves these queries.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      // The enclosing query reads the nondeterministic item, which keeps the HAVING Filter above
      // the Project that defines it, so the decorrelated join is above the Aggregate.
      val nondeterministic = sql(query("dept, r >= 0", "cnt * rand()"))
      checkAnswer(nondeterministic, Row(1, true) :: Row(2, true) :: Nil)
      assert(outerAttrNames(nondeterministic) === Seq("dept"))
      assert(join(nondeterministic).left.exists(_.isInstanceOf[Aggregate]))
      val df = sql(query("dept", "cnt > 1"))
      checkAnswer(df, Row(1) :: Row(2) :: Nil)
      assert(outerAttrNames(df) === Seq("dept"))
      // The condition over cnt keeps the HAVING Filter above the Aggregate, so the decorrelated
      // join computes `dept * 10` from dept instead of reading d10.
      val dfOverCnt = sql(s"SELECT dept, cnt FROM (SELECT dept, dept * 10 AS d10, " +
        s"count(*) AS cnt, cnt > 1 AS multi FROM $testTable GROUP BY dept, dept * 10 " +
        s"HAVING cnt > 100 OR $exists)")
      checkAnswer(dfOverCnt, Row(1, 2) :: Row(2, 2) :: Nil)
      assert(outerAttrNames(dfOverCnt) === Seq("dept"))
      assert(joinInputs(dfOverCnt) === Seq("dept"))
    }
    // The written-out form, whose HAVING Filter is directly over the Aggregate, is updated in the
    // legacy way when the Aggregate also outputs dept, as before, so the plan of this query, which
    // analyzes already, does not change: its plan points `outer(dept) * 10` at d10, and it keeps
    // dept as its outer attribute. That outer attribute does not match the plan, a known issue of
    // the legacy way, which is why the enclosing query selects d10: without it, column pruning
    // drops d10, which the subquery reads. Pin the fixed-point analyzer, whose legacy update this
    // checks; the single-pass analyzer also resolves this form.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      val writtenOut = sql(s"SELECT dept, d10, cnt FROM (SELECT dept, dept * 10 AS d10, " +
        s"count(*) AS cnt, count(*) > 1 AS multi FROM $testTable GROUP BY dept, dept * 10 " +
        s"HAVING cnt > 100 OR $exists)")
      checkAnswer(writtenOut, Row(1, 10, 2) :: Row(2, 20, 2) :: Nil)
      val subquery = writtenOut.queryExecution.analyzed.collect {
        case f: Filter => f.condition.collect { case e: Exists => e }
      }.flatten.head
      assert(subquery.outerAttrs.map(_.asInstanceOf[Attribute].name) === Seq("dept"))
      assert(SubExprUtils.getOuterReferences(subquery.plan)
        .map(_.asInstanceOf[Attribute].name) === Seq("d10"))
    }
    // The reference also stays as written in a subquery whose only aggregate is in a nested
    // scalar subquery and reads no outer column. Pin the fixed-point analyzer, whose
    // UpdateOuterReferences this checks; the single-pass analyzer also resolves this query.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      val nested = sql(s"SELECT dept, dept * 10 AS d10, count(*) AS cnt, cnt > 1 AS multi " +
        s"FROM $testTable GROUP BY dept, dept * 10 HAVING EXISTS (SELECT 1 FROM " +
        s"VALUES (10, 1), (20, 2) AS s(x, y) WHERE s.x = $testTable.dept * 10 AND " +
        "s.y < (SELECT max(u.z) FROM VALUES (5) AS u(z)))")
      checkAnswer(nested, Row(1, 10, 2, true) :: Row(2, 20, 2, true) :: Nil)
      assert(outerAttrNames(nested) === Seq("dept"))
    }
    // Next to an outer aggregate, for which the rule compares the subquery with the outputs of
    // the Projects, the reference also stays as written, while the outer aggregate is pointed at
    // the output that carries it. Pin the fixed-point analyzer, whose UpdateOuterReferences this
    // checks; the single-pass analyzer does not resolve this form.
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
      val nextToOuterAggregate = sql(s"SELECT dept, dept * 10 AS d10, count(*) AS cnt, " +
        s"cnt > 1 AS multi FROM $testTable GROUP BY dept, dept * 10 HAVING EXISTS (SELECT 1 " +
        s"FROM VALUES (10, 1200), (20, 1200) AS s(x, y) WHERE s.x = $testTable.dept * 10 AND " +
        s"s.y < max($testTable.bonus))")
      checkAnswer(nextToOuterAggregate, Row(2, 20, 2, true) :: Nil)
      assert(outerAttrNames(nextToOuterAggregate) === Seq("dept", "max(bonus)"))
    }
    // A grouping expression over a column that the Projects do not carry, as with GROUP BY
    // dept * 10 alone, is pointed at the output that carries it, d10. So is the written-out form,
    // whose HAVING Filter is directly over the Aggregate, and both record d10 as the outer
    // attribute, because the Aggregate does not output dept. Pin the fixed-point analyzer, whose
    // UpdateOuterReferences these check; the single-pass analyzer does not resolve these forms.
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
      Seq("cnt > 1", "count(*) > 1").foreach { multi =>
        val overUncarried = sql(s"SELECT cnt FROM (SELECT dept * 10 AS d10, count(*) AS cnt, " +
          s"$multi AS multi FROM $testTable GROUP BY dept * 10 HAVING cnt > 100 OR $exists)")
        checkAnswer(overUncarried, Row(2) :: Row(2) :: Nil)
        assert(outerAttrNames(overUncarried) === Seq("d10"))
      }
      // Next to an outer aggregate, the written-out form points both references at outputs of
      // the Aggregate and records them as the outer attributes.
      val writtenOutNextToOuterAggregate = sql(s"SELECT dept * 10 AS d10, count(*) AS cnt " +
        s"FROM $testTable GROUP BY dept * 10 HAVING EXISTS (SELECT 1 FROM VALUES (10, 1200), " +
        s"(20, 1200) AS s(x, y) WHERE s.x = $testTable.dept * 10 AND s.y < max($testTable.bonus))")
      checkAnswer(writtenOutNextToOuterAggregate, Row(20, 2) :: Nil)
      assert(outerAttrNames(writtenOutNextToOuterAggregate) === Seq("d10", "max(bonus)"))
      // count(*) without outer columns is an aggregate of the subquery, which its WHERE clause
      // cannot hold, even though the SELECT list computes the same expression as c, in the
      // written-out form as in the lateral alias form.
      Seq("", ", c > 1 AS big").foreach { lateralAlias =>
        val e = intercept[AnalysisException] {
          sql(s"SELECT dept * 10 AS d10, count(*) + dept * 10 AS c$lateralAlias " +
            s"FROM $testTable GROUP BY dept * 10 HAVING EXISTS (SELECT 1 FROM VALUES (100) " +
            s"AS s(x) WHERE s.x < count(*) + $testTable.dept * 10)")
        }
        assert(e.getCondition === "INVALID_WHERE_CONDITION")
        assert(e.getMessageParameters.get("expressionList") === "count(1)")
      }
    }
    // When the SELECT list renames dept, the Project directly under the HAVING Filter does not
    // output dept, so the reference to dept is pointed at the renamed column d, which the subquery
    // then records as an outer attribute, and the decorrelated join still computes `dept * 10`
    // instead of reading d10. Pin the fixed-point analyzer, whose UpdateOuterReferences this
    // checks; the single-pass analyzer also resolves the renamed form.
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
      def renamed(select: String, item: String, having: String): String =
        s"SELECT $select FROM (SELECT dept AS d, dept * 10 AS d10, count(*) AS cnt, $item AS r " +
          s"FROM $testTable GROUP BY dept, dept * 10 HAVING $having)"
      val renamedNondeterministic = sql(renamed("d, r >= 0", "cnt * rand()", exists))
      checkAnswer(renamedNondeterministic, Row(1, true) :: Row(2, true) :: Nil)
      assert(outerAttrNames(renamedNondeterministic) === Seq("d"))
      assert(join(renamedNondeterministic).left.exists(_.isInstanceOf[Aggregate]))
      val renamedDf = sql(renamed("d", "cnt > 1", exists))
      checkAnswer(renamedDf, Row(1) :: Row(2) :: Nil)
      assert(outerAttrNames(renamedDf) === Seq("d"))
      val renamedOverCnt = sql(renamed("d", "cnt > 1", s"cnt > 100 OR $exists"))
      checkAnswer(renamedOverCnt, Row(1) :: Row(2) :: Nil)
      assert(outerAttrNames(renamedOverCnt) === Seq("d"))
      assert(joinInputs(renamedOverCnt) === Seq("dept"))
    }
  }

  test("Outer aggregates in a HAVING subquery with lateral column aliases - queries that still " +
    "fail") {
    withTempView("sales", "thresholds") {
      sql("CREATE TEMPORARY VIEW sales AS SELECT * FROM VALUES ('a', 1), ('a', 5), ('b', 2), " +
        "('b', 3), ('c', 7) AS sales(k, v)")
      sql("CREATE TEMPORARY VIEW thresholds AS " +
        "SELECT * FROM VALUES (4), (2), (6) AS thresholds(th)")
      def condition(query: String): String = intercept[AnalysisException](sql(query)).getCondition
      // Pin the fixed-point analyzer, whose UpdateOuterReferences this checks; the single-pass
      // analyzer does not resolve these lateral alias queries yet.
      withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
        // Under ROLLUP or GROUPING SETS, a reference to the grouping column k stays on the k
        // under the Expand, which no output of the Aggregate carries. Next to an outer aggregate,
        // which the rule points at its output, the subquery records that k as an outer attribute,
        // so the query fails at analysis instead of returning rows that read the wrong k.
        Seq("ROLLUP(k)", "GROUPING SETS ((k), ())").foreach { groupBy =>
          Seq(
            // (the key in the SELECT list, the error)
            ("k", "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION"),
            ("k AS kk", "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT")
          ).foreach { case (key, error) =>
            assert(condition(s"SELECT $key, count(*) AS cnt, cnt > 1 AS multi FROM sales " +
              s"GROUP BY $groupBy HAVING EXISTS (SELECT 1 FROM thresholds " +
              "WHERE thresholds.th <= max(sales.v) AND sales.k = 'a')") === error)
          }
        }
        // An outer aggregate outside the WHERE clause of the subquery fails with the error of the
        // written-out form.
        val correlatedReference = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.CORRELATED_REFERENCE"
        Seq(
          "(SELECT max(sales.v) FROM thresholds) > 3",
          "5 IN (SELECT max(sales.v) FROM thresholds)",
          "EXISTS (SELECT th FROM thresholds ORDER BY th + max(sales.v) LIMIT 1)"
        ).foreach { having =>
          Seq("cnt > 1", "count(*) > 1").foreach { multi =>
            assert(condition(s"SELECT k, count(*) AS cnt, $multi AS multi FROM sales GROUP BY k " +
              s"HAVING $having") === correlatedReference)
          }
        }
      }
    }
  }

  test("Outer reference updates of a HAVING subquery directly over the Aggregate are " +
    "idempotent") {
    // Under GROUP BY k, dept * 10, the outer attribute dept of the subquery is not an output of
    // the Aggregate, so the rule points `outer(dept) * 10` at d10 and does not compare
    // `count(1) + outer(k)`, which holds an aggregate of the subquery itself, with ck. With k and
    // d10, which are both outputs of the Aggregate, as its outer attributes, a second run of the
    // rule, which Spark's tests make for every batch that runs once, would update the subquery
    // in the legacy way and point `count(1) + outer(k)` at ck. So the rule keeps its outer
    // attributes, and the query fails with the error of its subquery, in tests as elsewhere.
    withTempView("t") {
      sql("CREATE TEMPORARY VIEW t AS SELECT * FROM VALUES (1, 1), (1, 2), (2, 3) AS t(k, dept)")
      val select = "SELECT k, dept * 10 AS d10, count(*) + k AS ck FROM t GROUP BY k, dept * 10"
      val local = s"$select HAVING EXISTS (SELECT 1 FROM VALUES (10), (20), (30) AS s(x) " +
        "WHERE s.x < count(*) + t.k AND s.x = t.dept * 10)"
      // Pin the fixed-point analyzer, whose UpdateOuterReferences this checks; the single-pass
      // analyzer does not resolve these queries.
      withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
        val e = intercept[AnalysisException](sql(local))
        assert(e.getCondition === "INVALID_WHERE_CONDITION")
        assert(e.getMessageParameters.get("expressionList") === "count(1)")
        val scalar = intercept[AnalysisException] {
          sql(s"$select HAVING (SELECT count(*) + t.k FROM VALUES (10), (20), (30) AS s(x) " +
            "WHERE s.x = t.dept * 10) > 0")
        }
        assert(scalar.getCondition ===
          "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.CORRELATED_REFERENCE")
        // Without the aggregate of the subquery, the subquery records d10 and the query returns
        // rows.
        val df = sql(s"$select HAVING EXISTS (SELECT 1 FROM VALUES (10), (20), (30) AS s(x) " +
          "WHERE s.x = t.dept * 10)")
        checkAnswer(df, Row(1, 10, 2) :: Row(1, 20, 2) :: Row(2, 30, 3) :: Nil)
        val subquery = df.queryExecution.analyzed.collectFirst { case Filter(e: Exists, _) => e }
        assert(subquery.get.outerAttrs.map(_.asInstanceOf[Attribute].name) === Seq("d10"))
        withSQLConf(SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "false") {
          assert(intercept[AnalysisException](sql(local)).getCondition ===
            "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT")
        }
      }
    }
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
