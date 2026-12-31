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

import scala.collection.mutable.ArrayBuffer
import scala.reflect.ClassTag

import org.apache.spark.{SparkArithmeticException, SparkConf, SparkNumberFormatException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.serializer.JavaSerializer
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, CreateNamedStruct, EqualTo, EvalOnlyWhen,
  Expression, ExprId, GetStructField, GreaterThanOrEqual, Literal, NamedExpression, OuterReference,
  PlanExpression, Rand, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, GeneratePredicate}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, FullOuter, LeftAnti, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LogicalPlan, Project, Sort, Union}
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanHelper, DisableAdaptiveExecution}
import org.apache.spark.sql.execution.datasources.FileScanRDD
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins.{BaseJoinExec, BroadcastHashJoinExec, BroadcastNestedLoopJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.tags.SlowSQLTest

@SlowSQLTest
class SubquerySuite extends SharedSparkSession
  with AdaptiveSparkPlanHelper {
  import testImplicits._

  setupTestData()

  val row = identity[(java.lang.Integer, java.lang.Double)](_)

  lazy val l = Seq(
    row((1, 2.0)),
    row((1, 2.0)),
    row((2, 1.0)),
    row((2, 1.0)),
    row((3, 3.0)),
    row((null, null)),
    row((null, 5.0)),
    row((6, null))).toDF("a", "b")

  lazy val r = Seq(
    row((2, 3.0)),
    row((2, 3.0)),
    row((3, 2.0)),
    row((4, 1.0)),
    row((null, null)),
    row((null, 5.0)),
    row((6, null))).toDF("c", "d")

  lazy val t = r.filter($"c".isNotNull && $"d".isNotNull)

  protected override def beforeAll(): Unit = {
    super.beforeAll()
    l.createOrReplaceTempView("l")
    r.createOrReplaceTempView("r")
    t.createOrReplaceTempView("t")
  }

  private def checkNumJoins(plan: LogicalPlan, numJoins: Int): Unit = {
    val joins = plan.collect { case j: Join => j }
    assert(joins.size == numJoins)
  }

  test("SPARK-18854 numberedTreeString for subquery") {
    val df = sql("select * from range(10) where id not in " +
      "(select id from range(2) union all select id from range(2))")

    // The depth first traversal of the plan tree
    val dfs = Seq("Project", "Filter", "Union", "Project", "Range", "Project", "Range", "Range")
    val numbered = df.queryExecution.analyzed.numberedTreeString.split("\n")

    // There should be 8 plan nodes in total
    assert(numbered.size == dfs.size)

    for (i <- dfs.indices) {
      val node = df.queryExecution.analyzed(i)
      assert(node.nodeName == dfs(i))
      assert(numbered(i).contains(node.nodeName))
    }
  }

  test("SPARK-15791: rdd deserialization does not crash") {
    sql("select (select 1 as b) as b").rdd.count()
  }

  test("simple uncorrelated scalar subquery") {
    checkAnswer(
      sql("select (select 1 as b) as b"),
      Array(Row(1))
    )

    checkAnswer(
      sql("select (select (select 1) + 1) + 1"),
      Array(Row(3))
    )

    // string type
    checkAnswer(
      sql("select (select 's' as s) as b"),
      Array(Row("s"))
    )
  }

  test("define CTE in CTE subquery") {
    checkAnswer(
      sql(
        """
          | with t2 as (with t1 as (select 1 as b, 2 as c) select b, c from t1)
          | select a from (select 1 as a union all select 2 as a) t
          | where a = (select max(b) from t2)
        """.stripMargin),
      Array(Row(1))
    )
    checkAnswer(
      sql(
        """
          | with t2 as (with t1 as (select 1 as b, 2 as c) select b, c from t1),
          | t3 as (
          |   with t4 as (select 1 as d, 3 as e)
          |   select * from t4 cross join t2 where t2.b = t4.d
          | )
          | select a from (select 1 as a union all select 2 as a)
          | where a = (select max(d) from t3)
        """.stripMargin),
      Array(Row(1))
    )
  }

  test("uncorrelated scalar subquery in CTE") {
    checkAnswer(
      sql("with t2 as (select 1 as b, 2 as c) " +
        "select a from (select 1 as a union all select 2 as a) t " +
        "where a = (select max(b) from t2) "),
      Array(Row(1))
    )
  }

  test("uncorrelated scalar subquery should return null if there is 0 rows") {
    checkAnswer(
      sql("select (select 's' as s limit 0) as b"),
      Array(Row(null))
    )
  }

  test("uncorrelated scalar subquery on a DataFrame generated query") {
    withTempView("subqueryData") {
      val df = Seq((1, "one"), (2, "two"), (3, "three")).toDF("key", "value")
      df.createOrReplaceTempView("subqueryData")

      checkAnswer(
        sql("select (select key from subqueryData where key > 2 order by key limit 1) + 1"),
        Array(Row(4))
      )

      checkAnswer(
        sql("select -(select max(key) from subqueryData)"),
        Array(Row(-3))
      )

      checkAnswer(
        sql("select (select value from subqueryData limit 0)"),
        Array(Row(null))
      )

      checkAnswer(
        sql("select (select min(value) from subqueryData" +
          " where key = (select max(key) from subqueryData) - 1)"),
        Array(Row("two"))
      )
    }
  }

  test("SPARK-15677: Queries against local relations with scalar subquery in Select list") {
    withTempView("t1", "t2") {
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t1")
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t2")

      checkAnswer(
        sql("SELECT (select 1 as col) from t1"),
        Row(1) :: Row(1) :: Nil)

      checkAnswer(
        sql("SELECT (select max(c1) from t2) from t1"),
        Row(2) :: Row(2) :: Nil)

      checkAnswer(
        sql("SELECT 1 + (select 1 as col) from t1"),
        Row(2) :: Row(2) :: Nil)

      checkAnswer(
        sql("SELECT c1, (select max(c1) from t2) + c2 from t1"),
        Row(1, 3) :: Row(2, 4) :: Nil)

      checkAnswer(
        sql("SELECT c1, (select max(c1) from t2 where t1.c2 = t2.c2) from t1"),
        Row(1, 1) :: Row(2, 2) :: Nil)
    }
  }

  test("SPARK-14791: scalar subquery inside broadcast join") {
    val df = sql("select a, sum(b) as s from l group by a having a > (select avg(a) from l)")
    val expected = Row(3, 2.0, 3, 3.0) :: Row(6, null, 6, null) :: Nil
    (1 to 10).foreach { _ =>
      checkAnswer(r.join(df, $"c" === $"a"), expected)
    }
  }

  test("EXISTS predicate subquery") {
    checkAnswer(
      sql("select * from l where exists (select * from r where l.a = r.c)"),
      Row(2, 1.0) :: Row(2, 1.0) :: Row(3, 3.0) :: Row(6, null) :: Nil)

    checkAnswer(
      sql("select * from l where exists (select * from r where l.a = r.c) and l.a <= 2"),
      Row(2, 1.0) :: Row(2, 1.0) :: Nil)
  }

  test("NOT EXISTS predicate subquery") {
    checkAnswer(
      sql("select * from l where not exists (select * from r where l.a = r.c)"),
      Row(1, 2.0) :: Row(1, 2.0) :: Row(null, null) :: Row(null, 5.0) :: Nil)

    checkAnswer(
      sql("select * from l where not exists (select * from r where l.a = r.c and l.b < r.d)"),
      Row(1, 2.0) :: Row(1, 2.0) :: Row(3, 3.0) ::
      Row(null, null) :: Row(null, 5.0) :: Row(6, null) :: Nil)
  }

  test("EXISTS predicate subquery within OR") {
    checkAnswer(
      sql("select * from l where exists (select * from r where l.a = r.c)" +
        " or exists (select * from r where l.a = r.c)"),
      Row(2, 1.0) :: Row(2, 1.0) :: Row(3, 3.0) :: Row(6, null) :: Nil)

    checkAnswer(
      sql("select * from l where not exists (select * from r where l.a = r.c and l.b < r.d)" +
        " or not exists (select * from r where l.a = r.c)"),
      Row(1, 2.0) :: Row(1, 2.0) :: Row(3, 3.0) ::
        Row(null, null) :: Row(null, 5.0) :: Row(6, null) :: Nil)
  }

  test("IN predicate subquery") {
    checkAnswer(
      sql("select * from l where l.a in (select c from r)"),
      Row(2, 1.0) :: Row(2, 1.0) :: Row(3, 3.0) :: Row(6, null) :: Nil)

    checkAnswer(
      sql("select * from l where l.a in (select c from r where l.b < r.d)"),
      Row(2, 1.0) :: Row(2, 1.0) :: Nil)

    checkAnswer(
      sql("select * from l where l.a in (select c from r) and l.a > 2 and l.b is not null"),
      Row(3, 3.0) :: Nil)
  }

  test("IN predicate subquery preserves its broadcast when replacing its plan") {
    val subqueryPlan = SubqueryExec("subquery", spark.range(3).queryExecution.executedPlan)
    val subquery = InSubqueryExec(
      Literal(1L), subqueryPlan, NamedExpression.newExprId, isDynamicPruning = false)
    subquery.updateResult()

    val updatedSubquery = subquery.withNewPlan(subqueryPlan)
    assert(updatedSubquery.values().isEmpty)
    assert(updatedSubquery.eval(InternalRow.empty) == true)
  }

  test("NOT IN predicate subquery") {
    checkAnswer(
      sql("select * from l where a not in (select c from r)"),
      Nil)

    checkAnswer(
      sql("select * from l where a not in (select c from r where c is not null)"),
      Row(1, 2.0) :: Row(1, 2.0) :: Nil)

    checkAnswer(
      sql("select * from l where (a, b) not in (select c, d from t) and a < 4"),
      Row(1, 2.0) :: Row(1, 2.0) :: Row(2, 1.0) :: Row(2, 1.0) :: Row(3, 3.0) :: Nil)

    // Empty sub-query
    checkAnswer(
      sql("select * from l where (a, b) not in (select c, d from r where c > 10)"),
      Row(1, 2.0) :: Row(1, 2.0) :: Row(2, 1.0) :: Row(2, 1.0) ::
      Row(3, 3.0) :: Row(null, null) :: Row(null, 5.0) :: Row(6, null) :: Nil)

  }

  test("IN predicate subquery within OR") {
    checkAnswer(
      sql("select * from l where l.a in (select c from r)" +
        " or l.a in (select c from r where l.b < r.d)"),
      Row(2, 1.0) :: Row(2, 1.0) :: Row(3, 3.0) :: Row(6, null) :: Nil)

    checkAnswer(
      sql("select * from l where a not in (select c from r)" +
        " or a not in (select c from r where c is not null)"),
      Row(1, 2.0) :: Row(1, 2.0) :: Nil)
  }

  test("complex IN predicate subquery") {
    checkAnswer(
      sql("select * from l where (a, b) not in (select c, d from r)"),
      Nil)

    checkAnswer(
      sql("select * from l where (a, b) not in (select c, d from t) and (a + b) is not null"),
      Row(1, 2.0) :: Row(1, 2.0) :: Row(2, 1.0) :: Row(2, 1.0) :: Row(3, 3.0) :: Nil)
  }

  test("same column in subquery and outer table") {
    checkAnswer(
      sql("select a from l l1 where a in (select a from l where a < 3 group by a)"),
      Row(1) :: Row(1) :: Row(2) :: Row(2) :: Nil
    )
  }

  test("having with function in subquery") {
    checkAnswer(
      sql("select a from l group by 1 having exists (select 1 from r where d < min(b))"),
      Row(null) :: Row(1) :: Row(3) :: Nil)
  }

  test("SPARK-15832: Test embedded existential predicate sub-queries") {
    withTempView("t1", "t2", "t3", "t4", "t5") {
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t1")
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t2")
      Seq((1, 1), (2, 2), (1, 2)).toDF("c1", "c2").createOrReplaceTempView("t3")

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where c2 IN (select c2 from t2)
            |
          """.stripMargin),
        Row(1) :: Row(2) :: Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where c2 NOT IN (select c2 from t2)
            |
          """.stripMargin),
       Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where EXISTS (select c2 from t2)
            |
          """.stripMargin),
        Row(1) :: Row(2) :: Nil)

       checkAnswer(
        sql(
          """
            | select c1 from t1
            | where NOT EXISTS (select c2 from t2)
            |
          """.stripMargin),
      Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where NOT EXISTS (select c2 from t2) and
            |       c2 IN (select c2 from t3)
            |
          """.stripMargin),
        Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where (case when c2 IN (select 1 as one) then 1
            |             else 2 end) = c1
            |
          """.stripMargin),
        Row(1) :: Row(2) :: Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where (case when c2 IN (select 1 as one) then 1
            |             else 2 end)
            |        IN (select c2 from t2)
            |
          """.stripMargin),
        Row(1) :: Row(2) :: Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where (case when c2 IN (select c2 from t2) then 1
            |             else 2 end)
            |       IN (select c2 from t3)
            |
          """.stripMargin),
        Row(1) :: Row(2) :: Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where (case when c2 IN (select c2 from t2) then 1
            |             when c2 IN (select c2 from t3) then 2
            |             else 3 end)
            |       IN (select c2 from t1)
            |
          """.stripMargin),
        Row(1) :: Row(2) :: Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where (c1, (case when c2 IN (select c2 from t2) then 1
            |                  when c2 IN (select c2 from t3) then 2
            |                  else 3 end))
            |       IN (select c1, c2 from t1)
            |
          """.stripMargin),
        Row(1) :: Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t3
            | where ((case when c2 IN (select c2 from t2) then 1 else 2 end),
            |        (case when c2 IN (select c2 from t3) then 2 else 3 end))
            |     IN (select c1, c2 from t3)
            |
          """.stripMargin),
        Row(1) :: Row(2) :: Row(1) :: Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where ((case when EXISTS (select c2 from t2) then 1 else 2 end),
            |        (case when c2 IN (select c2 from t3) then 2 else 3 end))
            |     IN (select c1, c2 from t3)
            |
          """.stripMargin),
        Row(1) :: Row(2) :: Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where (case when c2 IN (select c2 from t2) then 3
            |             else 2 end)
            |       NOT IN (select c2 from t3)
            |
          """.stripMargin),
        Row(1) :: Row(2) :: Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where ((case when c2 IN (select c2 from t2) then 1 else 2 end),
            |        (case when NOT EXISTS (select c2 from t3) then 2
            |              when EXISTS (select c2 from t2) then 3
            |              else 3 end))
            |     NOT IN (select c1, c2 from t3)
            |
          """.stripMargin),
        Row(1) :: Row(2) :: Nil)

      checkAnswer(
        sql(
          """
            | select c1 from t1
            | where (select max(c1) from t2 where c2 IN (select c2 from t3))
            |       IN (select c2 from t2)
            |
          """.stripMargin),
        Row(1) :: Row(2) :: Nil)
    }
  }

  test("correlated scalar subquery in where") {
    checkAnswer(
      sql("select * from l where b < (select max(d) from r where a = c)"),
      Row(2, 1.0) :: Row(2, 1.0) :: Nil)
  }

  test("correlated scalar subquery in select") {
    checkAnswer(
      sql("select a, (select sum(b) from l l2 where l2.a = l1.a) sum_b from l l1"),
      Row(1, 4.0) :: Row(1, 4.0) :: Row(2, 2.0) :: Row(2, 2.0) :: Row(3, 3.0) ::
      Row(null, null) :: Row(null, null) :: Row(6, null) :: Nil)
  }

  test("correlated scalar subquery in select (null safe)") {
    checkAnswer(
      sql("select a, (select sum(b) from l l2 where l2.a <=> l1.a) sum_b from l l1"),
      Row(1, 4.0) :: Row(1, 4.0) :: Row(2, 2.0) :: Row(2, 2.0) :: Row(3, 3.0) ::
        Row(null, 5.0) :: Row(null, 5.0) :: Row(6, null) :: Nil)
  }

  test("correlated scalar subquery in aggregate") {
    checkAnswer(
      sql("select a, (select sum(d) from r where a = c) sum_d from l l1 group by 1, 2"),
      Row(1, null) :: Row(2, 6.0) :: Row(3, 2.0) :: Row(null, null) :: Row(6, null) :: Nil)
  }

  test("SPARK-34269: correlated subquery with view in aggregate's grouping expression") {
    withTable("tr") {
      withView("vr") {
        r.write.saveAsTable("tr")
        sql("create view vr as select * from tr")
        checkAnswer(
          sql("select a, (select sum(d) from vr where a = c) sum_d from l l1 group by 1, 2"),
          Row(1, null) :: Row(2, 6.0) :: Row(3, 2.0) :: Row(null, null) :: Row(6, null) :: Nil)
      }
    }
  }

  test("SPARK-18504 extra GROUP BY column in correlated scalar subquery is not permitted") {
    withTempView("v") {
      Seq((1, 1), (1, 2)).toDF("c1", "c2").createOrReplaceTempView("v")
      val exception = intercept[SparkRuntimeException] {
        sql("select (select sum(-1) from v t2 where t1.c2 = t2.c1 group by t2.c2) sum from v t1").
          collect()
      }
      checkError(
        exception,
        condition = "SCALAR_SUBQUERY_TOO_MANY_ROWS"
      )
    }
  }

  test("non-aggregated correlated scalar subquery") {
    val exception1 = intercept[SparkRuntimeException] {
      sql("select a, (select b from l l2 where l2.a = l1.a) sum_b from l l1").collect()
    }
    checkError(
      exception1,
      condition = "SCALAR_SUBQUERY_TOO_MANY_ROWS"
    )
    checkAnswer(
      sql("select a, (select b from l l2 where l2.a = l1.a group by 1) sum_b from l l1"),
      Row(1, 2.0) :: Row(1, 2.0) :: Row(2, 1.0) :: Row(2, 1.0) :: Row(3, 3.0) ::
        Row(null, null) :: Row(null, null) :: Row(6, null) :: Nil
    )
  }

  test("non-equal correlated scalar subquery") {
    checkAnswer(
      sql("select a, (select sum(b) from l l2 where l2.a < l1.a) sum_b from l l1"),
      Seq(Row(1, null), Row(1, null), Row(2, 4), Row(2, 4), Row(3, 6), Row(null, null),
        Row(null, null), Row(6, 9)))
  }

  test("disjunctive correlated scalar subquery") {
    checkAnswer(
      sql("""
        |select a
        |from   l
        |where  (select count(*)
        |        from   r
        |        where (a = c and d = 2.0) or (a = c and d = 1.0)) > 0
        """.stripMargin),
      Row(3) :: Nil)
  }

  test("SPARK-15370: COUNT bug in WHERE clause (Filter)") {
    // Case 1: Canonical example of the COUNT bug
    checkAnswer(
      sql("select l.a from l where (select count(*) from r where l.a = r.c) < l.a"),
      Row(1) :: Row(1) :: Row(3) :: Row(6) :: Nil)
    // Case 2: count(*) = 0; could be rewritten to NOT EXISTS but currently uses
    // a rewrite that is vulnerable to the COUNT bug
    checkAnswer(
      sql("select l.a from l where (select count(*) from r where l.a = r.c) = 0"),
      Row(1) :: Row(1) :: Row(null) :: Row(null) :: Nil)
    // Case 3: COUNT bug without a COUNT aggregate
    checkAnswer(
      sql("select l.a from l where (select sum(r.d) is null from r where l.a = r.c)"),
      Row(1) :: Row(1) ::Row(null) :: Row(null) :: Row(6) :: Nil)
  }

  test("SPARK-15370: COUNT bug in SELECT clause (Project)") {
    checkAnswer(
      sql("select a, (select count(*) from r where l.a = r.c) as cnt from l"),
      Row(1, 0) :: Row(1, 0) :: Row(2, 2) :: Row(2, 2) :: Row(3, 1) :: Row(null, 0)
        :: Row(null, 0) :: Row(6, 1) :: Nil)
  }

  test("SPARK-15370: COUNT bug in HAVING clause (Filter)") {
    checkAnswer(
      sql("select l.a as grp_a from l group by l.a " +
        "having (select count(*) from r where grp_a = r.c) = 0 " +
        "order by grp_a"),
      Row(null) :: Row(1) :: Nil)
  }

  test("SPARK-15370: COUNT bug in Aggregate") {
    checkAnswer(
      sql("select l.a as aval, sum((select count(*) from r where l.a = r.c)) as cnt " +
        "from l group by l.a order by aval"),
      Row(null, 0) :: Row(1, 0) :: Row(2, 4) :: Row(3, 1) :: Row(6, 1)  :: Nil)
  }

  test("SPARK-15370: COUNT bug negative examples") {
    // Case 1: Potential COUNT bug case that was working correctly prior to the fix
    checkAnswer(
      sql("select l.a from l where (select sum(r.d) from r where l.a = r.c) is null"),
      Row(1) :: Row(1) :: Row(null) :: Row(null) :: Row(6) :: Nil)
    // Case 2: COUNT aggregate but no COUNT bug due to > 0 test.
    checkAnswer(
      sql("select l.a from l where (select count(*) from r where l.a = r.c) > 0"),
      Row(2) :: Row(2) :: Row(3) :: Row(6) :: Nil)
    // Case 3: COUNT inside aggregate expression but no COUNT bug.
    checkAnswer(
      sql("select l.a from l where (select count(*) + sum(r.d) from r where l.a = r.c) = 0"),
      Nil)
  }

  test("SPARK-15370: COUNT bug in subquery in subquery in subquery") {
    checkAnswer(
      sql("""select l.a from l
            |where (
            |    select cntPlusOne + 1 as cntPlusTwo from (
            |        select cnt + 1 as cntPlusOne from (
            |            select sum(r.c) s, count(*) cnt from r where l.a = r.c having cnt = 0
            |        )
            |    )
            |) = 2""".stripMargin),
      Row(1) :: Row(1) :: Row(null) :: Row(null) :: Nil)
  }

  test("SPARK-15370: COUNT bug with nasty predicate expr") {
    checkAnswer(
      sql("select l.a from l where " +
        "(select case when count(*) = 1 then null else count(*) end as cnt " +
        "from r where l.a = r.c) = 0"),
      Row(1) :: Row(1) :: Row(null) :: Row(null) :: Nil)
  }

  test("SPARK-15370: COUNT bug with attribute ref in subquery input and output ") {
    checkAnswer(
      sql(
        """
          |select l.b, (select (min(r.c) + count(*)) is null
          |from r
          |where l.a = r.c) from l
        """.stripMargin),
      Row(1.0, false) :: Row(1.0, false) :: Row(2.0, true) :: Row(2.0, true) ::
        Row(3.0, false) :: Row(5.0, true) :: Row(null, false) :: Row(null, true) :: Nil)
  }

  test("SPARK-43098: no COUNT bug with group-by") {
    checkAnswer(
      sql(
        """
          |select l.b, (select (r.c + count(*)) is null
          |from r
          |where l.a = r.c group by r.c) from l
        """.stripMargin),
      Row(1.0, false) :: Row(1.0, false) :: Row(2.0, null) :: Row(2.0, null) ::
        Row(3.0, false) :: Row(5.0, null) :: Row(null, false) :: Row(null, null) :: Nil)
  }

  test("SPARK-16804: Correlated subqueries containing LIMIT - 1") {
    withTempView("onerow") {
      Seq(1).toDF("c1").createOrReplaceTempView("onerow")

      checkAnswer(
        sql(
          """
            | select c1 from onerow t1
            | where exists (select 1 from onerow t2 where t1.c1=t2.c1)
            | and   exists (select 1 from onerow LIMIT 1)""".stripMargin),
        Row(1) :: Nil)
    }
  }

  test("SPARK-16804: Correlated subqueries containing LIMIT - 2") {
    withTempView("onerow") {
      Seq(1).toDF("c1").createOrReplaceTempView("onerow")

      checkAnswer(
        sql(
          """
            | select c1 from onerow t1
            | where exists (select 1
            |               from   (select c1 from onerow t2 LIMIT 1) t2
            |               where  t1.c1=t2.c1)""".stripMargin),
        Row(1) :: Nil)
    }
  }

  test("SPARK-17337: Incorrect column resolution leads to incorrect results") {
    withTempView("t1", "t2") {
      Seq(1, 2).toDF("c1").createOrReplaceTempView("t1")
      Seq(1).toDF("c2").createOrReplaceTempView("t2")

      checkAnswer(
        sql(
          """
            | select *
            | from   (select t2.c2+1 as c3
            |         from   t1 left join t2 on t1.c1=t2.c2) t3
            | where  c3 not in (select c2 from t2)""".stripMargin),
        Row(2) :: Nil)
     }
   }

   test("SPARK-17348: Correlated subqueries with non-equality predicate (good case)") {
     withTempView("t1", "t2") {
       Seq((1, 1)).toDF("c1", "c2").createOrReplaceTempView("t1")
       Seq((1, 1), (2, 0)).toDF("c1", "c2").createOrReplaceTempView("t2")

       // Simple case
       checkAnswer(
         sql(
           """
             | select c1
             | from   t1
             | where  c1 in (select t2.c1
             |               from   t2
             |               where  t1.c2 >= t2.c2)""".stripMargin),
         Row(1) :: Nil)

       // More complex case with OR predicate
       checkAnswer(
         sql(
           """
             | select t1.c1
             | from   t1, t1 as t3
             | where  t1.c1 = t3.c1
             | and    (t1.c1 in (select t2.c1
             |                   from   t2
             |                   where  t1.c2 >= t2.c2
             |                          or t3.c2 < t2.c2)
             |         or t1.c2 >= 0)""".stripMargin),
         Row(1) :: Nil)
    }
  }

  test("SPARK-17348: Correlated subqueries with non-equality predicate (error case)") {
    withTempView("t1", "t2", "t3", "t4") {
      Seq((1, 1)).toDF("c1", "c2").createOrReplaceTempView("t1")
      Seq((1, 1), (2, 0)).toDF("c1", "c2").createOrReplaceTempView("t2")
      Seq((2, 1)).toDF("c1", "c2").createOrReplaceTempView("t3")
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t4")

      checkAnswer(
        sql(
          """
            | select t1.c1
            | from   t1
            | where  t1.c1 in (select max(t2.c1)
            |                  from   t2
            |                  where  t1.c2 >= t2.c2)""".stripMargin),
        Nil)

      // Same but with a COUNT aggregate
      checkAnswer(
        sql(
          """
            | select t1.c1
            | from   t1
            | where  t1.c1 in (select count(t2.c1)
            |                  from   t2
            |                  where  t1.c2 <= t2.c2)""".stripMargin),
        Row(1) :: Nil)

      // Add a HAVING on top and augmented within an OR predicate
      checkAnswer(
        sql(
          """
            | select t1.c1
            | from   t1
            | where  t1.c1 in (select max(t2.c1)
            |                  from   t2
            |                  where  t1.c2 >= t2.c2
            |                  having count(*) > 0 )
            |         or t1.c2 >= 0""".stripMargin),
        Row(1) :: Nil)

      checkAnswer(
        sql(
          """
            | select t1.c1
            | from   t1, t1 as t3
            | where  t1.c1 = t3.c1
            | and    (t1.c1 in (select max(t2.c1)
            |                   from   t2
            |                   where  t1.c2 = t2.c2
            |                          or t3.c2 = t2.c2)
            |        )""".stripMargin),
        Row(1) :: Nil)

      checkAnswer(
        sql(
          """
            | select c1
            | from   t3
            | where  c1 in (select max(t4.c1) over ()
            |               from   t4
            |               where t3.c2 <= t4.c2)""".stripMargin),
        Row(2) :: Nil)
    }
  }
  // This restriction applies to
  // the permutation of { LOJ, ROJ, FOJ } x { EXISTS, IN, scalar subquery }
  // where correlated predicates appears in right operand of LOJ,
  // or in left operand of ROJ, or in either operand of FOJ.
  // The test cases below cover the representatives of the patterns
  test("Correlated subqueries in outer joins") {
    withTempView("t1", "t2", "t3") {
      Seq(1).toDF("c1").createOrReplaceTempView("t1")
      Seq(2).toDF("c1").createOrReplaceTempView("t2")
      Seq(1).toDF("c1").createOrReplaceTempView("t3")

      // Left outer join (LOJ) in IN subquery context
      val exception1 = intercept[AnalysisException] {
        sql(
          """
            | select t1.c1
            | from   t1
            | where  1 IN (select 1
            |              from   t3 left outer join
            |                     (select c1 from t2 where t1.c1 = 2) t2
            |                     on t2.c1 = t3.c1)""".stripMargin).collect()
      }
      checkErrorMatchPVals(
        exception1,
        condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED",
        parameters = Map("treeNode" -> "(?s).*"),
        sqlState = None,
        context = ExpectedContext(
          fragment = "select c1 from t2 where t1.c1 = 2",
          start = 111,
          stop = 143))

      // Right outer join (ROJ) in EXISTS subquery context
      val exception2 = intercept[AnalysisException] {
        sql(
          """
            | select t1.c1
            | from   t1
            | where  exists (select 1
            |                from   (select c1 from t2 where t1.c1 = 2) t2
            |                       right outer join t3
            |                       on t2.c1 = t3.c1)""".stripMargin).collect()
      }
      checkErrorMatchPVals(
        exception2,
        condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED",
        parameters = Map("treeNode" -> "(?s).*"),
        sqlState = None,
        context = ExpectedContext(
          fragment = "select c1 from t2 where t1.c1 = 2",
          start = 75,
          stop = 107))

      // SPARK-18578: Full outer join (FOJ) in scalar subquery context
      val exception3 = intercept[AnalysisException] {
        sql(
          """
            | select (select max(1)
            |         from   (select c1 from  t2 where t1.c1 = 2 and t1.c1=t2.c1) t2
            |                full join t3
            |                on t2.c1=t3.c1)
            | from   t1""".stripMargin).collect()
      }
      checkErrorMatchPVals(
        exception3,
        condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED",
        parameters = Map("treeNode" -> "(?s).*"),
        sqlState = None,
        context = ExpectedContext(
          fragment = "select c1 from  t2 where t1.c1 = 2 and t1.c1=t2.c1",
          start = 41,
          stop = 90))
    }
  }

  test("SPARK-36124: Correlated subqueries with union") {
    withTempView("t0", "t1", "t2") {
      Seq((1, 1), (2, 0)).toDF("t0a", "t0b").createOrReplaceTempView("t0")
      Seq((1, 1, 3)).toDF("t1a", "t1b", "t1c").createOrReplaceTempView("t1")
      Seq((1, 1, 5), (2, 2, 7)).toDF("t2a", "t2b", "t2c").createOrReplaceTempView("t2")

      // Union with different outer refs
      val query =
        """
          | SELECT t0a, (SELECT sum(t1c) FROM
          |   (SELECT t1c
          |   FROM   t1
          |   WHERE  t1a = t0a
          |   UNION ALL
          |   SELECT t2c
          |   FROM   t2
          |   WHERE  t2b = t0b)
          | )
          | FROM t0""".stripMargin

      val df = sql(query)
      checkAnswer(df,
        Row(1, 8) :: Row(2, null) :: Nil)

      val optimizedPlan = df.queryExecution.optimizedPlan
      val aggregate = optimizedPlan.collectFirst { case a: Aggregate => a }.get
      assert(aggregate.groupingExpressions.size == 2)
      val union = optimizedPlan.collectFirst { case u: Union => u }.get
      assert(union.output.size == 3)
      assert(optimizedPlan.resolved)

      withSQLConf(SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "false") {
        val error = intercept[AnalysisException] { sql(query) }
        assert(error.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED")
      }
      withSQLConf(SQLConf.DECORRELATE_SET_OPS_ENABLED.key -> "false") {
        val error = intercept[AnalysisException] { sql(query) }
        assert(error.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED")
      }

      {
        // Union with same outer refs
        val df = sql(
            """
              | SELECT t0a, (SELECT sum(t1c) FROM
              |   (SELECT t1c
              |   FROM   t1
              |   WHERE  t1a = t0a
              |   UNION ALL
              |   SELECT t2c
              |   FROM   t2
              |   WHERE  t2a = t0a)
              | )
              | FROM t0""".stripMargin)
        checkAnswer(df,
          Row(1, 8) :: Row(2, 7) :: Nil)

        val optimizedPlan = df.queryExecution.optimizedPlan
        val aggregate = optimizedPlan.collectFirst { case a: Aggregate => a }.get
        assert(aggregate.groupingExpressions.size == 1)
        val union = optimizedPlan.collectFirst { case u: Union => u }.get
        assert(union.output.size == 2)
        assert(optimizedPlan.resolved)
      }
    }
  }

  test("SPARK-36124: Correlated subqueries with set ops") {
    withTempView("t0", "t1", "t2") {
      Seq((1, 1), (2, 0)).toDF("t0a", "t0b").createOrReplaceTempView("t0")
      Seq((1, 1, 3)).toDF("t1a", "t1b", "t1c").createOrReplaceTempView("t1")
      Seq((1, 1, 5), (2, 2, 7)).toDF("t2a", "t2b", "t2c").createOrReplaceTempView("t2")

      // Union with different outer refs
      for (setopType <- Seq("INTERSECT", "EXCEPT")) {
        for (distinctness <- Seq("ALL", "DISTINCT")) {
          val query =
            s"""
              | SELECT t0a, (SELECT sum(t1c) FROM
              |   (SELECT t1c
              |   FROM   t1
              |   WHERE  t1a = t0a
              |   ${setopType} ${distinctness}
              |   SELECT t2c
              |   FROM   t2
              |   WHERE  t2b = t0b)
              | )
              | FROM t0""".stripMargin

          val df = sql(query)
          val optimizedPlan = df.queryExecution.optimizedPlan
          val aggregate = optimizedPlan.collectFirst { case a: Aggregate => a }.get
          assert(aggregate.groupingExpressions.size == 2)
          if (distinctness == "DISTINCT") {
            if (setopType == "INTERSECT") {
              val join = optimizedPlan.collectFirst {
                case j @ Join(_, _, LeftSemi, _, _) => j
              }.get
              assert(splitConjunctivePredicates(join.condition.get).size == 3)
            } else {
              val join = optimizedPlan.collectFirst {
                case j @ Join(_, _, LeftAnti, _, _) => j
              }.get
              assert(splitConjunctivePredicates(join.condition.get).size == 3)
            }
          }
          assert(optimizedPlan.resolved)

          withSQLConf(SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "false") {
            val error = intercept[AnalysisException] { sql(query) }
            assert(error.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
              "ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED")
          }
          withSQLConf(SQLConf.DECORRELATE_SET_OPS_ENABLED.key -> "false") {
            val error = intercept[AnalysisException] { sql(query) }
            assert(error.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
              "ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED")
          }
        }
      }
    }
  }

  // Generate operator
  test("Correlated subqueries in LATERAL VIEW") {
    withTempView("t1", "t2") {
      Seq((1, 1), (2, 0)).toDF("c1", "c2").createOrReplaceTempView("t1")
      Seq[(Int, Array[Int])]((1, Array(1, 2)), (2, Array(-1, -3)))
        .toDF("c1", "arr_c2").createTempView("t2")
      checkAnswer(
        sql(
          """
          | SELECT c2
          | FROM t1
          | WHERE EXISTS (SELECT *
          |               FROM t2 LATERAL VIEW explode(arr_c2) q AS c2
                          WHERE t1.c1 = t2.c1)""".stripMargin),
        Row(1) :: Row(0) :: Nil)

      val exception1 = intercept[AnalysisException] {
        sql(
          """
            | SELECT c1
            | FROM t2
            | WHERE EXISTS (SELECT *
            |               FROM t1 LATERAL VIEW explode(t2.arr_c2) q AS c2
            |               WHERE t1.c1 = t2.c1)
          """.stripMargin)
      }
      checkError(
        exception1,
        condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.CORRELATED_REFERENCE",
        parameters = Map("sqlExprs" -> "\"explode(arr_c2)\""),
        context = ExpectedContext(
          fragment = "LATERAL VIEW explode(t2.arr_c2) q AS c2",
          start = 68,
          stop = 106)
      )
    }
  }

  test("SPARK-19933 Do not eliminate top-level aliases in sub-queries") {
    withTempView("t1", "t2") {
      spark.range(4).createOrReplaceTempView("t1")
      checkAnswer(
        sql("select * from t1 where id in (select id as id from t1)"),
        Row(0) :: Row(1) :: Row(2) :: Row(3) :: Nil)

      spark.range(2).createOrReplaceTempView("t2")
      checkAnswer(
        sql("select * from t1 where id in (select id as id from t2)"),
        Row(0) :: Row(1) :: Nil)
    }
  }

  test("ListQuery and Exists should work even no correlated references") {
    checkAnswer(
      sql("select * from l, r where l.a = r.c AND (r.d in (select d from r) OR l.a >= 1)"),
      Row(2, 1.0, 2, 3.0) :: Row(2, 1.0, 2, 3.0) :: Row(2, 1.0, 2, 3.0) ::
        Row(2, 1.0, 2, 3.0) :: Row(3.0, 3.0, 3, 2.0) :: Row(6, null, 6, null) :: Nil)
    checkAnswer(
      sql("select * from l, r where l.a = r.c + 1 AND (exists (select * from r) OR l.a = r.c)"),
      Row(3, 3.0, 2, 3.0) :: Row(3, 3.0, 2, 3.0) :: Nil)
  }

  test("SPARK-20688: correctly check analysis for scalar sub-queries") {
    withTempView("v") {
      Seq(1 -> "a").toDF("i", "j").createOrReplaceTempView("v")
      val query = "SELECT (SELECT count(*) FROM v WHERE a = 1)"
      checkError(
        exception =
          intercept[AnalysisException](sql(query)),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        sqlState = None,
        parameters = Map(
          "objectName" -> "`a`",
          "proposal" -> "`i`, `j`"),
        context = ExpectedContext(
          fragment = "a",
          start = 37,
          stop = 37))
    }
  }

  test("SPARK-41912: Subquery does not validate CTE") {
    val df = sql("""
                   |    WITH
                   |    cte1 as (SELECT 1 col1),
                   |    cte2 as (SELECT (SELECT MAX(col1) FROM cte1))
                   |    SELECT * FROM cte1
                   |""".stripMargin
    )
    checkAnswer(df, Row(1) :: Nil)
  }

  test("SPARK-21835: Join in correlated subquery should be duplicateResolved: case 1") {
    withTable("t1") {
      withTempPath { path =>
        Seq(1 -> "a").toDF("i", "j").write.parquet(path.getCanonicalPath)
        sql(s"CREATE TABLE t1 USING parquet LOCATION '${path.toURI}'")

        val sqlText =
          """
            |SELECT * FROM t1 a
            |WHERE
            |NOT EXISTS (SELECT * FROM t1 b WHERE a.i = b.i)
          """.stripMargin
        val optimizedPlan = sql(sqlText).queryExecution.optimizedPlan
        val join = optimizedPlan.collectFirst { case j: Join => j }.get
        assert(join.duplicateResolved)
        assert(optimizedPlan.resolved)
      }
    }
  }

  test("SPARK-21835: Join in correlated subquery should be duplicateResolved: case 2") {
    withTable("t1", "t2", "t3") {
      withTempPath { path =>
        val data = Seq((1, 1, 1), (2, 0, 2))

        data.toDF("t1a", "t1b", "t1c").write.parquet(path.getCanonicalPath + "/t1")
        data.toDF("t2a", "t2b", "t2c").write.parquet(path.getCanonicalPath + "/t2")
        data.toDF("t3a", "t3b", "t3c").write.parquet(path.getCanonicalPath + "/t3")

        sql(s"CREATE TABLE t1 USING parquet LOCATION '${path.toURI}/t1'")
        sql(s"CREATE TABLE t2 USING parquet LOCATION '${path.toURI}/t2'")
        sql(s"CREATE TABLE t3 USING parquet LOCATION '${path.toURI}/t3'")

        val sqlText =
          s"""
             |SELECT *
             |FROM   (SELECT *
             |        FROM   t2
             |        WHERE  t2c IN (SELECT t1c
             |                       FROM   t1
             |                       WHERE  t1a = t2a)
             |        UNION
             |        SELECT *
             |        FROM   t3
             |        WHERE  t3a IN (SELECT t2a
             |                       FROM   t2
             |                       UNION ALL
             |                       SELECT t1a
             |                       FROM   t1
             |                       WHERE  t1b > 0)) t4
             |WHERE  t4.t2b IN (SELECT Min(t3b)
             |                          FROM   t3
             |                          WHERE  t4.t2a = t3a)
           """.stripMargin
        val optimizedPlan = sql(sqlText).queryExecution.optimizedPlan
        val joinNodes = optimizedPlan.collect { case j: Join => j }
        joinNodes.foreach(j => assert(j.duplicateResolved))
        assert(optimizedPlan.resolved)
      }
    }
  }

  test("SPARK-21835: Join in correlated subquery should be duplicateResolved: case 3") {
    val sqlText =
      """
        |SELECT * FROM l, r WHERE l.a = r.c + 1 AND
        |(EXISTS (SELECT * FROM r) OR l.a = r.c)
      """.stripMargin
    val optimizedPlan = sql(sqlText).queryExecution.optimizedPlan
    val join = optimizedPlan.collectFirst { case j: Join => j }.get
    assert(join.duplicateResolved)
    assert(optimizedPlan.resolved)
  }

  test("SPARK-23316: AnalysisException after max iteration reached for IN query") {
    // before the fix this would throw AnalysisException
    spark.range(10).where("(id,id) in (select id, null from range(3))").count()
  }

  test("SPARK-24085 scalar subquery in partitioning expression") {
    withTable("parquet_part") {
      Seq("1" -> "a", "2" -> "a", "3" -> "b", "4" -> "b")
        .toDF("id_value", "id_type")
        .write
        .mode(SaveMode.Overwrite)
        .partitionBy("id_type")
        .format("parquet")
        .saveAsTable("parquet_part")
      checkAnswer(
        sql("SELECT * FROM parquet_part WHERE id_type = (SELECT 'b')"),
        Row("3", "b") :: Row("4", "b") :: Nil)
    }
  }

  private def getNumSortsInQuery(query: String): Int = {
    val plan = sql(query).queryExecution.optimizedPlan
    getNumSorts(plan) + getSubqueryExpressions(plan).map{s => getNumSorts(s.plan)}.sum
  }

  private def getSubqueryExpressions(plan: LogicalPlan): Seq[SubqueryExpression] = {
    val subqueryExpressions = ArrayBuffer.empty[SubqueryExpression]
    plan transformAllExpressions {
      case s: SubqueryExpression =>
        subqueryExpressions ++= (getSubqueryExpressions(s.plan) :+ s)
        s
    }
    subqueryExpressions.toSeq
  }

  private def getNumSorts(plan: LogicalPlan): Int = {
    plan.collect { case s: Sort => s }.size
  }

  test("SPARK-23957 Remove redundant sort from subquery plan(in subquery)") {
    withTempView("t1", "t2", "t3") {
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t1")
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t2")
      Seq((1, 1, 1), (2, 2, 2)).toDF("c1", "c2", "c3").createOrReplaceTempView("t3")

      // Simple order by
      val query1 =
        """
           |SELECT c1 FROM t1
           |WHERE
           |c1 IN (SELECT c1 FROM t2 ORDER BY c1)
        """.stripMargin
      assert(getNumSortsInQuery(query1) == 0)

      // Nested order bys
      val query2 =
        """
           |SELECT c1
           |FROM   t1
           |WHERE  c1 IN (SELECT c1
           |              FROM   (SELECT *
           |                      FROM   t2
           |                      ORDER  BY c2)
           |              ORDER  BY c1)
        """.stripMargin
      assert(getNumSortsInQuery(query2) == 0)

      // nested IN
      val query3 =
        """
           |SELECT c1
           |FROM   t1
           |WHERE  c1 IN (SELECT c1
           |              FROM   t2
           |              WHERE  c1 IN (SELECT c1
           |                            FROM   t3
           |                            WHERE  c1 = 1
           |                            ORDER  BY c3)
           |              ORDER  BY c2)
        """.stripMargin
      assert(getNumSortsInQuery(query3) == 0)

      // Complex subplan and multiple sorts
      val query4 =
        """
           |SELECT c1
           |FROM   t1
           |WHERE  c1 IN (SELECT c1
           |              FROM   (SELECT c1, c2, count(*)
           |                      FROM   t2
           |                      GROUP BY c1, c2
           |                      HAVING count(*) > 0
           |                      ORDER BY c2)
           |              ORDER  BY c1)
        """.stripMargin
      assert(getNumSortsInQuery(query4) == 0)

      // Join in subplan
      val query5 =
        """
           |SELECT c1 FROM t1
           |WHERE
           |c1 IN (SELECT t2.c1 FROM t2, t3
           |       WHERE t2.c1 = t3.c1
           |       ORDER BY t2.c1)
        """.stripMargin
      assert(getNumSortsInQuery(query5) == 0)

      val query6 =
        """
           |SELECT c1
           |FROM   t1
           |WHERE  (c1, c2) IN (SELECT c1, max(c2)
           |                    FROM   (SELECT c1, c2, count(*)
           |                            FROM   t2
           |                            GROUP BY c1, c2
           |                            HAVING count(*) > 0
           |                            ORDER BY c2)
           |                    GROUP BY c1
           |                    HAVING max(c2) > 0
           |                    ORDER  BY c1)
        """.stripMargin

      assert(getNumSortsInQuery(query6) == 0)

      // Cases when sort is not removed from the plan
      // Limit on top of sort
      val query7 =
        """
           |SELECT c1 FROM t1
           |WHERE
           |c1 IN (SELECT c1 FROM t2 ORDER BY c1 limit 1)
        """.stripMargin
      assert(getNumSortsInQuery(query7) == 1)

      // Sort below a set operations (intersect, union)
      val query8 =
        """
           |SELECT c1 FROM t1
           |WHERE
           |c1 IN ((
           |        SELECT c1 + 1 AS c1 FROM t2
           |        ORDER BY c1
           |       )
           |       UNION
           |       (
           |         SELECT c1 + 2 AS c1 FROM t2
           |         ORDER BY c1
           |       ))
        """.stripMargin
      assert(getNumSortsInQuery(query8) == 2)
    }
  }

  test("SPARK-23957 Remove redundant sort from subquery plan(exists subquery)") {
    withTempView("t1", "t2", "t3") {
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t1")
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t2")
      Seq((1, 1, 1), (2, 2, 2)).toDF("c1", "c2", "c3").createOrReplaceTempView("t3")

      // Simple order by exists correlated
      val query1 =
        """
           |SELECT c1 FROM t1
           |WHERE
           |EXISTS (SELECT t2.c1 FROM t2 WHERE t1.c1 = t2.c1 ORDER BY t2.c1)
        """.stripMargin
      assert(getNumSortsInQuery(query1) == 0)

      // Nested order by and correlated.
      val query2 =
        """
           |SELECT c1
           |FROM   t1
           |WHERE  EXISTS (SELECT c1
           |               FROM (SELECT *
           |                     FROM   t2
           |                     WHERE t2.c1 = t1.c1
           |                     ORDER  BY t2.c2) t2
           |               ORDER BY t2.c1)
        """.stripMargin
      assert(getNumSortsInQuery(query2) == 0)

      // nested EXISTS
      val query3 =
        """
           |SELECT c1
           |FROM   t1
           |WHERE  EXISTS (SELECT c1
           |               FROM t2
           |               WHERE EXISTS (SELECT c1
           |                             FROM   t3
           |                             WHERE  t3.c1 = t2.c1
           |                             ORDER  BY c3)
           |               AND t2.c1 = t1.c1
           |               ORDER BY c2)
        """.stripMargin
      assert(getNumSortsInQuery(query3) == 0)

      // Cases when sort is not removed from the plan
      // Limit on top of sort
      val query4 =
        """
           |SELECT c1 FROM t1
           |WHERE
           |EXISTS (SELECT t2.c1 FROM t2 WHERE t2.c1 = 1 ORDER BY t2.c1 limit 1)
        """.stripMargin
      assert(getNumSortsInQuery(query4) == 1)

      // Sort below a set operations (intersect, union)
      val query5 =
        """
           |SELECT c1 FROM t1
           |WHERE
           |EXISTS ((
           |        SELECT c1 FROM t2
           |        WHERE t2.c1 = 1
           |        ORDER BY t2.c1
           |        )
           |        UNION
           |        (
           |         SELECT c1 FROM t2
           |         WHERE t2.c1 = 2
           |         ORDER BY t2.c1
           |        ))
        """.stripMargin
      assert(getNumSortsInQuery(query5) == 2)
    }
  }

  ignore("SPARK-23957 Remove redundant sort from subquery plan(scalar subquery)") {
    withTempView("t1", "t2", "t3") {
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t1")
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t2")
      Seq((1, 1, 1), (2, 2, 2)).toDF("c1", "c2", "c3").createOrReplaceTempView("t3")

      // Two scalar subqueries in OR
      val query1 =
        """
          |SELECT * FROM t1
          |WHERE  c1 = (SELECT max(t2.c1)
          |             FROM   t2
          |             ORDER BY max(t2.c1))
          |OR     c2 = (SELECT min(t3.c2)
          |             FROM   t3
          |             WHERE  t3.c1 = 1
          |             ORDER BY min(t3.c2))
        """.stripMargin
      assert(getNumSortsInQuery(query1) == 0)

      // scalar subquery - groupby and having
      val query2 =
        """
          |SELECT *
          |FROM   t1
          |WHERE  c1 = (SELECT   max(t2.c1)
          |             FROM     t2
          |             GROUP BY t2.c1
          |             HAVING   count(*) >= 1
          |             ORDER BY max(t2.c1))
        """.stripMargin
      assert(getNumSortsInQuery(query2) == 0)

      // nested scalar subquery
      val query3 =
        """
          |SELECT *
          |FROM   t1
          |WHERE  c1 = (SELECT   max(t2.c1)
          |             FROM     t2
          |             WHERE c1 = (SELECT max(t3.c1)
          |                         FROM t3
          |                         WHERE t3.c1 = 1
          |                         GROUP BY t3.c1
          |                         ORDER BY max(t3.c1)
          |                        )
          |              GROUP BY t2.c1
          |              HAVING   count(*) >= 1
          |              ORDER BY max(t2.c1))
        """.stripMargin
      assert(getNumSortsInQuery(query3) == 0)

      // Scalar subquery in projection
      val query4 =
        """
          |SELECT (SELECT min(c1) from t1 group by c1 order by c1)
          |FROM t1
          |WHERE t1.c1 = 1
        """.stripMargin
      assert(getNumSortsInQuery(query4) == 0)

      // Limit on top of sort prevents it from being pruned.
      val query5 =
        """
          |SELECT *
          |FROM   t1
          |WHERE  c1 = (SELECT   max(t2.c1)
          |             FROM     t2
          |             WHERE c1 = (SELECT max(t3.c1)
          |                         FROM t3
          |                         WHERE t3.c1 = 1
          |                         GROUP BY t3.c1
          |                         ORDER BY max(t3.c1)
          |                         )
          |             GROUP BY t2.c1
          |             HAVING   count(*) >= 1
          |             ORDER BY max(t2.c1)
          |             LIMIT 1)
        """.stripMargin
      assert(getNumSortsInQuery(query5) == 1)
    }
  }

  test("Cannot remove sort for floating-point order-sensitive aggregates from subquery") {
    Seq("float", "double").foreach { typeName =>
      Seq("SUM", "AVG", "KURTOSIS", "SKEWNESS", "STDDEV_POP", "STDDEV_SAMP",
          "VAR_POP", "VAR_SAMP").foreach { aggName =>
        val query =
          s"""
            |SELECT k, $aggName(v) FROM (
            |  SELECT k, v
            |  FROM VALUES (1, $typeName(2.0)), (2, $typeName(1.0)) t(k, v)
            |  ORDER BY v)
            |GROUP BY k
          """.stripMargin
        assert(getNumSortsInQuery(query) == 1)
      }
    }
  }

  test("SPARK-26893: Allow pushdown of partition pruning subquery filters to file source") {
    withTable("a", "b") {
      spark.range(4).selectExpr("id", "id % 2 AS p").write.partitionBy("p").saveAsTable("a")
      spark.range(2).write.saveAsTable("b")

      val df = sql("SELECT * FROM a WHERE p <= (SELECT MIN(id) FROM b)")
      checkAnswer(df, Seq(Row(0, 0), Row(2, 0)))
      // need to execute the query before we can examine fs.inputRDDs()
      assert(stripAQEPlan(df.queryExecution.executedPlan) match {
        case WholeStageCodegenExec(ColumnarToRowExec(InputAdapter(fs: FileSourceScanExec))) =>
          fs.partitionFilters.exists(ExecSubqueryExpression.hasSubquery) &&
            fs.inputRDDs().forall(
              _.asInstanceOf[FileScanRDD].filePartitions.forall(
                _.files.forall(_.urlEncodedPath.contains("p=0"))))
        case _ => false
      })
    }
  }

  test("SPARK-26078: deduplicate fake self joins for IN subqueries") {
    withTempView("a", "b") {
      Seq("a" -> 2, "b" -> 1).toDF("id", "num").createTempView("a")
      Seq("a" -> 2, "b" -> 1).toDF("id", "num").createTempView("b")

      val df1 = spark.sql(
        """
          |SELECT id,num,source FROM (
          |  SELECT id, num, 'a' as source FROM a
          |  UNION ALL
          |  SELECT id, num, 'b' as source FROM b
          |) AS c WHERE c.id IN (SELECT id FROM b WHERE num = 2)
        """.stripMargin)
      checkAnswer(df1, Seq(Row("a", 2, "a"), Row("a", 2, "b")))
      val df2 = spark.sql(
        """
          |SELECT id,num,source FROM (
          |  SELECT id, num, 'a' as source FROM a
          |  UNION ALL
          |  SELECT id, num, 'b' as source FROM b
          |) AS c WHERE c.id NOT IN (SELECT id FROM b WHERE num = 2)
        """.stripMargin)
      checkAnswer(df2, Seq(Row("b", 1, "a"), Row("b", 1, "b")))
      val df3 = spark.sql(
        """
          |SELECT id,num,source FROM (
          |  SELECT id, num, 'a' as source FROM a
          |  UNION ALL
          |  SELECT id, num, 'b' as source FROM b
          |) AS c WHERE c.id IN (SELECT id FROM b WHERE num = 2) OR
          |c.id IN (SELECT id FROM b WHERE num = 3)
        """.stripMargin)
      checkAnswer(df3, Seq(Row("a", 2, "a"), Row("a", 2, "b")))
    }
  }

  test("SPARK-27279: Reuse Subquery", DisableAdaptiveExecution("reuse is dynamic in AQE")) {
    Seq(true, false).foreach { reuse =>
      withSQLConf(SQLConf.SUBQUERY_REUSE_ENABLED.key -> reuse.toString) {
        val df = sql(
          """
            |SELECT (SELECT avg(key) FROM testData) + (SELECT avg(key) FROM testData)
            |FROM testData
            |LIMIT 1
          """.stripMargin)

        var countSubqueryExec = 0
        var countReuseSubqueryExec = 0
        df.queryExecution.executedPlan.transformAllExpressions {
          case s @ ScalarSubquery(_: SubqueryExec, _) =>
            countSubqueryExec = countSubqueryExec + 1
            s
          case s @ ScalarSubquery(_: ReusedSubqueryExec, _) =>
            countReuseSubqueryExec = countReuseSubqueryExec + 1
            s
        }

        if (reuse) {
          assert(countSubqueryExec == 1, "Subquery reusing not working correctly")
          assert(countReuseSubqueryExec == 1, "Subquery reusing not working correctly")
        } else {
          assert(countSubqueryExec == 2, "expect 2 SubqueryExec when not reusing")
          assert(countReuseSubqueryExec == 0,
            "expect 0 ReusedSubqueryExec when not reusing")
        }
      }
    }
  }

  test("Scalar subquery name should start with scalar-subquery#") {
    val df = sql("SELECT a FROM l WHERE a = (SELECT max(c) FROM r WHERE c = 1)".stripMargin)
    val subqueryExecs: ArrayBuffer[SubqueryExec] = ArrayBuffer.empty
    df.queryExecution.executedPlan.transformAllExpressions {
      case s @ ScalarSubquery(p: SubqueryExec, _) =>
        subqueryExecs += p
        s
    }
    assert(subqueryExecs.forall(_.name.startsWith("scalar-subquery#")),
          "SubqueryExec name should start with scalar-subquery#")
  }

  test("SPARK-28441: COUNT bug in WHERE clause (Filter) with PythonUDF") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val pythonTestUDF = TestPythonUDF(name = "udf")
    registerTestUDF(pythonTestUDF, spark)

    // Case 1: Canonical example of the COUNT bug
    checkAnswer(
      sql("SELECT l.a FROM l WHERE (SELECT udf(count(*)) FROM r WHERE l.a = r.c) < l.a"),
      Row(1) :: Row(1) :: Row(3) :: Row(6) :: Nil)
    // Case 2: count(*) = 0; could be rewritten to NOT EXISTS but currently uses
    // a rewrite that is vulnerable to the COUNT bug
    checkAnswer(
      sql("SELECT l.a FROM l WHERE (SELECT udf(count(*)) FROM r WHERE l.a = r.c) = 0"),
      Row(1) :: Row(1) :: Row(null) :: Row(null) :: Nil)
    // Case 3: COUNT bug without a COUNT aggregate
    checkAnswer(
      sql("SELECT l.a FROM l WHERE (SELECT udf(sum(r.d)) is null FROM r WHERE l.a = r.c)"),
      Row(1) :: Row(1) ::Row(null) :: Row(null) :: Row(6) :: Nil)
  }

  test("SPARK-28441: COUNT bug in SELECT clause (Project) with PythonUDF") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val pythonTestUDF = TestPythonUDF(name = "udf")
    registerTestUDF(pythonTestUDF, spark)

    checkAnswer(
      sql("SELECT a, (SELECT udf(count(*)) FROM r WHERE l.a = r.c) AS cnt FROM l"),
      Row(1, 0) :: Row(1, 0) :: Row(2, 2) :: Row(2, 2) :: Row(3, 1) :: Row(null, 0)
        :: Row(null, 0) :: Row(6, 1) :: Nil)
  }

  test("SPARK-28441: COUNT bug in HAVING clause (Filter) with PythonUDF") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val pythonTestUDF = TestPythonUDF(name = "udf")
    registerTestUDF(pythonTestUDF, spark)

    checkAnswer(
      sql("""
            |SELECT
            |  l.a AS grp_a
            |FROM l GROUP BY l.a
            |HAVING
            |  (
            |    SELECT udf(count(*)) FROM r WHERE grp_a = r.c
            |  ) = 0
            |ORDER BY grp_a""".stripMargin),
      Row(null) :: Row(1) :: Nil)
  }

  test("SPARK-28441: COUNT bug in Aggregate with PythonUDF") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val pythonTestUDF = TestPythonUDF(name = "udf")
    registerTestUDF(pythonTestUDF, spark)

    checkAnswer(
      sql("""
            |SELECT
            |  l.a AS aval,
            |  sum(
            |    (
            |      SELECT udf(count(*)) FROM r WHERE l.a = r.c
            |    )
            |  ) AS cnt
            |FROM l GROUP BY l.a ORDER BY aval""".stripMargin),
      Row(null, 0) :: Row(1, 0) :: Row(2, 4) :: Row(3, 1) :: Row(6, 1)  :: Nil)
  }

  test("SPARK-28441: COUNT bug negative examples with PythonUDF") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val pythonTestUDF = TestPythonUDF(name = "udf")
    registerTestUDF(pythonTestUDF, spark)

    // Case 1: Potential COUNT bug case that was working correctly prior to the fix
    checkAnswer(
      sql("SELECT l.a FROM l WHERE (SELECT udf(sum(r.d)) FROM r WHERE l.a = r.c) is null"),
      Row(1) :: Row(1) :: Row(null) :: Row(null) :: Row(6) :: Nil)
    // Case 2: COUNT aggregate but no COUNT bug due to > 0 test.
    checkAnswer(
      sql("SELECT l.a FROM l WHERE (SELECT udf(count(*)) FROM r WHERE l.a = r.c) > 0"),
      Row(2) :: Row(2) :: Row(3) :: Row(6) :: Nil)
    // Case 3: COUNT inside aggregate expression but no COUNT bug.
    checkAnswer(
      sql("""
            |SELECT
            |  l.a
            |FROM l
            |WHERE
            |  (
            |    SELECT udf(count(*)) + udf(sum(r.d))
            |    FROM r WHERE l.a = r.c
            |  ) = 0""".stripMargin),
      Nil)
  }

  test("SPARK-28441: COUNT bug in nested subquery with PythonUDF") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val pythonTestUDF = TestPythonUDF(name = "udf")
    registerTestUDF(pythonTestUDF, spark)

    checkAnswer(
      sql("""
            |SELECT l.a FROM l
            |WHERE (
            |    SELECT cntPlusOne + 1 AS cntPlusTwo FROM (
            |        SELECT cnt + 1 AS cntPlusOne FROM (
            |            SELECT udf(sum(r.c)) s, udf(count(*)) cnt FROM r WHERE l.a = r.c
            |                   HAVING cnt = 0
            |        )
            |    )
            |) = 2""".stripMargin),
      Row(1) :: Row(1) :: Row(null) :: Row(null) :: Nil)
  }

  test("SPARK-61482: a Python UDF over an aggregate in COUNT-bug handling runs only where " +
      "it is needed") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val inv = TestFailingPythonUDF(name = "inv")
    registerTestUDF(inv, spark)

    // Every outer row has matching inner rows, so count(*) is never 0. Before this change the
    // Python UDF was lifted out of the conditional branch and inv(0) from the zero-row result
    // was evaluated for every outer row, failing even here; now it runs only for outer rows
    // without matching inner rows, of which there are none.
    withTempView("lo", "ri") {
      Seq(2, 3, 6).toDF("a").createOrReplaceTempView("lo")
      Seq((2, 3.0), (2, 3.0), (3, 2.0), (6, 1.0)).toDF("c", "d").createOrReplaceTempView("ri")

      checkAnswer(
        sql("SELECT lo.a, (SELECT sum(x) FROM (SELECT inv(count(*)) AS x FROM ri " +
          "WHERE ri.c = lo.a)) FROM lo ORDER BY lo.a"),
        Row(2, 50) :: Row(3, 100) :: Row(6, 100) :: Nil)
      // The same in a LATERAL subquery.
      checkAnswer(
        sql("SELECT lo.a, t.x FROM lo, LATERAL (SELECT inv(count(*)) AS x FROM ri " +
          "WHERE ri.c = lo.a) t ORDER BY lo.a"),
        Row(2, 50) :: Row(3, 100) :: Row(6, 100) :: Nil)

      // With the config off, the UDF is evaluated for every row again and the query fails.
      withSQLConf(
          SQLConf.DECORRELATE_INNER_QUERY_COUNT_BUG_EVAL_UDF_CONDITIONALLY_ENABLED.key -> "false") {
        val e = intercept[Exception] {
          sql("SELECT lo.a, (SELECT sum(x) FROM (SELECT inv(count(*)) AS x FROM ri " +
            "WHERE ri.c = lo.a)) FROM lo").collect()
        }
        assert(e.getMessage.contains("ZeroDivisionError"))
      }
    }
  }

  test("SPARK-61482: a Python UDF over an aggregate is evaluated for the non-matching outer " +
      "rows and interleaved with the matching ones in input order") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    // Identity UDFs, so a non-matching outer row evaluates udf(0) = 0 and the query returns
    // results. Odd `a` have no matching `ri` row, so the conditional branch is taken and the UDF
    // is evaluated for them; even `a` match, so the UDF is skipped and the row streams. `udf` is
    // deterministic (its result over zero rows is reused), `rnd` is marked non-deterministic (so
    // it goes through the buffered path that interleaves the skipped rows back in order).
    val udf = TestPythonUDF(name = "udf")
    registerTestUDF(udf, spark)
    val rnd = TestPythonUDF(name = "rnd", deterministic = false)
    registerTestUDF(rnd, spark)

    withTempView("lo", "ri") {
      (1 to 8).toDF("a").createOrReplaceTempView("lo")
      Seq(2, 4, 6, 8).toDF("c").createOrReplaceTempView("ri")

      // A small batch size, so the buffered path sends several batches rather than one.
      withSQLConf(SQLConf.PYTHON_UDF_MAX_RECORDS_PER_BATCH.key -> "2") {
        val expected = (1 to 8).map(a => Row(a, if (a % 2 == 0) 1 else 0))
        // Nested so that it is decorrelated through DecorrelateInnerQuery's domain join (a single
        // top-level aggregate would go through constructLeftJoins; see SPARK-61660).
        for (name <- Seq("udf", "rnd")) {
          val scalar = s"SELECT lo.a, (SELECT sum(x) FROM (SELECT $name(count(*)) AS x FROM ri " +
            "WHERE ri.c = lo.a)) FROM lo ORDER BY lo.a"
          checkAnswer(sql(scalar), expected)
          // The query gets the marker (the count-bug subquery is decorrelated into the main plan).
          assert(
            sql(scalar).queryExecution.optimizedPlan.exists(
              _.expressions.exists(_.exists(_.isInstanceOf[EvalOnlyWhen]))),
            s"the $name query should get an EvalOnlyWhen marker")
        }
        // The same through a LATERAL join.
        checkAnswer(
          sql("SELECT lo.a, t.x FROM lo, LATERAL (SELECT udf(count(*)) AS x FROM ri " +
            "WHERE ri.c = lo.a) t ORDER BY lo.a"),
          expected)
      }
    }
  }

  test("SPARK-61482: an IN subquery with a UDF over an aggregate runs the UDF only where " +
      "needed") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val inv = TestFailingPythonUDF(name = "inv")
    registerTestUDF(inv, spark)

    withTempView("lo", "ri") {
      // Every outer row matches, so inv(0) from the zero-row result must not run.
      Seq(2, 6).toDF("a").createOrReplaceTempView("lo")
      Seq(2, 6).toDF("c").createOrReplaceTempView("ri")
      // inv(count(*)) = inv(1) = 100 for each matching row, so 100 is in the subquery result;
      // RewritePredicateSubquery turns the IN predicate into a semi join.
      val in = "SELECT lo.a FROM lo WHERE 100 IN " +
        "(SELECT inv(count(*)) FROM ri WHERE ri.c = lo.a) ORDER BY lo.a"
      checkAnswer(sql(in), Row(2) :: Row(6) :: Nil)
      assert(
        sql(in).queryExecution.optimizedPlan.exists(
          _.expressions.exists(_.exists(_.isInstanceOf[EvalOnlyWhen]))),
        "the IN subquery should get an EvalOnlyWhen marker")
      // With the config off, inv(0) is evaluated for every row again and the query fails.
      withSQLConf(
          SQLConf.DECORRELATE_INNER_QUERY_COUNT_BUG_EVAL_UDF_CONDITIONALLY_ENABLED.key -> "false") {
        val e = intercept[Exception](sql(in).collect())
        assert(e.getMessage.contains("ZeroDivisionError"))
      }
      // An outer row with no matching row genuinely evaluates inv(0), so it still fails.
      sql("SELECT * FROM VALUES (2), (3), (6) AS t(a)").createOrReplaceTempView("lo")
      val e = intercept[Exception](sql(in).collect())
      assert(e.getMessage.contains("ZeroDivisionError"))
    }
  }

  test("SPARK-61482: an EXISTS subquery is unaffected, since its output is pruned") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val inv = TestFailingPythonUDF(name = "inv")
    registerTestUDF(inv, spark)

    withTempView("lo", "ri") {
      Seq(2, 6).toDF("a").createOrReplaceTempView("lo")
      Seq(2, 6).toDF("c").createOrReplaceTempView("ri")
      // The subquery's output (the UDF) is pruned before ExtractPythonUDFs runs, so inv is never
      // evaluated and the result does not depend on the config; no marker is added.
      val ex = "SELECT lo.a FROM lo WHERE EXISTS " +
        "(SELECT inv(count(*)) FROM ri WHERE ri.c = lo.a) ORDER BY lo.a"
      checkAnswer(sql(ex), Row(2) :: Row(6) :: Nil)
      assert(
        !sql(ex).queryExecution.optimizedPlan.exists(
          _.expressions.exists(_.exists(_.isInstanceOf[EvalOnlyWhen]))),
        "an EXISTS subquery should have no marker")
      withSQLConf(
          SQLConf.DECORRELATE_INNER_QUERY_COUNT_BUG_EVAL_UDF_CONDITIONALLY_ENABLED.key -> "false") {
        checkAnswer(sql(ex), Row(2) :: Row(6) :: Nil)
      }
    }
  }

  test("SPARK-61482: a scalar pandas UDF over an aggregate is evaluated through the row path") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPandasUDFs)

    // A scalar pandas UDF is evaluated by ArrowEvalPythonExec; with the marker's condition it
    // reads rows instead of columnar input. `pdf` is the identity, so a matching row (count 1)
    // gives 1 and a non-matching row gives pdf(0) = 0.
    val pdf = TestScalarPandasUDF(name = "pdf")
    registerTestUDF(pdf, spark)

    withTempView("lo", "ri") {
      (1 to 6).toDF("a").createOrReplaceTempView("lo")
      Seq(2, 4, 6).toDF("c").createOrReplaceTempView("ri")
      val scalar = "SELECT lo.a, (SELECT sum(x) FROM (SELECT pdf(count(*)) AS x FROM ri " +
        "WHERE ri.c = lo.a)) FROM lo ORDER BY lo.a"
      checkAnswer(sql(scalar), (1 to 6).map(a => Row(a, if (a % 2 == 0) 1 else 0)))
      // The pandas UDF (evaluated by ArrowEvalPythonExec) gets the marker; that it reads rows
      // rather than columnar input with a condition is covered by ExtractPythonUDFsSuite.
      assert(
        sql(scalar).queryExecution.optimizedPlan.exists(
          _.expressions.exists(_.exists(_.isInstanceOf[EvalOnlyWhen]))),
        "the pandas query should get an EvalOnlyWhen marker")
    }
  }

  test("SPARK-61482: a failing Python UDF over an aggregate still fails for a non-matching " +
      "outer row") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val inv = TestFailingPythonUDF(name = "inv")
    registerTestUDF(inv, spark)

    withTempView("lo", "ri") {
      // `3` has no matching row, so its zero-row count(*) = 0 reaches inv(0) and fails; the
      // matching rows never evaluate the UDF.
      Seq(2, 3, 6).toDF("a").createOrReplaceTempView("lo")
      Seq(2, 6).toDF("c").createOrReplaceTempView("ri")
      val e = intercept[Exception] {
        sql("SELECT lo.a, (SELECT sum(x) FROM (SELECT inv(count(*)) AS x FROM ri " +
          "WHERE ri.c = lo.a)) FROM lo").collect()
      }
      assert(e.getMessage.contains("ZeroDivisionError"))
    }
  }

  test("SPARK-61482: a guarded Python UDF keeps working and its plan has no marker") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val inv = TestFailingPythonUDF(name = "inv")
    registerTestUDF(inv, spark)

    // The UDF is guarded by the aggregate value, so over zero rows the branch folds away and no
    // UDF is left in the zero-row result; the marker is dropped and the plan matches the one
    // without this change, computing the same result for every outer row, matched or not.
    val guarded =
      "SELECT l.a, (SELECT sum(d) FROM (SELECT CASE WHEN count(*) = 0 THEN 0 " +
        "ELSE inv(100 div count(*)) END AS d FROM r WHERE r.c = l.a)) FROM l ORDER BY l.a"
    checkAnswer(
      sql(guarded),
      Row(null, 0) :: Row(null, 0) :: Row(1, 0) :: Row(1, 0) :: Row(2, 2) :: Row(2, 2) ::
        Row(3, 1) :: Row(6, 1) :: Nil)
    assert(
      !sql(guarded).queryExecution.optimizedPlan.exists(
        _.expressions.exists(_.exists(_.isInstanceOf[EvalOnlyWhen]))),
      "a guarded UDF should leave no EvalOnlyWhen marker in the plan")

    // An unguarded UDF over an aggregate keeps the marker.
    val unguarded =
      "SELECT l.a, (SELECT sum(d) FROM (SELECT inv(count(*)) AS d FROM r WHERE r.c = l.a)) " +
        "FROM l WHERE l.a IN (2, 3, 6)"
    assert(
      sql(unguarded).queryExecution.optimizedPlan.exists(
        _.expressions.exists(_.exists(_.isInstanceOf[EvalOnlyWhen]))),
      "an unguarded UDF over an aggregate should keep an EvalOnlyWhen marker")
  }

  test("SPARK-28441: COUNT bug with nasty predicate expr with PythonUDF") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val pythonTestUDF = TestPythonUDF(name = "udf")
    registerTestUDF(pythonTestUDF, spark)

    checkAnswer(
      sql("""
            |SELECT
            |  l.a
            |FROM l WHERE
            |  (
            |    SELECT CASE WHEN udf(count(*)) = 1 THEN null ELSE udf(count(*)) END AS cnt
            |    FROM r WHERE l.a = r.c
            |  ) = 0""".stripMargin),
      Row(1) :: Row(1) :: Row(null) :: Row(null) :: Nil)
  }

  test("SPARK-28441: COUNT bug with attribute ref in subquery input and output with PythonUDF") {
    import IntegratedUDFTestUtils._

    assume(shouldTestPythonUDFs)

    val pythonTestUDF = TestPythonUDF(name = "udf")
    registerTestUDF(pythonTestUDF, spark)

    checkAnswer(
      sql(
        """
          |SELECT
          |  l.b,
          |  (
          |    SELECT (r.c + udf(count(*))) is null
          |    FROM r
          |    WHERE l.a = r.c GROUP BY r.c
          |  )
          |FROM l
        """.stripMargin),
      Row(1.0, false) :: Row(1.0, false) :: Row(2.0, null) :: Row(2.0, null) ::
        Row(3.0, false) :: Row(5.0, null) :: Row(null, false) :: Row(null, null) :: Nil)
  }

  test("SPARK-28441: COUNT bug with non-foldable expression") {
    // Case 1: Canonical example of the COUNT bug
    checkAnswer(
      sql("SELECT l.a FROM l WHERE (SELECT count(*) + cast(rand() as int) FROM r " +
        "WHERE l.a = r.c) < l.a"),
      Row(1) :: Row(1) :: Row(3) :: Row(6) :: Nil)
    // Case 2: count(*) = 0; could be rewritten to NOT EXISTS but currently uses
    // a rewrite that is vulnerable to the COUNT bug
    checkAnswer(
      sql("SELECT l.a FROM l WHERE (SELECT count(*) + cast(rand() as int) FROM r " +
        "WHERE l.a = r.c) = 0"),
      Row(1) :: Row(1) :: Row(null) :: Row(null) :: Nil)
    // Case 3: COUNT bug without a COUNT aggregate
    checkAnswer(
      sql("SELECT l.a FROM l WHERE (SELECT sum(r.d) is null from r " +
        "WHERE l.a = r.c)"),
      Row(1) :: Row(1) ::Row(null) :: Row(null) :: Row(6) :: Nil)
  }

  test("SPARK-28441: COUNT bug in nested subquery with non-foldable expr") {
    checkAnswer(
      sql("""
            |SELECT l.a FROM l
            |WHERE (
            |  SELECT cntPlusOne + 1 AS cntPlusTwo FROM (
            |    SELECT cnt + 1 AS cntPlusOne FROM (
            |      SELECT sum(r.c) s, (count(*) + cast(rand() as int)) cnt FROM r
            |        WHERE l.a = r.c HAVING cnt = 0
            |      )
            |  )
            |) = 2""".stripMargin),
      Row(1) :: Row(1) :: Row(null) :: Row(null) :: Nil)
  }

  test("SPARK-28441: COUNT bug with non-foldable expression in Filter condition") {
    val df = sql("""
                   |SELECT
                   |  l.a
                   |FROM l WHERE
                   |  (
                   |    SELECT cntPlusOne + 1 as cntPlusTwo FROM
                   |    (
                   |      SELECT cnt + 1 as cntPlusOne FROM
                   |      (
                   |        SELECT sum(r.c) s, count(*) cnt FROM r WHERE l.a = r.c HAVING cnt > 0
                   |      )
                   |    )
                   |  ) = 2""".stripMargin)
    val df2 = sql("""
                    |SELECT
                    |  l.a
                    |FROM l WHERE
                    |  (
                    |    SELECT cntPlusOne + 1 AS cntPlusTwo
                    |    FROM
                    |      (
                    |        SELECT cnt + 1 AS cntPlusOne
                    |        FROM
                    |          (
                    |            SELECT sum(r.c) s, count(*) cnt FROM r
                    |            WHERE l.a = r.c HAVING (cnt + cast(rand() as int)) > 0
                    |          )
                    |       )
                    |   ) = 2""".stripMargin)
    checkAnswer(df, df2)
    checkAnswer(df, Nil)
  }

  test("SPARK-32290: SingleColumn Null Aware Anti Join Optimize") {
    Seq(true, false).foreach { enableNAAJ =>
      Seq(true, false).foreach { enableAQE =>
        Seq(true, false).foreach { enableCodegen =>
          withSQLConf(
            SQLConf.OPTIMIZE_NULL_AWARE_ANTI_JOIN.key -> enableNAAJ.toString,
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> enableAQE.toString,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> enableCodegen.toString) {

            def findJoinExec(df: DataFrame): BaseJoinExec = {
              df.queryExecution.sparkPlan.collectFirst {
                case j: BaseJoinExec => j
              }.get
            }

            var df: DataFrame = null
            var joinExec: BaseJoinExec = null

            // single column not in subquery -- empty sub-query
            df = sql("select * from l where a not in (select c from r where c > 10)")
            checkAnswer(df, spark.table("l"))
            if (enableNAAJ) {
              joinExec = findJoinExec(df)
              assert(joinExec.isInstanceOf[BroadcastHashJoinExec])
              assert(joinExec.asInstanceOf[BroadcastHashJoinExec].isNullAwareAntiJoin)
            } else {
              assert(findJoinExec(df).isInstanceOf[BroadcastNestedLoopJoinExec])
            }

            // single column not in subquery -- sub-query include null
            df = sql("select * from l where a not in (select c from r where d < 6.0)")
            checkAnswer(df, Seq.empty)
            if (enableNAAJ) {
              joinExec = findJoinExec(df)
              assert(joinExec.isInstanceOf[BroadcastHashJoinExec])
              assert(joinExec.asInstanceOf[BroadcastHashJoinExec].isNullAwareAntiJoin)
            } else {
              assert(findJoinExec(df).isInstanceOf[BroadcastNestedLoopJoinExec])
            }

            // single column not in subquery -- streamedSide row is null
            df =
              sql("select * from l where b = 5.0 and a not in(select c from r where c is not null)")
            checkAnswer(df, Seq.empty)
            if (enableNAAJ) {
              joinExec = findJoinExec(df)
              assert(joinExec.isInstanceOf[BroadcastHashJoinExec])
              assert(joinExec.asInstanceOf[BroadcastHashJoinExec].isNullAwareAntiJoin)
            } else {
              assert(findJoinExec(df).isInstanceOf[BroadcastNestedLoopJoinExec])
            }

            // single column not in subquery -- streamedSide row is not null, match found
            df =
              sql("select * from l where a = 6 and a not in (select c from r where c is not null)")
            checkAnswer(df, Seq.empty)
            if (enableNAAJ) {
              joinExec = findJoinExec(df)
              assert(joinExec.isInstanceOf[BroadcastHashJoinExec])
              assert(joinExec.asInstanceOf[BroadcastHashJoinExec].isNullAwareAntiJoin)
            } else {
              assert(findJoinExec(df).isInstanceOf[BroadcastNestedLoopJoinExec])
            }

            // single column not in subquery -- streamedSide row is not null, match not found
            df =
              sql("select * from l where a = 1 and a not in (select c from r where c is not null)")
            checkAnswer(df, Row(1, 2.0) :: Row(1, 2.0) :: Nil)
            if (enableNAAJ) {
              joinExec = findJoinExec(df)
              assert(joinExec.isInstanceOf[BroadcastHashJoinExec])
              assert(joinExec.asInstanceOf[BroadcastHashJoinExec].isNullAwareAntiJoin)
            } else {
              assert(findJoinExec(df).isInstanceOf[BroadcastNestedLoopJoinExec])
            }

            // single column not in subquery -- d = b + 10 joinKey found, match ExtractEquiJoinKeys
            df = sql("select * from l where a not in (select c from r where d = b + 10)")
            checkAnswer(df, spark.table("l"))
            joinExec = findJoinExec(df)
            assert(joinExec.isInstanceOf[BroadcastHashJoinExec])
            assert(!joinExec.asInstanceOf[BroadcastHashJoinExec].isNullAwareAntiJoin)

            // single column not in subquery -- d = b + 10 and b = 5.0 => d = 15, joinKey not found
            // match ExtractSingleColumnNullAwareAntiJoin
            df =
              sql("select * from l where b = 5.0 and a not in (select c from r where d = b + 10)")
            checkAnswer(df, Row(null, 5.0) :: Nil)
            if (enableNAAJ) {
              joinExec = findJoinExec(df)
              assert(joinExec.isInstanceOf[BroadcastHashJoinExec])
              assert(joinExec.asInstanceOf[BroadcastHashJoinExec].isNullAwareAntiJoin)
            } else {
              assert(findJoinExec(df).isInstanceOf[BroadcastNestedLoopJoinExec])
            }

            // multi column not in subquery
            df = sql("select * from l where (a, b) not in (select c, d from r where c > 10)")
            checkAnswer(df, spark.table("l"))
            assert(findJoinExec(df).isInstanceOf[BroadcastNestedLoopJoinExec])
          }
        }
      }
    }
  }

  test("SPARK-28379: non-aggregated zero row scalar subquery") {
    checkAnswer(
      sql("select a, (select id from range(0) where id = a) from l where a = 3"),
      Row(3, null))
    checkAnswer(
      sql("select a, (select c from (select * from r limit 0) where c = a) from l where a = 3"),
      Row(3, null))
  }

  test("SPARK-28379: non-aggregated single row correlated scalar subquery") {
    withTempView("v") {
      Seq((0, 1), (1, 2)).toDF("c1", "c2").createOrReplaceTempView("v")
      // inline table
      checkAnswer(
        sql("select c1, c2, (select col1 from values (0, 1) where col2 = c2) from v"),
        Row(0, 1, 0) :: Row(1, 2, null) :: Nil)
      // one row relation
      checkAnswer(
        sql("select c1, c2, (select a from (select 1 as a) where a = c2) from v"),
        Row(0, 1, 1) :: Row(1, 2, null) :: Nil)
      // limit 1 with order by
      checkAnswer(
        sql(
          """
            |select c1, c2, (
            |  select b from (select * from l order by a asc nulls last limit 1) where a = c2
            |) from v
            |""".stripMargin),
        Row(0, 1, 2.0) :: Row(1, 2, null) :: Nil)
      // limit 1 with window
      checkAnswer(
        sql(
          """
            |select c1, c2, (
            |  select w from (
            |    select a, sum(b) over (partition by a) w from l order by a asc nulls last limit 1
            |  ) where a = c1 + c2
            |) from v
            |""".stripMargin),
        Row(0, 1, 4.0) :: Row(1, 2, null) :: Nil)
      // set operations
      checkAnswer(
        sql(
          """
            |select c1, c2, (
            |  select a from ((select 1 as a) intersect (select 1 as a)) where a = c2
            |) from v
            |""".stripMargin),
        Row(0, 1, 1) :: Row(1, 2, null) :: Nil)
      // join
      checkAnswer(
        sql(
          """
            |select c1, c2, (
            |  select a from (select * from (select 1 as a) join (select 1 as b) on a = b)
            |  where a = c2
            |) from v
            |""".stripMargin),
        Row(0, 1, 1) :: Row(1, 2, null) :: Nil)
    }
  }

  test("SPARK-35080: correlated equality predicates contain only outer references") {
    withTempView("v") {
      Seq((0, 1), (1, 1)).toDF("c1", "c2").createOrReplaceTempView("v")
      checkAnswer(
        sql("select c1, c2, (select count(*) from l where c1 = c2) from v"),
        Row(0, 1, 0) :: Row(1, 1, 8) :: Nil)
    }
  }

  test("Subquery reuse across the whole plan") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.OPTIMIZE_ONE_ROW_RELATION_SUBQUERY.key -> "false") {
      val df = sql(
        """
          |SELECT (SELECT avg(key) FROM testData), (SELECT (SELECT avg(key) FROM testData))
          |FROM testData
          |LIMIT 1
      """.stripMargin)

      // scalastyle:off
      // CollectLimit 1
      // +- *(1) Project [Subquery scalar-subquery#240, [id=#112] AS scalarsubquery()#248, Subquery scalar-subquery#242, [id=#183] AS scalarsubquery()#249]
      //    :  :- Subquery scalar-subquery#240, [id=#112]
      //    :  :  +- *(2) HashAggregate(keys=[], functions=[avg(cast(key#13 as bigint))])
      //    :  :     +- Exchange SinglePartition, true, [id=#108]
      //    :  :        +- *(1) HashAggregate(keys=[], functions=[partial_avg(cast(key#13 as bigint))])
      //    :  :           +- *(1) SerializeFromObject [knownnotnull(assertnotnull(input[0, org.apache.spark.sql.test.SQLTestData$TestData, true])).key AS key#13]
      //    :  :              +- Scan[obj#12]
      //    :  +- Subquery scalar-subquery#242, [id=#183]
      //    :     +- *(1) Project [ReusedSubquery Subquery scalar-subquery#240, [id=#112] AS scalarsubquery()#247]
      //    :        :  +- ReusedSubquery Subquery scalar-subquery#240, [id=#112]
      //    :        +- *(1) Scan OneRowRelation[]
      //    +- *(1) SerializeFromObject
      //      +- Scan[obj#12]
      // scalastyle:on

      val plan = df.queryExecution.executedPlan

      val subqueryIds = plan.collectWithSubqueries { case s: SubqueryExec => s.id }
      val reusedSubqueryIds = plan.collectWithSubqueries {
        case rs: ReusedSubqueryExec => rs.child.id
      }

      assert(subqueryIds.size == 2, "Whole plan subquery reusing not working correctly")
      assert(reusedSubqueryIds.size == 1, "Whole plan subquery reusing not working correctly")
      assert(reusedSubqueryIds.forall(subqueryIds.contains(_)),
        "ReusedSubqueryExec should reuse an existing subquery")
    }
  }

  test("SPARK-36280: Remove redundant aliases after RewritePredicateSubquery") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1 USING parquet AS SELECT id AS a, id AS b, id AS c FROM range(10)")
      sql("CREATE TABLE t2 USING parquet AS SELECT id AS x, id AS y FROM range(8)")
      val df = sql(
        """
          |SELECT *
          |FROM   t1
          |WHERE  a IN (SELECT x
          |             FROM   (SELECT x AS x,
          |                            RANK() OVER (PARTITION BY x ORDER BY SUM(y) DESC) AS ranking
          |                     FROM   t2
          |                     GROUP  BY x) tmp1
          |             WHERE  ranking <= 5)
          |""".stripMargin)

      df.collect()
      val exchanges = collect(df.queryExecution.executedPlan) {
        case s: ShuffleExchangeExec => s
      }
      assert(exchanges.size === 1)
    }
  }

  test("SPARK-36747: should not combine Project with Aggregate") {
    withTempView("v") {
      Seq((0, 1), (1, 2)).toDF("c1", "c2").createOrReplaceTempView("v")
      checkAnswer(
        sql("""
              |SELECT m, (SELECT SUM(c2) FROM v WHERE c1 = m)
              |FROM (SELECT MIN(c2) AS m FROM v)
              |""".stripMargin),
        Row(1, 2) :: Nil)
      checkAnswer(
        sql("""
              |SELECT c, (SELECT SUM(c2) FROM v WHERE c1 = c)
              |FROM (SELECT c1 AS c FROM v GROUP BY c1)
              |""".stripMargin),
        Row(0, 1) :: Row(1, 2) :: Nil)
    }
  }

  test("SPARK-36656: Do not collapse projects with correlate scalar subqueries") {
    withTempView("t1", "t2") {
      Seq((0, 1), (1, 2)).toDF("c1", "c2").createOrReplaceTempView("t1")
      Seq((0, 2), (0, 3)).toDF("c1", "c2").createOrReplaceTempView("t2")
      val correctAnswer = Row(0, 2, 20) :: Row(1, null, null) :: Nil
      checkAnswer(
        sql(
          """
            |SELECT c1, s, s * 10 FROM (
            |  SELECT c1, (SELECT FIRST(c2) FROM t2 WHERE t1.c1 = t2.c1) s FROM t1)
            |""".stripMargin),
        correctAnswer)
      checkAnswer(
        sql(
          """
            |SELECT c1, s, s * 10 FROM (
            |  SELECT c1, SUM((SELECT FIRST(c2) FROM t2 WHERE t1.c1 = t2.c1)) s
            |  FROM t1 GROUP BY c1
            |)
            |""".stripMargin),
        correctAnswer)
    }
  }

  test("SPARK-49819: Do not collapse projects with exist subqueries") {
    withTempView("v") {
      Seq((0, 1), (1, 2)).toDF("c1", "c2").createOrReplaceTempView("v")
      checkAnswer(
        sql("""
              |SELECT m, CASE WHEN EXISTS (SELECT SUM(c2) FROM v WHERE c1 = m) THEN 1 ELSE 0 END
              |FROM (SELECT MIN(c2) AS m FROM v)
              |""".stripMargin),
        Row(1, 1) :: Nil)
      checkAnswer(
        sql("""
              |SELECT c, CASE WHEN EXISTS (SELECT SUM(c2) FROM v WHERE c1 = c) THEN 1 ELSE 0 END
              |FROM (SELECT c1 AS c FROM v GROUP BY c1)
              |""".stripMargin),
        Row(0, 1) :: Row(1, 1) :: Nil)
    }
  }

  test("SPARK-37199: deterministic in QueryPlan considers subquery") {
    val deterministicQueryPlan = sql("select (select 1 as b) as b")
      .queryExecution.executedPlan
    assert(deterministicQueryPlan.deterministic)

    val nonDeterministicQueryPlan = sql("select (select rand(1) as b) as b")
      .queryExecution.executedPlan
    assert(!nonDeterministicQueryPlan.deterministic)
  }

  test("SPARK-38132: Not IN subquery correctness checks") {
    val t = "test_table"
    withTable(t) {
      Seq[(Integer, Integer)](
        (1, 1),
        (2, 2),
        (3, 3),
        (4, null),
        (null, 0))
        .toDF("c1", "c2").write.saveAsTable(t)
      val df = spark.table(t)

      checkAnswer(df.where(s"(c1 NOT IN (SELECT c2 FROM $t)) = true"), Seq.empty)
      checkAnswer(df.where(s"(c1 NOT IN (SELECT c2 FROM $t WHERE c2 IS NOT NULL)) = true"),
        Row(4, null) :: Nil)
      checkAnswer(df.where(s"(c1 NOT IN (SELECT c2 FROM $t)) <=> true"), Seq.empty)
      checkAnswer(df.where(s"(c1 NOT IN (SELECT c2 FROM $t WHERE c2 IS NOT NULL)) <=> true"),
        Row(4, null) :: Nil)
      checkAnswer(df.where(s"(c1 NOT IN (SELECT c2 FROM $t)) != false"), Seq.empty)
      checkAnswer(df.where(s"(c1 NOT IN (SELECT c2 FROM $t WHERE c2 IS NOT NULL)) != false"),
        Row(4, null) :: Nil)
      // `NULL <=> false` is FALSE and its negation TRUE, so the rows whose NOT IN is NULL are
      // returned along with those whose NOT IN is TRUE: c1 = 4 and c1 = NULL are NULL against
      // the list holding a NULL, and against the list without one c1 = NULL is NULL and c1 = 4
      // is TRUE (SPARK-59862). SQLite returns the same rows.
      withSQLConf(SQLConf.THREE_VALUED_IN_SUBQUERY_REWRITE.key -> "true") {
        checkAnswer(df.where(s"NOT((c1 NOT IN (SELECT c2 FROM $t)) <=> false)"),
          Row(4, null) :: Row(null, 0) :: Nil)
        checkAnswer(
          df.where(s"NOT((c1 NOT IN (SELECT c2 FROM $t WHERE c2 IS NOT NULL)) <=> false)"),
          Row(4, null) :: Row(null, 0) :: Nil)
      }
    }
  }

  test("SPARK-36114: distinct aggregate in lateral subqueries") {
    withTempView("t1", "t2") {
      Seq((0, 1)).toDF("c1", "c2").createOrReplaceTempView("t1")
      Seq((1, 2), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t2")
      checkAnswer(
        sql("SELECT * FROM t1 JOIN LATERAL (SELECT DISTINCT c2 FROM t2 WHERE c1 > t1.c1)"),
        Row(0, 1, 2) :: Nil)
    }
  }

  test("SPARK-38180, SPARK-36114: allow safe cast expressions in correlated equality conditions") {
    withTempView("t1", "t2") {
      Seq((0, 1), (1, 2)).toDF("c1", "c2").createOrReplaceTempView("t1")
      Seq((0, 2), (0, 3)).toDF("c1", "c2").createOrReplaceTempView("t2")
      checkAnswer(sql(
        """
          |SELECT (SELECT SUM(c2) FROM t2 WHERE c1 = a)
          |FROM (SELECT CAST(c1 AS DOUBLE) a FROM t1)
          |""".stripMargin),
        Row(5) :: Row(null) :: Nil)
      checkAnswer(sql(
        """
          |SELECT (SELECT SUM(c2) FROM t2 WHERE CAST(c1 AS STRING) = a)
          |FROM (SELECT CAST(c1 AS STRING) a FROM t1)
          |""".stripMargin),
        Row(5) :: Row(null) :: Nil)
      // SPARK-36114: we now allow non-safe cast expressions in correlated predicates.
      val df = sql(
        """SELECT (SELECT SUM(c2) FROM t2 WHERE CAST(c1 AS SHORT) = a)
          |FROM (SELECT CAST(c1 AS SHORT) a FROM t1)
          |""".stripMargin)
      checkAnswer(df, Row(5) :: Row(null) :: Nil)
      // The optimized plan should have one left outer join and one domain (inner) join.
      checkNumJoins(df.queryExecution.optimizedPlan, 2)
    }
  }

  test("SPARK-39355: Single column uses quoted to construct UnresolvedAttribute") {
    checkAnswer(
      sql("""
            |SELECT *
            |FROM (
            |    SELECT '2022-06-01' AS c1
            |) a
            |WHERE c1 IN (
            |     SELECT date_add('2022-06-01', 0)
            |)
            |""".stripMargin),
      Row("2022-06-01"))
    checkAnswer(
      sql("""
            |SELECT *
            |FROM (
            |    SELECT '2022-06-01' AS c1
            |) a
            |WHERE c1 IN (
            |    SELECT date_add(a.c1.k1, 0)
            |    FROM (
            |        SELECT named_struct('k1', '2022-06-01') AS c1
            |    ) a
            |)
            |""".stripMargin),
      Row("2022-06-01"))
  }

  test("SPARK-39511: Push limit 1 to right side if join type is Left Semi/Anti") {
    withTable("t1", "t2") {
      withTempView("v1") {
        spark.sql("CREATE TABLE t1(id int) using parquet")
        spark.sql("CREATE TABLE t2(id int, type string) using parquet")
        spark.sql("CREATE TEMP VIEW v1 AS SELECT id, 't' AS type FROM t1")
        val df = spark.sql("SELECT * FROM v1 WHERE type IN (SELECT type FROM t2)")
        val join =
          df.queryExecution.sparkPlan.collectFirst { case b: BroadcastNestedLoopJoinExec => b }
        assert(join.nonEmpty)
        assert(join.head.right.isInstanceOf[LocalLimitExec])
        assert(join.head.right.asInstanceOf[LocalLimitExec].limit === 1)
      }
    }
  }

  test("SPARK-39672: Fix removing project before filter with correlated subquery") {
    withTempView("v1", "v2") {
      Seq((1, 2, 3), (4, 5, 6)).toDF("a", "b", "c").createTempView("v1")
      Seq((1, 3, 5), (4, 5, 6)).toDF("a", "b", "c").createTempView("v2")

      def findProject(df: DataFrame): Seq[Project] = {
        df.queryExecution.optimizedPlan.collect {
          case p: Project => p
        }
      }

      // project before filter cannot be removed since subquery has conflicting attributes
      // with outer reference
      val df1 = sql(
        """
         |select * from
         |(
         |select
         |v1.a,
         |v1.b,
         |v2.c
         |from v1
         |inner join v2
         |on v1.a=v2.a) t3
         |where not exists (
         |  select 1
         |  from v2
         |  where t3.a=v2.a and t3.b=v2.b and t3.c=v2.c
         |)
         |""".stripMargin)
      checkAnswer(df1, Row(1, 2, 5))
      assert(findProject(df1).size == 4)

      // project before filter can be removed when there are no conflicting attributes
      val df2 = sql(
        """
         |select * from
         |(
         |select
         |v1.b,
         |v2.c
         |from v1
         |inner join v2
         |on v1.b=v2.c) t3
         |where not exists (
         |  select 1
         |  from v2
         |  where t3.b=v2.b and t3.c=v2.c
         |)
         |""".stripMargin)

      checkAnswer(df2, Row(5, 5))
      assert(findProject(df2).size == 3)
    }
  }

  test("SPARK-62160: OBJECT outer references in domain joins report a user error") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "true",
        SQLConf.PULL_OUT_NESTED_DATA_OUTER_REF_EXPRESSIONS_ENABLED.key -> "false") {
      checkAnswer(sql("""
        |SELECT t.id FROM (SELECT id, object('a', id) o FROM range(2)) t
        |WHERE EXISTS (SELECT 1 FROM range(2) i WHERE object('a', i.id) = t.o)
        |""".stripMargin), Seq(Row(0L), Row(1L)))
      val queries = Seq(
        """SELECT (SELECT count(*) FROM range(2) i
          |        WHERE object('a', i.id) = t.o OR i.id > 0)
          |FROM (SELECT object('a', id) o FROM range(2)) t""".stripMargin,
        """SELECT (SELECT count(*) FROM (SELECT object('a', id) o FROM range(2)) i
          |        WHERE i.o = t.o)
          |FROM (SELECT object('a', id) o FROM range(2)) t""".stripMargin,
        """SELECT (SELECT i.id FROM (SELECT id, object('a', id) o FROM range(2)) i
          |        WHERE i.o = t.o ORDER BY i.id LIMIT 1)
          |FROM (SELECT object('a', id) o FROM range(2)) t""".stripMargin,
        """SELECT (SELECT i.id FROM (SELECT id, object('a', id) o FROM range(2)) i
          |        WHERE i.o = t.o ORDER BY i.id OFFSET 1)
          |FROM (SELECT object('a', id) o FROM range(2)) t""".stripMargin,
        """SELECT (SELECT max(rn) FROM
          |        (SELECT row_number() OVER (ORDER BY i.id) rn
          |         FROM (SELECT id, object('a', id) o FROM range(2)) i WHERE i.o = t.o) q)
          |FROM (SELECT object('a', id) o FROM range(2)) t""".stripMargin)
      queries.foreach { query =>
        val e = intercept[AnalysisException] { sql(query).collect() }
        assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "UNSUPPORTED_CORRELATED_REFERENCE_DATA_TYPE")
      }
      withSQLConf(SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "false") {
        val e = intercept[AnalysisException] { sql(queries(1)).collect() }
        assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "UNSUPPORTED_CORRELATED_REFERENCE_DATA_TYPE")
      }
    }
  }

  Seq("EXISTS", "IN").foreach { subqueryType =>
    test(s"SPARK-62160: correlated DISTINCT with OBJECT keys in $subqueryType") {
      val predicate = if (subqueryType == "EXISTS") {
        "EXISTS (SELECT DISTINCT i.id FROM " +
          "(SELECT id, object('a', id) o FROM range(2)) i WHERE i.o = t.o)"
      } else {
        "t.id IN (SELECT DISTINCT i.id FROM " +
          "(SELECT id, object('a', id) o FROM range(2)) i WHERE i.o = t.o)"
      }
      val query = s"SELECT t.id FROM (SELECT id, object('a', id) o FROM range(2)) t " +
        s"WHERE $predicate"
      Seq((true, false), (false, false), (true, true)).foreach { case (enabled, legacy) =>
        withSQLConf(
            SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> enabled.toString,
            SQLConf.DECORRELATE_EXISTS_IN_SUBQUERY_LEGACY_INCORRECT_COUNT_HANDLING_ENABLED.key ->
              legacy.toString,
            SQLConf.PULL_OUT_NESTED_DATA_OUTER_REF_EXPRESSIONS_ENABLED.key -> "false") {
          checkAnswer(sql(query.replace("i.o = t.o", "i.id = t.id")), Seq(Row(0L), Row(1L)))
          val e = intercept[AnalysisException] { sql(query).collect() }
          assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
            "UNSUPPORTED_CORRELATED_REFERENCE_DATA_TYPE")
        }
      }
    }
  }

  test("SPARK-40615: Check unsupported data type when decorrelating subqueries") {
    withTempView("v1", "v2") {
      sql(
        """
          |create temp view v1(x) as values
          |from_json('{"a":1, "b":2}', 'map<string,int>') t(x)
          |""".stripMargin)

      // Can use non-orderable data type in one row subquery that can be collapsed.
      checkAnswer(
        sql("select (select a + a from (select x['a'] as a)) from v1"),
        Row(2))

      // Cannot use non-orderable data type in one row subquery that cannot be collapsed.
      // However, this case is handled by rule PullOutNestedDataOuterRefExpressions.
      // We test a non-deterministic function to prevent the expression from being collapsed, so
      // we can't checkAnswer.
      assert(sql(
        """select (
          |  select concat(a, a) from
          |  (select upper(x['a'] + rand()) as a)
          |) from v1
          |""".stripMargin).collect().length == 1)

      // With PullOutNestedDataOuterRefExpressions disabled, this query should fail.
      withSQLConf(SQLConf.PULL_OUT_NESTED_DATA_OUTER_REF_EXPRESSIONS_ENABLED.key -> "false") {
        checkError(
          exception = intercept[AnalysisException] {
            sql(
              """select (
                |  select concat(a, a) from
                |  (select upper(x['a'] + rand()) as a)
                |) from v1
                |""".stripMargin
            ).collect()
          },
          condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
            "UNSUPPORTED_CORRELATED_REFERENCE_DATA_TYPE",
          parameters = Map("expr" -> "v1.x", "dataType" -> "map"),
          context = ExpectedContext(
            fragment = "(\n  select concat(a, a) from\n  (select upper(x['a'] + rand()) as a)\n)",
            start = 7,
            stop = 75)
        )
      }
    }
  }

  test("SPARK-40800: always inline expressions in OptimizeOneRowRelationSubquery") {
    withTempView("t1") {
      sql("CREATE TEMP VIEW t1 AS SELECT ARRAY('a', 'b') a")
      Seq(true, false).foreach { enabled =>
        withSQLConf(SQLConf.ALWAYS_INLINE_ONE_ROW_RELATION_SUBQUERY.key -> enabled.toString) {
          // Scalar subquery.
          checkAnswer(sql(
            """
              |SELECT (
              |  SELECT array_sort(a, (i, j) -> rank[i] - rank[j])[0] AS sorted
              |  FROM (SELECT MAP('a', 1, 'b', 2) rank)
              |) FROM t1
              |""".stripMargin),
            Row("a"))
          // Lateral subquery.
          checkAnswer(
            sql("""
                  |SELECT sorted[0] FROM t1
                  |JOIN LATERAL (
                  |  SELECT array_sort(a, (i, j) -> rank[i] - rank[j]) AS sorted
                  |  FROM (SELECT MAP('a', 1, 'b', 2) rank)
                  |)
                  |""".stripMargin),
            Row("a"))
        }
      }
    }
  }

  test("SPARK-40862: correlated one-row subquery with non-deterministic expressions") {
    import org.apache.spark.sql.functions.udf
    withTempView("t1") {
      sql("CREATE TEMP VIEW t1 AS SELECT ARRAY('a', 'b') a")
      val func = udf(() => "a")
      spark.udf.register("func", func.asNondeterministic())
      checkAnswer(sql(
        """
          |SELECT (
          |  SELECT array_sort(a, (i, j) -> rank[i] - rank[j])[0] || str AS sorted
          |  FROM (SELECT MAP('a', 1, 'b', 2) rank, func() AS str)
          |) FROM t1
          |""".stripMargin),
        Row("aa"))
    }
  }

  test("SPARK-42745: Improved AliasAwareOutputExpression works with DSv2") {
    withSQLConf(
      SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      withTempPath { path =>
        spark.range(0)
          .write
          .mode("overwrite")
          .parquet(path.getCanonicalPath)
        withTempView("t1") {
          spark.read.parquet(path.toString).createOrReplaceTempView("t1")
          checkAnswer(sql("select (select sum(id) from t1)"), Row(null))
        }
      }
    }
  }

  test("SPARK-42937: Outer join with subquery in condition") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      val expected = Row(1, 2.0d, null, null) :: Row(1, 2.0d, null, null) ::
        Row(3, 3.0d, 3, 2.0d) :: Row(null, 5.0d, null, null) :: Nil
      checkAnswer(sql(
        """
          |select *
          |from l
          |left outer join r
          |on a = c
          |and a in (select c from t where d in (1.0, 2.0))
          |where b > 1.0""".stripMargin),
        expected)
    }
  }

  test("SPARK-43402: FileSourceScanExec supports push down data filter with scalar subquery") {
    def checkFileSourceScan(query: String, answer: Seq[Row]): Unit = {
      val df = sql(query)
      checkAnswer(df, answer)
      val fileSourceScanExec = collect(df.queryExecution.executedPlan) {
        case f: FileSourceScanExec => f
      }
      sparkContext.listenerBus.waitUntilEmpty()
      assert(fileSourceScanExec.size === 1)
      val scalarSubquery = fileSourceScanExec.head.dataFilters.flatMap(_.collect {
        case s: ScalarSubquery => s
      })
      assert(scalarSubquery.length === 1)
      assert(scalarSubquery.head.plan.isInstanceOf[ReusedSubqueryExec])
      assert(fileSourceScanExec.head.metrics("numFiles").value === 1)
      assert(fileSourceScanExec.head.metrics("numOutputRows").value === answer.size)
    }

    withTable("t1", "t2") {
      withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1") {
        Seq(1, 2, 3).toDF("c1").write.format("parquet").saveAsTable("t1")
        Seq(4, 5, 6).toDF("c2").write.format("parquet").saveAsTable("t2")

        checkFileSourceScan(
          "SELECT * FROM t1 WHERE c1 > (SELECT min(c2) FROM t2)",
          Seq.empty)
        checkFileSourceScan(
          "SELECT * FROM t1 WHERE c1 < (SELECT min(c2) FROM t2)",
          Row(1) :: Row(2) :: Row(3) :: Nil)
      }
    }
  }

  test("SPARK-60577: FileSourceScanExec supports push down IN data filter with scalar subquery") {
    def checkFileSourceScan(query: String, numScalarSubqueries: Int): Unit = {
      val df = sql(query)
      // `PushedFilters` is a part of the output of EXPLAIN, and of the plan description that is
      // built when the query starts.
      Seq(SimpleMode, FormattedMode).foreach(df.queryExecution.explainString(_))
      checkAnswer(df, Seq.empty)
      val fileSourceScanExec = collect(df.queryExecution.executedPlan) {
        case f: FileSourceScanExec => f
      }
      sparkContext.listenerBus.waitUntilEmpty()
      assert(fileSourceScanExec.size === 1)
      val scalarSubquery = fileSourceScanExec.head.dataFilters.flatMap(_.collect {
        case s: ScalarSubquery => s
      })
      assert(scalarSubquery.length === numScalarSubqueries)
      // The `In` is not displayed in `PushedFilters`, but it is pushed down to skip the row group.
      assert(!fileSourceScanExec.head.metadata("PushedFilters").contains("In("))
      assert(fileSourceScanExec.head.metrics("numOutputRows").value === 0)
    }

    withTable("t1", "t2") {
      // Parquet does not skip row groups by INT96 timestamps, which are the default.
      withSQLConf(
          SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1",
          SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS") {
        Seq("t1" -> Seq(1, 2, 3), "t2" -> Seq(4, 5, 6)).foreach { case (table, ids) =>
          ids.toDF("id").selectExpr(
            "DATE_FROM_UNIX_DATE(id) AS d",
            "TIMESTAMP_SECONDS(id) AS ts",
            "CAST(id AS DECIMAL(10, 2)) AS dec").write.format("parquet").saveAsTable(table)
        }

        Seq(
          "d" -> "DATE_FROM_UNIX_DATE(5)",
          "ts" -> "TIMESTAMP_SECONDS(5)",
          "dec" -> "CAST(5 AS DECIMAL(10, 2))").foreach { case (column, literal) =>
          checkFileSourceScan(
            s"SELECT * FROM t1 WHERE $column IN ($literal, (SELECT max($column) FROM t2))", 1)
          val twoSubqueries = s"SELECT * FROM t1 WHERE $column IN " +
            s"((SELECT min($column) FROM t2), (SELECT max($column) FROM t2))"
          // `MergeSubplans` merges the two subqueries into one, unless subquery reuse is off.
          checkFileSourceScan(twoSubqueries, 2)
          withSQLConf(SQLConf.SUBQUERY_REUSE_ENABLED.key -> "false") {
            checkFileSourceScan(twoSubqueries, 2)
          }
        }

        // `NOT IN` and an `IN` under `OR` hold the `In` below the top of the filter.
        Seq(
          "SELECT * FROM t1 WHERE d NOT IN (DATE_FROM_UNIX_DATE(5), (SELECT max(d) FROM t2))",
          "SELECT * FROM t1 WHERE d IN (DATE_FROM_UNIX_DATE(5), (SELECT max(d) FROM t2)) " +
            "OR dec IS NULL").foreach { query =>
          val df = sql(query)
          Seq(SimpleMode, FormattedMode).foreach(df.queryExecution.explainString(_))
          df.collect()
        }
      }
    }
  }

  test("SPARK-60569: FileSourceScanExec pushes down data filters with merged scalar subqueries") {
    def checkFileSourceScan(query: String, answer: Seq[Row]): Unit = {
      val df = sql(query)
      checkAnswer(df, answer)
      val fileSourceScanExec = collect(df.queryExecution.executedPlan) {
        case f: FileSourceScanExec => f
      }
      sparkContext.listenerBus.waitUntilEmpty()
      assert(fileSourceScanExec.size === 1)
      // `MergeSubplans` merged the two subqueries into one, and each filter reads its result out
      // of the struct the merged one returns.
      val mergedSubqueryResults = fileSourceScanExec.head.dataFilters.flatMap(_.collect {
        case g @ GetStructField(_: ScalarSubquery, _, _) => g
      })
      assert(mergedSubqueryResults.length === 2)
      val pushedFilters = fileSourceScanExec.head.metadata("PushedFilters")
      assert(pushedFilters.contains("GreaterThan(c1,ScalarSubquery#"))
      assert(pushedFilters.contains("LessThan(c1,ScalarSubquery#"))
      assert(fileSourceScanExec.head.metrics("numFiles").value === 1)
      assert(fileSourceScanExec.head.metrics("numOutputRows").value === answer.size)
    }

    withTable("t1", "t2") {
      withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1") {
        Seq(1, 2, 3).toDF("c1").write.format("parquet").saveAsTable("t1")
        Seq(4, 5, 6).toDF("c2").write.format("parquet").saveAsTable("t2")

        // The row group is skipped by `c1 > 4`.
        checkFileSourceScan(
          "SELECT * FROM t1 WHERE c1 > (SELECT min(c2) FROM t2) AND c1 < (SELECT max(c2) FROM t2)",
          Seq.empty)
        // The row group is skipped by `c1 < 1`.
        checkFileSourceScan(
          "SELECT * FROM t1 " +
            "WHERE c1 > (SELECT min(c2) - 10 FROM t2) AND c1 < (SELECT max(c2) - 5 FROM t2)",
          Seq.empty)
        // The row group is kept by `c1 > -6` and `c1 < 6`, but not if the fields were swapped.
        checkFileSourceScan(
          "SELECT * FROM t1 " +
            "WHERE c1 > (SELECT min(c2) - 10 FROM t2) AND c1 < (SELECT max(c2) FROM t2)",
          Row(1) :: Row(2) :: Row(3) :: Nil)
      }
    }
  }

  test("SPARK-44562: Add OptimizeOneRowRelationSubquery in batch of Subquery") {
    withTempView("v1", "v2") {
      sql(
        """
          |CREATE temporary VIEW v1
          |AS
          |SELECT id, 'foo' AS kind FROM (SELECT 1 AS id) t
          |""".stripMargin)
      sql(
        """
          |CREATE temporary VIEW v2
          |AS
          |SELECT * FROM v1 WHERE kind = (SELECT kind FROM v1 WHERE kind = 'foo')
          |""".stripMargin)
      val df = sql("SELECT * FROM v1 JOIN v2 ON v1.id = v2.id")
      val filter = df.queryExecution.optimizedPlan.collectFirst {
        case f: Filter => f
      }
      assert(filter.isEmpty,
        "Filter should be removed after OptimizeSubqueries and OptimizeOneRowRelationSubquery")
      checkAnswer(df, Row(1, "foo", 1, "foo"))
    }
  }

  test("SPARK-45584: subquery execution should not fail with ORDER BY and LIMIT") {
    withTable("t1") {
      sql(
        """
          |CREATE TABLE t1 USING PARQUET
          |AS SELECT * FROM VALUES
          |(1, "a"),
          |(2, "a"),
          |(3, "a") t(id, value)
          |""".stripMargin)
      val df = sql(
        """
          |WITH t2 AS (
          |  SELECT * FROM t1 ORDER BY id
          |)
          |SELECT *, (SELECT COUNT(*) FROM t2) FROM t2 LIMIT 10
          |""".stripMargin)
      // This should not fail with IllegalArgumentException.
      checkAnswer(
        df,
        Row(1, "a", 3) :: Row(2, "a", 3) :: Row(3, "a", 3) :: Nil)
    }
  }

  test("SPARK-45580: Handle case where a nested subquery becomes an existence join") {
    withTempView("t1", "t2", "t3") {
      Seq((1), (2), (3), (7)).toDF("a").persist().createOrReplaceTempView("t1")
      Seq((1), (2), (3)).toDF("c1").persist().createOrReplaceTempView("t2")
      Seq((3), (9)).toDF("col1").persist().createOrReplaceTempView("t3")

      val query1 =
        """
          |SELECT *
          |FROM t1
          |WHERE EXISTS (
          |  SELECT c1
          |  FROM t2
          |  WHERE a = c1
          |  OR a IN (SELECT col1 FROM t3)
          |)""".stripMargin
      val df1 = sql(query1)
      checkAnswer(df1, Row(1) :: Row(2) :: Row(3) :: Nil)

      val query2 =
        """
          |SELECT *
          |FROM t1
          |WHERE a IN (
          |  SELECT c1
          |  FROM t2
          |  where a IN (SELECT col1 FROM t3)
          |)""".stripMargin
      val df2 = sql(query2)
      checkAnswer(df2, Row(3))

      val query3 =
        """
          |SELECT *
          |FROM t1
          |WHERE NOT EXISTS (
          |  SELECT c1
          |  FROM t2
          |  WHERE a = c1
          |  OR a IN (SELECT col1 FROM t3)
          |)""".stripMargin
      val df3 = sql(query3)
      checkAnswer(df3, Row(7))
    }
  }

  test("SPARK-50091: Handle aggregates in left-hand operand of IN-subquery") {
    withView("v1", "v2") {
      Seq((1, 2, 2), (1, 5, 3), (2, 0, 4), (3, 7, 7), (3, 8, 8))
        .toDF("c1", "c2", "c3")
        .createOrReplaceTempView("v1")
      Seq((1, 2, 2), (1, 3, 3), (2, 2, 4), (3, 7, 7), (3, 1, 1))
        .toDF("col1", "col2", "col3")
        .createOrReplaceTempView("v2")

      val df1 = sql("SELECT col1, SUM(col2) IN (SELECT c3 FROM v1) FROM v2 GROUP BY col1")
      checkAnswer(df1,
        Row(1, false) :: Row(2, true) :: Row(3, true) :: Nil)

      val df2 = sql("""SELECT
                      |  col1,
                      |  SUM(col2) IN (SELECT c3 FROM v1) and SUM(col3) IN (SELECT c2 FROM v1) AS x
                      |FROM v2 GROUP BY col1
                      |ORDER BY col1""".stripMargin)
      checkAnswer(df2,
        Row(1, false) :: Row(2, false) :: Row(3, true) :: Nil)

      val df3 = sql("""SELECT col1, (SUM(col2), SUM(col3)) IN (SELECT c3, c2 FROM v1) AS x
                      |FROM v2
                      |GROUP BY col1
                      |ORDER BY col1""".stripMargin)
      checkAnswer(df3,
        Row(1, false) :: Row(2, false) :: Row(3, true) :: Nil)
    }
  }

  test("SPARK-51738: IN subquery with struct type") {
    checkAnswer(
      sql("SELECT foo IN (SELECT struct(1 a)) FROM (SELECT struct(1 b) foo)"),
      Row(true)
    )

    checkAnswer(
      sql("""
            |SELECT foo IN (SELECT struct(c, d) FROM r)
            |FROM (SELECT struct(a, b) foo FROM l)
            |""".stripMargin),
      Row(false) :: Row(false) :: Row(false) :: Row(false) :: Row(false)
        :: Row(true) :: Row(true) :: Row(true) :: Nil
    )
  }

  test("SPARK-52896: Outer reference ExprId should match exposed attribute") {
    val plan =
      sql(
        """
          | SELECT col1
          | FROM VALUES(1,2)
          | GROUP BY col1
          | HAVING MAX(col2) == (SELECT 1 WHERE MAX(col2) = 1)
          |
      """.stripMargin).queryExecution.analyzed

    // Expected plan:
    // Project
    // +- Filter (scalar-subquery)
    // :  +- Project
    // :     +- Filter
    // :        +- OneRowRelation
    // +- Aggregate
    //   +- LocalRelation

    val havingNode = plan.asInstanceOf[Project].child.asInstanceOf[Filter]
    val subquery =
      havingNode.condition.asInstanceOf[EqualTo].right.asInstanceOf[SubqueryExpression]
    val subqueryFilter = subquery.plan.asInstanceOf[Project].child.asInstanceOf[Filter]

    val exposedAttribute = subquery.getOuterAttrs.head.asInstanceOf[NamedExpression]
    val outerReferenceAttribute = subqueryFilter.condition.asInstanceOf[EqualTo].collectFirst {
      case outerReference: OuterReference => outerReference.e
    }.get

    assert(exposedAttribute.exprId == outerReferenceAttribute.exprId)
  }

  test("SPARK-62946: resolve outer references of a subquery in an ORDER BY aggregate against " +
      "the input of the aggregate") {
    // The single-pass resolver does not resolve these outer references the way the fixed-point
    // analyzer does yet.
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      withTempView("orders", "fx") {
        sql("CREATE TEMPORARY VIEW orders(store, region, qty) AS VALUES " +
          "(1, 'eu', 2), (1, 'us', 3), (2, 'eu', 5), (2, NULL, 1)")
        sql("CREATE TEMPORARY VIEW fx(region, w) AS VALUES ('eu', 2), ('us', 3)")
        val weighted = "sum(qty * (SELECT max(w) FROM fx WHERE fx.region = o.region))"

        def outerReferenceIds(plan: LogicalPlan): Seq[ExprId] = plan.flatMap {
          _.expressions.flatMap(_.flatMap {
            case s: SubqueryExpression =>
              s.plan.flatMap(_.expressions.flatMap(_.collect {
                case o: OuterReference => o.e.asInstanceOf[Attribute].exprId
              }))
            case _ => Nil
          })
        }

        // A grouping column that is not in the SELECT list resolves to the input of the
        // aggregate, as it does when it is in the SELECT list.
        Seq("store", "store, region").foreach { selectList =>
          val df = sql(s"SELECT $selectList FROM orders o GROUP BY store, region " +
            s"ORDER BY $weighted NULLS FIRST, store")
          checkAnswer(df.select("store"), Row(2) :: Row(1) :: Row(1) :: Row(2) :: Nil)
          val agg = df.queryExecution.analyzed.collectFirst { case a: Aggregate => a }.get
          assert(outerReferenceIds(agg) ==
            agg.child.output.filter(_.name == "region").map(_.exprId))
        }

        // A selected grouping column whose name is ambiguous among the input of the aggregate.
        checkAnswer(
          sql("SELECT o.store, o.qty FROM orders o CROSS JOIN (SELECT 0 AS qty) p " +
            "GROUP BY o.store, o.qty " +
            "ORDER BY sum((SELECT max(w) FROM fx WHERE w > qty)) NULLS FIRST, o.store"),
          Row(1, 3) :: Row(2, 5) :: Row(1, 2) :: Row(2, 1) :: Nil)

        // A column that is neither grouped nor selected.
        checkAnswer(
          sql(s"SELECT store FROM orders o GROUP BY store ORDER BY $weighted DESC"),
          Row(1) :: Row(2) :: Nil)
        checkAnswer(
          sql("SELECT store FROM orders o GROUP BY store ORDER BY sum(CASE WHEN EXISTS " +
            "(SELECT 1 FROM fx WHERE fx.region = o.region) THEN 0 ELSE qty END) DESC"),
          Row(2) :: Row(1) :: Nil)
        checkAnswer(
          sql(s"SELECT store FROM orders o GROUP BY ROLLUP(store) ORDER BY $weighted DESC"),
          Row(null) :: Row(1) :: Row(2) :: Nil)
        checkAnswer(
          sql(s"SELECT store FROM orders o GROUP BY store HAVING store > 0 ORDER BY $weighted"),
          Row(2) :: Row(1) :: Nil)

        // Outside an aggregate function, the column still cannot be referenced.
        val e = intercept[AnalysisException] {
          sql("SELECT store FROM orders o GROUP BY store " +
            "ORDER BY (SELECT max(w) FROM fx WHERE fx.region = o.region)").collect()
        }
        assert(e.getCondition.startsWith("UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY"))
      }
    }
  }

  test("SPARK-62946: legacy resolution of outer references of a subquery in ORDER BY and " +
      "HAVING over an aggregate") {
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.LEGACY_ORDER_BY_AND_HAVING_SUBQUERY_OUTER_REFERENCES.key -> "true") {
      withTempView("orders", "fx") {
        sql("CREATE TEMPORARY VIEW orders(store, region, qty) AS VALUES " +
          "(1, 'eu', 2), (1, 'us', 3), (2, 'eu', 5), (2, NULL, 1)")
        sql("CREATE TEMPORARY VIEW fx(region, w) AS VALUES ('eu', 2), ('us', 3)")
        checkError(
          exception = intercept[AnalysisException] {
            sql("SELECT store FROM orders o GROUP BY store " +
              "ORDER BY sum(qty * (SELECT max(w) FROM fx WHERE fx.region = o.region))").collect()
          },
          condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          parameters = Map("objectName" -> "`o`.`region`", "proposal" -> "`fx`.`region`, `fx`.`w`"),
          context = ExpectedContext(fragment = "o.region", start = 102, stop = 109))
        try {
          sql("DECLARE VARIABLE qty INT DEFAULT 2")
          checkAnswer(
            sql("SELECT store FROM orders o GROUP BY store " +
              "ORDER BY (SELECT max(w) FROM fx WHERE fx.w > qty), store"),
            Row(1) :: Row(2) :: Nil)
          sql("DECLARE OR REPLACE VARIABLE qty INT DEFAULT 100")
          checkAnswer(
            sql("SELECT o.store, o.qty FROM orders o CROSS JOIN (SELECT 0 AS qty) p " +
              "GROUP BY o.store, o.qty HAVING sum((SELECT max(w) FROM fx WHERE w > qty)) > 0"),
            Nil)
        } finally {
          sql("DROP TEMPORARY VARIABLE IF EXISTS qty")
        }
      }
    }
  }

  // The SPARK-58481 SQL cases below must reach the physical InSubqueryExec, whose nullability and
  // multi-column evaluation are under test. A deterministic IN referencing only one join input
  // of an inner join is pushed into that input by PushPredicateThroughJoin and then rewritten
  // into a semi/anti join by RewritePredicateSubquery, which would bypass InSubqueryExec
  // entirely. The cases therefore use FULL OUTER JOIN (never pushed through) or an LHS that
  // references both join inputs, disable the join-condition IN rewrite where the IN references
  // a join input, and assert that InSubqueryExec survived into the executed plan.
  // AdaptiveSparkPlanHelper.find traverses AQE wrapper nodes; Expression.exists recurses into
  // the join condition to find the wrapped InSubqueryExec.
  private def assertContainsInSubqueryExec(df: DataFrame): Unit = {
    assert(
      find(df.queryExecution.executedPlan) { p =>
        p.expressions.exists(_.exists(_.isInstanceOf[InSubqueryExec]))
      }.isDefined,
      "Expected InSubqueryExec in the physical plan")
  }

  test("SPARK-58481: InSubqueryExec nullable correctly accounts for subquery output nullability") {
    // 5 NOT IN (99, NULL) is UNKNOWN, not TRUE or FALSE.  A join condition that is not TRUE
    // matches no rows, so a FULL OUTER JOIN must emit null-padded rows for every row in each
    // side -- 3 + 3 = 6 null-padded rows -- not the full cross product (9 rows).
    //
    // The predicate 5 NOT IN (...) is a constant that references neither join input, so
    // RewritePredicateSubquery returns the original Join unchanged and PlanSubqueries always
    // constructs InSubqueryExec here regardless of any optimizer config.
    withTable("t0", "t1", "t3") {
      sql("CREATE TABLE t0(c0 INT) USING PARQUET")
      sql("INSERT INTO t0 VALUES (1), (2), (3)")
      sql("CREATE TABLE t1(c0 INT) USING PARQUET")
      sql("INSERT INTO t1 VALUES (10), (20), (30)")
      sql("CREATE TABLE t3(c0 INT) USING PARQUET")
      sql("INSERT INTO t3 VALUES (99), (CAST(NULL AS INT))")

      val query = sql(
        "SELECT t0.c0, t1.c0 FROM t1 FULL OUTER JOIN t0" +
        " ON (5 NOT IN (SELECT t3.c0 FROM t3))")
      assertContainsInSubqueryExec(query)
      // Unmatched t1 rows null-pad t0; unmatched t0 rows null-pad t1.
      checkAnswer(query, Seq(
        Row(null, 10), Row(null, 20), Row(null, 30),
        Row(1, null), Row(2, null), Row(3, null)))
    }
  }

  test("SPARK-58481: multi-column IN subquery with nullable non-head output is nullable") {
    // Disable the optimizer's join-condition IN rewrite so the query exercises InSubqueryExec.
    // Use VALUES-derived temp views: their nullability is inferred from the literals (no NULL
    // literal => non-nullable), rather than declared and then widened. Parquet file-source
    // analysis applies dataSchema.asNullable regardless of DDL NOT NULL, which would defeat
    // the nullability control this test relies on.
    withSQLConf(
      "spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled" -> "false"
    ) {
      // Case A: NULL after a definitive match (null in non-head position after matching head).
      // RHS: (99,99) and (1,NULL).
      //   (1,1) vs (99,99): first field 1!=99 => FALSE.
      //   (1,1) vs (1,NULL): first fields equal, second null => UNKNOWN.
      //   Overall for (1,1): UNKNOWN => NOT IN = null-padded.
      //   (2,2) vs both: all FALSE => NOT IN = TRUE => joins with both rhs rows.
      withTempView("lhs", "rhs") {
        sql("CREATE TEMPORARY VIEW lhs AS SELECT * FROM VALUES (1, 1), (2, 2) AS t(a, b)")
        sql(
          """CREATE TEMPORARY VIEW rhs AS
            |SELECT * FROM VALUES (99, 99), (1, CAST(NULL AS INT)) AS t(a, b)""".stripMargin)
        val df = sql(
          """SELECT lhs.a, rhs.a FROM lhs FULL OUTER JOIN rhs
            |ON ((lhs.a, lhs.b) NOT IN (SELECT a, b FROM rhs))""".stripMargin)
        assertContainsInSubqueryExec(df)
        checkAnswer(df, Seq(Row(1, null), Row(2, 99), Row(2, 1)))
      }

      // Case B: NULL in head position followed by a definitive mismatch in a later field.
      // RHS: (NULL, 99).
      //   (1,1) vs (NULL,99): first field null => UNKNOWN so far; second field 1!=99 => FALSE.
      //   A later definitive mismatch must override the earlier UNKNOWN: result is FALSE,
      //   NOT IN = TRUE. A field-order regression would leave (1,1) as UNKNOWN instead.
      withTempView("lhs2", "rhs2") {
        sql("CREATE TEMPORARY VIEW lhs2 AS SELECT * FROM VALUES (1, 1) AS t(a, b)")
        sql(
          """CREATE TEMPORARY VIEW rhs2 AS
            |SELECT * FROM VALUES (CAST(NULL AS INT), 99) AS t(a, b)""".stripMargin)
        // (1,1) NOT IN ((NULL,99)): second field 1!=99 makes the candidate FALSE =>
        // NOT IN = TRUE => the single lhs row joins the single one-row right side: Row(1, 1).
        // The UNKNOWN regression would instead null-pad both sides: Row(1, null), Row(null, 1).
        val df = sql(
          """SELECT lhs2.a, r.a FROM lhs2 FULL OUTER JOIN (SELECT 1 AS a) r
            |ON ((lhs2.a, lhs2.b) NOT IN (SELECT a, b FROM rhs2))""".stripMargin)
        assertContainsInSubqueryExec(df)
        checkAnswer(df, Seq(Row(1, 1)))
      }

      // Case C: UNKNOWN candidate followed by an exact-match candidate => IN = TRUE.
      // RHS: (1,NULL) and (1,1).
      //   (1,1) vs (1,NULL): first fields equal, second null => UNKNOWN.
      //   (1,1) vs (1,1): exact match => TRUE.
      //   The exact match must dominate the UNKNOWN: IN = TRUE, NOT IN = FALSE.
      //   A candidate-order regression would short-circuit on UNKNOWN and miss the TRUE.
      withTempView("lhs3", "rhs3") {
        sql("CREATE TEMPORARY VIEW lhs3 AS SELECT * FROM VALUES (1, 1) AS t(a, b)")
        sql(
          """CREATE TEMPORARY VIEW rhs3 AS
            |SELECT * FROM VALUES (1, CAST(NULL AS INT)), (1, 1) AS t(a, b)""".stripMargin)
        // (1,1) IN ((1,NULL),(1,1)): exact match exists => IN = TRUE => the rows join: Row(1, 1).
        val df = sql(
          """SELECT lhs3.a, r.a FROM lhs3 FULL OUTER JOIN (SELECT 1 AS a) r
            |ON ((lhs3.a, lhs3.b) IN (SELECT a, b FROM rhs3))""".stripMargin)
        assertContainsInSubqueryExec(df)
        checkAnswer(df, Seq(Row(1, 1)))
      }
    }
  }

  test("SPARK-58481: multi-column IN subquery uses Catalyst ordering for BinaryType fields") {
    // Object.equals on Array[Byte] compares by identity, not value; Catalyst ordering compares
    // by content. A multi-column IN where one field is BinaryType would incorrectly return FALSE
    // (no match) with JVM equality even when the bytes are equal. The join condition is TRUE
    // iff the IN match succeeds, so the two single rows join into Row(1, 1); a FALSE
    // regression would null-pad both sides instead.
    withSQLConf(
      "spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled" -> "false"
    ) {
      withTable("lbin", "rbin") {
        sql("CREATE TABLE lbin(id INT NOT NULL, b BINARY NOT NULL) USING PARQUET")
        sql("INSERT INTO lbin VALUES (1, X'01')")
        sql("CREATE TABLE rbin(id INT NOT NULL, b BINARY NOT NULL) USING PARQUET")
        sql("INSERT INTO rbin VALUES (1, X'01')")
        // (1, 0x01) IN ((1, 0x01)) must be TRUE.
        val df = sql(
          """SELECT lbin.id, rbin.id FROM lbin FULL OUTER JOIN rbin
            |ON ((lbin.id, lbin.b) IN (SELECT id, b FROM rbin))""".stripMargin)
        assertContainsInSubqueryExec(df)
        checkAnswer(df, Seq(Row(1, 1)))
      }
    }
  }

  test("SPARK-58481: multi-column IN subquery with implicitly widened LHS and RHS types") {
    // The multi-column evaluator derives its field orderings and row ordering from the
    // subquery output types, not from the LHS. That relies on analysis aligning both sides:
    // TypeCoercion.InConversion casts every LHS value and every subquery output column to their
    // common wider type, so the struct produced by the LHS and the collected result rows share
    // one physical type per field. Here the sides differ before analysis in both fields
    // (SMALLINT vs INT, INT vs BIGINT), and the RHS contains a NULL so that the indexed
    // non-null lookup, the null-row scan and the FALSE path are all exercised on widened values.
    withSQLConf(
      "spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled" -> "false"
    ) {
      withTempView("lhs_w", "rhs_w") {
        sql("CREATE TEMPORARY VIEW lhs_w AS SELECT * FROM VALUES " +
          "(CAST(1 AS SMALLINT), 1), (CAST(2 AS SMALLINT), 2), (CAST(3 AS SMALLINT), 3) " +
          "AS t(a, b)")
        sql("CREATE TEMPORARY VIEW rhs_w AS SELECT * FROM VALUES " +
          "(1, CAST(1 AS BIGINT)), (2, CAST(NULL AS BIGINT)) AS t(a, b)")
        val df = sql(
          """SELECT lhs_w.b, r.x FROM lhs_w FULL OUTER JOIN (SELECT 1 AS x) r
            |ON ((lhs_w.a, lhs_w.b) NOT IN (SELECT a, b FROM rhs_w))""".stripMargin)
        assertContainsInSubqueryExec(df)
        // (1,1): exact match after widening => IN TRUE    => NOT IN FALSE   => null-padded.
        // (2,2): (2,NULL) is indeterminate   => IN UNKNOWN => NOT IN UNKNOWN => null-padded.
        // (3,3): mismatches both candidates  => IN FALSE   => NOT IN TRUE    => joins r.
        checkAnswer(df, Seq(Row(1, null), Row(2, null), Row(3, 1)))
      }
    }
  }

  test("SPARK-58481: multi-column NOT IN with nullable LHS and non-nullable RHS is nullable") {
    // CreateNamedStruct.nullable is always false, so child.nullable would return false for a
    // multi-column LHS even when individual fields are nullable. The generated NOT IN code
    // would then suppress null handling and turn UNKNOWN into TRUE, producing wrong results.
    withSQLConf(
      "spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled" -> "false"
    ) {
      // Case A: RHS is fully non-null (stored in nonNullSet). LHS (NULL, 2) vs RHS (99, 2):
      // second fields equal, first field null => UNKNOWN; exercises the nonNullSet scan with
      // a nullable LHS. Fixture: lhs.a is nullable; rhs columns are NOT NULL (VALUES-derived
      // to avoid Parquet dataSchema.asNullable widening that would defeat the RHS control).
      withTable("lhs") {
        withTempView("rhs") {
          sql("CREATE TABLE lhs(a INT, b INT NOT NULL) USING PARQUET")
          sql("INSERT INTO lhs VALUES (1, 1), (NULL, 2)")
          // rhs as VALUES view: both columns inferred non-nullable from all-literal rows.
          sql("CREATE TEMPORARY VIEW rhs AS SELECT * FROM VALUES (99, 2) AS t(a, b)")
          // (NULL, 2) NOT IN ((99,2)): second fields match, first is null => UNKNOWN
          //   => join condition not TRUE => (NULL,2) is null-padded: Row(null, null).
          // (1, 1)   NOT IN ((99,2)): first field 1!=99 => FALSE => NOT IN = TRUE
          //   => (1,1) joins with rhs(99,2): Row(1, 99). rhs matched; no null-padded rhs.
          val df = sql(
            """SELECT lhs.a, rhs.a FROM lhs FULL OUTER JOIN rhs
              |ON ((lhs.a, lhs.b) NOT IN (SELECT a, b FROM rhs))""".stripMargin)
          assertContainsInSubqueryExec(df)
          checkAnswer(df, Seq(Row(1, 99), Row(null, null)))
        }
      }

      // Case B: RHS is fully non-null (goes into nonNullSet, not nullRows). LHS (NULL, 1) vs
      // RHS (99, 2): first field null, but second field 1 != 2 is a definitive mismatch that
      // makes the candidate FALSE. An implementation that stops at the first UNKNOWN instead
      // of continuing to check later fields would return UNKNOWN here instead of FALSE, causing
      // NOT IN to be UNKNOWN and both sides to be null-padded.
      withTempView("lhs_nn", "rhs_nn") {
        sql("CREATE TEMPORARY VIEW lhs_nn AS " +
          "SELECT * FROM VALUES (CAST(NULL AS INT), 1) AS t(a, b)")
        sql("CREATE TEMPORARY VIEW rhs_nn AS " +
          "SELECT * FROM VALUES (99, 2) AS t(a, b)")
        // (NULL, 1) NOT IN ((99, 2)): second field 1 != 2 => candidate FALSE => NOT IN TRUE
        // => the single lhs row joins the one-row right side: Row(1, 1).
        val df = sql(
          """SELECT lhs_nn.b, r.x FROM lhs_nn FULL OUTER JOIN (SELECT 1 AS x) r
            |ON ((lhs_nn.a, lhs_nn.b) NOT IN (SELECT a, b FROM rhs_nn))
            |""".stripMargin)
        assertContainsInSubqueryExec(df)
        checkAnswer(df, Seq(Row(1, 1)))
      }
    }
  }

  test("SPARK-58481: LEGACY_IN_SUBQUERY_NULLABILITY suppresses RHS-only nullability") {
    // Legacy mode suppresses only RHS-derived nullability (plan.output nullable).
    // A non-nullable scalar LHS (Literal 5) has lhsNullable=false; with RHS suppressed,
    // nullable=false. The generated code omits null handling and NOT IN on a subquery that
    // returns NULL evaluates to TRUE -- the pre-fix single-column behaviour the flag preserves.
    // Note: intentionally codegen-specific. The interpreted path correctly returns UNKNOWN
    // regardless of nullable (6 rows); the assertion of 9 verifies codegen ran.
    withSQLConf(
      SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "true",
      "spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled" -> "false"
    ) {
      withTable("t0", "t1", "t3") {
        sql("CREATE TABLE t0(c0 INT) USING PARQUET")
        sql("INSERT INTO t0 VALUES (1), (2), (3)")
        sql("CREATE TABLE t1(c0 INT) USING PARQUET")
        sql("INSERT INTO t1 VALUES (10), (20), (30)")
        sql("CREATE TABLE t3(c0 INT) USING PARQUET")
        sql("INSERT INTO t3 VALUES (99), (CAST(NULL AS INT))")

        // Legacy: lhsNullable=false (Literal 5), rhsNullable suppressed => nullable=false.
        // Generated code suppresses null; 5 NOT IN (99, NULL) evaluates to TRUE.
        // FULL OUTER JOIN condition is TRUE => full cross product of 3 x 3 = 9 rows.
        val df = sql(
          "SELECT t0.c0, t1.c0 FROM t1 FULL OUTER JOIN t0 ON (5 NOT IN (SELECT t3.c0 FROM t3))")
        assertContainsInSubqueryExec(df)
        assert(df.count() === 9)
      }
    }
  }

  test("SPARK-58481: LEGACY_IN_SUBQUERY_NULLABILITY preserves nullable LHS fields " +
      "for multi-column IN subqueries") {
    // Legacy mode suppresses RHS nullability but preserves LHS field nullability.
    // With a nullable LHS field, lhsNullable=true even in legacy mode, so nullable=true.
    // Generated NOT IN code propagates UNKNOWN correctly; result is identical to non-legacy.
    withSQLConf(
      SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "true",
      "spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled" -> "false"
    ) {
      withTable("lhs", "rhs") {
        sql("CREATE TABLE lhs(a INT, b INT NOT NULL) USING PARQUET")
        sql("INSERT INTO lhs VALUES (1, 1), (NULL, 2)")
        sql("CREATE TABLE rhs(a INT NOT NULL, b INT NOT NULL) USING PARQUET")
        sql("INSERT INTO rhs VALUES (99, 2)")
        // (NULL, 2) NOT IN ((99,2)): first field null => UNKNOWN => null-padded: Row(null, null).
        // (1, 1)   NOT IN ((99,2)): 1!=99 => FALSE => NOT IN=TRUE => joins: Row(1, 99).
        val df = sql(
          """SELECT lhs.a, rhs.a FROM lhs FULL OUTER JOIN rhs
            |ON ((lhs.a, lhs.b) NOT IN (SELECT a, b FROM rhs))""".stripMargin)
        assertContainsInSubqueryExec(df)
        checkAnswer(df, Seq(Row(1, 99), Row(null, null)))
      }
    }
  }

  test("SPARK-58481: multi-column NOT IN in a code-generated residual join condition " +
      "referencing both join sides") {
    // A hash join generates its residual (non-equi) condition with ctx.currentVars bound to
    // streamed ++ build variables, while ctx.INPUT_ROW is only the build-side row. The
    // multi-column IN codegen must therefore generate its LHS through the normal expression
    // codegen protocol; interpreting the bound LHS against ctx.INPUT_ROW instead would read
    // the wrong ordinals (or fail) for an LHS referencing both join sides.
    //
    // (l.a, r.b) NOT IN ((10, 100), (20, NULL)):
    //   k=1: (10, 100) matches exactly     => IN TRUE    => NOT IN FALSE   => no row.
    //   k=2: (20, 200) vs (20, NULL)       => IN UNKNOWN => NOT IN UNKNOWN => no row.
    //   k=3: (30, 300) mismatches both     => IN FALSE   => NOT IN TRUE    => row.
    withSQLConf(
      "spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled" -> "false",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true"
    ) {
      withTempView("lj", "rj", "subj") {
        sql("CREATE TEMPORARY VIEW lj AS " +
          "SELECT * FROM VALUES (1, 10), (2, 20), (3, 30) AS t(k, a)")
        sql("CREATE TEMPORARY VIEW rj AS " +
          "SELECT * FROM VALUES (1, 100), (2, 200), (3, 300) AS t(k, b)")
        sql("CREATE TEMPORARY VIEW subj AS " +
          "SELECT * FROM VALUES (10, 100), (20, CAST(NULL AS INT)) AS t(a, b)")
        val df = sql(
          """SELECT lj.k, lj.a, rj.b FROM lj JOIN rj
            |ON lj.k = rj.k AND ((lj.a, rj.b) NOT IN (SELECT a, b FROM subj))""".stripMargin)
        checkAnswer(df, Seq(Row(3, 30, 300)))
        // Make sure the assertion above exercised the generated residual-condition path: the
        // join keeps the InSubqueryExec in its condition and runs inside whole-stage codegen.
        val joinInCodegen = collect(df.queryExecution.executedPlan) {
          case w: WholeStageCodegenExec => w
        }.exists(_.exists {
          case j: BaseJoinExec =>
            j.condition.exists(_.exists(_.isInstanceOf[InSubqueryExec]))
          case _ => false
        })
        assert(joinInCodegen,
          "Expected a whole-stage code-generated join whose condition contains InSubqueryExec")
      }
    }
  }

  test("SPARK-58481: multi-column IN codegen initializes Nondeterministic LHS descendants " +
      "through normal expression codegen") {
    // A join-condition IN subquery with a nondeterministic LHS is rejected by CheckAnalysis,
    // so this direct-construction test provides a focused unit check: it constructs
    // InSubqueryExec directly (bypassing analysis) to verify that the multi-column codegen
    // branch generates the LHS through the normal expression codegen protocol, so a Rand
    // descendant registers its own partition-level initialization. Had the branch instead
    // interpreted the LHS from a captured expression, Rand.eval() would throw
    // IllegalArgumentException (via require(initialized, ...)) because initialize() was
    // never called.
    //
    // Two output columns (INT, BOOLEAN), matching the LHS struct fields as in any analyzed
    // plan, force the multi-column branch, not the single-column InSet path.
    //
    // The test compiles the expression to bytecode via GeneratePredicate and executes it,
    // so a missing initialize() call causes an actual failure rather than just a missing
    // entry in partitionInitializationStatements.
    val subplanOutput = spark
      .range(0)
      .select($"id".cast(IntegerType).as("a"), ($"id" > 0).as("b"))
      .queryExecution.executedPlan.output
    val subplan = SubqueryExec(
      "test_subquery",
      LocalTableScanExec(subplanOutput, Nil, None))
    // LHS: struct of (Literal(1), Rand(42)>=0.0). Rand is always non-negative so the struct
    // always equals the single RHS row (1, true), making IN = true.
    val lhs = CreateNamedStruct(Seq(
      Literal("a"), Literal(1),
      Literal("b"), GreaterThanOrEqual(Rand(42L), Literal(0.0))))
    val expr = InSubqueryExec(
      lhs, subplan, ExprId(99),
      isDynamicPruning = false,
      result = Array[InternalRow](InternalRow(1, true)).asInstanceOf[Array[Any]])
    // Compile to bytecode, initialize (seeds the Rand RNG), and evaluate.
    // If initialize() were skipped the Rand eval() would throw IllegalArgumentException.
    val pred = GeneratePredicate.generate(expr, useSubexprElimination = false)
    pred.initialize(0)
    assert(pred.eval(InternalRow.empty) === true,
      "Expected IN to be TRUE: (1, rand()>=0.0) IN ((1, true))")
  }

  test("SPARK-58481: MultiColumnInSubqueryEvaluator evaluates correctly after a Java " +
      "serialization round-trip") {
    // Generated code reaches the evaluator through WholeStageCodegenEvaluatorFactory.references,
    // which is serialized into every task closure with JavaSerializer (SparkEnv always sets
    // closureSerializer = new JavaSerializer(...)). All of the evaluator's index state -- field
    // orderings, the non-null TreeSet and the null-containing rows -- is @transient and rebuilt
    // on the executor, so the deserialized instance must be the one under test.
    val evaluator = new MultiColumnInSubqueryEvaluator(
      Array(IntegerType, IntegerType),
      Array(InternalRow(1, null), InternalRow(2, 2)),
      legacyNullInEmptyBehavior = false)
    val ser = new JavaSerializer(new SparkConf()).newInstance()
    val rtEvaluator = ser.deserialize[MultiColumnInSubqueryEvaluator](ser.serialize(evaluator))
    assert(!rtEvaluator.emptyResultIsFalse)
    // (2, 2) IN ((1, NULL), (2, 2)): exact match in the rebuilt non-null index => TRUE.
    assert(rtEvaluator.eval(InternalRow(2, 2)) === true)
    // (1, 1) IN ((1, NULL), (2, 2)): (1, NULL) is indeterminate => UNKNOWN.
    assert(rtEvaluator.eval(InternalRow(1, 1)) === null)
    // (3, 3) IN ((1, NULL), (2, 2)): every candidate has a definitive mismatch => FALSE.
    assert(rtEvaluator.eval(InternalRow(3, 3)) === false)
    // (NULL, 2) IN (...): the null LHS field is UNKNOWN against (2, 2) => UNKNOWN.
    assert(rtEvaluator.eval(InternalRow(null, 2)) === null)
    // A null LHS struct is UNKNOWN.
    assert(rtEvaluator.eval(null) === null)
  }

  test("SPARK-58481: multi-column IN codegen keeps nested subquery plans out of the " +
      "generated references") {
    // A multi-column LHS may itself contain subqueries: PlanSubqueries embeds an executable
    // ScalarSubquery (e.g. (col, (SELECT max(x) FROM t)) IN (...)) or a nested InSubqueryExec
    // (e.g. (col, y IN (SELECT ...)) IN (...)), each of which retains a non-transient
    // BaseSubqueryExec. The multi-column codegen branch must not register the LHS expression
    // (nor the InSubqueryExec itself) in ctx.references: the LHS is generated through normal
    // expression codegen, which emits a literal for the scalar subquery and lets the nested
    // InSubqueryExec register only its own compact state, while the outer branch adds only the
    // plan-free membership evaluator. Otherwise every task closure would carry the driver's
    // physical subquery trees.
    val scalarSubplanOutput = spark
      .range(0).select($"id".cast(IntegerType).as("v"))
      .queryExecution.executedPlan.output
    val scalarSub = ScalarSubquery(
      SubqueryExec("scalar_subquery",
        LocalTableScanExec(scalarSubplanOutput, Seq(InternalRow(42)), None)),
      ExprId(77))
    scalarSub.updateResult()
    // Nested single-column IN: 1 IN (SELECT ...) with a prepared result of (1) => TRUE.
    val nestedIn = InSubqueryExec(
      Literal(1),
      SubqueryExec("nested_in_subquery", LocalTableScanExec(scalarSubplanOutput, Nil, None)),
      ExprId(78),
      isDynamicPruning = false,
      result = Array[Any](1))
    // Outer subquery: two-column output (INT, BOOLEAN) so the multi-column branch is taken.
    val outerSubplanOutput = spark
      .range(0)
      .select($"id".cast(IntegerType).as("a"), ($"id" > 0).as("b"))
      .queryExecution.executedPlan.output
    val outerSubplan = SubqueryExec(
      "outer_subquery",
      LocalTableScanExec(outerSubplanOutput, Nil, None))
    // LHS: (scalarSub, nestedIn) = (42, true), which matches the single prepared RHS row.
    val lhs = CreateNamedStruct(Seq(
      Literal("a"), scalarSub,
      Literal("b"), nestedIn))
    val expr = InSubqueryExec(
      lhs, outerSubplan, ExprId(88),
      isDynamicPruning = false,
      result = Array[InternalRow](InternalRow(42, true)).asInstanceOf[Array[Any]])

    val ctx = new CodegenContext
    expr.genCode(ctx)
    // Inspect each registered reference directly: a SparkPlan, or an expression tree that still
    // contains a PlanExpression (the shapes the previous implementation registered -- the
    // InSubqueryExec itself, or an evaluator owning the LHS), fails the test. Reference objects
    // of other classes are accepted as-is; for this LHS shape they can only be the plan-free
    // MultiColumnInSubqueryEvaluator or InSet's value set, so no deeper walk is needed.
    def retainsDriverPlan(ref: Any): Boolean = ref match {
      case _: SparkPlan => true
      case e: Expression => e.exists(_.isInstanceOf[PlanExpression[_]])
      case _ => false
    }
    assert(!ctx.references.exists(retainsDriverPlan),
      "Generated references must not contain a SparkPlan or an expression tree that still " +
        s"holds a PlanExpression, but got: ${ctx.references.map(_.getClass.getName)}")
    // The generated predicate must still execute end to end: (42, true) IN ((42, true)).
    val pred = GeneratePredicate.generate(expr, useSubexprElimination = false)
    pred.initialize(0)
    assert(pred.eval(InternalRow.empty) === true,
      "Expected IN to be TRUE: (42, 1 IN (1)) IN ((42, true))")
  }

  test("SPARK-58481: multi-column IN with empty subquery short-circuits before evaluating LHS") {
    // When legacyNullInEmptyBehavior=false, IN (empty subquery) is always FALSE regardless
    // of the LHS value. Both the interpreted and the generated multi-column paths of
    // InSubqueryExec must return false without evaluating the LHS (emptyResultIsFalse), so
    // that a LHS expression containing a runtime error (e.g. division by zero) does not throw
    // when the subquery is empty. Mirrors InSet's guard (SPARK-44550).
    //
    // A plain WHERE IN is rewritten to LeftSemi by RewritePredicateSubquery before
    // PlanSubqueries runs, which would make the test vacuous. Force the InSubqueryExec path
    // via a FULL OUTER JOIN ON condition with the opt disabled, matching other tests here.
    withSQLConf(
      "spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled" -> "false",
      SQLConf.ANSI_ENABLED.key -> "true"
    ) {
      // lhs.id=0: (1 / lhs.id) would throw DIVIDE_BY_ZERO at runtime under ANSI if the LHS
      // were evaluated. The subquery is empty so the short-circuit must fire first.
      withTable("lhs58481", "rhs58481") {
        sql("CREATE TABLE lhs58481(id INT NOT NULL) USING PARQUET")
        sql("INSERT INTO lhs58481 VALUES (0)")
        sql("CREATE TABLE rhs58481(id INT NOT NULL) USING PARQUET")
        sql("INSERT INTO rhs58481 VALUES (1)")
        val df = sql(
          """SELECT lhs58481.id FROM lhs58481 FULL OUTER JOIN rhs58481
            |ON ((1 / lhs58481.id, lhs58481.id) IN (SELECT 1, 0 WHERE false))
            |""".stripMargin)
        assertContainsInSubqueryExec(df)
        // FULL OUTER JOIN with FALSE condition: lhs row (id=0) plus null-padded rhs
        checkAnswer(df, Seq(Row(0), Row(null)))
      }
    }
  }

  test("SPARK-58481: legacy empty-subquery branch evaluates the LHS expression") {
    // With legacyNullInEmptyBehavior=true, IN (empty set) must NOT skip the LHS: it returns
    // NULL when the LHS is null and FALSE otherwise, so the LHS must be evaluated.
    // Verify that the multi-column path of InSubqueryExec does not short-circuit before
    // evaluating the LHS in this branch: a DIVIDE_BY_ZERO LHS must throw when the subquery
    // is empty.
    withSQLConf(
      "spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled" -> "false",
      SQLConf.LEGACY_NULL_IN_EMPTY_LIST_BEHAVIOR.key -> "true",
      SQLConf.ANSI_ENABLED.key -> "true"
    ) {
      withTable("lhs58481b", "rhs58481b") {
        sql("CREATE TABLE lhs58481b(id INT NOT NULL) USING PARQUET")
        sql("INSERT INTO lhs58481b VALUES (0)")
        sql("CREATE TABLE rhs58481b(id INT NOT NULL) USING PARQUET")
        sql("INSERT INTO rhs58481b VALUES (1)")
        val df = sql(
          """SELECT lhs58481b.id FROM lhs58481b FULL OUTER JOIN rhs58481b
            |ON ((1 / lhs58481b.id, lhs58481b.id) IN (SELECT 1, 0 WHERE false))
            |""".stripMargin)
        assertContainsInSubqueryExec(df)
        val ex = intercept[SparkArithmeticException] {
          df.collect()
        }
        assert(ex.getCondition === "DIVIDE_BY_ZERO")
      }
    }
  }

  test("SPARK-58481: multi-column IN with null LHS fields against null RHS fields") {
    // (NULL, 1) IN ((NULL, 1)): both first fields null => UNKNOWN (never TRUE); result UNKNOWN.
    // (NULL, 1) IN ((NULL, 2)): both first fields null so far UNKNOWN, but second field
    //   1 != 2 is a definitive mismatch => the candidate is FALSE. An implementation that
    //   short-circuits to UNKNOWN on the first null comparison would miss this mismatch and
    //   return UNKNOWN instead of FALSE for that candidate, producing wrong results.
    withSQLConf(
      "spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled" -> "false"
    ) {
      withTempView("lhs_null", "rhs_null1", "rhs_null2") {
        sql("CREATE TEMPORARY VIEW lhs_null AS " +
          "SELECT * FROM VALUES (CAST(NULL AS INT), 1) AS t(a, b)")

        // (NULL,1) IN ((NULL,1)): UNKNOWN => NOT IN is UNKNOWN => FULL OUTER JOIN null-pads
        // both sides: the lhs row (b=1) is unmatched and the rhs row yields a null lhs.
        sql("CREATE TEMPORARY VIEW rhs_null1 AS " +
          "SELECT * FROM VALUES (CAST(NULL AS INT), 1) AS t(a, b)")
        val unknownDf = sql(
          """SELECT lhs_null.b, r.x FROM lhs_null FULL OUTER JOIN (SELECT 1 AS x) r
            |ON ((lhs_null.a, lhs_null.b) NOT IN (SELECT a, b FROM rhs_null1))
            |""".stripMargin)
        assertContainsInSubqueryExec(unknownDf)
        checkAnswer(unknownDf, Seq(Row(1, null), Row(null, 1)))

        // (NULL,1) IN ((NULL,2)): second field 1 != 2 => candidate FALSE => NOT IN TRUE
        // => the single lhs row joins the one-row right side: Row(1, 1).
        sql("CREATE TEMPORARY VIEW rhs_null2 AS " +
          "SELECT * FROM VALUES (CAST(NULL AS INT), 2) AS t(a, b)")
        val falseDf = sql(
          """SELECT lhs_null.b, r.x FROM lhs_null FULL OUTER JOIN (SELECT 1 AS x) r
            |ON ((lhs_null.a, lhs_null.b) NOT IN (SELECT a, b FROM rhs_null2))
            |""".stripMargin)
        assertContainsInSubqueryExec(falseDf)
        checkAnswer(falseDf, Seq(Row(1, 1)))
      }
    }
  }

  test("SPARK-60969: correlated equality on a cast from a scale-0 decimal under an aggregate") {
    withTable("o", "i", "j", "s") {
      sql("CREATE TABLE o USING parquet AS SELECT * FROM VALUES " +
        "(-8446744073709551617), (1), (CAST(NULL AS BIGINT)) AS t(k)")
      // 9999999999999999999 and -8446744073709551617 are the same BIGINT when wrapped around.
      // 9999999999999999999 and -9999999999999999999 are out of the BIGINT range.
      sql("CREATE TABLE i USING parquet AS SELECT * FROM VALUES " +
        "(9999999999999999999BD), (-8446744073709551617BD), (-9999999999999999999BD), (1BD) " +
        "AS t(d)")
      sql("CREATE TABLE j USING parquet AS SELECT * FROM VALUES (1BD), (2BD), (2BD) AS t(d)")
      sql("CREATE TABLE s USING parquet AS SELECT * FROM VALUES (1.0BD), (2.5BD) AS t(d)")

      def check(
          ansi: Boolean,
          table: String,
          cond: String,
          domainJoin: Boolean,
          expected: Seq[Row]): Unit = {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
          val df = sql(s"SELECT k, (SELECT count(*) FROM $table WHERE $cond) FROM o")
          // The domain join scans the outer table once more.
          assert(df.queryExecution.optimizedPlan.collectLeaves().size ==
            (if (domainJoin) 3 else 2), cond)
          checkAnswer(df, expected)
        }
      }
      val min = new java.math.BigDecimal("-8446744073709551617")

      // LEGACY wraps around, so two inner values are the same key.
      check(ansi = false, "i", "CAST(d AS BIGINT) = o.k", domainJoin = true,
        Seq(Row(min, 2), Row(1, 1), Row(null, 0)))
      // ANSI is one-to-one under both equalities, unless the scale is not zero.
      check(ansi = true, "j", "CAST(d AS BIGINT) = o.k", domainJoin = false,
        Seq(Row(min, 0), Row(1, 1), Row(null, 0)))
      check(ansi = true, "j", "CAST(d AS BIGINT) <=> o.k", domainJoin = false,
        Seq(Row(min, 0), Row(1, 1), Row(null, 0)))
      check(ansi = true, "s", "CAST(d AS BIGINT) = o.k", domainJoin = true,
        Seq(Row(min, 0), Row(1, 1), Row(null, 0)))
      // TRY is one-to-one under `=` which never matches NULL, but not under `<=>`.
      check(ansi = false, "i", "try_cast(d AS BIGINT) = o.k", domainJoin = false,
        Seq(Row(min, 1), Row(1, 1), Row(null, 0)))
      check(ansi = false, "i", "try_cast(d AS BIGINT) <=> o.k", domainJoin = true,
        Seq(Row(min, 1), Row(1, 1), Row(null, 2)))

      // The correlated predicates are validated without the decorrelation framework.
      withSQLConf(SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "false") {
        Seq("CAST(d AS BIGINT) = o.k" -> "j", "try_cast(d AS BIGINT) = o.k" -> "i").foreach {
          case (cond, table) =>
            withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
              sql(s"SELECT k, (SELECT count(*) FROM $table WHERE $cond) FROM o").collect()
            }
        }
      }
    }
  }

  test("SPARK-60983: Propagate a constant into a comparison with a correlated scalar subquery") {
    withTempView("t1", "t2") {
      Seq((1, 2), (2, 3)).toDF("a", "b").createOrReplaceTempView("t1")
      Seq((1, 2), (1, 1), (2, 3)).toDF("a", "b").createOrReplaceTempView("t2")
      // The constant of `t1.a` is not looked up for `t2.a` in the condition of the subquery.
      checkAnswer(
        sql("SELECT * FROM t1 WHERE t1.a = 1 AND " +
          "t1.b = (SELECT max(t2.b) FROM t2 WHERE t2.a = t1.a)"),
        Row(1, 2))
    }
  }

  test("SPARK-61444: COUNT bug with a result on zero rows that fails to evaluate") {
    withTempView("o", "o2", "e", "i") {
      Seq(1, 2).toDF("k").createOrReplaceTempView("o")
      Seq(1, 2, 3).toDF("k").createOrReplaceTempView("o2")
      Seq.empty[Int].toDF("k").createOrReplaceTempView("e")
      Seq((1, 100), (1, 200), (2, 300)).toDF("k", "v").createOrReplaceTempView("i")
      // The outer row k = 3 of o2 has no matching rows and uses the result on zero rows. The query
      // is still optimized and planned, and fails when it runs.
      def checkFailsAtRuntime[T <: SparkThrowable : ClassTag](
          query: String,
          condition: String): Unit = withClue(query) {
        val df = sql(query)
        df.queryExecution.executedPlan
        val e = intercept[T](df.collect())
        assert(e.getCondition === condition)
      }
      def checkFailsWhileOptimized[T <: SparkThrowable : ClassTag](
          query: String,
          condition: String): Unit = withClue(query) {
        val e = intercept[T](sql(query).queryExecution.executedPlan)
        assert(e.getCondition === condition)
      }

      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        // Every outer row has matching rows, so the result on zero rows is not used, and the
        // queries must not fail while the subquery is rewritten.
        // The top Aggregate, handled in RewriteCorrelatedScalarSubquery.constructLeftJoins.
        checkAnswer(
          sql("SELECT k, (SELECT 10 / coalesce(max(v), 0) FROM i WHERE i.k = o.k) FROM o"),
          Row(1, 0.05) :: Row(2, 10.0 / 300) :: Nil)
        checkAnswer(
          sql("SELECT k, (SELECT CAST(coalesce(max(CAST(v AS STRING)), 'x') AS INT) " +
            "FROM i WHERE i.k = o.k) FROM o"),
          Row(1, 200) :: Row(2, 300) :: Nil)
        checkAnswer(
          sql("SELECT k FROM o WHERE (SELECT 10 / coalesce(max(v), 0) FROM i WHERE i.k = o.k) " +
            "> 0.04"),
          Row(1) :: Nil)
        // A HAVING clause whose condition fails to evaluate on zero rows, handled in
        // DecorrelateInnerQuery with the default confs.
        checkAnswer(
          sql("SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k HAVING 10 / count(*) > 0) " +
            "FROM o"),
          Row(1, 2) :: Row(2, 1) :: Nil)
        // A lower Aggregate, handled in DecorrelateInnerQuery.
        checkAnswer(
          sql("SELECT k, (SELECT max(c) FROM (SELECT 10 / count(*) c FROM i WHERE i.k = o.k)) " +
            "FROM o"),
          Row(1, 5.0) :: Row(2, 10.0) :: Nil)
        // LATERAL, EXISTS and IN subqueries, also handled in DecorrelateInnerQuery.
        checkAnswer(
          sql("SELECT o.k, t.d FROM o, " +
            "LATERAL (SELECT 10 / coalesce(max(i.v), 0) d FROM i WHERE i.k = o.k) t"),
          Row(1, 0.05) :: Row(2, 10.0 / 300) :: Nil)
        checkAnswer(
          sql("SELECT k FROM o WHERE " +
            "EXISTS (SELECT 10 / coalesce(max(v), 0) FROM i WHERE i.k = o.k)"),
          Row(1) :: Row(2) :: Nil)
        checkAnswer(
          sql("SELECT k FROM o WHERE " +
            "5 IN (SELECT 1000 / coalesce(max(v), 0) FROM i WHERE i.k = o.k)"),
          Row(1) :: Nil)

        // A grouped subquery and EXISTS don't use the result on zero rows, so they don't fail
        // for the outer row k = 3 of o2 either.
        checkAnswer(
          sql("SELECT k, (SELECT 10 / coalesce(max(v), 0) FROM i WHERE i.k = o2.k GROUP BY i.k) " +
            "FROM o2"),
          Row(1, 0.05) :: Row(2, 10.0 / 300) :: Row(3, null) :: Nil)
        checkAnswer(
          sql("SELECT k FROM o2 WHERE " +
            "EXISTS (SELECT 10 / coalesce(max(v), 0) FROM i WHERE i.k = o2.k)"),
          Row(1) :: Row(2) :: Row(3) :: Nil)

        Seq(
          "SELECT k, (SELECT 10 / coalesce(max(v), 0) FROM i WHERE i.k = o2.k) FROM o2",
          "SELECT k FROM o2 WHERE (SELECT 10 / coalesce(max(v), 0) FROM i WHERE i.k = o2.k) " +
            "> 0.04",
          "SELECT k, (SELECT count(*) FROM i WHERE i.k = o2.k HAVING 10 / count(*) > 0) FROM o2",
          "SELECT k, (SELECT max(c) FROM (SELECT 10 / count(*) c FROM i WHERE i.k = o2.k)) " +
            "FROM o2",
          "SELECT o2.k, t.d FROM o2, " +
            "LATERAL (SELECT 10 / coalesce(max(i.v), 0) d FROM i WHERE i.k = o2.k) t",
          "SELECT k FROM o2 WHERE " +
            "5 IN (SELECT 1000 / coalesce(max(v), 0) FROM i WHERE i.k = o2.k)"
        ).foreach(checkFailsAtRuntime[SparkArithmeticException](_, "DIVIDE_BY_ZERO"))
        checkFailsAtRuntime[SparkNumberFormatException](
          "SELECT k, (SELECT CAST(coalesce(max(CAST(v AS STRING)), 'x') AS INT) " +
            "FROM i WHERE i.k = o2.k) FROM o2",
          "CAST_INVALID_INPUT")

        // Without DecorrelateInnerQuery, the HAVING clause is handled in CASE 3 of
        // RewriteCorrelatedScalarSubquery.constructLeftJoins.
        withSQLConf(SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "false") {
          checkAnswer(
            sql("SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k HAVING 10 / count(*) > 0) " +
              "FROM o"),
            Row(1, 2) :: Row(2, 1) :: Nil)
          checkFailsAtRuntime[SparkArithmeticException](
            "SELECT k, (SELECT count(*) FROM i WHERE i.k = o2.k HAVING 10 / count(*) > 0) " +
              "FROM o2",
            "DIVIDE_BY_ZERO")
        }

        // A failing expression without attributes or aggregates is also a column of the
        // subquery, outside the conditional branch, so the query still fails while it is
        // optimized, even when the outer table is empty.
        Seq("o2", "e").foreach { outer =>
          checkFailsWhileOptimized[SparkArithmeticException](
            s"SELECT $outer.k, t.c, t.d FROM $outer, " +
              s"LATERAL (SELECT count(*) c, 10 / 0 d FROM i WHERE i.k = $outer.k) t",
            "DIVIDE_BY_ZERO")
        }
      }

      // An expression can also fail to evaluate with ANSI mode off.
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
        checkAnswer(
          sql("SELECT k, (SELECT element_at(array(1, 2), CAST(count(v) AS INT)) FROM i " +
            "WHERE i.k = o.k) FROM o"),
          Row(1, 2) :: Row(2, 1) :: Nil)
        checkFailsAtRuntime[SparkRuntimeException](
          "SELECT k, (SELECT element_at(array(1, 2), CAST(count(v) AS INT)) FROM i " +
            "WHERE i.k = o2.k) FROM o2",
          "INVALID_INDEX_OF_ZERO")
      }
    }
  }

  test("SPARK-61927: keep the written order of a throwable condition and a predicate subquery") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("t1", "t2") {
        sql("CREATE TABLE t1 (a INT, b INT) USING parquet")
        sql("INSERT INTO t1 VALUES (1, 0), (4, 2)")
        sql("CREATE TABLE t2 (c INT) USING parquet")
        sql("INSERT INTO t2 VALUES (2)")
        // The guard removes the row (1, 0) before a condition written after it divides by b.
        val guard =
          "CASE WHEN b = 0 THEN false WHEN b < 0 THEN raise_error('negative b') ELSE true END"
        checkAnswer(
          sql(s"SELECT * FROM t1 WHERE $guard AND a / b IN (SELECT c FROM t2)"),
          Row(4, 2))
        checkAnswer(
          sql(s"SELECT * FROM t1 WHERE b IN (SELECT c FROM t2) AND $guard AND a / b > 1"),
          Row(4, 2))
      }
    }
  }

  /**
   * Checks the result of `query`, that every node of its optimized plan can produce the attributes
   * it references, and that the existence join a nested subquery was rewritten into sits on the
   * subquery side of the semi/anti join.
   *
   * The plan checks are what SPARK-59351 is about: an existence join whose condition references an
   * attribute produced by neither of its children can still return the right answer when the
   * nested relation is empty at runtime, because the invalid condition is then never bound, and a
   * rewrite that placed the join on the other side would return the right answer here too. Note
   * that missingInput cannot see a subquery expression that survives in a condition, since
   * QueryPlan.references folds only the outer attributes of one and collect does not walk its
   * plan, so it is not a substitute for asserting the shape.
   */
  private def checkAnswerAndPlan(
      query: String,
      expected: Seq[Row],
      existenceJoinOnSubqueryPlan: Boolean = true): Unit =
    withSQLConf(SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true") {
      val df = sql(query)
      val plan = df.queryExecution.optimizedPlan
      val invalidNodes = plan.collect { case p if p.missingInput.nonEmpty => p }
      assert(invalidNodes.isEmpty,
        s"""Plan nodes reference non-reachable attributes:
           |${invalidNodes.mkString("\n")}
           |$plan""".stripMargin)
      if (existenceJoinOnSubqueryPlan) {
        val semiOrAnti = plan.collectFirst {
          case j: Join if j.joinType == LeftSemi || j.joinType == LeftAnti => j
        }
        assert(semiOrAnti.nonEmpty, s"expected a semi or anti join in\n$plan")
        val existenceJoins = plan.collect {
          case j: Join if j.joinType.isInstanceOf[ExistenceJoin] => j
        }
        assert(existenceJoins.nonEmpty, s"expected an existence join in\n$plan")
        // The existence join must be under the right side of the semi/anti join, which is the
        // subquery plan, and not under its left side, which is the outer plan.
        assert(existenceJoins.forall(j => semiOrAnti.get.right.exists(_.fastEquals(j))),
          s"the existence join must sit on the subquery side in\n$plan")
      }
      checkAnswer(df, expected)
    }

  /**
   * Checks the answer of `query`, and that its uncorrelated nested IN or NOT IN sub-queries are
   * left in place for `InSubqueryExec` rather than rewritten: the executed plan evaluates one, and
   * holds only the `existenceJoins` existence joins the query needs for its other sub-queries.
   */
  private def checkAnswerInPlace(
      query: String,
      expected: Seq[Row],
      existenceJoins: Int = 0): Unit = {
    val df = sql(query)
    checkAnswer(df, expected)
    val plan = df.queryExecution.executedPlan
    val built = collect(plan) {
      case j: BaseJoinExec if j.joinType.isInstanceOf[ExistenceJoin] => j
    }
    assert(built.length == existenceJoins,
      s"expected $existenceJoins existence joins in\n$plan")
    assertContainsInSubqueryExec(df)
  }

  test("SPARK-59351: nested subquery referencing the inner query becomes an existence join") {
    // SPARK-45580 covers the case where the nested subquery references the outer query, in which
    // case its existence join is built on top of the outer plan. Here the nested subquery
    // references the query it is nested in, so the existence join has to be built on top of the
    // subquery plan instead.
    withTempView("t1", "t2", "t3", "t3n", "t4", "t5") {
      Seq((1), (2), (3), (7), (9)).toDF("a").persist().createOrReplaceTempView("t1")
      Seq((1), (8), (9)).toDF("c1").persist().createOrReplaceTempView("t2")
      // t3 shares a value with t2, t5 does not, so the nested subquery decides the answer below.
      Seq((3), (9)).toDF("col1").persist().createOrReplaceTempView("t3")
      Seq((3), (7)).toDF("col1").persist().createOrReplaceTempView("t5")
      Seq(Some(3), Some(9), None).toDF("col1").persist().createOrReplaceTempView("t3n")
      // A correlated nested IN over t4 is false for every c1 in t2, while the same IN without its
      // correlated predicate is true for 1 and 9, so the correlation decides the answer below.
      Seq((1, 9), (9, 1)).toDF("col1", "k").persist().createOrReplaceTempView("t4")

      // EXISTS rewritten as a left semi join. The correlated predicate is a disjunction, so it
      // is pulled up as a whole and carries the nested IN-subquery, which references c1, out of
      // the subquery plan.
      val query1 =
        """
          |SELECT *
          |FROM t1
          |WHERE EXISTS (
          |  SELECT c1
          |  FROM t2
          |  WHERE a = c1
          |  OR c1 IN (SELECT col1 FROM t3)
          |)""".stripMargin
      checkAnswerAndPlan(query1, Row(1) :: Row(2) :: Row(3) :: Row(7) :: Row(9) :: Nil)

      // Same over t5, which shares no value with t2, so the nested IN is false for every c1 and
      // only the correlated predicate can hold: a mistake making it true would return every row.
      val query2 =
        """
          |SELECT *
          |FROM t1
          |WHERE EXISTS (
          |  SELECT c1
          |  FROM t2
          |  WHERE a = c1
          |  OR c1 IN (SELECT col1 FROM t5)
          |)""".stripMargin
      checkAnswerAndPlan(query2, Row(1) :: Row(9) :: Nil)

      // NOT EXISTS rewritten as a left anti join.
      val query3 =
        """
          |SELECT *
          |FROM t1
          |WHERE NOT EXISTS (
          |  SELECT c1
          |  FROM t2
          |  WHERE a = c1
          |  OR c1 IN (SELECT col1 FROM t5)
          |)""".stripMargin
      checkAnswerAndPlan(query3, Row(2) :: Row(3) :: Row(7) :: Nil)

      // IN-subquery rewritten as a left semi join. The hoisted predicate is a > c1 rather than
      // the key equality a = c1, so the answer is a IN (t2 INTERSECT t3) and depends on the
      // nested subquery: dropping it would leave no row at all.
      val query4 =
        """
          |SELECT *
          |FROM t1
          |WHERE a IN (
          |  SELECT c1
          |  FROM t2
          |  WHERE a > c1
          |  OR c1 IN (SELECT col1 FROM t3)
          |)""".stripMargin
      checkAnswerAndPlan(query4, Row(9) :: Nil)

      // NOT IN-subquery rewritten as a null-aware left anti join, with a nested EXISTS. Only the
      // nested EXISTS keeps 9 out of the answer, as a > c1 alone does not hold for it.
      val query5 =
        """
          |SELECT *
          |FROM t1
          |WHERE a NOT IN (
          |  SELECT c1
          |  FROM t2
          |  WHERE a > c1
          |  OR EXISTS (SELECT 1 FROM t3 WHERE col1 = c1)
          |)""".stripMargin
      checkAnswerAndPlan(query5, Row(1) :: Row(2) :: Row(3) :: Row(7) :: Nil)

      // A nested NOT IN-subquery keeps its null-aware semantics: c1 NOT IN (3, 9, NULL) is never
      // true, so only the correlated predicate can be satisfied. Compare with query7, where the
      // same NOT IN over a relation without NULL holds for c1 = 1 and returns every row.
      val query6 =
        """
          |SELECT *
          |FROM t1
          |WHERE EXISTS (
          |  SELECT c1
          |  FROM t2
          |  WHERE a = c1
          |  OR c1 NOT IN (SELECT col1 FROM t3n)
          |)""".stripMargin
      checkAnswerAndPlan(query6, Row(1) :: Row(9) :: Nil)

      val query7 =
        """
          |SELECT *
          |FROM t1
          |WHERE EXISTS (
          |  SELECT c1
          |  FROM t2
          |  WHERE a = c1
          |  OR c1 NOT IN (SELECT col1 FROM t3)
          |)""".stripMargin
      checkAnswerAndPlan(query7, Row(1) :: Row(2) :: Row(3) :: Row(7) :: Row(9) :: Nil)

      // A nested subquery correlated to the query it is nested in, on a column it does not
      // project, so its correlated predicate changes the answer: without it the nested IN would
      // hold for c1 = 1 and row 1 would be returned as well.
      val query8 =
        """
          |SELECT *
          |FROM t1
          |WHERE EXISTS (
          |  SELECT c1
          |  FROM t2
          |  WHERE a > c1
          |  OR c1 IN (SELECT col1 FROM t4 WHERE k = c1)
          |)""".stripMargin
      checkAnswerAndPlan(query8, Row(2) :: Row(3) :: Row(7) :: Row(9) :: Nil)
    }
  }

  test("SPARK-59351: nested subquery referencing both the outer and the inner query") {
    withTempView("t1", "t2", "t3", "t4") {
      Seq((1), (2), (3)).toDF("a").persist().createOrReplaceTempView("t1")
      Seq((1), (8), (9)).toDF("c1").persist().createOrReplaceTempView("t2")
      Seq((3), (9)).toDF("col1").persist().createOrReplaceTempView("t3")
      // Correlated, this is false for every c1 in t2; without its correlated predicate it holds
      // for 1 and 9, so the correlation decides the answer below.
      Seq((1, 9), (9, 1)).toDF("col1", "k").persist().createOrReplaceTempView("t4")

      // The nested subquery references the outer query through its values and the inner query
      // through its own correlated predicate, so it can be rewritten into an existence join on
      // neither side and stays in the join condition. Planning it there as an in-subquery filter
      // drops its correlated predicate col1 = c1, which is why it is rejected rather than left.
      // These rows do not distinguish the two forms; the EXISTS form of this shape does, and
      // returned an extra row before the rejection was added.
      //
      // NOT IN is the outer predicate on purpose: its rewrite returns a bare Join, which
      // RewritePredicateSubquery does not offer to its own handling of predicate subqueries in
      // join conditions, so this rejection is the only one that can fire and the assertion below
      // pins it. The EXISTS form of this query fails on the same condition, raised by the same
      // rejection in rewriteExistentialExprInSubqueryPlan before any join exists; were that
      // rejection removed, the EXISTS form would instead reach the join-condition handling, which
      // rejects it with UNSUPPORTED_CORRELATED_EXPRESSION_IN_JOIN_CONDITION under the default
      // configuration, so only the NOT IN form pins this rejection on its own.
      val correlated =
        """
          |SELECT *
          |FROM t1
          |WHERE a NOT IN (
          |  SELECT c1
          |  FROM t2
          |  WHERE a = c1
          |  OR a IN (SELECT col1 FROM t3 WHERE col1 = c1)
          |)""".stripMargin
      Seq("true", "false").foreach { decorrelateInJoinCondition =>
        withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key ->
          decorrelateInJoinCondition) {
          val e = intercept[AnalysisException](sql(correlated).collect())
          assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
            "NESTED_SUBQUERY_REFERENCING_OUTER_AND_INNER_QUERY")
          // The message must name the subquery that was rejected.
          val reported = e.getMessageParameters.get("subqueryExpression")
          assert(reported.contains("IN") && reported.contains("listquery"),
            s"unexpected subqueryExpression: $reported")
        }
      }

      // A correlated predicate that BooleanSimplification has eliminated:
      // PullupCorrelatedPredicates retains c1 as an outer attribute of the nested subquery for
      // idempotency, but the subquery
      // no longer reads it, so there is no condition to lose. It must still be rewritten against
      // the outer plan, which is the only plan it effectively references, rather than be treated
      // as referencing the subquery plan and rejected.
      val simplifiedAwayCorrelation =
        """
          |SELECT *
          |FROM t1
          |WHERE EXISTS (
          |  SELECT 1
          |  FROM t2
          |  WHERE a = c1
          |  OR a IN (SELECT col1 FROM t3 WHERE false AND col1 = c1)
          |)""".stripMargin
      Seq("true", "false").foreach { decorrelateInJoinCondition =>
        withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key ->
          decorrelateInJoinCondition) {
          checkAnswer(sql(simplifiedAwayCorrelation), Row(1) :: Nil)
        }
      }

      // A subquery that stays in the join condition stays there whole, since the rewrite does
      // not descend into one it declines, so a correlated subquery below it is left as well.
      // Its own references make it look routable, being owned by the subquery plan, but this
      // rule's routing does not reach it. With the join-condition rewrite disabled nothing does,
      // and planning a list query as an in-subquery filter drops the predicate the pull-up
      // hoisted into it. With it enabled that rewrite rewrites it, and under the default
      // configuration also collects the enclosing uncorrelated IN, which references both of its
      // join inputs, and rejects it. This rule rejects the enclosing subquery for carrying it
      // under both settings: PostgreSQL and DuckDB return 1 and 3, and losing the correlation
      // returns 2 as well.
      val carriedCorrelation =
        """
          |SELECT *
          |FROM t1
          |WHERE EXISTS (
          |  SELECT 1
          |  FROM t2
          |  WHERE a = c1
          |  OR (a + (CASE WHEN c1 IN (SELECT col1 FROM t4 WHERE k = c1) THEN 1 ELSE 0 END))
          |     IN (SELECT col1 FROM t3)
          |)""".stripMargin
      Seq("true", "false").foreach { decorrelateInJoinCondition =>
        withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key ->
          decorrelateInJoinCondition) {
          val e = intercept[AnalysisException](sql(carriedCorrelation).collect())
          assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
            "NESTED_SUBQUERY_REFERENCING_OUTER_AND_INNER_QUERY")
        }
      }

      // An uncorrelated nested subquery referencing both queries has no correlated predicate to
      // lose, so it stays in the join condition and is planned as an in-subquery filter. The
      // configuration is disabled because the rewrite of predicate subqueries in join conditions
      // rejects a subquery referencing both join inputs, which is what this one becomes.
      val uncorrelated =
        """
          |SELECT *
          |FROM t1
          |WHERE EXISTS (
          |  SELECT 1
          |  FROM t2
          |  WHERE a = c1
          |  OR (a + c1) IN (SELECT col1 FROM t3)
          |)""".stripMargin
      withSQLConf(
        SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "false") {
        // No existence join here: this subquery stays in the join condition, which is the
        // point of the case, so only the result and the reachability of the plan are
        // checked.
        checkAnswerAndPlan(uncorrelated, Row(1) :: Row(2) :: Nil,
          existenceJoinOnSubqueryPlan = false)
      }
    }
  }

  test("SPARK-59351: existential subquery carried by a rewritten nested subquery") {
    // The nested IN over t4 is owned by the subquery plan, so it is rewritten into an existence
    // join and the condition PullupCorrelatedPredicates hoisted into it is grafted onto that
    // join. That condition carries a third-level IN correlated to t4, which references neither
    // the outer nor the subquery plan and so is routed by neither of the guards above. It has to
    // be rewritten against the inputs of the join just built: left in place, PlanSubqueries plans
    // it as an in-subquery filter and drops its own correlated predicate col1 = k, which returns
    // every row of t1 instead of the one row where the correlation holds.
    withTempView("t1", "t2", "t4", "t5") {
      Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
      Seq(1, 8, 9).toDF("c1").persist().createOrReplaceTempView("t2")
      // No k equals any c1, so only the third-level IN can satisfy the hoisted disjunction, and
      // its correlated predicate col1 = k is false for every row of t4: dropping it makes the
      // level-2 IN hold for c1 = 1 and returns 1, 2 and 3.
      Seq((1, 100), (9, 7)).toDF("col1", "k").persist().createOrReplaceTempView("t4")
      Seq(1).toDF("col1").persist().createOrReplaceTempView("t5")
      val query =
        """SELECT * FROM t1 WHERE EXISTS (
          |  SELECT 1 FROM t2
          |  WHERE a = c1
          |  OR c1 IN (SELECT col1 FROM t4
          |            WHERE k = c1 OR col1 IN (SELECT col1 FROM t5 WHERE col1 = k)))""".stripMargin
      // The routing must not depend on the rewrite of predicate subqueries in join conditions,
      // which is what used to make these two configurations disagree: it reached the grafted
      // condition only when enabled.
      Seq("true", "false").foreach { decorrelateInJoinCondition =>
        withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key ->
          decorrelateInJoinCondition) {
          checkAnswerAndPlan(query, Row(1) :: Nil)
        }
      }
    }
  }

  test("SPARK-59351: a carried subquery is classified as on the subquery-plan route") {
    // The IN sub-queries compared here are observed through `<=> false`, IS NULL or COALESCE,
    // which fold away when legacy IN-subquery nullability makes them non-nullable.
    withSQLConf(SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false") {
      // The carried router applies the same rules as rewriteExistentialExprInSubqueryPlan, against
      // the inputs of the existence join rather than the outer and the subquery plan.
      withTempView("t1", "t2", "t4", "t5", "t3n", "t5n") {
        Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
        Seq(1, 8, 9).toDF("c1").persist().createOrReplaceTempView("t2")
        Seq((9, 7)).toDF("col1", "k").persist().createOrReplaceTempView("t4")
        Seq(Some(3), None).toDF("x").persist().createOrReplaceTempView("t3n")
        Seq((Some(3), 7)).toDF("x", "k").persist().createOrReplaceTempView("t5n")

        // A carried NOT IN is collected as the Not over the IN, so the rewrite takes its null-aware
        // arm. Taking the positive-IN arm instead leaves NOT exists over a condition that ignores
        // NULL comparisons: 5 NOT IN (NULL) is unknown, so n4's (5, 100) row is excluded and the
        // answer is empty, where the two-valued form returns every row of n1, that is 1 and 2.
        withTempView("n1", "n2", "n4", "n5") {
          Seq(1, 2).toDF("a").persist().createOrReplaceTempView("n1")
          Seq(5).toDF("c1").persist().createOrReplaceTempView("n2")
          Seq((5, 100)).toDF("col1", "k").persist().createOrReplaceTempView("n4")
          Seq((Option.empty[Int], 100)).toDF("x", "y").persist().createOrReplaceTempView("n5")
          val carriedNotIn =
            """SELECT * FROM n1 WHERE EXISTS (
              |  SELECT 1 FROM n2 WHERE a = c1 OR c1 IN (
              |    SELECT col1 FROM n4
              |    WHERE k = c1 OR col1 NOT IN (SELECT x FROM n5 WHERE y = k)))""".stripMargin
          Seq("true", "false").foreach { conf =>
            withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> conf) {
              checkAnswer(sql(carriedNotIn), Nil)
            }
          }
        }

        // An uncorrelated carried IN is routed too, not left for the join-condition rewrite, which
        // has no unknown guard and would make it a two-valued exists under the default
        // configuration. Its unknown is observable here, so it is rejected under both settings.
        val uncorrelatedUnknown =
          """SELECT * FROM t1 WHERE EXISTS (
            |  SELECT 1 FROM t2 WHERE a = c1 OR c1 IN (
            |    SELECT col1 FROM t4
            |    WHERE k = c1 OR ((col1 IN (SELECT x FROM t3n)) <=> false)))""".stripMargin
        // A correlated one in the same position, which must report the same condition rather than
        // the one about referencing both queries.
        val correlatedUnknown =
          """SELECT * FROM t1 WHERE EXISTS (
            |  SELECT 1 FROM t2 WHERE a = c1 OR c1 IN (
            |    SELECT col1 FROM t4
            |    WHERE k = c1
            |    OR ((col1 IN (SELECT x FROM t5n WHERE x = t4.k)) <=> false)))""".stripMargin
        Seq(uncorrelatedUnknown, correlatedUnknown).foreach { query =>
          Seq("true", "false").foreach { conf =>
            withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> conf) {
              val e = intercept[AnalysisException](sql(query).collect())
              assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
                "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT", query)
            }
          }
        }

        // The same shape where only truth is observed is still rewritten and answers correctly.
        Seq("true", "false").foreach { conf =>
          withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> conf) {
            checkAnswer(
              sql("""SELECT * FROM t1 WHERE EXISTS (
                    |  SELECT 1 FROM t2 WHERE a = c1 OR c1 IN (
                    |    SELECT col1 FROM t4
                    |    WHERE k = c1 OR (col1 IN (SELECT x FROM t3n))))""".stripMargin),
              Row(1) :: Nil)
          }
        }
      }
    }
  }

  test("SPARK-59351: carried subqueries are routed on every route that builds an existence join") {
    // rewriteCarriedExistentialExprs runs on every existence join this rule builds, not only on
    // the ones the semi/anti join arms build for a top-level predicate subquery. On the routes
    // below the outer EXISTS is itself rewritten into an existence join by
    // rewriteExistentialExprWithAttrs, so the nested IN hoisted into its condition is carried
    // rather than routed by the first-level classification. With the join-condition rewrite
    // disabled only this router reaches it; under the default configuration that rewrite visits
    // the existence join as well, and the router makes the answer independent of the setting.
    withTempView("t1", "t2", "t4", "t6") {
      Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
      Seq(1, 8, 9).toDF("c1").persist().createOrReplaceTempView("t2")
      // The correlated nested IN is false for every c1 of t2, while the same IN without k = c1
      // holds for c1 = 1, so losing that predicate turns every answer below into every row.
      Seq((1, 9), (9, 1)).toDF("col1", "k").persist().createOrReplaceTempView("t4")
      Seq(1, 2, 3).toDF("b").persist().createOrReplaceTempView("t6")
      val exists =
        "EXISTS (SELECT 1 FROM t2 WHERE a = c1 OR c1 IN (SELECT col1 FROM t4 WHERE k = c1))"

      Seq("true", "false").foreach { decorrelateInJoinCondition =>
        withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key ->
          decorrelateInJoinCondition) {
          // The Filter-predicate arm: under OR the EXISTS is not a conjunct of its own, so it
          // goes through rewriteExistentialExpr rather than through the semi join arm.
          checkAnswer(sql(s"SELECT * FROM t1 WHERE a > 100 OR $exists"), Row(1) :: Nil)
          // handleUnaryNode: the EXISTS is a projection rather than a predicate.
          checkAnswer(
            sql(s"SELECT a, $exists AS e FROM t1"),
            Row(1, true) :: Row(2, false) :: Row(3, false) :: Nil)
        }
      }

      // The join-condition arm: a full outer join keeps the EXISTS in its condition, which an
      // inner join would push into a Filter over t1 for the semi join arm instead. The arm builds
      // the existence join for the EXISTS in its left input, and the router reaches the nested
      // IN carried by it. It runs only with decorrelatePredicateSubqueriesInJoinPredicate on.
      withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true") {
        val df = sql(s"SELECT t1.a, t6.b FROM t1 FULL OUTER JOIN t6 ON t1.a = t6.b AND $exists")
        val plan = df.queryExecution.optimizedPlan
        assert(plan.exists {
          case j: Join if j.joinType == FullOuter =>
            j.left.exists {
              case e: Join => e.joinType.isInstanceOf[ExistenceJoin]
              case _ => false
            }
          case _ => false
        }, s"expected an existence join in the left input of the full outer join in\n$plan")
        checkAnswer(df,
          Row(1, 1) :: Row(2, null) :: Row(3, null) :: Row(null, 2) :: Row(null, 3) :: Nil)
      }
    }

    // An uncorrelated carried NOT IN with a nullable comparison is left in the existence-join
    // condition, as before SPARK-59351, wherever the join-condition rewrite does not reach it:
    // InSubqueryExec evaluates it three-valued and no null-aware nested-loop join is built. The
    // NULL in t3n makes it unknown for every c1, so only a = c1 can hold.
    withTempView("t1", "t2", "t3n") {
      Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
      Seq(1, 8, 9).toDF("c1").persist().createOrReplaceTempView("t2")
      Seq(Some(3), None).toDF("col1").persist().createOrReplaceTempView("t3n")
      val query =
        """SELECT * FROM t1 WHERE a > 100 OR EXISTS (
          |  SELECT 1 FROM t2 WHERE a = c1 OR c1 NOT IN (SELECT col1 FROM t3n))""".stripMargin
      Seq(
        SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key,
        SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key).foreach { key =>
        withSQLConf(key -> "false") {
          checkAnswerInPlace(query, Row(1) :: Nil, existenceJoins = 1)
        }
      }
      // Under the default configuration it is routed, null-aware, with the same answer.
      checkAnswer(sql(query), Row(1) :: Nil)
    }

    // A carried EXISTS is routed as well: with the join-condition rewrite disabled nothing else
    // reaches it, and left in place it would reach execution as an unevaluable Exists. No k of
    // t4x equals any c1, so only a = c1 holds.
    withTempView("t1", "t2", "t4x", "t3") {
      Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
      Seq(1, 8, 9).toDF("c1").persist().createOrReplaceTempView("t2")
      Seq(5).toDF("k").persist().createOrReplaceTempView("t4x")
      Seq(10).toDF("col1").persist().createOrReplaceTempView("t3")
      Seq("true", "false").foreach { conf =>
        withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> conf) {
          checkAnswer(
            sql("""SELECT * FROM t1 WHERE a > 100 OR EXISTS (SELECT 1 FROM t2
                  |  WHERE a = c1 OR EXISTS (SELECT 1 FROM t4x WHERE k = c1))""".stripMargin),
            Row(1) :: Nil)
        }
      }

      // An uncorrelated carried IN reading both inputs of its existence join loses nothing in
      // place, so it is left there rather than rejected, and with a setting off nothing rewrites
      // it later: InSubqueryExec evaluates it. a + c1 = 10 holds for (1, 9) and (2, 8).
      Seq(
        SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key,
        SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key).foreach { key =>
        withSQLConf(key -> "false") {
          checkAnswerInPlace(
            """SELECT * FROM t1 WHERE a > 100 OR EXISTS (SELECT 1 FROM t2
              |  WHERE a = c1 OR (a + c1) IN (SELECT col1 FROM t3))""".stripMargin,
            Row(1) :: Row(2) :: Nil,
            existenceJoins = 1)
        }
      }
    }

    // The existence join the NOT IN arm builds goes through the router as well, so a correlated
    // IN carried in its condition is rewritten against the plan that evaluates it, or rejected
    // where its unknown result is observed, under either setting. For c1 = 9 no row of t4 has
    // k = 9, and the nested IN is false since no x of t5 equals k = 7, so the NOT IN list is
    // empty and every row qualifies; losing x = k makes the list hold 9 and returns no rows.
    withTempView("t1", "t2", "t4", "t5", "t5n") {
      Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
      Seq(9).toDF("c1").persist().createOrReplaceTempView("t2")
      Seq((9, 7)).toDF("col1", "k").persist().createOrReplaceTempView("t4")
      Seq(9).toDF("x").persist().createOrReplaceTempView("t5")
      Seq(Some(3), None).toDF("y").persist().createOrReplaceTempView("t5n")
      withSQLConf(
          SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true",
          SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false") {
        Seq("true", "false").foreach { conf =>
          withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> conf) {
            checkAnswer(
              sql("""SELECT * FROM t1 WHERE EXISTS (
                    |  SELECT 1 FROM t2 WHERE a = c1 OR c1 NOT IN (
                    |    SELECT col1 FROM t4
                    |    WHERE k = c1 OR col1 IN (SELECT x FROM t5 WHERE x = k)))""".stripMargin),
              Row(1) :: Row(2) :: Row(3) :: Nil)
            val unknown =
              """SELECT * FROM t1 WHERE EXISTS (
                |  SELECT 1 FROM t2 WHERE a = c1 OR c1 NOT IN (
                |    SELECT col1 FROM t4
                |    WHERE k = c1 OR ((col1 IN (SELECT y FROM t5n)) <=> false)))""".stripMargin
            val e = intercept[AnalysisException](sql(unknown).collect())
            assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
              "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT", s"$conf: $unknown")
          }
        }
      }
    }
  }

  test("SPARK-59351: a carried IN shared between a bare and a negated position") {
    // Filter pushdown substitutes the alias, so the same IN instance is carried bare and under
    // a Not. Routing the bare one must not replace the one inside the Not, or the null-aware
    // existence join built for the Not is left unreferenced and NOT exists over a two-valued
    // match returns the rows where the IN is unknown. Standard SQL keeps only a = 1.
    withTempView("s1", "s2", "s3") {
      Seq(Some(1), Some(-1), None).toDF("a").persist().createOrReplaceTempView("s1")
      Seq(1).toDF("c1").persist().createOrReplaceTempView("s2")
      Seq(Some(3), None).toDF("col1").persist().createOrReplaceTempView("s3")
      val query =
        """SELECT s.a FROM (SELECT a, a IN (SELECT col1 FROM s3) AS b FROM s1) s
          |WHERE s.a > 0 OR EXISTS (SELECT 1 FROM s2 WHERE s.a = s2.c1 OR s.b OR NOT s.b)"""
          .stripMargin
      Seq(
        Seq(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
          SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "true"),
        Seq(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "false"),
        Seq(SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "false")
      ).foreach { confs =>
        withSQLConf(confs: _*) {
          checkAnswer(sql(query), Row(1) :: Nil)
        }
      }
    }

    // The NOT IN in a value position is left in place, while the truth-only bare IN is not on
    // the default configuration, so each must be met at its own position: the bare one's
    // rewrite must not reach the IN inside the NOT. For a = -1 the IN is unknown, so
    // (NOT s.b) = s2.f is unknown as well and only a = 1 survives; a positive rewrite of the IN
    // under the NOT makes it TRUE and keeps -1. Under the default configuration the
    // join-condition rewrite rewrites that IN afterwards, and keeps its unknown result
    // (SPARK-59862).
    withTempView("s1", "s2", "s3") {
      Seq(Some(1), Some(-1), None).toDF("a").persist().createOrReplaceTempView("s1")
      Seq((1, true)).toDF("c1", "f").persist().createOrReplaceTempView("s2")
      Seq(Some(3), None).toDF("col1").persist().createOrReplaceTempView("s3")
      val query =
        """SELECT s.a FROM (SELECT a, a IN (SELECT col1 FROM s3) AS b FROM s1) s
          |WHERE s.a > 0
          |OR EXISTS (SELECT 1 FROM s2 WHERE s.a = s2.c1 OR s.b OR (NOT s.b) = s2.f)"""
          .stripMargin
      Seq(
        Seq.empty,
        Seq(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "false"),
        Seq(SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "false")
      ).foreach { confs =>
        withSQLConf(confs :+ (SQLConf.THREE_VALUED_IN_SUBQUERY_REWRITE.key -> "true"): _*) {
          checkAnswer(sql(query), Row(1) :: Nil)
        }
      }
    }
  }

  test("SPARK-59351: a carried subquery referencing both inputs of its existence join") {
    // The third-level IN takes its compared value c1 from the left input of the existence join
    // built for the nested IN over t4, and its hoisted x = k reads the right one. Neither input
    // can evaluate it, and left in place it is planned as an in-subquery filter that drops x = k.
    withTempView("t1", "t2", "t4", "t5") {
      Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
      Seq(1, 8, 9).toDF("c1").persist().createOrReplaceTempView("t2")
      Seq((1, 9), (9, 1)).toDF("col1", "k").persist().createOrReplaceTempView("t4")
      Seq(1, 9).toDF("x").persist().createOrReplaceTempView("t5")
      val query =
        """SELECT * FROM t1 WHERE EXISTS (
          |  SELECT 1 FROM t2 WHERE a = c1 OR c1 IN (
          |    SELECT col1 FROM t4
          |    WHERE k = c1 OR c1 IN (SELECT x FROM t5 WHERE x = k)))""".stripMargin
      Seq("true", "false").foreach { conf =>
        withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> conf) {
          val e = intercept[AnalysisException](sql(query).collect())
          assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
            "NESTED_SUBQUERY_REFERENCING_OUTER_AND_INNER_QUERY", conf)
        }
      }
    }
  }

  test("SPARK-59351: an uncorrelated carried IN with an observable unknown is rejected only on " +
    "the subquery-plan route") {
    // On the routes that predate SPARK-59351 the carried IN below was answered, and it is not
    // rejected. It is left in the existence-join condition, so with the join-condition rewrite
    // disabled InSubqueryExec gives the three-valued answer, as before SPARK-59351: the NULL in t3
    // matches nothing, so the IN is unknown, `<=> false` is FALSE and only a = c1 holds, where a
    // two-valued rewrite would make it TRUE and return every row. Under the default configuration
    // that rewrite rewrites it into existence joins that keep its unknown result (SPARK-59862).
    // The first query takes its compared value from the right input of the existence join built
    // for the EXISTS, the second from the left one.
    withTempView("t1", "t2", "t3") {
      Seq(Some(1), Some(2), Some(3)).toDF("a").persist().createOrReplaceTempView("t1")
      Seq(Some(1), Some(8), Some(9)).toDF("c1").persist().createOrReplaceTempView("t2")
      Seq(Some(8), None).toDF("col1").persist().createOrReplaceTempView("t3")
      val rightInput =
        """SELECT * FROM t1 WHERE a > 100 OR EXISTS (
          |  SELECT 1 FROM t2 WHERE a = c1 OR ((c1 IN (SELECT col1 FROM t3)) <=> false))"""
          .stripMargin
      val leftInput =
        """SELECT * FROM t1 WHERE a > 100 OR EXISTS (
          |  SELECT 1 FROM t2 WHERE a = c1 OR ((a IN (SELECT col1 FROM t3)) <=> false))"""
          .stripMargin
      Seq(rightInput, leftInput).foreach { query =>
        Seq(
          SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key,
          SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key).foreach { key =>
          withSQLConf(key -> "false") {
            checkAnswerInPlace(query, Row(1) :: Nil, existenceJoins = 1)
          }
        }
        withSQLConf(
            SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true",
            SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
            SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
            SQLConf.THREE_VALUED_IN_SUBQUERY_REWRITE.key -> "true") {
          checkAnswer(sql(query), Row(1) :: Nil)
        }
      }
    }
  }

  test("SPARK-59351: NOT IN keeps an uncorrelated three-valued residual") {
    // The IN sub-queries compared here are observed through `<=> false`, IS NULL or COALESCE,
    // which fold away when legacy IN-subquery nullability makes them non-nullable.
    withSQLConf(SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false") {
      // The NOT IN rewrite returns a bare Join, so an uncorrelated nested IN left in the anti-join
      // condition stays there and InSubqueryExec evaluates it three-valued. No existence join is
      // built for it and it has no hoisted condition to lose, so it must not be rejected: these
      // queries returned the standard SQL answer before SPARK-59351 and must keep doing so.
      //
      // That the anti join is bare only holds while the NOT IN is the last subquery conjunct of its
      // Filter: any later subquery conjunct wraps it, in its own join or, for the generic arm, in a
      // Filter over it, and the top-down pass then reaches it in the `case j: Join` arm, where a
      // residual whose unknown is observable is rewritten two-valued under the default
      // configuration. That is how it was built before SPARK-59351 as well, and
      // only its truth-only counterpart is covered at the end of this test.
      withTempView("t1", "t2", "t3", "t3n", "t4n") {
        Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
        Seq(1, 8, 9).toDF("c1").persist().createOrReplaceTempView("t2")
        // The NULL matches no c1, so c1 IN (SELECT col1 FROM t3n) is unknown for every row of t2.
        Seq(Some(3), None).toDF("col1").persist().createOrReplaceTempView("t3n")
        // Nullable col1 again, but correlated through k = c1.
        Seq((Some(3), 1), (None, 8)).toDF("col1", "k").persist().createOrReplaceTempView("t4n")

        // The hoisted disjunct is `c1 > a` rather than the NOT IN key equality, so the answer
        // depends on the residual: were it rewritten into a two-valued exists, every case below
        // would flip to the other answer, since c1 IN (SELECT col1 FROM t3n) is unknown for every
        // row of t2 while the exists attribute standing in for it would be FALSE. The two groups
        // differ because unknown makes the first pair FALSE and the second pair TRUE.
        Seq(
          // unknown <=> false is FALSE, so the subquery holds only for c1 > a and every row of t1
          // survives the NOT IN; a two-valued false <=> false would be TRUE and drop row 1.
          "(c1 IN (SELECT col1 FROM t3n)) <=> false" -> Seq(1, 2, 3),
          "(c1 NOT IN (SELECT col1 FROM t3n)) <=> false" -> Seq(1, 2, 3),
          // unknown IS NULL is TRUE, so the subquery holds for every c1 and row 1 is dropped; a
          // two-valued false IS NULL would be FALSE and keep it.
          "(c1 IN (SELECT col1 FROM t3n)) IS NULL" -> Seq(2, 3),
          "COALESCE(c1 IN (SELECT col1 FROM t3n), true)" -> Seq(2, 3)
        ).foreach { case (predicate, expected) =>
          checkAnswer(
            sql(s"SELECT * FROM t1 WHERE a NOT IN (SELECT c1 FROM t2 WHERE c1 > a OR $predicate)"),
            expected.map(Row(_)))
        }

        // A correlated one is still rejected, under this arm as under the others: its hoisted
        // condition is what planning it as an in-subquery filter would drop.
        Seq(
          s"SELECT * FROM t1 WHERE a NOT IN (SELECT c1 FROM t2 WHERE a = c1" +
            " OR ((c1 IN (SELECT col1 FROM t4n WHERE k = c1)) <=> false))",
          s"SELECT * FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE a = c1" +
            " OR ((c1 IN (SELECT col1 FROM t4n WHERE k = c1)) <=> false))").foreach { query =>
          val e = intercept[AnalysisException](sql(query).collect())
          assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
            "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT", query)
        }

        // A truth-only one is kept as well, as before SPARK-59351, rather than rewritten into an
        // existence join: for a NOT IN with a nullable comparison that join would be null-aware,
        // with no equi key, and so a nested-loop join over t2 and the nested list. t3 holds no
        // NULL, so c1 NOT IN (SELECT col1 FROM t3) holds for every c1 and drops row 1.
        Seq(Some(3)).toDF("col1").persist().createOrReplaceTempView("t3")
        Seq(
          "c1 IN (SELECT col1 FROM t3n)" -> Seq(1, 2, 3),
          "c1 NOT IN (SELECT col1 FROM t3)" -> Seq(2, 3)
        ).foreach { case (predicate, expected) =>
          checkAnswerInPlace(
            s"SELECT * FROM t1 WHERE a NOT IN (SELECT c1 FROM t2 WHERE c1 > a OR $predicate)",
            expected.map(Row(_)))
        }

        // Followed by another subquery conjunct, under the default configuration, the
        // join-condition rewrite reaches the anti join, and would rewrite the IN under a
        // truth-only NOT IN positively. That one is therefore still rewritten here, null-aware,
        // and keeps the standard answer: the NULL in t3n makes the nested NOT IN unknown for
        // every c1, so the NOT IN list is c1 > a and every row survives, where a positive rewrite
        // would drop row 1. With the join-condition rewrite disabled it is kept, with the same
        // answer.
        val followed =
          """SELECT * FROM t1
            |WHERE a NOT IN (SELECT c1 FROM t2 WHERE c1 > a OR c1 NOT IN (SELECT col1 FROM t3n))
            |AND EXISTS (SELECT 1 FROM t2 WHERE c1 >= a)""".stripMargin
        // A throwable conjunct written last stays in a Filter above the joins (SPARK-61927), which
        // wraps the anti join just as a later subquery conjunct does, so the same holds for it.
        val stayingUp =
          """SELECT * FROM t1
            |WHERE a NOT IN (SELECT c1 FROM t2 WHERE c1 > a OR c1 NOT IN (SELECT col1 FROM t3n))
            |AND IF(a > 100, raise_error('unreachable'), true)""".stripMargin
        Seq(
          Seq(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
            SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "true"),
          Seq(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "false"),
          Seq(SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "false")
        ).foreach { confs =>
          withSQLConf(confs: _*) {
            val df = sql(stayingUp)
            // The fixture only covers the Filter that stays up if it is planned above the anti
            // join.
            val stayUp = df.queryExecution.optimizedPlan.collectFirst {
              case f @ Filter(_, j: Join) if j.joinType == LeftAnti => f
            }
            assert(stayUp.nonEmpty, s"expected a Filter above the anti join in\n" +
              df.queryExecution.optimizedPlan)
            Seq(followed, stayingUp).foreach { query =>
              if (confs.forall(_._2 == "true")) {
                checkAnswer(sql(query), Row(1) :: Row(2) :: Row(3) :: Nil)
              } else {
                // Nothing rewrites the nested NOT IN later, so it is kept rather than rewritten
                // into a null-aware existence join, which would give the same answer.
                checkAnswerInPlace(query, Row(1) :: Row(2) :: Row(3) :: Nil)
              }
            }
          }
        }

        // A value-position nested IN is kept under a wrapped NOT IN as well, rather than rejected.
        // With a setting off nothing rewrites it later and InSubqueryExec gives the three-valued
        // answer: `<=> false` is FALSE where the IN is unknown, so the list is c1 > a and every
        // row survives. Under the default configuration the join-condition rewrite rewrites it
        // into existence joins that keep its unknown result (SPARK-59862).
        val wrappedValuePosition =
          """SELECT * FROM t1
            |WHERE a NOT IN (SELECT c1 FROM t2
            |  WHERE c1 > a OR (c1 IN (SELECT col1 FROM t3n)) <=> false)
            |AND EXISTS (SELECT 1 FROM t2 WHERE c1 >= a)""".stripMargin
        withSQLConf(
            SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true",
            SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
            SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
            SQLConf.THREE_VALUED_IN_SUBQUERY_REWRITE.key -> "true") {
          checkAnswer(sql(wrappedValuePosition), Row(1) :: Row(2) :: Row(3) :: Nil)
        }
        Seq(
          SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key,
          SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key).foreach { key =>
          withSQLConf(key -> "false") {
            checkAnswerInPlace(wrappedValuePosition, Row(1) :: Row(2) :: Row(3) :: Nil)
          }
        }
      }
    }
  }

  test("SPARK-59351: a NOT IN leaves what the join-condition rewrite reaches to that rewrite") {
    // The IN sub-queries compared here are observed through `<=> false`, IS NULL or COALESCE,
    // which fold away when legacy IN-subquery nullability makes them non-nullable.
    withSQLConf(SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false") {
      // The NOT IN arm decides what it leaves in its anti-join condition from whether the
      // join-condition rewrite reaches that condition later: certainly when a later conjunct wraps
      // the anti join, possibly when the Filter is in the plan of a sub-query that the enclosing
      // query may inline into a join, and per unit from what that rewrite collects.
      withTempView("t0", "t1", "t2", "t3n", "t4n", "t4k", "t4", "t5n") {
        Seq(1, 2).toDF("x").persist().createOrReplaceTempView("t0")
        Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
        Seq(1, 8, 9).toDF("c1").persist().createOrReplaceTempView("t2")
        // The NULL matches no c1, so a nested NOT IN over t3n is unknown for every row of t2.
        Seq(Some(3), None).toDF("col1").persist().createOrReplaceTempView("t3n")
        // Nullable, but holding no NULL.
        Seq((Some(3), 1), (Some(9), 8)).toDF("col1", "k").persist().createOrReplaceTempView("t4n")
        Seq((9, 7)).toDF("col1", "k").persist().createOrReplaceTempView("t4")
        Seq(Some(3), None).toDF("y").persist().createOrReplaceTempView("t5n")
        val allSettings = Seq(
          Seq(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
            SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "true"),
          Seq(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "false"),
          Seq(SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "false"))

        // Certainly reached: a correlated value-position nested IN is left for the join-condition
        // rewrite, which answers it as before SPARK-59351, rather than rejected. With that rewrite
        // disabled nothing would evaluate its correlation, so it is still rejected. Over t4k the
        // correlated IN holds for no c1, so `<=> false` holds for every c1 and the NOT IN list is
        // all of t2, keeping 2 and 3. Without k = c1 the IN would hold for c1 = 1, leaving 1 out
        // of the list for a = 1 and returning 1, 2 and 3, so the answer pins the correlation.
        Seq((Some(1), 9), (Some(3), 1)).toDF("col1", "k").persist().createOrReplaceTempView("t4k")
        Seq(
          "AND EXISTS (SELECT 1 FROM t2 WHERE c1 >= a)",
          "AND IF(a > 100, raise_error('unreachable'), true)").foreach { wrapper =>
          val query =
            s"""SELECT * FROM t1
               |WHERE a NOT IN (SELECT c1 FROM t2
               |  WHERE c1 > a OR ((c1 IN (SELECT col1 FROM t4k WHERE k = c1)) <=> false))
               |$wrapper""".stripMargin
          withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true") {
            checkAnswer(sql(query), Row(2) :: Row(3) :: Nil)
          }
          withSQLConf(
              SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
              SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "false") {
            checkAnswer(sql(query), Row(2) :: Row(3) :: Nil)
          }
          withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "false") {
            val e = intercept[AnalysisException](sql(query).collect())
            assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
              "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT", wrapper)
          }
        }

        // Only possibly reached, inside the plan of an enclosing sub-query, the same correlated IN
        // is rejected: the rule cannot tell whether that sub-query will be inlined, and left in
        // place without the join-condition rewrite it would lose its correlation. Unlike the cases
        // above, this was answered before SPARK-59351 and now fails, unless the rewrite against the
        // owning plan is disabled.
        val enclosed =
          """SELECT * FROM t0 WHERE x IN (SELECT a FROM t1
            |  WHERE a NOT IN (SELECT c1 FROM t2
            |    WHERE a = c1 OR ((c1 IN (SELECT col1 FROM t4n WHERE k = c1)) <=> false)))"""
            .stripMargin
        withSQLConf(SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true") {
          val enclosedError = intercept[AnalysisException](sql(enclosed).collect())
          assert(enclosedError.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
            "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT")
        }
        withSQLConf(SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "false") {
          checkAnswer(sql(enclosed), Row(2) :: Nil)
        }

        // Certainly reached, the existence join built for a truth-only correlated nested IN routes
        // what it carries as on the routes that predate SPARK-59351, without the unknown-result
        // rejection: the value-position IN it carries is answered rather than rejected.
        withSQLConf(
            SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true",
            SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true") {
          sql(
            """SELECT * FROM t1
              |WHERE a NOT IN (SELECT c1 FROM t2 WHERE c1 > a OR c1 IN (
              |  SELECT col1 FROM t4 WHERE k = c1 OR ((col1 IN (SELECT y FROM t5n)) <=> false)))
              |AND EXISTS (SELECT 1 FROM t2 WHERE c1 >= a)""".stripMargin).collect()
        }

        // Only possibly reached, an uncorrelated nested IN or NOT IN that carries a value-position
        // IN is kept whole in the anti-join condition rather than rejected or rewritten into an
        // existence join, which the join-condition rewrite would reach in the same pass and make
        // two-valued. The plan of an uncorrelated scalar subquery is never inlined, so
        // InSubqueryExec evaluates them three-valued: c1 IN (SELECT col1 FROM t3n) is unknown for
        // every c1, and unknown IN (FALSE), unknown NOT IN (FALSE) and unknown NOT IN (TRUE) are
        // unknown, so the NOT IN list is c1 > a and every row of t1 is counted. Over tbt a
        // two-valued rewrite would make the nested NOT IN TRUE and drop a = 1. Inside an enclosing
        // IN subquery, which inlines the plan, the join-condition rewrite rewrites them into
        // existence joins that keep their unknown result (SPARK-59862), so every x of t0 is
        // returned.
        withTempView("tbf", "tbt") {
          Seq(Option(false)).toDF("b").persist().createOrReplaceTempView("tbf")
          Seq(Option(true)).toDF("b").persist().createOrReplaceTempView("tbt")
          withSQLConf(
            SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true",
            SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
            SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "true") {
            Seq("IN" -> "tbf", "NOT IN" -> "tbf", "NOT IN" -> "tbt").foreach { case (op, list) =>
              val carrier = "a NOT IN (SELECT c1 FROM t2 WHERE c1 > a OR " +
                s"(c1 IN (SELECT col1 FROM t3n)) $op (SELECT b FROM $list))"
              checkAnswer(sql(s"SELECT (SELECT count(*) FROM t1 WHERE $carrier)"), Row(3))
              withSQLConf(SQLConf.THREE_VALUED_IN_SUBQUERY_REWRITE.key -> "true") {
                checkAnswer(sql(s"SELECT * FROM t0 WHERE x IN (SELECT a FROM t1 WHERE $carrier)"),
                  Row(1) :: Row(2) :: Nil)
              }
            }
            // The kept NOT IN is planned whole, with no existence join for it.
            withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
              val df = sql("SELECT (SELECT count(*) FROM t1 WHERE a NOT IN (SELECT c1 FROM t2 " +
                "WHERE c1 > a OR (c1 IN (SELECT col1 FROM t3n)) NOT IN (SELECT b FROM tbt)))")
              val nodes = df.queryExecution.executedPlan.collectWithSubqueries { case p => p }
              assert(!nodes.exists {
                case j: BaseJoinExec => j.joinType.isInstanceOf[ExistenceJoin]
                case _ => false
              }, s"expected no existence join in\n${df.queryExecution.executedPlan}")
              assert(nodes.exists(_.expressions.exists(_.exists(_.isInstanceOf[InSubqueryExec]))),
                s"expected an InSubqueryExec in\n${df.queryExecution.executedPlan}")
            }
          }
        }

        // Only possibly reached, a truth-only uncorrelated nested positive IN is kept, as before
        // SPARK-59351: the join-condition rewrite would rewrite it two-valued, which is exact
        // where only truth is observed. In a plan that is never inlined, such as an uncorrelated
        // scalar subquery, InSubqueryExec then probes it and no existence join is built.
        withTempView("t3") {
          Seq(3).toDF("col1").persist().createOrReplaceTempView("t3")
          withSQLConf(
              SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true",
              SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
              SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
            val df = sql("""SELECT (SELECT count(*) FROM t1
              |  WHERE a NOT IN (SELECT c1 FROM t2 WHERE c1 > a OR c1 IN (SELECT col1 FROM t3)))"""
              .stripMargin)
            checkAnswer(df, Row(3))
            val nodes = df.queryExecution.executedPlan.collectWithSubqueries { case p => p }
            assert(!nodes.exists {
              case j: BaseJoinExec => j.joinType.isInstanceOf[ExistenceJoin]
              case _ => false
            }, s"expected no existence join in\n${df.queryExecution.executedPlan}")
            assert(nodes.exists(_.expressions.exists(_.exists(_.isInstanceOf[InSubqueryExec]))),
              s"expected an InSubqueryExec in\n${df.queryExecution.executedPlan}")
          }
        }

        // Not or only possibly reached, the value-position IN of the certainly-reached case above
        // is rejected, since the nested IN carrying it is correlated: nothing rewrites it later
        // where the NOT IN is the last subquery conjunct, and inside an enclosing subquery the
        // rule cannot tell whether that subquery will be inlined. Routed into a two-valued
        // existence join instead, it would return rows where SQL is unknown.
        val carriedUnderNotIn =
          """a NOT IN (SELECT c1 FROM t2 WHERE c1 > a OR c1 IN (
            |  SELECT col1 FROM t4 WHERE k = c1 OR ((col1 IN (SELECT y FROM t5n)) <=> false)))"""
            .stripMargin
        withSQLConf(
            SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true",
            SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
            SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
            SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false") {
          Seq(
            s"SELECT * FROM t1 WHERE $carriedUnderNotIn",
            s"SELECT * FROM t0 WHERE x IN (SELECT a FROM t1 WHERE $carriedUnderNotIn)"
          ).foreach { query =>
            val e = intercept[AnalysisException](sql(query).collect())
            assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
              "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT", query)
          }

          // Several subquery conjuncts do not make the anti join reached: a NOT IN after an
          // EXISTS is still the last subquery conjunct, so nothing later reaches its anti join and
          // its correlated value-position nested IN is rejected.
          val e = intercept[AnalysisException](sql(
            """SELECT * FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE c1 >= a) AND a NOT IN (
              |  SELECT c1 FROM t2 WHERE a = c1
              |  OR ((c1 IN (SELECT col1 FROM t4n WHERE k = c1)) <=> false))""".stripMargin)
            .collect())
          assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
            "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT")
        }

        // Possibly reached: the NOT IN is the last conjunct of the plan of an enclosing IN or
        // EXISTS sub-query, whose rewrite inlines that plan, so its truth-only nested NOT IN is
        // rewritten null-aware rather than kept for the join-condition rewrite to rewrite
        // positively. The nested NOT IN is unknown for every c1, so every row of t1 survives.
        val notIn =
          "a NOT IN (SELECT c1 FROM t2 WHERE c1 > a OR c1 NOT IN (SELECT col1 FROM t3n))"
        allSettings.foreach { confs =>
          withSQLConf(confs: _*) {
            checkAnswer(
              sql(s"SELECT * FROM t0 WHERE x IN (SELECT a FROM t1 WHERE $notIn)"),
              Row(1) :: Row(2) :: Nil)
            checkAnswer(
              sql(s"SELECT * FROM t0 WHERE EXISTS (SELECT 1 FROM t1 WHERE a = x AND $notIn)"),
              Row(1) :: Row(2) :: Nil)
            // An uncorrelated scalar sub-query is never inlined, and is answered either way.
            checkAnswer(sql(s"SELECT (SELECT count(*) FROM t1 WHERE $notIn)"), Row(3))
          }
        }

        // Per unit: a nested NOT IN whose correlated condition BooleanSimplification removed keeps
        // its outer attributes, so the join-condition rewrite collects it as correlated even with
        // the rewrite of uncorrelated IN sub-queries disabled, and rewrites it positively. It is
        // therefore not kept where that rewrite reaches it, both by the NOT IN arm and on the
        // Filter-predicate route. Over t3n the nested NOT IN is unknown for every c1.
        withSQLConf(SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "false") {
          val simplified = "c1 NOT IN (SELECT col1 FROM t3n WHERE col1 = c1 OR true)"
          checkAnswer(
            sql(
              s"""SELECT a FROM t1 WHERE a NOT IN (SELECT c1 FROM t2 WHERE c1 > a OR $simplified)
                 |AND EXISTS (SELECT 1 FROM t2 WHERE c1 >= a)""".stripMargin),
            Row(1) :: Row(2) :: Row(3) :: Nil)
          checkAnswer(
            sql(s"SELECT a FROM t1 WHERE a > 100 OR EXISTS (SELECT 1 FROM t2 " +
              s"WHERE a = c1 OR $simplified)"),
            Row(1) :: Nil)
        }
      }
    }
  }

  test("SPARK-59351: disabling the rewrite against the owning plan restores the outer route") {
    // With spark.sql.optimizer.rewriteNestedSubqueriesAgainstOwningPlan.enabled off, as before
    // SPARK-59351, the EXISTS, NOT EXISTS and IN rewrites rewrite every existential subquery
    // nested in a hoisted condition against the outer plan, the NOT IN rewrite leaves them in its
    // anti-join condition, and a subquery carried into the condition of an existence join is left
    // there for the join-condition rewrite. The nested IN below references only the subquery
    // plan, so its existence join on the outer plan references an attribute neither of its inputs
    // produces, and the query fails at execution as it did then.
    withTempView("t1", "t2", "t3", "t4") {
      Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
      Seq(1, 8, 9).toDF("c1").persist().createOrReplaceTempView("t2")
      Seq(3, 9).toDF("col1").persist().createOrReplaceTempView("t3")
      Seq((1, 9), (9, 1)).toDF("col1", "k").persist().createOrReplaceTempView("t4")
      val query =
        """SELECT * FROM t1 WHERE EXISTS (
          |  SELECT 1 FROM t2 WHERE a = c1 OR c1 IN (SELECT col1 FROM t3))""".stripMargin
      withSQLConf(SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true") {
        checkAnswerAndPlan(query, Row(1) :: Row(2) :: Row(3) :: Nil)
      }
      withSQLConf(SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "false") {
        val plan = sql(query).queryExecution.optimizedPlan
        val existenceJoin = plan.collectFirst {
          case j: Join if j.joinType.isInstanceOf[ExistenceJoin] => j
        }
        assert(existenceJoin.exists(_.missingInput.nonEmpty),
          s"expected the existence join on the outer plan, missing c1, in\n$plan")
        val e = intercept[Exception](sql(query).collect())
        assert(e.getMessage.contains("INTERNAL_ERROR") || e.getMessage.contains("Couldn't find"),
          e.getMessage)
      }

      // A nested IN referencing both queries through its own correlation is rejected only by the
      // routing, so with it disabled that rejection does not fire.
      val bothPlans =
        """SELECT * FROM t1 WHERE EXISTS (SELECT 1 FROM t2
          |  WHERE a = c1 OR a IN (SELECT col1 FROM t4 WHERE k = c1))""".stripMargin
      withSQLConf(SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true") {
        val rejected = intercept[AnalysisException](sql(bothPlans).collect())
        assert(rejected.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "NESTED_SUBQUERY_REFERENCING_OUTER_AND_INNER_QUERY")
      }
      withSQLConf(SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "false") {
        val e = intercept[Exception](sql(bothPlans).collect())
        assert(!e.getMessage.contains("NESTED_SUBQUERY_REFERENCING_OUTER_AND_INNER_QUERY"),
          e.getMessage)
      }

      // A correlated IN carried by an EXISTS on the Filter-predicate route is not routed by the
      // carried router either, and is left to the join-condition rewrite as it was then.
      withSQLConf(SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "false") {
        checkAnswer(
          sql("""SELECT * FROM t1 WHERE a > 100 OR EXISTS (SELECT 1 FROM t2
                |  WHERE a = c1 OR c1 IN (SELECT col1 FROM t4 WHERE k = c1))""".stripMargin),
          Row(1) :: Nil)
      }

      // The carried router does not run either. A carried correlated IN reading both inputs of
      // its existence join is rejected by the router as referencing both queries, and with the
      // rewrite disabled it is left to the join-condition rewrite, which rejects it with its own
      // condition, as before SPARK-59351.
      val carriedBothInputs =
        """SELECT * FROM t1 WHERE a > 100 OR EXISTS (SELECT 1 FROM t2
          |  WHERE a = c1 OR a IN (SELECT col1 FROM t4 WHERE k = c1))""".stripMargin
      Seq(
        "true" -> "NESTED_SUBQUERY_REFERENCING_OUTER_AND_INNER_QUERY",
        "false" -> "UNSUPPORTED_CORRELATED_EXPRESSION_IN_JOIN_CONDITION").foreach {
        case (enabled, condition) =>
          withSQLConf(
              SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> enabled,
              SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true") {
            val e = intercept[AnalysisException](sql(carriedBothInputs).collect())
            assert(e.getCondition == s"UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.$condition",
              enabled)
          }
      }
    }
  }

  test("SPARK-59351: a carried correlated IN or NOT IN in a value position") {
    // Off the subquery-plan route, a carried correlated NOT IN whose unknown is observable is
    // not given the null-aware rewrite, which makes NOT exists FALSE where the NOT IN is unknown.
    // It is left for the join-condition rewrite, which rewrites its IN positively under the NOT
    // as before SPARK-59351, and rejected where that rewrite is disabled, since nothing would
    // then evaluate its correlation. 9 NOT IN (NULL) is unknown for the only c1, so `<=> false`
    // is FALSE and only a = c1, which holds for no a, is left, while COALESCE(unknown, true) is
    // TRUE for every row. A list without the NULL gives the same answer either way.
    withTempView("t1", "t2", "t4n", "t4c", "t4k") {
      Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
      Seq(9).toDF("c1").persist().createOrReplaceTempView("t2")
      Seq((Option.empty[Int], 9)).toDF("col1", "k").persist().createOrReplaceTempView("t4n")
      Seq((Option(5), 9)).toDF("col1", "k").persist().createOrReplaceTempView("t4c")
      // A list whose only row k = c1 excludes: the correlated list is empty, so 9 NOT IN () is
      // TRUE, `<=> false` is FALSE and no row is returned, where a list without the correlation
      // would hold 9, making the NOT IN FALSE and returning every row.
      Seq((Option(9), 5)).toDF("col1", "k").persist().createOrReplaceTempView("t4k")
      def exists(list: String, predicate: String => String): String =
        "EXISTS (SELECT 1 FROM t2 WHERE a = c1 OR " +
          predicate(s"c1 NOT IN (SELECT col1 FROM $list WHERE k = c1)") + ")"
      val eqFalse: String => String = notIn => s"(($notIn) <=> false)"
      val coalesceTrue: String => String = notIn => s"COALESCE($notIn, true)"
      val queries = Seq(
        s"SELECT a FROM t1 WHERE a > 100 OR ${exists("t4n", eqFalse)}" -> Nil,
        s"SELECT a FROM t1 WHERE a > 100 OR ${exists("t4n", coalesceTrue)}" ->
          Seq(Row(1), Row(2), Row(3)),
        s"SELECT a, ${exists("t4n", eqFalse)} AS e FROM t1" ->
          Seq(Row(1, false), Row(2, false), Row(3, false)),
        s"SELECT a FROM t1 WHERE a > 100 OR ${exists("t4c", eqFalse)}" -> Nil,
        s"SELECT a FROM t1 WHERE a > 100 OR ${exists("t4k", eqFalse)}" -> Nil)
      // The `<=> false` and COALESCE wrappers are only kept, and the NOT IN only observed beyond
      // being TRUE, while InSubquery is nullable, so the legacy nullability is pinned off.
      val pinned = Seq(
        SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true",
        SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false")
      Seq("true", "false").foreach { optimizeUncorrelated =>
        withSQLConf(pinned ++ Seq(
            SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
            SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key ->
              optimizeUncorrelated): _*) {
          queries.foreach { case (query, expected) => checkAnswer(sql(query), expected) }
        }
      }
      def assertUnknownResult(query: String): Unit = {
        val e = intercept[AnalysisException](sql(query).collect())
        assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT", query)
      }
      withSQLConf(pinned :+
          (SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "false"): _*) {
        queries.foreach { case (query, _) => assertUnknownResult(query) }
      }

      // A positive IN in the same position is routed where the join-condition rewrite would
      // rewrite it, and both keep its unknown result (SPARK-59862): the list of t4n is a NULL, so
      // the IN is unknown, `<=> false` is FALSE and no row survives. With that rewrite disabled,
      // nothing answered it before SPARK-59351, where it lost its correlation, so it is rejected.
      val positiveIn = "SELECT a FROM t1 WHERE a > 100 OR EXISTS (SELECT 1 FROM t2 " +
        "WHERE a = c1 OR ((c1 IN (SELECT col1 FROM t4n WHERE k = c1)) <=> false))"
      withSQLConf(pinned ++ Seq(
          SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
          SQLConf.THREE_VALUED_IN_SUBQUERY_REWRITE.key -> "true"): _*) {
        checkAnswer(sql(positiveIn), Nil)
      }
      withSQLConf(pinned :+
          (SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "false"): _*) {
        assertUnknownResult(positiveIn)
      }
    }

    // A NOT IN with no correlated condition of its own that carries a correlated IN in its
    // values is treated the same way: the nested IN is FALSE for every c1, and FALSE NOT IN
    // (TRUE, NULL) is unknown, so `<=> false` is FALSE and only a = c1, holding for a = 1, is
    // left. The null-aware rewrite would make it TRUE and return every row.
    withTempView("t1", "t2", "t4", "tb") {
      Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
      Seq(1, 8, 9).toDF("c1").persist().createOrReplaceTempView("t2")
      Seq((1, 9), (9, 1)).toDF("col1", "k").persist().createOrReplaceTempView("t4")
      Seq(Option(true), None).toDF("b").persist().createOrReplaceTempView("tb")
      val carriesCorrelated =
        """SELECT a FROM t1 WHERE a > 100 OR EXISTS (SELECT 1 FROM t2 WHERE a = c1
          |  OR (((c1 IN (SELECT col1 FROM t4 WHERE k = c1)) NOT IN (SELECT b FROM tb))
          |      <=> false))""".stripMargin
      val pinned = Seq(
        SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true",
        SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false")
      withSQLConf(pinned ++ Seq(
          SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
          SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "true"): _*) {
        checkAnswer(sql(carriesCorrelated), Row(1) :: Nil)
      }
      // The NOT IN's own list query is uncorrelated. With the rewrite of uncorrelated IN
      // subqueries in join conditions disabled, the join-condition rewrite still rewrites the
      // correlated IN it carries and leaves the NOT IN itself to InSubqueryExec, as before
      // SPARK-59351, which gives the same answer. With the join-condition rewrite disabled
      // nothing evaluates that correlation, so it is rejected.
      withSQLConf(pinned ++ Seq(
          SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
          SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "false"): _*) {
        checkAnswerInPlace(carriesCorrelated, Row(1) :: Nil, existenceJoins = 2)
      }
      withSQLConf(pinned :+
          (SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "false"): _*) {
        val e = intercept[AnalysisException](sql(carriesCorrelated).collect())
        assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT")
      }

      // A positive IN of that kind, observed beyond being TRUE, is not routed either: routed, it
      // would become a two-valued existence join, so `exists <=> false` would be TRUE and every
      // row would be returned. Left in place, InSubqueryExec evaluates FALSE IN (TRUE, NULL) as
      // unknown, so `<=> false` is FALSE and only a = c1 holds.
      withSQLConf(pinned ++ Seq(
          SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
          SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "false"): _*) {
        checkAnswer(
          sql("""SELECT a FROM t1 WHERE a > 100 OR EXISTS (SELECT 1 FROM t2 WHERE a = c1 OR
                |  (((c1 IN (SELECT col1 FROM t4 WHERE k = c1)) IN (SELECT b FROM tb))
                |    <=> false))""".stripMargin),
          Row(1) :: Nil)
      }
    }

    // The same holds for such a unit that reads both inputs of its existence join: a + (...)
    // reads t1 and the correlated IN it carries reads t2. With the rewrite of uncorrelated IN
    // subqueries in join conditions disabled it is left in place as before SPARK-59351, and the
    // join-condition rewrite rewrites the IN it carries: the IN over t4 is FALSE for every c1, so
    // the CASE is 0, and EXISTS holds for a = 1 by a = c1 and for a = 3 since t3 holds a + 0 = 3.
    // Otherwise it is rejected as reading both queries, as before this exemption.
    withTempView("t1", "t2", "t4", "t3") {
      Seq(1, 2, 3).toDF("a").persist().createOrReplaceTempView("t1")
      Seq(1, 8, 9).toDF("c1").persist().createOrReplaceTempView("t2")
      Seq((1, 9), (9, 1)).toDF("col1", "k").persist().createOrReplaceTempView("t4")
      Seq(3, 9).toDF("col1").persist().createOrReplaceTempView("t3")
      val bothInputsCarrier =
        """SELECT a FROM t1 WHERE a > 100 OR EXISTS (SELECT 1 FROM t2 WHERE a = c1
          |  OR (a + (CASE WHEN c1 IN (SELECT col1 FROM t4 WHERE k = c1) THEN 1 ELSE 0 END))
          |    IN (SELECT col1 FROM t3))""".stripMargin
      val pinned = Seq(
        SQLConf.REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN.key -> "true",
        SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false")
      withSQLConf(pinned ++ Seq(
          SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
          SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "false"): _*) {
        checkAnswer(sql(bothInputsCarrier), Row(1) :: Row(3) :: Nil)
      }
      Seq(
        Seq(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "true",
          SQLConf.OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION.key -> "true"),
        Seq(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "false")
      ).foreach { confs =>
        withSQLConf(pinned ++ confs: _*) {
          val e = intercept[AnalysisException](sql(bothInputsCarrier).collect())
          assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
            "NESTED_SUBQUERY_REFERENCING_OUTER_AND_INNER_QUERY", confs.toString)
        }
      }
    }
  }

  test("SPARK-59351: nested IN subquery whose result can be unknown") {
    // The IN sub-queries compared here are observed through `<=> false`, IS NULL or COALESCE,
    // which fold away when legacy IN-subquery nullability makes them non-nullable.
    withSQLConf(SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false") {
      withTempView("t1", "t2", "t2n", "t3n", "t3", "t4", "tb", "t2r", "t2rn", "t6", "t7") {
        Seq((1), (2), (3)).toDF("a").persist().createOrReplaceTempView("t1")
        Seq((1), (8), (9)).toDF("c1").persist().createOrReplaceTempView("t2")
        // A nullable compared value, against a subquery column that is not nullable.
        Seq(Some(1), None).toDF("c1").persist().createOrReplaceTempView("t2n")
        Seq((1, 1), (9, 9)).toDF("col1", "k").persist().createOrReplaceTempView("t4")
        // A boolean relation, to compare the result of a nested IN subquery against.
        Seq(false).toDF("b").persist().createOrReplaceTempView("tb")
        // Row-valued shapes. t2r and t7 are not nullable anywhere; the nullability of t2rn and of
        // t6 sits in the second field, so the first pair of the comparison does not expose it.
        Seq((1, 1), (8, 8), (9, 9)).toDF("c1", "c2").persist().createOrReplaceTempView("t2r")
        Seq((1, Option.empty[Int]), (8, Some(8))).toDF("c1", "c2n").persist()
          .createOrReplaceTempView("t2rn")
        Seq((1, Option.empty[Int]), (5, Some(5))).toDF("col1", "col2").persist()
          .createOrReplaceTempView("t6")
        Seq((1, 1), (5, 5)).toDF("col1", "col2").persist().createOrReplaceTempView("t7")
        // The NULL matches no value of t2, so c1 IN (SELECT col1 FROM t3n) is unknown there, and
        // c1 NOT IN (SELECT col1 FROM t3n) is never true.
        Seq(Some(3), None).toDF("col1").persist().createOrReplaceTempView("t3n")
        Seq((3), (9)).toDF("col1").persist().createOrReplaceTempView("t3")

        // An existence join only records whether a row matched, so its exists attribute is false
        // where IN is unknown. That is not observable while the value feeds a predicate, but it is
        // once it reaches anything else, so these are rejected rather than rewritten. Both
        // configurations are checked, as the rejection must not depend on the rewrite of predicate
        // subqueries in join conditions.
        Seq(
          "(c1 IN (SELECT col1 FROM t3n)) <=> false",
          "(c1 IN (SELECT col1 FROM t3n)) IS NULL",
          // COALESCE to a non-false default does tell unknown from false.
          "COALESCE(c1 IN (SELECT col1 FROM t3n), true)",
          "(c1 NOT IN (SELECT col1 FROM t3n)) <=> false").foreach { predicate =>
          Seq("true", "false").foreach { decorrelateInJoinCondition =>
            withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key ->
              decorrelateInJoinCondition) {
              val e = intercept[AnalysisException] {
                sql(s"SELECT * FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE a = c1 OR $predicate)")
                  .collect()
              }
              assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
                "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT")
              // A NOT IN must be reported as a NOT IN, not as the IN underneath it.
              val reported = e.getMessageParameters.get("subqueryExpression")
              assert(reported.startsWith("(NOT ") == predicate.contains("NOT IN"),
                s"unexpected subqueryExpression for $predicate: $reported")
            }
          }
        }

        // The ordinary case: the value of the nested IN feeds a predicate, where unknown and
        // false cannot be told apart, so it is still rewritten even though it can be unknown.
        checkAnswerAndPlan(
          """SELECT * FROM t1 WHERE EXISTS (
            |  SELECT 1 FROM t2 WHERE a = c1 OR c1 IN (SELECT col1 FROM t3n))""".stripMargin,
          Row(1) :: Nil)

        // And a nested IN that cannot be unknown is rewritten even outside a predicate.
        checkAnswerAndPlan(
          """SELECT * FROM t1 WHERE EXISTS (
            |  SELECT 1 FROM t2
            |  WHERE a = c1 OR ((c1 IN (SELECT col1 FROM t3)) <=> false))""".stripMargin,
          Row(1) :: Row(2) :: Row(3) :: Nil)

        // Only truth is observed by `<=> true`, by an IF predicate and by a CASE WHEN
        // condition, so those are rewritten rather than rejected. SimplifyConditionals folds
        // the latter two into the first, so ordinary SQL reaches this position.
        //
        // The result branches of a conditional are consumed wherever the conditional is, so
        // under a filter predicate they are truth-only as well. The three cases whose nested IN
        // sits in a result branch exercise that inheritance rather than the rewrites above:
        // SimplifyConditionals folds an IF or CASE WHEN only when its branches are TRUE/FALSE
        // literals, or null literals with a non-nullable condition, so none of the three folds.
        Seq(
          "(c1 IN (SELECT col1 FROM t3n)) <=> true",
          "IF(c1 IN (SELECT col1 FROM t3n), true, false)",
          "CASE WHEN c1 IN (SELECT col1 FROM t3n) THEN true ELSE false END",
          "IF(c1 > 0, c1 IN (SELECT col1 FROM t3n), false)",
          "CASE WHEN c1 > 0 THEN c1 IN (SELECT col1 FROM t3n) ELSE false END",
          "CASE WHEN c1 > 100 THEN false ELSE c1 IN (SELECT col1 FROM t3n) END",
          // COALESCE to false maps unknown and false alike, so only truth is observed.
          "COALESCE(c1 IN (SELECT col1 FROM t3n), false)")
          .foreach { predicate =>
            checkAnswerAndPlan(
              s"SELECT * FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE a = c1 OR $predicate)",
              Row(1) :: Nil)
          }

        // The same positions where nothing folds them first, so the guard meets them as written.
        // An IF predicate, a CASE WHEN condition and the operand of `TRUE <=>` observe only truth,
        // so these are rewritten: the IN is unknown, so each takes its other branch or is FALSE,
        // and only a = c1 holds. Under a NOT that is not directly over the IN, unknown is
        // observable, so the IN in the result branch of the IF below is rejected rather than
        // rewritten, which would make NOT FALSE out of NOT unknown and return every row.
        Seq(
          "IF(c1 IN (SELECT col1 FROM t3n), c1 > 5, c1 < 0)",
          "CASE WHEN c1 IN (SELECT col1 FROM t3n) THEN c1 > 5 ELSE c1 < 0 END",
          "true <=> (c1 IN (SELECT col1 FROM t3n))").foreach { predicate =>
          checkAnswerAndPlan(
            s"SELECT * FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE a = c1 OR $predicate)",
            Row(1) :: Nil)
        }
        Seq("true", "false").foreach { decorrelateInJoinCondition =>
          withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key ->
            decorrelateInJoinCondition) {
            val e = intercept[AnalysisException] {
              sql("""SELECT * FROM t1 WHERE EXISTS (SELECT 1 FROM t2
                    |  WHERE a = c1 OR NOT IF(c1 > 0, c1 IN (SELECT col1 FROM t3n), false))"""
                .stripMargin).collect()
            }
            assert(e.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
              "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT")
          }
        }

        // The unknown can come from the compared value rather than from the subquery column.
        // spark.sql.legacy.inSubqueryNullability makes InSubquery.nullable ignore the
        // nullability of the list query columns, but it always keeps that of the compared
        // values, and the guard re-derives both, so this case is rejected under either value.
        Seq("true", "false").foreach { legacyNullability =>
          withSQLConf(SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> legacyNullability) {
            val nullableValue = intercept[AnalysisException] {
              sql("""SELECT * FROM t1 WHERE EXISTS (
                    |  SELECT 1 FROM t2n
                    |  WHERE a = c1 OR ((c1 IN (SELECT col1 FROM t3)) <=> false))""".stripMargin)
                .collect()
            }
            assert(nullableValue.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
              "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT")
          }
        }

        // The other direction is what the legacy configuration actually suppresses: a non-nullable
        // compared value, t2.c1, against a nullable list output, t3n.col1. The two settings do not
        // agree here, and the difference is not a gap in the guard.
        //
        // Under the default, `InSubquery.nullable` is true, the comparison against FALSE stays an
        // EqualNullSafe, the value of the IN is therefore observed beyond being TRUE, and the guard
        // rejects it.
        val nullableListOutput =
          withSQLConf(SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false") {
            intercept[AnalysisException] {
              sql("""SELECT * FROM t1 WHERE EXISTS (
                    |  SELECT 1 FROM t2
                    |  WHERE a = c1 OR ((c1 IN (SELECT col1 FROM t3n)) <=> false))""".stripMargin)
                .collect()
            }
          }
        assert(nullableListOutput.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT")
        assert(nullableListOutput.getMessageParameters.get("subqueryExpression") ==
          "(t2.c1 IN (listquery()))",
          nullableListOutput.getMessageParameters.get("subqueryExpression"))

        // Under legacy = true the same query is accepted, and correctly so. That configuration
        // makes `InSubquery.nullable` false here, so SimplifyBinaryComparison turns `x <=> false`
        // into `NOT x`, and a NOT directly over an IN takes the null-aware rewrite, whose join
        // condition is `cond OR isnull(cond)`. Its `exists` is TRUE where the comparison is
        // unknown, so `NOT exists` is FALSE there, which is what `unknown <=> false` is. The
        // guard is not reached because there is no longer an EqualNullSafe to reach it, not
        // because it failed to re-derive the nullability.
        withSQLConf(SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "true") {
          checkAnswerAndPlan(
            """SELECT * FROM t1 WHERE EXISTS (
              |  SELECT 1 FROM t2
              |  WHERE a = c1 OR ((c1 IN (SELECT col1 FROM t3n)) <=> false))""".stripMargin,
            Row(1) :: Nil)
        }

        // A row-valued nested IN: the guard pairs every compared value with the matching list
        // output, so a shape whose first pair is non-nullable on both sides and whose nullability
        // sits in a later pair is what tells that apart from inspecting only the first pair. Taken
        // once on the list-output side and once on the compared-value side.
        Seq(
          // t2r.c2 and t6.col1 are not nullable; t6.col2 is.
          "((c1, c2) IN (SELECT col1, col2 FROM t6)) <=> false" -> "t2r",
          // t7 is not nullable at all; t2rn.c2n is.
          "((c1, c2n) IN (SELECT col1, col2 FROM t7)) <=> false" -> "t2rn")
          .foreach { case (predicate, inner) =>
            val rowValued = intercept[AnalysisException] {
              sql(s"SELECT * FROM t1 WHERE EXISTS (" +
                s"SELECT 1 FROM $inner WHERE a = c1 OR $predicate)").collect()
            }
            assert(rowValued.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
              "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT",
              s"$predicate over $inner was not rejected")
          }

        // And the fully non-nullable row-valued shape cannot be unknown, so it is still rewritten
        // rather than rejected by a guard that gave up on arity.
        checkAnswerAndPlan(
          """SELECT * FROM t1 WHERE EXISTS (
            |  SELECT 1 FROM t2r
            |  WHERE a = c1 OR (((c1, c2) IN (SELECT col1, col2 FROM t7)) <=> false))"""
            .stripMargin,
          Row(1) :: Row(2) :: Row(3) :: Nil)

        // An IN subquery nested in the hoisted condition of another one is reached only by
        // descending through that one, which is a Predicate and not a SubqueryExpression. Leaving
        // it unexamined turned its unknown into false.
        val nestedInJoinCondition = intercept[AnalysisException] {
          sql("""SELECT * FROM t1 WHERE EXISTS (
                |  SELECT 1 FROM t2
                |  WHERE a = c1 OR c1 IN (
                |    SELECT col1 FROM t4
                |    WHERE k = c1 AND ((c1 IN (SELECT col1 FROM t3n)) <=> false)))""".stripMargin)
            .collect()
        }
        assert(nestedInJoinCondition.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT")

        // And the values an IN subquery compares are a separate descent, as they are neither its
        // list query nor part of its hoisted condition. They are value positions, so an IN
        // subquery there is observed beyond being TRUE even though the IN consuming it is not:
        // c1 IN (SELECT col1 FROM t3n) is unknown for every c1 of t2, which is not in (false),
        // while the FALSE an existence join would leave in its place is. Without this descent the
        // query returned every row of t1 instead of only the one a = c1 holds for.
        val nestedInValues = intercept[AnalysisException] {
          sql("""SELECT * FROM t1 WHERE EXISTS (
                |  SELECT 1 FROM t2
                |  WHERE a = c1
                |  OR (c1 IN (SELECT col1 FROM t3n)) IN (SELECT b FROM tb))""".stripMargin)
            .collect()
        }
        assert(nestedInValues.getCondition == "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." +
          "NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT")
        // The IN that is reported is the nested one, not the one it is a compared value of, whose
        // own compared value would be printed as an IN in turn.
        val reportedNested = nestedInValues.getMessageParameters.get("subqueryExpression")
        assert(reportedNested == "(t2.c1 IN (listquery()))", reportedNested)
      }
    }
  }

  test("SPARK-59862: an IN or NOT IN subquery keeps its NULL result where its value is used") {
    // An existence join's `exists` attribute is FALSE where IN is NULL. Where the value of a
    // nullable IN reaches anything but a test for TRUE, the rewrite therefore builds a second
    // existence join, for a match or an unknown comparison, and returns NULL where only that one
    // holds. The NULL in t3 matches nothing, so `a IN (SELECT col1 FROM t3)` is NULL for a = 1
    // and 2 and TRUE for a = 3. The expected answers are those of PostgreSQL.
    def existenceJoins(df: DataFrame): Int = df.queryExecution.optimizedPlan.collect {
      case j: Join if j.joinType.isInstanceOf[ExistenceJoin] => j
    }.size

    withTempView("t1", "t1n", "t2", "t3", "t3c", "t3x", "t6") {
      Seq(1, 2, 3).toDF("a").createOrReplaceTempView("t1")
      Seq(Some(1), None).toDF("a").createOrReplaceTempView("t1n")
      Seq(1, 8, 9).toDF("c1").createOrReplaceTempView("t2")
      Seq(Some(3), None).toDF("col1").createOrReplaceTempView("t3")
      // For a = 1 the list is 3 and NULL, for a = 2 it is 2, and for a = 3 it is empty.
      Seq((Some(3), 1), (None, 1), (Some(2), 2)).toDF("col1", "k").createOrReplaceTempView("t3c")
      Seq(Some(5), Some(1)).toDF("col1").createOrReplaceTempView("t3x")
      Seq(1, 2, 3).toDF("b").createOrReplaceTempView("t6")
      val unknownForOneAndTwo = Row(1, null) :: Row(2, null) :: Row(3, true) :: Nil

      withSQLConf(
          SQLConf.THREE_VALUED_IN_SUBQUERY_REWRITE.key -> "true",
          SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false") {
        Seq("true", "false").foreach { decorrelateInJoinCondition =>
          withSQLConf(SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key ->
            decorrelateInJoinCondition) {
            // Projections, through handleUnaryNode.
            val projected = sql("SELECT a, a IN (SELECT col1 FROM t3) FROM t1")
            checkAnswer(projected, unknownForOneAndTwo)
            assert(existenceJoins(projected) == 2, projected.queryExecution.optimizedPlan)
            checkAnswer(sql("SELECT a, (a, a) IN (SELECT col1, col1 FROM t3) FROM t1"),
              unknownForOneAndTwo)
            checkAnswer(sql("SELECT a, (a IN (SELECT col1 FROM t3)) IS NULL FROM t1"),
              Row(1, true) :: Row(2, true) :: Row(3, false) :: Nil)
            checkAnswer(sql("SELECT a, (a IN (SELECT col1 FROM t3)) <=> false FROM t1"),
              Row(1, false) :: Row(2, false) :: Row(3, false) :: Nil)
            checkAnswer(sql("SELECT a, coalesce(a IN (SELECT col1 FROM t3), true) FROM t1"),
              Row(1, true) :: Row(2, true) :: Row(3, true) :: Nil)
            checkAnswer(sql("SELECT a, a NOT IN (SELECT col1 FROM t3) FROM t1"),
              Row(1, null) :: Row(2, null) :: Row(3, false) :: Nil)
            // A NULL compared value is unknown against a non-empty list and FALSE against an
            // empty one.
            checkAnswer(sql("SELECT a, a IN (SELECT col1 FROM t3x) FROM t1n"),
              Row(1, true) :: Row(null, null) :: Nil)
            checkAnswer(sql("SELECT a, a IN (SELECT col1 FROM t3x WHERE col1 > 100) FROM t1n"),
              Row(1, false) :: Row(null, false) :: Nil)
            // A correlated list, alone and carrying a nested EXISTS, which matches nothing.
            checkAnswer(
              sql("SELECT a, (a IN (SELECT col1 FROM t3c WHERE k = a)) IS NULL FROM t1"),
              Row(1, true) :: Row(2, false) :: Row(3, false) :: Nil)
            checkAnswer(
              sql("""SELECT a, (a IN (SELECT col1 FROM t3c
                    |  WHERE k = a OR EXISTS (SELECT 1 FROM t2 WHERE c1 = col1))) IS NULL
                    |FROM t1""".stripMargin),
              Row(1, true) :: Row(2, false) :: Row(3, false) :: Nil)
            // Aggregates, including an `exists` attribute wrapped for a grouping.
            checkAnswer(sql("SELECT max((a IN (SELECT col1 FROM t3)) <=> false) FROM t1"),
              Row(false) :: Nil)
            checkAnswer(
              sql("SELECT a, (a IN (SELECT col1 FROM t3)) IS NULL FROM t1 GROUP BY a"),
              Row(1, true) :: Row(2, true) :: Row(3, false) :: Nil)

            // Filters, through the arm for a predicate that is not a bare subquery.
            checkAnswer(sql("SELECT * FROM t1 WHERE (a IN (SELECT col1 FROM t3)) IS NULL"),
              Row(1) :: Row(2) :: Nil)
            checkAnswer(
              sql("SELECT * FROM t1 WHERE a > 100 OR ((a IN (SELECT col1 FROM t3)) <=> false)"),
              Nil)
            checkAnswer(
              sql("SELECT * FROM t1 WHERE (a IN (SELECT col1 FROM t3c WHERE k = a)) <=> false"),
              Row(3) :: Nil)
            // Where only truth is tested, one existence join is still built.
            val truthOnly = sql("SELECT * FROM t1 WHERE a > 100 OR a IN (SELECT col1 FROM t3)")
            checkAnswer(truthOnly, Row(3) :: Nil)
            assert(existenceJoins(truthOnly) == 1, truthOnly.queryExecution.optimizedPlan)
            // So it is in the FILTER of an aggregate, which passes only the rows where it is
            // TRUE, also where a distinct aggregate's FILTER is projected into an Expand.
            Seq(
              "SELECT sum(a) FILTER (WHERE a IN (SELECT col1 FROM t3)) FROM t1" -> Row(3),
              "SELECT sum(a) FILTER (WHERE a NOT IN (SELECT col1 FROM t3)) FROM t1" -> Row(null),
              """SELECT count(DISTINCT a) FILTER (WHERE a IN (SELECT col1 FROM t3)),
                |  sum(DISTINCT a + 1) FROM t1""".stripMargin -> Row(1, 9),
              """SELECT count(DISTINCT a) FILTER (WHERE a NOT IN (SELECT col1 FROM t3)),
                |  sum(DISTINCT a + 1) FROM t1""".stripMargin -> Row(0, 9)
            ).foreach { case (query, expected) =>
              val filtered = sql(query)
              checkAnswer(filtered, expected)
              assert(existenceJoins(filtered) == 1, filtered.queryExecution.optimizedPlan)
            }

            // The outer route: the IN references only the outer query of the EXISTS whose
            // correlated condition it is nested in.
            checkAnswer(
              sql("""SELECT * FROM t1 WHERE EXISTS (
                    |  SELECT 1 FROM t2
                    |  WHERE a = c1 OR ((a IN (SELECT col1 FROM t3)) <=> false))""".stripMargin),
              Row(1) :: Nil)

            // A join condition, which the join-condition rewrite reaches when it is enabled and
            // which `InSubqueryExec` evaluates otherwise. No row of t6 matches.
            checkAnswer(
              sql("""SELECT t1.a, t6.b FROM t1 LEFT JOIN t6
                    |ON t1.a = t6.b AND ((t1.a IN (SELECT col1 FROM t3)) <=> false)
                    |""".stripMargin),
              Row(1, null) :: Row(2, null) :: Row(3, null) :: Nil)
            // That rewrite collects the IN under a NOT on its own and rewrites it positively,
            // so the NOT IN keeps its NULL result there even where only truth is tested. The
            // join is not an equi join, from which a NOT IN on t6.b would be inferred and drop
            // every row of t6 whatever the NOT IN on t1.a yields.
            checkAnswer(
              sql("""SELECT t1.a, t6.b FROM t1 LEFT JOIN t6
                    |ON t1.a <= t6.b AND t1.a NOT IN (SELECT col1 FROM t3)""".stripMargin),
              Row(1, null) :: Row(2, null) :: Row(3, null) :: Nil)
          }
        }
      }

      // Under the legacy IN subquery nullability an IN over non-nullable values is declared
      // not nullable, so it keeps the two-valued rewrite of that configuration rather than
      // return a NULL where its consumers expect none.
      withSQLConf(
          SQLConf.THREE_VALUED_IN_SUBQUERY_REWRITE.key -> "true",
          SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "true") {
        val legacy = sql("SELECT a, a IN (SELECT col1 FROM t3) FROM t1")
        checkAnswer(legacy, Row(1, false) :: Row(2, false) :: Row(3, true) :: Nil)
        assert(existenceJoins(legacy) == 1, legacy.queryExecution.optimizedPlan)
      }

      // Disabling the rewrite restores the single existence join of earlier versions.
      withSQLConf(
          SQLConf.THREE_VALUED_IN_SUBQUERY_REWRITE.key -> "false",
          SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY.key -> "false") {
        val rolledBack = sql("SELECT a, a IN (SELECT col1 FROM t3) FROM t1")
        checkAnswer(rolledBack, Row(1, false) :: Row(2, false) :: Row(3, true) :: Nil)
        assert(existenceJoins(rolledBack) == 1, rolledBack.queryExecution.optimizedPlan)
      }
    }
  }

  test("SPARK-59351: an existence join on the build side does not disqualify a broadcast",
    DisableAdaptiveExecution("the estimate under test is the one the planner uses")) {
    // The nested subquery is rewritten into an existence join on top of the subquery plan, which
    // is the build side of the enclosing semi join. An existence join returns exactly the rows of
    // its left child, so that build side is as small as `small` is, but a generic product estimate
    // would scale it by the cardinality of `nested` and disqualify the broadcast, planning a sort
    // merge join over the much larger outer input instead.
    withTable("outer_side", "small", "nested") {
      spark.range(0, 20000).selectExpr("id as a").write.saveAsTable("outer_side")
      spark.range(0, 400).selectExpr("id as c1").write.saveAsTable("small")
      spark.range(0, 400).selectExpr("id as col1").write.saveAsTable("nested")
      // The hoisted predicate is `a > c1` rather than the key equality, so the semi join keeps an
      // equi key and a broadcast hash join is available at all; with a disjunction as the whole
      // condition it would be a broadcast nested loop join whatever the statistics say.
      val query =
        """SELECT * FROM outer_side
          |WHERE a IN (
          |  SELECT c1 FROM small
          |  WHERE a > c1 OR c1 IN (SELECT col1 FROM nested))""".stripMargin
      val plan = sql(query).queryExecution.optimizedPlan
      val existenceJoin = plan.collectFirst {
        case j: Join if j.joinType.isInstanceOf[ExistenceJoin] => j
      }
      assert(existenceJoin.nonEmpty, s"expected an existence join in\n$plan")
      // The estimate has to stay within reach of the left child rather than the product.
      val j = existenceJoin.get
      assert(j.stats.sizeInBytes < j.left.stats.sizeInBytes * 2,
        s"the existence join is estimated at ${j.stats.sizeInBytes} from a left child of " +
          s"${j.left.stats.sizeInBytes} and a right child of ${j.right.stats.sizeInBytes}")
      // A threshold above the real build side but below what the product would be.
      val threshold = j.left.stats.sizeInBytes * 4
      assert(threshold < j.left.stats.sizeInBytes * j.right.stats.sizeInBytes,
        "the fixture must distinguish the left-derived estimate from the product")
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> threshold.toString) {
        val executed = sql(query).queryExecution.executedPlan
        val semiJoins = collect(executed) { case j: BaseJoinExec => j }
        assert(semiJoins.exists(_.isInstanceOf[BroadcastHashJoinExec]),
          s"the build side must stay broadcastable in\n$executed")
        assert(!semiJoins.exists(_.isInstanceOf[SortMergeJoinExec]),
          s"no sort merge join should be planned in\n$executed")
      }
      checkAnswer(sql(query), spark.range(0, 400).selectExpr("id as a").collect().toSeq)
    }
  }
}
