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

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.catalyst.expressions.{Attribute, Exists, SubExprUtils}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class DataFrameSubquerySuite extends SharedSparkSession {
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

  test("noop outer()") {
    checkAnswer(spark.range(1).select($"id".outer()), Row(0))
    checkError(
      intercept[AnalysisException](spark.range(1).select($"outer_col".outer()).collect()),
      "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      parameters = Map("objectName" -> "`outer_col`", "proposal" -> "`id`"),
      context = ExpectedContext(
        fragment = "$",
        callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("SPARK-61295: untyped aggregates and typed columns on a lazily analyzed DataFrame") {
    // The output of the unanalyzed plan has an unresolved attribute `x`, but these need no
    // input deserializer.
    val df = spark.range(1).select(($"id".outer() + 1).as("x"))
    checkAnswer(df.agg(sum("x")), Row(1))
    checkDataset(df.select($"x".as[Long]), 1L)
    checkDataset(df.as[Long].groupByKey(v => v).count(), (1L, 1L))
  }

  test("simple uncorrelated scalar subquery") {
    checkAnswer(
      spark.range(1).select(
        spark.range(1).select(lit(1)).scalar().as("b")
      ),
      sql("select (select 1 as b) as b")
    )

    checkAnswer(
      spark.range(1).select(
        spark.range(1).select(spark.range(1).select(lit(1)).scalar() + 1).scalar() + lit(1)
      ),
      sql("select (select (select 1) + 1) + 1")
    )

    // string type
    checkAnswer(
      spark.range(1).select(
        spark.range(1).select(lit("s")).scalar().as("b")
      ),
      sql("select (select 's' as s) as b")
    )
  }

  test("uncorrelated scalar subquery should return null if there is 0 rows") {
    checkAnswer(
      spark.range(1).select(
        spark.range(1).select(lit("s")).limit(0).scalar().as("b")
      ),
      sql("select (select 's' as s limit 0) as b")
    )
  }

  test("uncorrelated scalar subquery on a DataFrame generated query") {
    withTempView("subqueryData") {
      val df = Seq((1, "one"), (2, "two"), (3, "three")).toDF("key", "value")
      df.createOrReplaceTempView("subqueryData")

      checkAnswer(
        spark.range(1).select(
          spark.table("subqueryData")
            .select($"key").where($"key" > 2).orderBy($"key").limit(1).scalar() + lit(1)
        ),
        sql("select (select key from subqueryData where key > 2 order by key limit 1) + 1")
      )

      checkAnswer(
        spark.range(1).select(
          -spark.table("subqueryData").select(max($"key")).scalar()
        ),
        sql("select -(select max(key) from subqueryData)")
      )

      checkAnswer(
        spark.range(1).select(
          spark.table("subqueryData").select($"value").limit(0).scalar()
        ),
        sql("select (select value from subqueryData limit 0)")
      )

      checkAnswer(
        spark.range(1).select(
          spark.table("subqueryData")
            .where(
              $"key" === spark.table("subqueryData").select(max($"key")).scalar() - lit(1)
            ).select(
              min($"value")
            ).scalar()
        ),
        sql("select (select min(value) from subqueryData" +
          " where key = (select max(key) from subqueryData) - 1)")
      )
    }
  }

  test("correlated scalar subquery in SELECT with outer() function") {
    val df1 = spark.table("l").as("t1")
    val df2 = spark.table("l").as("t2")
    // We can use the `.outer()` function to wrap either the outer column, or the entire condition,
    // or the SQL string of the condition.
    Seq(
      $"t1.a" === $"t2.a".outer(),
      ($"t1.a" === $"t2.a").outer(),
      expr("t1.a = t2.a").outer()).foreach { cond =>
      checkAnswer(
        df1.select(
          $"a",
          df2.where(cond).select(sum($"b")).scalar().as("sum_b")
        ),
        sql("select a, (select sum(b) from l t1 where t1.a = t2.a) sum_b from l t2")
      )
    }
  }

  test("correlated scalar subquery in WHERE with outer() function") {
    // We can use the `.outer()` function to wrap either the outer column, or the entire condition,
    // or the SQL string of the condition.
    Seq(
      $"a".outer() === $"c",
      ($"a" === $"c").outer(),
      expr("a = c").outer()).foreach { cond =>
      checkAnswer(
        spark.table("l").where(
          $"b" < spark.table("r").where(cond).select(max($"d")).scalar()
        ),
        sql("select * from l where b < (select max(d) from r where a = c)")
      )
    }
  }

  test("EXISTS predicate subquery with outer() function") {
    // We can use the `.outer()` function to wrap either the outer column, or the entire condition,
    // or the SQL string of the condition.
    Seq(
      $"a".outer() === $"c",
      ($"a" === $"c").outer(),
      expr("a = c").outer()).foreach { cond =>
      checkAnswer(
        spark.table("l").where(
          spark.table("r").where(cond).exists()
        ),
        sql("select * from l where exists (select * from r where l.a = r.c)")
      )

      checkAnswer(
        spark.table("l").where(
          spark.table("r").where(cond).exists() && $"a" <= lit(2)
        ),
        sql("select * from l where exists (select * from r where l.a = r.c) and l.a <= 2")
      )
    }
  }

  test("EXISTS predicate subquery over a select of an aggregation") {
    // The outer reference `dept.outer() * 10` equals the expression that the aggregation computes
    // as k, which the select passes through, but stays as written, because the select also passes
    // through dept, so column pruning can drop k for the final select, which does not select it.
    val data = Seq((1, 10), (1, 20), (2, 30), (3, 40)).toDF("dept", "v")
    val s = Seq(10, 20).toDF("x")
    def query(r: Column, columns: Column*): DataFrame =
      data.groupBy($"dept").agg(($"dept" * 10).as("k"), count("*").as("cnt"))
        .select($"dept", $"k", r.as("r"))
        .where(s.where($"x" === $"dept".outer() * 10).exists())
        .select(columns: _*)
    def checkOuterAttrs(df: DataFrame): Unit = {
      val exists = df.queryExecution.analyzed.collectFirst { case Filter(e: Exists, _) => e }.get
      assert(exists.outerAttrs.map(_.asInstanceOf[Attribute].name) === Seq("dept"))
      assert(exists.outerAttrs === SubExprUtils.getOuterReferences(exists.plan))
    }
    // Pin the fixed-point analyzer, whose UpdateOuterReferences these assertions check; the
    // single-pass analyzer does not resolve these DataFrame queries yet.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      // The final select reads the nondeterministic column, which keeps the filter above the
      // select, so the decorrelated join is above the aggregation.
      val nondeterministic = query($"cnt" * rand(), $"dept", $"r" >= 0)
      checkAnswer(nondeterministic, Row(1, true) :: Row(2, true) :: Nil)
      checkOuterAttrs(nondeterministic)
      val join =
        nondeterministic.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
      assert(join.left.exists(_.isInstanceOf[Aggregate]))
      val df = query($"cnt" > 1, $"dept")
      checkAnswer(df, Row(1) :: Row(2) :: Nil)
      checkOuterAttrs(df)
    }
  }

  test("EXISTS predicate subquery over a select of an aggregation with an outer aggregate in " +
    "its condition") {
    // `max(dept.outer())` resolves against the select, which passes through md, the column that
    // the aggregation computes as `max(dept)`, so the outer aggregate is pointed at md, as when
    // the filter is directly over the aggregation.
    val data = Seq((1, 10), (1, 20), (2, 30), (3, 40)).toDF("dept", "v")
    val s = Seq(2, 3).toDF("x")
    val agg = data.groupBy($"dept").agg(max($"dept").as("md"))
    def exists: Column = s.where($"x" > max($"dept".outer())).exists()
    withSQLConf(SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
      // Pin the fixed-point analyzer, whose UpdateOuterReferences this checks; the single-pass
      // analyzer does not resolve this DataFrame query yet. The filter directly over the
      // aggregation is only a row reference.
      val df =
        withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
          agg.select($"dept", $"md").where(exists)
        }
      checkAnswer(df, agg.where(exists))
      checkAnswer(df, Row(1, 1) :: Row(2, 2) :: Nil)
      val subquery = df.queryExecution.analyzed.collectFirst { case Filter(e: Exists, _) => e }.get
      assert(subquery.outerAttrs.map(_.asInstanceOf[Attribute].name) === Seq("md"))
      assert(subquery.outerAttrs === SubExprUtils.getOuterReferences(subquery.plan))
    }
  }

  test("EXISTS predicate subquery over a select of an aggregation with a generator") {
    // A select that holds a generator is a Project over a Generate, which passes through md, so
    // `max(dept.outer())` is still pointed at md, and the filter returns the rows of filtering
    // before the select.
    val data = Seq((1, 10), (1, 20), (2, 30), (3, 40)).toDF("dept", "v")
    val s = Seq(2, 3).toDF("x")
    val agg = data.groupBy($"dept").agg(max($"dept").as("md"))
    def exists: Column = s.where($"x" > max($"dept".outer())).exists()
    def generator: Column = explode(array(lit(1), lit(2))).as("e")
    val expected = Row(1, 1, 1) :: Row(1, 1, 2) :: Row(2, 2, 1) :: Row(2, 2, 2) :: Nil
    def outerAttrNames(df: DataFrame): Seq[String] = {
      val subquery = df.queryExecution.analyzed.collectFirst { case Filter(e: Exists, _) => e }.get
      assert(subquery.outerAttrs === SubExprUtils.getOuterReferences(subquery.plan))
      subquery.outerAttrs.map(_.asInstanceOf[Attribute].name)
    }
    withSQLConf(SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
      // The filter directly over the aggregation, which the rule handles without a chain.
      val filteredFirst = agg.where(exists).select($"dept", $"md", generator)
      // Pin the fixed-point analyzer, whose UpdateOuterReferences these assertions check; the
      // single-pass analyzer does not resolve these DataFrame queries yet. filteredFirst is only
      // a row reference.
      withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
        Seq(
          agg.select($"dept", $"md", generator).where(exists),
          agg.withColumn("e", explode(array(lit(1), lit(2)))).where(exists)
        ).foreach { df =>
          checkAnswer(df, filteredFirst)
          checkAnswer(df, expected)
          assert(outerAttrNames(df) === Seq("md"))
        }
        // A subquery that references only a column that the select outputs is left as written.
        val overDept = agg.select($"dept", $"md", generator)
          .where(s.where($"x" === $"dept".outer() + 1).exists())
        checkAnswer(overDept, expected)
        assert(outerAttrNames(overDept) === Seq("dept"))
      }
    }
    // Pin the fixed-point analyzer, whose UpdateOuterReferences this checks with the configuration
    // off.
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "false") {
      val e = intercept[AnalysisException] {
        agg.select($"dept", $"md", generator).where(exists)
      }
      assert(e.getCondition === "INVALID_WHERE_CONDITION")
      assert(e.getMessageParameters.get("expressionList") === "max(outer(dept))")
    }
  }

  test("EXISTS predicate subquery over a select of an aggregation that drops the outer " +
    "aggregate") {
    // The select drops md, the column that the aggregation computes as `max(dept)`, so no output
    // of the select carries the outer aggregate `max(dept.outer())`. It stays in the condition of
    // the subquery, which fails as in earlier releases, with or without a generator in the
    // select, whether the outer reference updates above an Aggregate are on or off. With md
    // selected, the filter returns rows.
    val data = Seq((1, 10), (1, 20), (2, 30), (3, 40)).toDF("dept", "v")
    val s = Seq(2, 3).toDF("x")
    val agg = data.groupBy($"dept").agg(max($"dept").as("md"))
    def exists: Column = s.where($"x" > max($"dept".outer())).exists()
    // Pin the fixed-point analyzer, whose UpdateOuterReferences this checks with the configuration
    // on and off; the single-pass analyzer does not resolve these DataFrame queries yet.
    Seq("true", "false").foreach { enabled =>
      withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> enabled) {
        Seq(
          agg.select($"dept"),
          agg.select($"dept", explode(array(lit(1), lit(2))).as("e"))
        ).foreach { select =>
          checkError(
            exception = intercept[AnalysisException](select.where(exists)),
            condition = "INVALID_WHERE_CONDITION",
            parameters = Map(
              "condition" -> "\"(x > max(outer(dept)))\"",
              "expressionList" -> "max(outer(dept))"))
        }
      }
    }
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
      checkAnswer(agg.select($"dept", $"md").where(exists), Row(1, 1) :: Row(2, 2) :: Nil)
    }
  }

  test("EXISTS predicate subquery over a select of an aggregation that carries an outer " +
    "aggregate") {
    // count(*) without outer columns is an aggregate of the subquery, which its condition cannot
    // hold, even though the select carries the same expression from the aggregation as ck. The
    // outer aggregate `max(dept.outer())` next to it makes the rule update the subquery, which it
    // points at md, so count(1) is the only invalid expression.
    val data = Seq((1, 10), (1, 20), (2, 30), (3, 40)).toDF("dept", "v")
    val s = Seq(3).toDF("x")
    // Pin the fixed-point analyzer, whose UpdateOuterReferences must not point count(*) at ck;
    // the single-pass analyzer does not resolve this DataFrame query yet.
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
      val e = intercept[AnalysisException] {
        data.groupBy($"dept").agg((count("*") + $"dept").as("ck"), max($"dept").as("md"))
          .select($"dept", $"ck", $"md")
          .where(s.where($"x" < count("*") + $"dept".outer() &&
            $"x" < max($"dept".outer())).exists())
      }
      assert(e.getCondition === "INVALID_WHERE_CONDITION")
      assert(e.getMessageParameters.get("expressionList") === "count(1)")
    }
  }

  test("EXISTS predicate subquery over operators that keep the columns of an aggregation") {
    // A where, orderBy, limit, dropDuplicates or hint over an aggregation keeps the columns of its
    // rows, so `max(dept.outer())` is pointed at md, which they pass through, as for a select. An
    // alias is a barrier, as a derived table is for a SQL WHERE clause.
    val data = Seq((1, 10), (1, 20), (2, 30), (3, 40)).toDF("dept", "v")
    val s = Seq(2, 3).toDF("x")
    val agg = data.groupBy($"dept").agg(max($"dept").as("md"))
    def exists: Column = s.where($"x" > max($"dept".outer())).exists()
    def outerAttrNames(df: DataFrame): Seq[String] = {
      val subquery = df.queryExecution.analyzed.collectFirst { case Filter(e: Exists, _) => e }.get
      assert(subquery.outerAttrs === SubExprUtils.getOuterReferences(subquery.plan))
      subquery.outerAttrs.map(_.asInstanceOf[Attribute].name)
    }
    // (the query, which a DataFrame analyzes when it is built, its result)
    val queries: Seq[(() => DataFrame, Seq[Row])] = Seq(
      (() => agg.where($"md" > 0).where(exists), Row(1, 1) :: Row(2, 2) :: Nil),
      (() => agg.orderBy($"dept").where(exists), Row(1, 1) :: Row(2, 2) :: Nil),
      // The filter is over the first row of the aggregation, so it returns only that row.
      (() => agg.orderBy($"dept").limit(1).where(exists), Row(1, 1) :: Nil),
      (() => agg.dropDuplicates().where(exists), Row(1, 1) :: Row(2, 2) :: Nil),
      (() => agg.hint("broadcast").where(exists), Row(1, 1) :: Row(2, 2) :: Nil),
      (() => agg.select($"dept", $"md").where($"md" > 0).where(exists),
        Row(1, 1) :: Row(2, 2) :: Nil))
    // Pin the fixed-point analyzer, whose UpdateOuterReferences this checks with the configuration
    // on and off; the single-pass analyzer does not resolve these DataFrame queries yet.
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "true") {
      checkAnswer(agg.where(exists), Row(1, 1) :: Row(2, 2) :: Nil)
      queries.foreach { case (query, expected) =>
        val df = query()
        checkAnswer(df, expected)
        assert(outerAttrNames(df) === Seq("md"))
      }
      checkError(
        exception = intercept[AnalysisException](agg.as("a").where(exists)),
        condition = "INVALID_WHERE_CONDITION",
        parameters = Map(
          "condition" -> "\"(x > max(outer(a.dept)))\"",
          "expressionList" -> "max(outer(a.dept))"))
    }
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.UPDATE_OUTER_REFERENCES_ABOVE_AGGREGATE_ENABLED.key -> "false") {
      queries.foreach { case (query, _) =>
        val e = intercept[AnalysisException](query())
        assert(e.getCondition === "INVALID_WHERE_CONDITION")
        assert(e.getMessageParameters.get("expressionList") === "max(outer(dept))")
      }
    }
  }

  test("SPARK-15677: Queries against local relations with scalar subquery in Select list") {
    withTempView("t1", "t2") {
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t1")
      Seq((1, 1), (2, 2)).toDF("c1", "c2").createOrReplaceTempView("t2")

      checkAnswer(
        spark.table("t1").select(
          spark.range(1).select(lit(1).as("col")).scalar()
        ),
        sql("SELECT (select 1 as col) from t1")
      )

      checkAnswer(
        spark.table("t1").select(
          spark.table("t2").select(max($"c1")).scalar()
        ),
        sql("SELECT (select max(c1) from t2) from t1")
      )

      checkAnswer(
        spark.table("t1").select(
          lit(1) + spark.range(1).select(lit(1).as("col")).scalar()
        ),
        sql("SELECT 1 + (select 1 as col) from t1")
      )

      checkAnswer(
        spark.table("t1").select(
          $"c1",
          spark.table("t2").select(max($"c1")).scalar() + $"c2"
        ),
        sql("SELECT c1, (select max(c1) from t2) + c2 from t1")
      )

      checkAnswer(
        spark.table("t1").select(
          $"c1",
          spark.table("t2").where($"t1.c2".outer() === $"t2.c2").select(max($"c1")).scalar()
        ),
        sql("SELECT c1, (select max(c1) from t2 where t1.c2 = t2.c2) from t1")
      )
    }
  }

  test("NOT EXISTS predicate subquery") {
    checkAnswer(
      spark.table("l").where(
        !spark.table("r").where($"a".outer() === $"c").exists()
      ),
      sql("select * from l where not exists (select * from r where l.a = r.c)")
    )

    checkAnswer(
      spark.table("l").where(
        !spark.table("r").where($"a".outer() === $"c" && $"b".outer() < $"d").exists()
      ),
      sql("select * from l where not exists (select * from r where l.a = r.c and l.b < r.d)")
    )
  }

  test("EXISTS predicate subquery within OR") {
    checkAnswer(
      spark.table("l").where(
        spark.table("r").where($"a".outer() === $"c").exists() ||
        spark.table("r").where($"a".outer() === $"c").exists()
      ),
      sql("select * from l where exists (select * from r where l.a = r.c)" +
        " or exists (select * from r where l.a = r.c)")
    )

    checkAnswer(
      spark.table("l").where(
        !spark.table("r").where($"a".outer() === $"c" && $"b".outer() < $"d").exists() ||
        !spark.table("r").where($"a".outer() === $"c").exists()
      ),
      sql("select * from l where not exists (select * from r where l.a = r.c and l.b < r.d)" +
        " or not exists (select * from r where l.a = r.c)")
    )
  }

  test("correlated scalar subquery in select (null safe equal)") {
    val df1 = spark.table("l").as("t1")
    val df2 = spark.table("l").as("t2")
    checkAnswer(
      df1.select(
        $"a",
        df2.where($"t2.a" <=> $"t1.a".outer()).select(sum($"b")).scalar().as("sum_b")
      ),
      sql("select a, (select sum(b) from l t2 where t2.a <=> t1.a) sum_b from l t1")
    )
  }

  test("correlated scalar subquery in aggregate") {
    checkAnswer(
      spark.table("l").groupBy(
        $"a",
        spark.table("r").where($"a".outer() === $"c").select(sum($"d")).scalar().as("sum_d")
      ).agg(Map.empty[String, String]),
      sql("select a, (select sum(d) from r where a = c) sum_d from l l1 group by 1, 2")
    )
  }

  test("SPARK-34269: correlated subquery with view in aggregate's grouping expression") {
    withTable("tr") {
      withView("vr") {
        r.write.saveAsTable("tr")
        sql("create view vr as select * from tr")
        checkAnswer(
          spark.table("l").groupBy(
            $"a",
            spark.table("vr").where($"a".outer() === $"c").select(sum($"d")).scalar().as("sum_d")
          ).agg(Map.empty[String, String]),
          sql("select a, (select sum(d) from vr where a = c) sum_d from l l1 group by 1, 2")
        )
      }
    }
  }

  test("non-aggregated correlated scalar subquery") {
    val df1 = spark.table("l").as("t1")
    val df2 = spark.table("l").as("t2")
    val exception1 = intercept[SparkRuntimeException] {
      df1.select(
        $"a",
        df2.where($"t1.a" === $"t2.a".outer()).select($"b").scalar().as("sum_b")
      ).collect()
    }
    checkError(
      exception1,
      condition = "SCALAR_SUBQUERY_TOO_MANY_ROWS"
    )
  }

  test("non-equal correlated scalar subquery") {
    val df1 = spark.table("l").as("t1")
    val df2 = spark.table("l").as("t2")
    checkAnswer(
      df1.select(
        $"a",
        df2.where($"t2.a" < $"t1.a".outer()).select(sum($"b")).scalar().as("sum_b")
      ),
      sql("select a, (select sum(b) from l t2 where t2.a < t1.a) sum_b from l t1")
    )
  }

  test("disjunctive correlated scalar subquery") {
    checkAnswer(
      spark.table("l").where(
        spark.table("r").where(
          ($"a".outer() === $"c" && $"d" === 2.0) ||
            ($"a".outer() === $"c" && $"d" === 1.0)
        ).select(count(lit(1))).scalar() > 0
      ).select($"a"),
      sql("""
            |select a
            |from   l
            |where  (select count(*)
            |        from   r
            |        where (a = c and d = 2.0) or (a = c and d = 1.0)) > 0
        """.stripMargin)
    )
  }

  test("correlated scalar subquery with outer reference errors") {
    // Missing `outer()`
    val exception1 = intercept[AnalysisException] {
      spark.table("l").select(
        $"a",
        spark.table("r").where($"c" === $"a").select(sum($"d")).scalar()
      )
    }
    checkError(
      exception1,
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      parameters = Map("objectName" -> "`a`", "proposal" -> "`c`, `d`"),
      queryContext =
        Array(ExpectedContext(fragment = "$", callSitePattern = getCurrentClassCallSitePattern))
    )
  }

  test("IN predicate subquery") {
    checkAnswer(
      spark.table("l").where($"l.a".isin(spark.table("r").select($"c"))),
      sql("select * from l where l.a in (select c from r)"))

    checkAnswer(
      spark
        .table("l")
        .where($"l.a".isin(spark.table("r").where($"l.b".outer() < $"r.d").select($"c"))),
      sql("select * from l where l.a in (select c from r where l.b < r.d)"))

    checkAnswer(
      spark
        .table("l")
        .where($"l.a".isin(spark.table("r").select("c")) && $"l.a" > 2 && $"l.b".isNotNull),
      sql("select * from l where l.a in (select c from r) and l.a > 2 and l.b is not null"))
  }

  test("SPARK-58165: scalar subquery nested in IN subquery values") {
    // Classic parity for a scalar subquery nested inside the IN subquery's values. Classic
    // embeds the subquery plan directly, so it is unaffected by the Connect WithRelations bug;
    // this guards against a future regression and keeps the two suites in sync.
    checkAnswer(
      spark
        .table("l")
        .where(spark.table("r").select(max($"c")).scalar().isin(spark.table("r").select($"c"))),
      sql("select * from l where (select max(c) from r) in (select c from r)"))

    // Correlated variant: the nested scalar subquery references the outer row via outer(), so it
    // is recomputed per row instead of being a constant.
    checkAnswer(
      spark
        .table("l")
        .where(
          spark.table("r").where($"c" === $"a".outer()).select(max($"d")).scalar()
            .isin(spark.table("r").select($"c"))),
      sql("select * from l where (select max(d) from r where c = a) in (select c from r)"))
  }

  test("IN predicate subquery with struct") {
    withTempView("ll", "rr") {
      spark.table("l").select($"*", struct("a", "b").alias("sab")).createOrReplaceTempView("ll")
      spark
        .table("r")
        .select($"*", struct($"c".as("a"), $"d".as("b")).alias("scd"))
        .createOrReplaceTempView("rr")

      for ((col, values) <- Seq(
          ($"sab", "sab"),
          (struct(struct($"a", $"b")), "struct(struct(a, b))"));
        (df, query) <- Seq(
          (spark.table("rr").select($"scd"), "select scd from rr"),
          (
            spark.table("rr").select(struct($"c".as("a"), $"d".as("b"))),
            "select struct(c as a, d as b) from rr"),
          (spark.table("rr").select(struct($"c", $"d")), "select struct(c, d) from rr"))) {
        checkAnswer(
          spark.table("ll").where(col.isin(df)).select($"a", $"b"),
          sql(s"select a, b from ll where $values in ($query)"))
      }
    }
  }

  test("NOT IN predicate subquery") {
    checkAnswer(
      spark.table("l").where(!$"a".isin(spark.table("r").select($"c"))),
      sql("select * from l where a not in (select c from r)"))

    checkAnswer(
      spark.table("l").where(!$"a".isin(spark.table("r").where($"c".isNotNull).select($"c"))),
      sql("select * from l where a not in (select c from r where c is not null)"))

    checkAnswer(
      spark
        .table("l")
        .where(!struct($"a", $"b").isin(spark.table("t").select($"c", $"d")) && $"a" < 4),
      sql("select * from l where (a, b) not in (select c, d from t) and a < 4"))

    // Empty sub-query
    checkAnswer(
      spark
        .table("l")
        .where(!struct($"a", $"b").isin(spark.table("r").where($"c" > 10).select($"c", $"d"))),
      sql("select * from l where (a, b) not in (select c, d from r where c > 10)"))
  }

  test("IN predicate subquery within OR") {
    checkAnswer(
      spark
        .table("l")
        .where($"l.a".isin(spark.table("r").select("c"))
          || $"l.a".isin(spark.table("r").where($"l.b".outer() < $"r.d").select($"c"))),
      sql(
        "select * from l where l.a in (select c from r)" +
          " or l.a in (select c from r where l.b < r.d)"))

    checkAnswer(
      spark
        .table("l")
        .where(!$"a".isin(spark.table("r").select("c"))
          || !$"a".isin(spark.table("r").where($"c".isNotNull).select($"c"))),
      sql(
        "select * from l where a not in (select c from r)" +
          " or a not in (select c from r where c is not null)"))
  }

  test("complex IN predicate subquery") {
    checkAnswer(
      spark.table("l").where(!struct($"a", $"b").isin(spark.table("r").select($"c", $"d"))),
      sql("select * from l where (a, b) not in (select c, d from r)"))

    checkAnswer(
      spark
        .table("l")
        .where(!struct($"a", $"b").isin(spark.table("t").select($"c", $"d"))
          && ($"a" + $"b").isNotNull),
      sql("select * from l where (a, b) not in (select c, d from t) and (a + b) is not null"))
  }

  test("same column in subquery and outer table") {
    checkAnswer(
      spark
        .table("l")
        .as("l1")
        .where(
          $"a".isin(
            spark
              .table("l")
              .where($"a" < lit(3))
              .groupBy($"a")
              .agg(Map.empty[String, String])))
        .select($"a"),
      sql("select a from l l1 where a in (select a from l where a < 3 group by a)"))
  }

  test("col IN (NULL)") {
    checkAnswer(spark.table("l").where($"a".isin(null)), sql("SELECT * FROM l WHERE a IN (NULL)"))
    checkAnswer(
      spark.table("l").where(!$"a".isin(null)),
      sql("SELECT * FROM l WHERE a NOT IN (NULL)"))
  }

  private def table1() = {
    sql("CREATE VIEW t1(c1, c2) AS VALUES (0, 1), (1, 2)")
    spark.table("t1")
  }

  private def table2() = {
    sql("CREATE VIEW t2(c1, c2) AS VALUES (0, 2), (0, 3)")
    spark.table("t2")
  }

  private def table3() = {
    sql("CREATE VIEW t3(c1, c2) AS " +
      "VALUES (0, ARRAY(0, 1)), (1, ARRAY(2)), (2, ARRAY()), (null, ARRAY(4))")
    spark.table("t3")
  }

  test("lateral join with single column select") {
    withView("t1", "t2") {
      val t1 = table1()
      val t2 = table2()

      checkAnswer(
        t1.lateralJoin(spark.range(1).select($"c1".outer())),
        sql("SELECT * FROM t1, LATERAL (SELECT c1)")
      )
      checkAnswer(
        t1.lateralJoin(t2.select($"c1")),
        sql("SELECT * FROM t1, LATERAL (SELECT c1 FROM t2)")
      )
      checkAnswer(
        t1.lateralJoin(t2.select($"t1.c1".outer())),
        sql("SELECT * FROM t1, LATERAL (SELECT t1.c1 FROM t2)")
      )
      checkAnswer(
        t1.lateralJoin(t2.select($"t1.c1".outer() + $"t2.c1")),
        sql("SELECT * FROM t1, LATERAL (SELECT t1.c1 + t2.c1 FROM t2)")
      )
    }
  }

  test("lateral join with star expansion") {
    withView("t1", "t2") {
      val t1 = table1()
      val t2 = table2()

      checkAnswer(
        t1.lateralJoin(spark.range(1).select().select($"*")),
        sql("SELECT * FROM t1, LATERAL (SELECT *)")
      )
      checkAnswer(
        t1.lateralJoin(t2.select($"*")),
        sql("SELECT * FROM t1, LATERAL (SELECT * FROM t2)")
      )
      checkAnswer(
        t1.lateralJoin(t2.select($"t1.*".outer(), $"t2.*")),
        sql("SELECT * FROM t1, LATERAL (SELECT t1.*, t2.* FROM t2)")
      )
      checkAnswer(
        t1.lateralJoin(t2.alias("t1").select($"t1.*")),
        sql("SELECT * FROM t1, LATERAL (SELECT t1.* FROM t2 AS t1)")
      )
    }
  }

  test("lateral join with different join types") {
    withView("t1") {
      val t1 = table1()

      checkAnswer(
        t1.lateralJoin(
          spark.range(1).select(($"c1".outer() + $"c2".outer()).as("c3")),
          $"c2" === $"c3"),
        sql("SELECT * FROM t1 JOIN LATERAL (SELECT c1 + c2 AS c3) ON c2 = c3")
      )
      checkAnswer(
        t1.lateralJoin(
          spark.range(1).select(($"c1".outer() + $"c2".outer()).as("c3")),
          $"c2" === $"c3",
          "left"),
        sql("SELECT * FROM t1 LEFT JOIN LATERAL (SELECT c1 + c2 AS c3) ON c2 = c3")
      )
      checkAnswer(
        t1.lateralJoin(
          spark.range(1).select(($"c1".outer() + $"c2".outer()).as("c3")),
          "cross"),
        sql("SELECT * FROM t1 CROSS JOIN LATERAL (SELECT c1 + c2 AS c3)")
      )
    }
  }

  test("lateral join with subquery alias") {
    withView("t1") {
      val t1 = table1()

      checkAnswer(
        t1.lateralJoin(spark.range(1).select($"c1".outer(), $"c2".outer()).toDF("a", "b").as("s"))
          .select("a", "b"),
        sql("SELECT a, b FROM t1, LATERAL (SELECT c1, c2) s(a, b)")
      )
    }
  }

  test("lateral join with correlated equality / non-equality predicates") {
    withView("t1", "t2") {
      val t1 = table1()
      val t2 = table2()

      checkAnswer(
        t1.lateralJoin(t2.where($"t1.c1".outer() === $"t2.c1").select($"c2")),
        sql("SELECT * FROM t1, LATERAL (SELECT c2 FROM t2 WHERE t1.c1 = t2.c1)")
      )
      checkAnswer(
        t1.lateralJoin(t2.where($"t1.c1".outer() < $"t2.c1").select($"c2")),
        sql("SELECT * FROM t1, LATERAL (SELECT c2 FROM t2 WHERE t1.c1 < t2.c1)")
      )
    }
  }

  test("lateral join with aggregation and correlated non-equality predicates") {
    withView("t1", "t2") {
      val t1 = table1()
      val t2 = table2()

      checkAnswer(
        t1.lateralJoin(t2.where($"t1.c2".outer() < $"t2.c2").select(max($"c2").as("m"))),
        sql("SELECT * FROM t1, LATERAL (SELECT max(c2) AS m FROM t2 WHERE t1.c2 < t2.c2)")
      )
    }
  }

  test("lateral join can reference preceding FROM clause items") {
    withView("t1", "t2") {
      val t1 = table1()
      val t2 = table2()

      checkAnswer(
        t1.join(t2).lateralJoin(
          spark.range(1).select($"t1.c2".outer() + $"t2.c2".outer())
        ),
        sql("SELECT * FROM t1 JOIN t2 JOIN LATERAL (SELECT t1.c2 + t2.c2)")
      )
    }
  }

  test("multiple lateral joins") {
    withView("t1") {
      val t1 = table1()

      checkAnswer(
        t1.lateralJoin(
          spark.range(1).select(($"c1".outer() + $"c2".outer()).as("a"))
        ).lateralJoin(
          spark.range(1).select(($"c1".outer() - $"c2".outer()).as("b"))
        ).lateralJoin(
          spark.range(1).select(($"a".outer() * $"b".outer()).as("c"))
        ),
        sql(
          """
            |SELECT * FROM t1,
            |LATERAL (SELECT c1 + c2 AS a),
            |LATERAL (SELECT c1 - c2 AS b),
            |LATERAL (SELECT a * b AS c)
            |""".stripMargin)
      )
    }
  }

  test("lateral join in between regular joins") {
    withView("t1", "t2") {
      val t1 = table1()
      val t2 = table2()

      checkAnswer(
        t1.lateralJoin(
          t2.where($"t1.c1".outer() === $"t2.c1").select($"c2").as("s"), "left"
        ).join(t1.as("t3"), $"s.c2" === $"t3.c2", "left"),
        sql(
          """
            |SELECT * FROM t1
            |LEFT OUTER JOIN LATERAL (SELECT c2 FROM t2 WHERE t1.c1 = t2.c1) s
            |LEFT OUTER JOIN t1 t3 ON s.c2 = t3.c2
            |""".stripMargin)
      )
    }
  }

  test("nested lateral joins") {
    withView("t1", "t2") {
      val t1 = table1()
      val t2 = table2()

      checkAnswer(
        t1.lateralJoin(
          t2.lateralJoin(spark.range(1).select($"c1".outer()))
        ),
        sql("SELECT * FROM t1, LATERAL (SELECT * FROM t2, LATERAL (SELECT c1))")
      )
      checkAnswer(
        t1.lateralJoin(
          spark.range(1).select(($"c1".outer() + lit(1)).as("c1"))
            .lateralJoin(spark.range(1).select($"c1".outer()))
        ),
        sql("SELECT * FROM t1, LATERAL (SELECT * FROM (SELECT c1 + 1 AS c1), LATERAL (SELECT c1))")
      )
    }
  }

  test("scalar subquery inside lateral join") {
    withView("t1", "t2") {
      val t1 = table1()
      val t2 = table2()

      // uncorrelated
      checkAnswer(
        t1.lateralJoin(
          spark.range(1).select(
            $"c2".outer(),
            t2.select(min($"c2")).scalar()
          )
        ),
        sql("SELECT * FROM t1, LATERAL (SELECT c2, (SELECT MIN(c2) FROM t2))")
      )

      // correlated
      checkAnswer(
        t1.lateralJoin(
          spark.range(1).select($"c1".outer().as("a"))
            .select(t2.where($"c1" === $"a".outer()).select(sum($"c2")).scalar())
        ),
        sql(
          """
            |SELECT * FROM t1, LATERAL (
            |    SELECT (SELECT SUM(c2) FROM t2 WHERE c1 = a) FROM (SELECT c1 AS a)
            |)
            |""".stripMargin)
      )
    }
  }

  test("lateral join inside subquery") {
    withView("t1", "t2") {
      val t1 = table1()
      val t2 = table2()

      // uncorrelated
      checkAnswer(
        t1.where(
          $"c1" === t2.lateralJoin(
            spark.range(1).select($"c1".outer().as("a"))).select(min($"a")
          ).scalar()
        ),
        sql("SELECT * FROM t1 WHERE c1 = (SELECT MIN(a) FROM t2, LATERAL (SELECT c1 AS a))")
      )
      // correlated
      checkAnswer(
        t1.where(
          $"c1" === t2.lateralJoin(
              spark.range(1).select($"c1".outer().as("a")))
            .where($"c1" === $"t1.c1".outer())
            .select(min($"a"))
            .scalar()
        ),
        sql("SELECT * FROM t1 " +
          "WHERE c1 = (SELECT MIN(a) FROM t2, LATERAL (SELECT c1 AS a) WHERE c1 = t1.c1)")
      )
    }
  }

  test("lateral join with table-valued functions") {
    withView("t1", "t3") {
      val t1 = table1()
      val t3 = table3()

      checkAnswer(
        t1.lateralJoin(spark.tvf.range(3)),
        sql("SELECT * FROM t1, LATERAL RANGE(3)")
      )
      checkAnswer(
        t1.lateralJoin(spark.tvf.explode(array($"c1".outer(), $"c2".outer()))),
        sql("SELECT * FROM t1, LATERAL EXPLODE(ARRAY(c1, c2)) t2(c3)")
      )
      checkAnswer(
        t3.lateralJoin(spark.tvf.explode_outer($"c2".outer())),
        sql("SELECT * FROM t3, LATERAL EXPLODE_OUTER(c2) t2(v)")
      )
      checkAnswer(
        spark.tvf.explode(array(lit(1), lit(2))).toDF("v")
          .lateralJoin(spark.range(1).select($"v".outer() + 1)),
        sql("SELECT * FROM EXPLODE(ARRAY(1, 2)) t(v), LATERAL (SELECT v + 1)")
      )
    }
  }

  test("lateral join with table-valued functions and join conditions") {
    withView("t1", "t3") {
      val t1 = table1()
      val t3 = table3()

      checkAnswer(
        t1.lateralJoin(
          spark.tvf.explode(array($"c1".outer(), $"c2".outer())),
          $"c1" === $"col"
        ),
        sql("SELECT * FROM t1 JOIN LATERAL EXPLODE(ARRAY(c1, c2)) t(c3) ON t1.c1 = c3")
      )
      checkAnswer(
        t3.lateralJoin(
          spark.tvf.explode($"c2".outer()),
          $"c1" === $"col"
        ),
        sql("SELECT * FROM t3 JOIN LATERAL EXPLODE(c2) t(c3) ON t3.c1 = c3")
      )
      checkAnswer(
        t3.lateralJoin(
          spark.tvf.explode($"c2".outer()),
          $"c1" === $"col",
          "left"
        ),
        sql("SELECT * FROM t3 LEFT JOIN LATERAL EXPLODE(c2) t(c3) ON t3.c1 = c3")
      )
    }
  }

  test("subquery with generator / table-valued functions") {
    withView("t1") {
      val t1 = table1()

      checkAnswer(
        spark.range(1).select(explode(t1.select(collect_list("c2")).scalar())),
        sql("SELECT EXPLODE((SELECT COLLECT_LIST(c2) FROM t1))")
      )
      checkAnswer(
        spark.tvf.explode(t1.select(collect_list("c2")).scalar()),
        sql("SELECT * FROM EXPLODE((SELECT COLLECT_LIST(c2) FROM t1))")
      )
    }
  }

  test("subquery in join condition") {
    withView("t1", "t2") {
      val t1 = table1()
      val t2 = table2()

      checkAnswer(
        t1.join(t2, $"t1.c1" === t1.select(max("c1")).scalar()),
        sql("SELECT * FROM t1 JOIN t2 ON t1.c1 = (SELECT MAX(c1) FROM t1)")
      )
    }
  }

  test("subquery in unpivot") {
    withView("t1", "t2") {
      val t1 = table1()
      val t2 = table2()

      checkError(
        intercept[AnalysisException] {
          t1.unpivot(Array(t2.exists()), "c1", "c2").collect()
        },
        "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_IN_EXISTS_SUBQUERY",
        parameters = Map("treeNode" -> "(?s)'Unpivot.*"),
        matchPVals = true,
        queryContext = Array(ExpectedContext(
          fragment = "exists",
          callSitePattern = getCurrentClassCallSitePattern))
      )
      checkError(
        intercept[AnalysisException] {
          t1.unpivot(Array($"c1"), Array(t2.exists()), "c1", "c2").collect()
        },
        "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_IN_EXISTS_SUBQUERY",
        parameters = Map("treeNode" -> "(?s)Expand.*"),
        matchPVals = true,
        queryContext = Array(ExpectedContext(
          fragment = "exists",
          callSitePattern = getCurrentClassCallSitePattern))
      )
    }
  }

  test("subquery in transpose") {
    withView("t1") {
      val t1 = table1()

      checkError(
        intercept[AnalysisException] {
          t1.transpose(t1.select(max("c1")).scalar()).collect()
        },
        "TRANSPOSE_INVALID_INDEX_COLUMN",
        parameters = Map("reason" -> "Index column must be an atomic attribute")
      )
    }
  }

  test("subquery in withColumns") {
    withView("t1") {
      val t1 = table1()

      checkAnswer(
        t1.withColumn(
          "scalar",
          spark
            .range(1)
            .select($"c1".outer() + $"c2".outer())
            .scalar()),
        t1.select($"*", ($"c1" + $"c2").as("scalar")))

      checkAnswer(
        t1.withColumn(
          "scalar",
          spark
            .range(1)
            .withColumn("c1", $"c1".outer())
            .select($"c1" + $"c2".outer())
            .scalar()),
        t1.select($"*", ($"c1" + $"c2").as("scalar")))

      checkAnswer(
        t1.withColumn(
          "scalar",
          spark
            .range(1)
            .select($"c1".outer().as("c1"))
            .withColumn("c2", $"c2".outer())
            .select($"c1" + $"c2")
            .scalar()),
        t1.select($"*", ($"c1" + $"c2").as("scalar")))
    }
  }

  test("subquery in withColumnsRenamed") {
    withView("t1") {
      val t1 = table1()

      checkAnswer(
        t1.withColumn(
          "scalar",
          spark
            .range(1)
            .select($"c1".outer().as("c1"), $"c2".outer().as("c2"))
            .withColumnsRenamed(Map("c1" -> "x", "c2" -> "y"))
            .select($"x" + $"y")
            .scalar()),
        t1.select($"*", ($"c1".as("x") + $"c2".as("y")).as("scalar")))
    }
  }

  test("subquery in drop") {
    withView("t1") {
      val t1 = table1()

      checkAnswer(t1.drop(spark.range(1).select(lit("c1")).scalar()), t1)
    }
  }

  test("subquery in repartition") {
    withView("t1") {
      val t1 = table1()

      checkAnswer(t1.repartition(spark.range(1).select(lit(1)).scalar()), t1)
    }
  }

  test("SPARK-51322: streaming subquery expression is not allowed") {
    val rateSource = spark.readStream
      .format("rate")
      .option("rowsPerSecond", "10")
      .option("useManualClock", "true")
      .load()
    val df1 = rateSource.select($"value").limit(1)
    checkError(
      intercept[AnalysisException](spark.range(5).select(df1.scalar()).collect()),
      condition = "INVALID_SUBQUERY_EXPRESSION.STREAMING_QUERY"
    )
    checkError(
      intercept[AnalysisException](spark.range(5).where(rateSource.exists()).collect()),
      condition = "INVALID_SUBQUERY_EXPRESSION.STREAMING_QUERY"
    )

    // Correlated subquery expression
    val df2 = rateSource.where($"value" === $"id".outer())
    checkError(
      intercept[AnalysisException](spark.range(5).where(df2.exists()).collect()),
      condition = "INVALID_SUBQUERY_EXPRESSION.STREAMING_QUERY"
    )
  }
}
