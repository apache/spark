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

import java.time.{Duration, LocalDateTime, LocalTime, Period}
import java.util.Locale

import scala.collection.mutable.ArrayBuffer
import scala.util.Random

import org.apache.datasketches.memory.Memory
import org.apache.datasketches.tuple.{Sketches => TupleSketches}
import org.apache.datasketches.tuple.adouble.{DoubleSummary, DoubleSummaryDeserializer}
import org.apache.datasketches.tuple.aninteger.{IntegerSummary, IntegerSummaryDeserializer}
import org.scalacheck.Gen
import org.scalatest.matchers.must.Matchers.the
import org.scalatestplus.scalacheck.ScalaCheckDrivenPropertyChecks

import org.apache.spark.{SparkArithmeticException, SparkRuntimeException}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Cast, Expression, OuterReference, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Complete, Final, KllSketchTestUtils, Partial}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Expand, Filter, Sort}
import org.apache.spark.sql.catalyst.util.AUTO_GENERATED_ALIAS
import org.apache.spark.sql.errors.DataTypeErrors.toSQLId
import org.apache.spark.sql.execution.{FileSourceScanExec, RangeExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec, ObjectHashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.test.SQLTestData.DecimalData
import org.apache.spark.sql.types._
import org.apache.spark.sql.types.DayTimeIntervalType.{DAY, HOUR, MINUTE, SECOND}
import org.apache.spark.sql.types.YearMonthIntervalType.{MONTH, YEAR}
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.unsafe.types.CalendarInterval

case class Fact(date: Int, hour: Int, minute: Int, room_name: String, temp: Double)

@SlowSQLTest
class DataFrameAggregateSuite extends SharedSparkSession
  with AdaptiveSparkPlanHelper
  with ScalaCheckDrivenPropertyChecks {
  import testImplicits._

  val absTol = 1e-8

  test("groupBy") {
    checkAnswer(
      testData2.groupBy("a").agg(sum($"b")),
      Seq(Row(1, 3), Row(2, 3), Row(3, 3))
    )
    checkAnswer(
      testData2.groupBy("a").agg(sum($"b").as("totB")).agg(sum($"totB")),
      Row(9)
    )
    checkAnswer(
      testData2.groupBy("a").agg(count("*")),
      Row(1, 2) :: Row(2, 2) :: Row(3, 2) :: Nil
    )
    checkAnswer(
      testData2.groupBy("a").agg(Map("*" -> "count")),
      Row(1, 2) :: Row(2, 2) :: Row(3, 2) :: Nil
    )
    checkAnswer(
      testData2.groupBy("a").agg(Map("b" -> "sum")),
      Row(1, 3) :: Row(2, 3) :: Row(3, 3) :: Nil
    )

    val df1 = Seq(("a", 1, 0, "b"), ("b", 2, 4, "c"), ("a", 2, 3, "d"))
      .toDF("key", "value1", "value2", "rest")

    checkAnswer(
      df1.groupBy("key").min(),
      df1.groupBy("key").min("value1", "value2").collect()
    )
    checkAnswer(
      df1.groupBy("key").min("value2"),
      Seq(Row("a", 0), Row("b", 4))
    )

    checkAnswer(
      decimalData.groupBy("a").agg(sum("b")),
      Seq(Row(new java.math.BigDecimal(1), new java.math.BigDecimal(3)),
        Row(new java.math.BigDecimal(2), new java.math.BigDecimal(3)),
        Row(new java.math.BigDecimal(3), new java.math.BigDecimal(3)))
    )

    val decimalDataWithNulls = spark.sparkContext.parallelize(
      DecimalData(1, 1) ::
      DecimalData(1, null) ::
      DecimalData(2, 1) ::
      DecimalData(2, null) ::
      DecimalData(3, 1) ::
      DecimalData(3, 2) ::
      DecimalData(null, 2) :: Nil).toDF()
    checkAnswer(
      decimalDataWithNulls.groupBy("a").agg(sum("b")),
      Seq(Row(new java.math.BigDecimal(1), new java.math.BigDecimal(1)),
        Row(new java.math.BigDecimal(2), new java.math.BigDecimal(1)),
        Row(new java.math.BigDecimal(3), new java.math.BigDecimal(3)),
        Row(null, new java.math.BigDecimal(2)))
    )
  }

  test("SPARK-17124 agg should be ordering preserving") {
    val df = spark.range(2)
    val ret = df.groupBy("id").agg("id" -> "sum", "id" -> "count", "id" -> "min")
    assert(ret.schema.map(_.name) == Seq("id", "sum(id)", "count(id)", "min(id)"))
    checkAnswer(
      ret,
      Row(0, 0, 1, 0) :: Row(1, 1, 1, 1) :: Nil
    )
  }

  test("SPARK-18952: regexes fail codegen when used as keys due to bad forward-slash escapes") {
    val df = Seq(("some[thing]", "random-string")).toDF("key", "val")

    checkAnswer(
      df.groupBy(regexp_extract($"key", "([a-z]+)\\[", 1)).count(),
      Row("some", 1) :: Nil
    )
  }

  test("cube()/rollup() with no grouping columns return one grand-total row over empty input") {
    // With no grouping columns, cube()/rollup() lower to a global aggregate (the grand total),
    // which returns one row even over empty input -- like an aggregation with no GROUP BY clause.
    // This is the DataFrame-API surface for the empty CUBE/ROLLUP case (not expressible in SQL).
    checkAnswer(spark.range(0).cube().count(), Row(0L))
    checkAnswer(spark.range(0).rollup().count(), Row(0L))
    // Non-empty input still collapses to the single grand-total row.
    checkAnswer(spark.range(3).cube().count(), Row(3L))
    checkAnswer(spark.range(3).rollup().count(), Row(3L))
  }

  test("GH-61334: mixed grouping sets preserve each grand total on empty input") {
    withSQLConf(
        SQLConf.LOWER_EMPTY_GROUPING_SET_TO_GLOBAL_AGGREGATE.key -> "true",
        SQLConf.LEGACY_INTEGER_GROUPING_ID.key -> "false") {
      checkAnswer(sql(
        "SELECT a, sum(x) FROM (SELECT 1 a, 2 x) t WHERE 1=0 GROUP BY ROLLUP(a)"),
        Row(null, null))
      checkAnswer(sql(
        "SELECT id, count(*) FROM range(10) WHERE id < 0 GROUP BY ROLLUP(id)"),
        Row(null, 0L))
      checkAnswer(sql(
        "SELECT id, count(*) FROM range(0) GROUP BY ROLLUP(id) HAVING grouping_id() = 1"),
        Row(null, 0L))
      checkAnswer(sql("SELECT id FROM range(0) GROUP BY ROLLUP(id) LIMIT 1"), Row(null))
      checkAnswer(sql(
        "SELECT count(*) FROM (SELECT id, id + 1 AS x FROM range(0)) GROUP BY ROLLUP(id)"),
        Row(0L))
      for {
        predicate <- Seq("false", "id < 0")
        grouping <- Seq("ROLLUP(id)", "CUBE(id)", "GROUPING SETS ((id), ())")
      } {
        checkAnswer(sql(
          s"""SELECT id, grouping_id(), sum(id), count(*), count(DISTINCT id),
             | count(*) FILTER (WHERE id > 0) FROM range(10)
             | WHERE $predicate GROUP BY $grouping""".stripMargin),
          Row(null, 1L, null, 0L, 0L, 0L))
      }
      checkAnswer(sql("SELECT count(*) FROM range(0) GROUP BY GROUPING SETS ((id), (), ())"),
        Seq(Row(0L), Row(0L)))
      checkAnswer(sql(
        """SELECT a, grouping_id(), count(*), sum(x) FROM VALUES
          | (CAST(NULL AS INT), 1), (2, 3) AS t(a, x) GROUP BY ROLLUP(a)""".stripMargin),
        Seq(Row(null, 0L, 1L, 1L), Row(2, 0L, 1L, 3L), Row(null, 1L, 2L, 4L)))
    }
  }

  test("GH-61334: seed grand totals after distinct aggregation without rescanning input") {
    withSQLConf(
        SQLConf.LOWER_EMPTY_GROUPING_SET_TO_GLOBAL_AGGREGATE.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      for (extra <- Seq("sum(id)", "sum(DISTINCT id)", "sum(DISTINCT id) FILTER (WHERE id > 0)")) {
        val df = sql(
          s"""SELECT k, count(DISTINCT k), $extra
             |FROM (SELECT id, id % 2 AS k FROM range(0, 4, 1, 2))
             |GROUP BY ROLLUP(k)""".stripMargin)
        checkAnswer(df, Seq(Row(0L, 1L, 2L), Row(1L, 1L, 4L), Row(null, 2L, 6L)))
        assert(collect(df.queryExecution.executedPlan) { case r: RangeExec => r }.size == 1)
      }
    }
  }

  test("GH-61334: empty distinct groups retain aggregate defaults and duplicate positions") {
    withSQLConf(SQLConf.LOWER_EMPTY_GROUPING_SET_TO_GLOBAL_AGGREGATE.key -> "true") {
      for (predicate <- Seq("false", "id < 0")) {
        checkAnswer(sql(
          s"""SELECT count(DISTINCT id), sum(DISTINCT id % 2), count(*),
             | count(DISTINCT 1) FILTER (WHERE id > 0)
             |FROM range(10) WHERE $predicate GROUP BY GROUPING SETS ((id), (), ())""".stripMargin),
          Seq.fill(2)(Row(0L, null, 0L, 0L)))
      }
    }
  }

  test("GH-61334: preserve mandatory groups when bypassing partial aggregation") {
    withSQLConf(
        SQLConf.LOWER_EMPTY_GROUPING_SET_TO_GLOBAL_AGGREGATE.key -> "true",
        SQLConf.BYPASS_PARTIAL_AGGREGATION.key -> "true") {
      checkAnswer(sql("SELECT count(*) FROM range(0) GROUP BY ROLLUP(id)"), Row(0L))
      checkAnswer(sql("SELECT id FROM range(0) GROUP BY ROLLUP(id) HAVING grouping_id() = 0"),
        Seq.empty)
    }
  }

  test("rollup") {
    checkAnswer(
      courseSales.rollup("course", "year").sum("earnings"),
      Row("Java", 2012, 20000.0) ::
        Row("Java", 2013, 30000.0) ::
        Row("Java", null, 50000.0) ::
        Row("dotNET", 2012, 15000.0) ::
        Row("dotNET", 2013, 48000.0) ::
        Row("dotNET", null, 63000.0) ::
        Row(null, null, 113000.0) :: Nil
    )
  }

  test("cube") {
    checkAnswer(
      courseSales.cube("course", "year").sum("earnings"),
      Row("Java", 2012, 20000.0) ::
        Row("Java", 2013, 30000.0) ::
        Row("Java", null, 50000.0) ::
        Row("dotNET", 2012, 15000.0) ::
        Row("dotNET", 2013, 48000.0) ::
        Row("dotNET", null, 63000.0) ::
        Row(null, 2012, 35000.0) ::
        Row(null, 2013, 78000.0) ::
        Row(null, null, 113000.0) :: Nil
    )

    val df0 = spark.sparkContext.parallelize(Seq(
      Fact(20151123, 18, 35, "room1", 18.6),
      Fact(20151123, 18, 35, "room2", 22.4),
      Fact(20151123, 18, 36, "room1", 17.4),
      Fact(20151123, 18, 36, "room2", 25.6))).toDF()

    val cube0 = df0.cube("date", "hour", "minute", "room_name").agg(Map("temp" -> "avg"))
    assert(cube0.where("date IS NULL").count() > 0)
  }

  test("SPARK-45929 support grouping set operation in dataframe api") {
    checkAnswer(
      courseSales
        .groupingSets(
          Seq(Seq(Column("course"), Column("year")), Seq()),
          Column("course"),
          Column("year"))
        .agg(sum(Column("earnings")), grouping_id()),
      Row("Java", 2012, 20000.0, 0) ::
        Row("Java", 2013, 30000.0, 0) ::
        Row("dotNET", 2012, 15000.0, 0) ::
        Row("dotNET", 2013, 48000.0, 0) ::
        Row(null, null, 113000.0, 3) :: Nil)
  }

  test("SPARK-62094: grouping sets of a struct made nullable by an outer join") {
    val left = Seq((1, 10), (2, 20)).toDF("a", "x")
    val right = Seq(2).toDF("b")
    // The field of `struct(right("b"))` is resolved as non-nullable, and becomes nullable after
    // resolution
    checkAnswer(
      left.join(right, left("a") === right("b"), "left_outer")
        .groupingSets(Seq(Seq(struct(right("b")))), struct(right("b")))
        .count()
        .toDF("s", "count")
        .select($"s.b", $"count"),
      Row(null, 1) :: Row(2, 1) :: Nil)
  }

  test("grouping and grouping_id") {
    checkAnswer(
      courseSales.cube("course", "year")
        .agg(grouping("course"), grouping("year"), grouping_id("course", "year")),
      Row("Java", 2012, 0, 0, 0) ::
        Row("Java", 2013, 0, 0, 0) ::
        Row("Java", null, 0, 1, 1) ::
        Row("dotNET", 2012, 0, 0, 0) ::
        Row("dotNET", 2013, 0, 0, 0) ::
        Row("dotNET", null, 0, 1, 1) ::
        Row(null, 2012, 1, 0, 2) ::
        Row(null, 2013, 1, 0, 2) ::
        Row(null, null, 1, 1, 3) :: Nil
    )

    // use column reference in `grouping_id` instead of column name
    checkAnswer(
      courseSales.cube("course", "year")
        .agg(grouping_id(courseSales("course"), courseSales("year"))),
      Row("Java", 2012, 0) ::
        Row("Java", 2013, 0) ::
        Row("Java", null, 1) ::
        Row("dotNET", 2012, 0) ::
        Row("dotNET", 2013, 0) ::
        Row("dotNET", null, 1) ::
        Row(null, 2012, 2) ::
        Row(null, 2013, 2) ::
        Row(null, null, 3) :: Nil
    )

    intercept[AnalysisException] {
      courseSales.agg(grouping("course")).explain()
    }

    intercept[AnalysisException] {
      courseSales.agg(grouping_id("course")).explain()
    }
  }

  test("grouping/grouping_id inside window function") {
    checkAnswer(
      courseSales.cube("course", "year")
        .agg(sum("earnings"),
          grouping_id("course", "year"),
          rank().over(Window.partitionBy(grouping_id("course", "year")).orderBy(sum("earnings")))),
      Row("Java", 2012, 20000.0, 0, 2) ::
        Row("Java", 2013, 30000.0, 0, 3) ::
        Row("Java", null, 50000.0, 1, 1) ::
        Row("dotNET", 2012, 15000.0, 0, 1) ::
        Row("dotNET", 2013, 48000.0, 0, 4) ::
        Row("dotNET", null, 63000.0, 1, 2) ::
        Row(null, 2012, 35000.0, 2, 1) ::
        Row(null, 2013, 78000.0, 2, 2) ::
        Row(null, null, 113000.0, 3, 1) :: Nil
    )
  }

  test("SPARK-21980: References in grouping functions should be indexed with semanticEquals") {
    checkAnswer(
      courseSales.cube("course", "year")
        .agg(grouping("CouRse"), grouping("year")),
      Row("Java", 2012, 0, 0) ::
        Row("Java", 2013, 0, 0) ::
        Row("Java", null, 0, 1) ::
        Row("dotNET", 2012, 0, 0) ::
        Row("dotNET", 2013, 0, 0) ::
        Row("dotNET", null, 0, 1) ::
        Row(null, 2012, 1, 0) ::
        Row(null, 2013, 1, 0) ::
        Row(null, null, 1, 1) :: Nil
    )
  }

  test("rollup overlapping columns") {
    checkAnswer(
      testData2.rollup($"a" + $"b" as "foo", $"b" as "bar").agg(sum($"a" - $"b") as "foo"),
      Row(2, 1, 0) :: Row(3, 2, -1) :: Row(3, 1, 1) :: Row(4, 2, 0) :: Row(4, 1, 2) :: Row(5, 2, 1)
        :: Row(2, null, 0) :: Row(3, null, 0) :: Row(4, null, 2) :: Row(5, null, 1)
        :: Row(null, null, 3) :: Nil
    )

    checkAnswer(
      testData2.rollup("a", "b").agg(sum("b")),
      Row(1, 1, 1) :: Row(1, 2, 2) :: Row(2, 1, 1) :: Row(2, 2, 2) :: Row(3, 1, 1) :: Row(3, 2, 2)
        :: Row(1, null, 3) :: Row(2, null, 3) :: Row(3, null, 3)
        :: Row(null, null, 9) :: Nil
    )
  }

  test("GROUPING SETS, CUBE and ROLLUP reject non-deterministic expressions") {
    Seq(
      ("CUBE(rand())", "rand()", "\"rand()\""),
      ("ROLLUP(a, rand())", "rand()", "\"rand()\""),
      ("GROUPING SETS ((a + rand()), (b))", "a + rand()", "\"(a + rand())\"")
    ).foreach { case (groupBy, fragment, sqlExprs) =>
      val query = s"SELECT count(*) FROM VALUES (1, 2) AS t(a, b) GROUP BY $groupBy"
      val start = query.indexOf(fragment)
      checkError(
        exception = intercept[AnalysisException] {
          sql(query).collect()
        },
        condition = "INVALID_NON_DETERMINISTIC_EXPRESSIONS",
        sqlState = Some("42K0E"),
        parameters = Map("sqlExprs" -> sqlExprs),
        queryContext = Array(ExpectedContext(fragment, start, start + fragment.length - 1)))
    }
  }

  test("approx_count_distinct requires a DOUBLE literal as relativeSD") {
    Seq("1" -> "\"1\"", "b" -> "\"b\"", "'0.05'" -> "\"0.05\"").foreach {
      case (relativeSD, invalidValue) =>
        val query = s"SELECT approx_count_distinct(a, $relativeSD) FROM VALUES (1, 2) AS t(a, b)"
        val fragment = s"approx_count_distinct(a, $relativeSD)"
        checkError(
          exception = intercept[AnalysisException] {
            sql(query).collect()
          },
          condition = "INVALID_PARAMETER_VALUE.DOUBLE",
          sqlState = Some("22023"),
          parameters = Map(
            "parameter" -> "`relativeSD`",
            "functionName" -> "`approx_count_distinct`",
            "invalidValue" -> invalidValue),
          queryContext = Array(ExpectedContext(fragment, 7, 6 + fragment.length)))
    }
  }

  test("cube overlapping columns") {
    checkAnswer(
      testData2.cube($"a" + $"b", $"b").agg(sum($"a" - $"b")),
      Row(2, 1, 0) :: Row(3, 2, -1) :: Row(3, 1, 1) :: Row(4, 2, 0) :: Row(4, 1, 2) :: Row(5, 2, 1)
        :: Row(2, null, 0) :: Row(3, null, 0) :: Row(4, null, 2) :: Row(5, null, 1)
        :: Row(null, 1, 3) :: Row(null, 2, 0)
        :: Row(null, null, 3) :: Nil
    )

    checkAnswer(
      testData2.cube("a", "b").agg(sum("b")),
      Row(1, 1, 1) :: Row(1, 2, 2) :: Row(2, 1, 1) :: Row(2, 2, 2) :: Row(3, 1, 1) :: Row(3, 2, 2)
        :: Row(1, null, 3) :: Row(2, null, 3) :: Row(3, null, 3)
        :: Row(null, 1, 3) :: Row(null, 2, 6)
        :: Row(null, null, 9) :: Nil
    )
  }

  test("spark.sql.retainGroupColumns config") {
    checkAnswer(
      testData2.groupBy("a").agg(sum($"b")),
      Seq(Row(1, 3), Row(2, 3), Row(3, 3))
    )

    spark.conf.set(SQLConf.DATAFRAME_RETAIN_GROUP_COLUMNS.key, false)
    checkAnswer(
      testData2.groupBy("a").agg(sum($"b")),
      Seq(Row(3), Row(3), Row(3))
    )
    spark.conf.set(SQLConf.DATAFRAME_RETAIN_GROUP_COLUMNS.key, true)
  }

  test("agg without groups") {
    checkAnswer(
      testData2.agg(sum($"b")),
      Row(9)
    )
  }

  test("agg without groups and functions") {
    checkAnswer(
      testData2.agg(lit(1)),
      Row(1)
    )
  }

  test("average") {
    checkAnswer(
      testData2.agg(avg($"a"), mean($"a")),
      Row(2.0, 2.0))

    checkAnswer(
      testData2.agg(avg($"a"), sumDistinct($"a")), // non-partial and test deprecated version
      Row(2.0, 6.0) :: Nil)

    checkAnswer(
      decimalData.agg(avg($"a")),
      Row(new java.math.BigDecimal(2)))

    checkAnswer(
      decimalData.agg(avg($"a"), sum_distinct($"a")), // non-partial
      Row(new java.math.BigDecimal(2), new java.math.BigDecimal(6)) :: Nil)

    checkAnswer(
      decimalData.agg(avg($"a" cast DecimalType(10, 2))),
      Row(new java.math.BigDecimal(2)))
    // non-partial
    checkAnswer(
      decimalData.agg(
        avg($"a" cast DecimalType(10, 2)), sum_distinct($"a" cast DecimalType(10, 2))),
      Row(new java.math.BigDecimal(2), new java.math.BigDecimal(6)) :: Nil)

    checkAnswer(
      emptyTestData.agg(avg($"key" cast DecimalType(10, 0))),
      Row(null))
  }

  test("null average") {
    checkAnswer(
      testData3.agg(avg($"b")),
      Row(2.0))

    checkAnswer(
      testData3.agg(avg($"b"), count_distinct($"b")),
      Row(2.0, 1))

    checkAnswer(
      testData3.agg(avg($"b"), sum_distinct($"b")), // non-partial
      Row(2.0, 2.0))
  }

  test("zero average") {
    val emptyTableData = Seq.empty[(Int, Int)].toDF("a", "b")
    checkAnswer(
      emptyTableData.agg(avg($"a")),
      Row(null))

    checkAnswer(
      emptyTableData.agg(avg($"a"), sum_distinct($"b")), // non-partial
      Row(null, null))
  }

  test("count") {
    assert(testData2.count() === testData2.rdd.map(_ => 1).count())

    checkAnswer(
      testData2.agg(count($"a"), sum_distinct($"a")), // non-partial
      Row(6, 6.0))
  }

  test("null count") {
    checkAnswer(
      testData3.groupBy($"a").agg(count($"b")),
      Seq(Row(1, 0), Row(2, 1))
    )

    checkAnswer(
      testData3.groupBy($"a").agg(count($"a" + $"b")),
      Seq(Row(1, 0), Row(2, 1))
    )

    checkAnswer(
      testData3.agg(
        count($"a"), count($"b"), count(lit(1)), count_distinct($"a"), count_distinct($"b")),
      Row(2, 1, 2, 2, 1)
    )

    checkAnswer(
      testData3.agg(count($"b"), count_distinct($"b"), sum_distinct($"b")), // non-partial
      Row(1, 1, 2)
    )
  }

  test("multiple column distinct count") {
    val df1 = Seq(
      ("a", "b", "c"),
      ("a", "b", "c"),
      ("a", "b", "d"),
      ("x", "y", "z"),
      ("x", "q", null.asInstanceOf[String]))
      .toDF("key1", "key2", "key3")

    checkAnswer(
      df1.agg(count_distinct($"key1", $"key2")),
      Row(3)
    )

    checkAnswer(
      df1.agg(count_distinct($"key1", $"key2", $"key3")),
      Row(3)
    )

    checkAnswer(
      df1.groupBy($"key1").agg(count_distinct($"key2", $"key3")),
      Seq(Row("a", 2), Row("x", 1))
    )
  }

  test("zero count") {
    val emptyTableData = Seq.empty[(Int, Int)].toDF("a", "b")
    checkAnswer(
      emptyTableData.agg(count($"a"), sum_distinct($"a")), // non-partial
      Row(0, null))
  }

  test("stddev") {
    val testData2ADev = math.sqrt(4.0 / 5.0)
    checkAnswer(
      testData2.agg(stddev($"a"), stddev_pop($"a"), stddev_samp($"a")),
      Row(testData2ADev, math.sqrt(4 / 6.0), testData2ADev))
    checkAnswer(
      testData2.agg(stddev("a"), stddev_pop("a"), stddev_samp("a")),
      Row(testData2ADev, math.sqrt(4 / 6.0), testData2ADev))
  }

  test("zero stddev") {
    val emptyTableData = Seq.empty[(Int, Int)].toDF("a", "b")
    checkAnswer(
    emptyTableData.agg(stddev($"a"), stddev_pop($"a"), stddev_samp($"a")),
    Row(null, null, null))
  }

  test("zero sum") {
    val emptyTableData = Seq.empty[(Int, Int)].toDF("a", "b")
    checkAnswer(
      emptyTableData.agg(sum($"a")),
      Row(null))
  }

  test("zero sum distinct") {
    val emptyTableData = Seq.empty[(Int, Int)].toDF("a", "b")
    checkAnswer(
      emptyTableData.agg(sum_distinct($"a")),
      Row(null))
  }

  test("moments") {

    val sparkVariance = testData2.agg(variance($"a"))
    checkAggregatesWithTol(sparkVariance, Row(4.0 / 5.0), absTol)

    val sparkVariancePop = testData2.agg(var_pop($"a"))
    checkAggregatesWithTol(sparkVariancePop, Row(4.0 / 6.0), absTol)

    val sparkVarianceSamp = testData2.agg(var_samp($"a"))
    checkAggregatesWithTol(sparkVarianceSamp, Row(4.0 / 5.0), absTol)

    val sparkSkewness = testData2.agg(skewness($"a"))
    checkAggregatesWithTol(sparkSkewness, Row(0.0), absTol)

    val sparkKurtosis = testData2.agg(kurtosis($"a"))
    checkAggregatesWithTol(sparkKurtosis, Row(-1.5), absTol)
  }

  test("linear regression") {
    checkAnswer(testData2.agg(regr_avgx($"a", $"b")), testData2.selectExpr("regr_avgx(a, b)"))
    checkAnswer(testData2.agg(regr_avgy($"a", $"b")), testData2.selectExpr("regr_avgy(a, b)"))
    checkAnswer(testData2.agg(regr_count($"a", $"b")), testData2.selectExpr("regr_count(a, b)"))
    checkAnswer(
      testData2.agg(regr_intercept($"a", $"b")), testData2.selectExpr("regr_intercept(a, b)"))
    checkAnswer(testData2.agg(regr_r2($"a", $"b")), testData2.selectExpr("regr_r2(a, b)"))
    checkAnswer(testData2.agg(regr_slope($"a", $"b")), testData2.selectExpr("regr_slope(a, b)"))
    checkAnswer(testData2.agg(regr_sxx($"a", $"b")), testData2.selectExpr("regr_sxx(a, b)"))
    checkAnswer(testData2.agg(regr_sxy($"a", $"b")), testData2.selectExpr("regr_sxy(a, b)"))
    checkAnswer(testData2.agg(regr_syy($"a", $"b")), testData2.selectExpr("regr_syy(a, b)"))
  }

  test("every | bool_and | some | any | bool_or") {
    checkAnswer(complexData.agg(every($"b")), complexData.selectExpr("every(b)"))
    checkAnswer(complexData.agg(bool_and($"b")), complexData.selectExpr("bool_and(b)"))
    checkAnswer(complexData.agg(some($"b")), complexData.selectExpr("some(b)"))
    checkAnswer(complexData.agg(any($"b")), complexData.selectExpr("any(b)"))
    checkAnswer(complexData.agg(bool_or($"b")), complexData.selectExpr("bool_or(b)"))
  }

  test("bit aggregate") {
    checkAnswer(testData2.agg(bit_and($"b")), testData2.selectExpr("bit_and(b)"))
    checkAnswer(testData2.agg(bit_or($"b")), testData2.selectExpr("bit_or(b)"))
    checkAnswer(testData2.agg(bit_xor($"b")), testData2.selectExpr("bit_xor(b)"))
  }

  test("zero moments") {
    withSQLConf(SQLConf.LEGACY_STATISTICAL_AGGREGATE.key -> "true") {
      val input = Seq((1, 2)).toDF("a", "b")
      checkAnswer(
        input.agg(stddev($"a"), stddev_samp($"a"), stddev_pop($"a"), variance($"a"),
          var_samp($"a"), var_pop($"a"), skewness($"a"), kurtosis($"a")),
        Row(Double.NaN, Double.NaN, 0.0, Double.NaN, Double.NaN, 0.0,
          Double.NaN, Double.NaN))

      checkAnswer(
        input.agg(
          expr("stddev(a)"),
          expr("stddev_samp(a)"),
          expr("stddev_pop(a)"),
          expr("variance(a)"),
          expr("var_samp(a)"),
          expr("var_pop(a)"),
          expr("skewness(a)"),
          expr("kurtosis(a)")),
        Row(Double.NaN, Double.NaN, 0.0, Double.NaN, Double.NaN, 0.0,
          Double.NaN, Double.NaN))
    }
  }

  test("SPARK-13860: zero moments LEGACY_STATISTICAL_AGGREGATE off") {
    withSQLConf(SQLConf.LEGACY_STATISTICAL_AGGREGATE.key -> "false") {
      val input = Seq((1, 2)).toDF("a", "b")
      checkAnswer(
        input.agg(stddev($"a"), stddev_samp($"a"), stddev_pop($"a"), variance($"a"),
          var_samp($"a"), var_pop($"a"), skewness($"a"), kurtosis($"a")),
        Row(null, null, 0.0, null, null, 0.0,
          null, null))

      checkAnswer(
        input.agg(
          expr("stddev(a)"),
          expr("stddev_samp(a)"),
          expr("stddev_pop(a)"),
          expr("variance(a)"),
          expr("var_samp(a)"),
          expr("var_pop(a)"),
          expr("skewness(a)"),
          expr("kurtosis(a)")),
        Row(null, null, 0.0, null, null, 0.0,
          null, null))
    }
  }

  testWithWholeStageCodegenOnAndOff("SPARK-58213: corr returns NULL for zero variance") { _ =>
    val input = Seq(
      ("both-constant", Some(1.0), Some(1.0)),
      ("both-constant", Some(1.0), Some(1.0)),
      ("empty", None, None),
      ("normal", Some(1.0), Some(1.0)),
      ("normal", Some(2.0), Some(2.0)),
      ("normal", Some(3.0), Some(3.0)),
      ("partial-null", None, Some(0.0)),
      ("partial-null", Some(1.0), Some(1.0)),
      ("partial-null", Some(2.0), None),
      ("partial-null", Some(3.0), Some(3.0)),
      ("single", Some(1.0), Some(2.0)),
      ("x-constant", Some(1.0), Some(1.0)),
      ("x-constant", Some(1.0), Some(2.0)),
      ("x-constant", Some(1.0), Some(3.0)),
      ("y-constant", Some(1.0), Some(1.0)),
      ("y-constant", Some(2.0), Some(1.0)),
      ("y-constant", Some(3.0), Some(1.0)),
      ("zero-correlation", Some(0.0), Some(1.0)),
      ("zero-correlation", Some(1.0), Some(-2.0)),
      ("zero-correlation", Some(2.0), Some(1.0))).toDF("case", "x", "y")

    Seq(true, false).foreach { ansiEnabled =>
      Seq(true, false).foreach { legacyStatisticalAggregate =>
        withSQLConf(
            SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
            SQLConf.LEGACY_STATISTICAL_AGGREGATE.key ->
              legacyStatisticalAggregate.toString) {
          val singleRow = if (legacyStatisticalAggregate) {
            Row("single", Double.NaN)
          } else {
            Row("single", null)
          }
          checkAnswer(
            input.groupBy($"case").agg(corr($"x", $"y")).orderBy($"case"),
            Seq(
              Row("both-constant", null),
              Row("empty", null),
              Row("normal", 1.0),
              Row("partial-null", 1.0),
              singleRow,
              Row("x-constant", null),
              Row("y-constant", null),
              Row("zero-correlation", 0.0)))
        }
      }
    }
  }

  test("null moments") {
    val emptyTableData = Seq.empty[(Int, Int)].toDF("a", "b")
    checkAnswer(emptyTableData.agg(
      variance($"a"), var_samp($"a"), var_pop($"a"), skewness($"a"), kurtosis($"a")),
      Row(null, null, null, null, null))

    checkAnswer(
      emptyTableData.agg(
        expr("variance(a)"),
        expr("var_samp(a)"),
        expr("var_pop(a)"),
        expr("skewness(a)"),
        expr("kurtosis(a)")),
      Row(null, null, null, null, null))
  }

  test("SPARK-58291: empty-buffer merge must not overflow to NaN for statistical aggregates") {
    // A single-partition group with two equal, very large finite values has zero variance, so
    // var_pop / covar_pop / regr_sxy must be 0.0. Previously, when adjacent Partial/Final
    // aggregates were NOT combined (the old default), the Final merge of the non-empty Partial
    // buffer into the empty Final buffer computed `delta * deltaN * n1 * n2` where `n1 == 0`;
    // `delta * deltaN` overflowed to Infinity and `Infinity * 0 = NaN`, corrupting the moments.
    // CombineAdjacentAggregation (Complete mode) sidesteps the merge and returned 0.0, so the two
    // configurations disagreed. The merge fix makes both paths return 0.0.
    // This must hold with and without AQE, and with combining on and off.
    Seq(true, false).foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        val df = Seq(1e155, 1e155).toDF("a").repartition(1)
        Seq(true, false).foreach { combine =>
          withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> combine.toString) {
            checkAnswer(
              df.selectExpr("var_pop(a)", "covar_pop(a, a)", "regr_sxy(a, a)"),
              Row(0.0, 0.0, 0.0))
          }
        }
      }
    }
  }

  test("SPARK-58291: empty-buffer merge must not overflow to NaN for Pearson correlation") {
    // Two finite points are perfectly linearly correlated, so corr / regr_r2 are finite. The
    // Pearson merge computes `dx * dxN * n1 * n2` (and the dy variant) for xMk / yMk. When one
    // side is an empty buffer (n1 == 0 or n2 == 0) and the other has a large average, `dx * dxN`
    // overflows to Infinity before being multiplied by the zero count, and `Infinity * 0 = NaN`
    // corrupts the merged moments. The old default (no combining) hit this Final-merge path and
    // returned NaN, while CombineAdjacentAggregation (Complete mode) sidestepped the merge, so the
    // two configurations disagreed. The merge fix makes both paths return the same finite result.
    // This must hold with and without AQE, and with combining on and off.
    val data = Seq((1.0e155, 1.0e-150), (1.000000000000001e155, 2.0e-150))
    Seq(true, false).foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        val df = data.toDF("x", "y").repartition(1)
        // Reference result from the combined (Complete-mode) path, which never runs the merge.
        val expected = withSQLConf(
            SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
          df.selectExpr("corr(x, y)", "regr_r2(y, x)").collect()
        }
        expected.head.toSeq.foreach { v =>
          assert(!v.asInstanceOf[Double].isNaN, "corr / regr_r2 must be finite, not NaN")
        }
        Seq(true, false).foreach { combine =>
          withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> combine.toString) {
            checkAnswer(df.selectExpr("corr(x, y)", "regr_r2(y, x)"), expected.toSeq)
          }
        }
      }
    }
  }

  test("collect functions") {
    val df = Seq((1, 2), (2, 2), (3, 4)).toDF("a", "b")
    checkAnswer(
      df.select(collect_list($"a"), collect_list($"b")),
      Seq(Row(Seq(1, 2, 3), Seq(2, 2, 4)))
    )
    checkAnswer(
      df.select(collect_set($"a"), collect_set($"b")),
      Seq(Row(Seq(1, 2, 3), Seq(2, 4)))
    )

    checkDataset(
      df.select(collect_set($"a").as("aSet")).as[Set[Int]],
      Set(1, 2, 3))
    checkDataset(
      df.select(collect_set($"b").as("bSet")).as[Set[Int]],
      Set(2, 4))
    checkDataset(
      df.select(collect_set($"a"), collect_set($"b")).as[(Set[Int], Set[Int])],
      Seq(Set(1, 2, 3) -> Set(2, 4)): _*)
  }

  test("array_agg function") {
    val df = Seq((1, 2), (2, 2), (3, 4)).toDF("a", "b")
    checkAnswer(
      df.selectExpr("array_agg(a)", "array_agg(b)"),
      Seq(Row(Seq(1, 2, 3), Seq(2, 2, 4)))
    )
    checkAnswer(
      df.select(array_agg($"a"), array_agg($"b")),
      Seq(Row(Seq(1, 2, 3), Seq(2, 2, 4)))
    )
  }

  test("collect_union function") {
    // Distinct union of array elements across rows.
    val df = Seq(Seq(1, 2), Seq(2, 3), Seq(1)).toDF("arr")
    checkDataset(
      df.select(collect_union($"arr").as("u")).as[Set[Int]],
      Set(1, 2, 3))
    checkAnswer(
      df.select(sort_array(collect_union($"arr"))),
      Seq(Row(Seq(1, 2, 3))))
    checkAnswer(
      df.selectExpr("sort_array(collect_union(arr))"),
      Seq(Row(Seq(1, 2, 3))))

    // NULL array inputs are always skipped.
    val dfNulls = Seq(Seq(1, 2), null, Seq(2, 3)).toDF("arr")
    checkAnswer(
      dfNulls.select(sort_array(collect_union($"arr"))),
      Seq(Row(Seq(1, 2, 3))))

    // NULL elements: dropped by default (IGNORE NULLS, matching collect_set) ...
    val dfNullElem = Seq(Seq(Integer.valueOf(1), null), Seq(Integer.valueOf(2))).toDF("arr")
    checkAnswer(
      dfNullElem.select(sort_array(collect_union($"arr"))),
      Seq(Row(Seq(1, 2))))
    // ... and kept (a single null) with RESPECT NULLS, matching
    // array_distinct(flatten(collect_list(...))). sort_array puts null first in asc order.
    checkAnswer(
      dfNullElem.selectExpr("sort_array(collect_union(arr) RESPECT NULLS)"),
      Seq(Row(Seq(null, 1, 2))))
    // Equivalent to array_distinct(flatten(collect_list(...))) under RESPECT NULLS. Compare
    // order-insensitively via sort_array, since element order in either result is unspecified.
    checkAnswer(
      dfNullElem.selectExpr("sort_array(collect_union(arr) RESPECT NULLS)"),
      dfNullElem.selectExpr("sort_array(array_distinct(flatten(collect_list(arr))))"))

    // Per-group union.
    val g = Seq(("a", Seq(1, 2)), ("a", Seq(2, 3)), ("b", Seq(4))).toDF("k", "arr")
    checkAnswer(
      g.groupBy("k").agg(sort_array(collect_union($"arr"))).orderBy("k"),
      Seq(Row("a", Seq(1, 2, 3)), Row("b", Seq(4))))

    // Empty result: only-NULL arrays produce an empty array, not null.
    val dfEmpty = Seq[Seq[Int]](null, null).toDF("arr")
    checkAnswer(
      dfEmpty.select(collect_union($"arr")),
      Seq(Row(Seq.empty[Int])))
  }

  test("collect_union requires an array input") {
    // A non-array (scalar) input is rejected at analysis time.
    val df = Seq(1, 2, 3).toDF("a")
    checkError(
      exception = intercept[AnalysisException] {
        df.select(collect_union($"a")).collect()
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"collect_union(a)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\""),
      context = ExpectedContext(
        fragment = "collect_union", callSitePattern = getCurrentClassCallSitePattern))
  }

  test("SPARK-55256: array_agg and collect_list skip nulls by default") {
    val df = Seq((1, Some(2)), (2, None), (3, Some(4))).toDF("a", "b")

    // Both functions skip nulls by default
    checkAnswer(df.selectExpr("array_agg(b)"), Seq(Row(Seq(2, 4))))
    checkAnswer(df.select(array_agg($"b")), Seq(Row(Seq(2, 4))))
    checkAnswer(df.selectExpr("collect_list(b)"), Seq(Row(Seq(2, 4))))
    checkAnswer(df.select(collect_list($"b")), Seq(Row(Seq(2, 4))))
  }

  test("SPARK-55256: array_agg with IGNORE NULLS explicitly skips nulls") {
    val df = Seq((1, Some(2)), (2, None), (3, Some(4))).toDF("a", "b")

    checkAnswer(df.selectExpr("array_agg(b) IGNORE NULLS"), Seq(Row(Seq(2, 4))))
    checkAnswer(df.selectExpr("collect_list(b) IGNORE NULLS"), Seq(Row(Seq(2, 4))))
  }

  test("SPARK-55256: array_agg with RESPECT NULLS preserves nulls") {
    val df = Seq((1, Some(2)), (2, None), (3, Some(4))).toDF("a", "b")

    // RESPECT NULLS preserves null values in the result
    checkAnswer(df.selectExpr("array_agg(b) RESPECT NULLS"), Seq(Row(Seq(2, null, 4))))
    checkAnswer(df.selectExpr("collect_list(b) RESPECT NULLS"), Seq(Row(Seq(2, null, 4))))
  }

  test("collect_set skips nulls by default") {
    val df = Seq((1, Some(2)), (2, None), (3, Some(2))).toDF("a", "b")

    checkAnswer(df.selectExpr("sort_array(collect_set(b))"), Seq(Row(Seq(2))))
    checkAnswer(df.select(sort_array(collect_set($"b"))), Seq(Row(Seq(2))))
  }

  test("collect_set with IGNORE NULLS explicitly skips nulls") {
    val df = Seq((1, Some(2)), (2, None), (3, Some(4))).toDF("a", "b")

    checkAnswer(
      df.selectExpr("sort_array(collect_set(b) IGNORE NULLS)"), Seq(Row(Seq(2, 4))))
  }

  test("collect_set with RESPECT NULLS preserves null in set") {
    val df = Seq((1, Some(2)), (2, None), (3, Some(2))).toDF("a", "b")

    // RESPECT NULLS preserves null value in the set
    checkAnswer(
      df.selectExpr("sort_array(collect_set(b) RESPECT NULLS)"), Seq(Row(Seq(null, 2))))
  }

  test("SPARK-57298: collect_set normalizes NaN and -0.0 for floating-point types") {
    checkAnswer(
      sql("SELECT collect_set(v) FROM VALUES (double('NaN')), (double('NaN')) AS t(v)"),
      Row(Seq(Double.NaN)))
    checkAnswer(
      sql("SELECT collect_set(v) FROM VALUES (float('NaN')), (float('NaN')) AS t(v)"),
      Row(Seq(Float.NaN)))

    checkAnswer(
      sql("SELECT collect_set(v) FROM VALUES (-0.0D), (0.0D) AS t(v)"),
      Row(Seq(0.0d)))
    checkAnswer(
      sql("SELECT collect_set(v) FROM VALUES (float(-0.0)), (float(0.0)) AS t(v)"),
      Row(Seq(0.0f)))

    val df = Seq(Double.NaN, Double.NaN, 0.0d, -0.0d, 1.0d).toDF("v").repartition(3)
    checkAnswer(df.selectExpr("sort_array(collect_set(v))"), Row(Seq(0.0d, 1.0d, Double.NaN)))
  }

  test("SPARK-57298: collect_set normalizes NaN and -0.0 nested in complex types") {
    checkAnswer(
      sql("SELECT collect_set(named_struct('a', v)) FROM VALUES (-0.0D), (0.0D) AS t(v)"),
      Row(Seq(Row(0.0d))))
    checkAnswer(
      sql("SELECT collect_set(a) FROM VALUES (array(-0.0D)), (array(0.0D)) AS t(a)"),
      Row(Seq(Seq(0.0d))))
    checkAnswer(
      sql("SELECT collect_set(a) FROM VALUES (array(float(-0.0))), (array(float(0.0))) AS t(a)"),
      Row(Seq(Seq(0.0f))))

    // Nested NaN already deduplicates today, included as a guardrail against regressions.
    checkAnswer(
      sql("SELECT collect_set(named_struct('a', v)) FROM " +
        "VALUES (double('NaN')), (double('NaN')) AS t(v)"),
      Row(Seq(Row(Double.NaN))))
    checkAnswer(
      sql("SELECT collect_set(a) FROM " +
        "VALUES (array(double('NaN'))), (array(double('NaN'))) AS t(a)"),
      Row(Seq(Seq(Double.NaN))))
    checkAnswer(
      sql("SELECT collect_set(a) FROM " +
        "VALUES (array(float('NaN'))), (array(float('NaN'))) AS t(a)"),
      Row(Seq(Seq(Float.NaN))))
  }

  test("collect functions structs") {
    val df = Seq((1, 2, 2), (2, 2, 2), (3, 4, 1))
      .toDF("a", "x", "y")
      .select($"a", struct($"x", $"y").as("b"))
    checkAnswer(
      df.select(collect_list($"a"), sort_array(collect_list($"b"))),
      Seq(Row(Seq(1, 2, 3), Seq(Row(2, 2), Row(2, 2), Row(4, 1))))
    )
    checkAnswer(
      df.select(collect_set($"a"), sort_array(collect_set($"b"))),
      Seq(Row(Seq(1, 2, 3), Seq(Row(2, 2), Row(4, 1))))
    )
  }

  test("listagg function") {
    // Normal case.
    val df = Seq(("a", "b"), ("b", "c"), ("c", "d")).toDF("col1", "col2")
    checkAnswer(
      df.selectExpr("listagg(col1)", "listagg(col2)"),
      Seq(Row("abc", "bcd"))
    )
    checkAnswer(
      df.select(listagg($"col1"), listagg($"col2")),
      Seq(Row("abc", "bcd"))
    )

    // Distinct case.
    val df2 = Seq(("a", "b"), ("a", "b"), ("b", "d")).toDF("col1", "col2")
    checkAnswer(
      df2.select(listagg_distinct($"col1"), listagg_distinct($"col2")),
      Seq(Row("ab", "bd"))
    )

    // Null case.
    val df3 = Seq(("a", "b", null), ("a", "b", null), (null, null, null))
      .toDF("col1", "col2", "col3")
    checkAnswer(
      df3.select(
        listagg_distinct($"col1"), listagg($"col1"),
        listagg_distinct($"col2"), listagg($"col2"),
        listagg_distinct($"col3"), listagg($"col3")),
      Seq(Row("a", "aa", "b", "bb", null, null))
    )

    // Custom delimiter.
    val df4 = Seq(("a", "b"), ("b", "c"), ("c", "d")).toDF("col1", "col2")
    checkAnswer(
      df4.selectExpr("listagg(col1, '|')", "listagg(col2, '|')"),
      Seq(Row("a|b|c", "b|c|d"))
    )
  }

  test("SPARK-55501: listagg with DISTINCT and ORDER BY") {
    val df = Seq(1, 2, 10, 1, 9).toDF("a")

    withSQLConf(SQLConf.LISTAGG_ALLOW_DISTINCT_CAST_WITH_ORDER.key -> "true") {
      checkAnswer(
        df.selectExpr("listagg(distinct a, ', ') within group (order by a)"),
        Seq(Row("1, 2, 9, 10"))
      )
    }

    withSQLConf(SQLConf.LISTAGG_ALLOW_DISTINCT_CAST_WITH_ORDER.key -> "false") {
      checkError(
        exception = intercept[AnalysisException] {
          df.selectExpr("listagg(distinct a) within group (order by a)")
        },
        condition = "INVALID_WITHIN_GROUP_EXPRESSION.MISMATCH_WITH_DISTINCT_INPUT",
        parameters = Map(
          "funcName" -> "`listagg`",
          "funcArg" -> "\"a\"",
          "orderingExpr" -> "\"a\""
        )
      )
    }
  }

  test("SPARK-62803: collect_list and array_agg with WITHIN GROUP (ORDER BY ...)") {
    // Several partitions, so the partial buffers of a group merge in an arbitrary order.
    val df = spark.range(0, 100, 1, 7)
      .selectExpr("id % 3 AS g", "100 - id AS ts", "CAST(id AS STRING) AS s")
      .repartition(5)
    val ids = (0L until 100L).groupBy(_ % 3)
    // Ascending ts is descending id.
    val byTs = ids.toSeq.map { case (g, groupIds) =>
      Row(g, groupIds.sorted.reverse.map(_.toString))
    }
    val byTsDesc = ids.toSeq.map { case (g, groupIds) =>
      Row(g, groupIds.sorted.map(100 - _))
    }
    // RESPECT NULLS keeps the NULL that the IF below returns for every id divisible by 10.
    val byTsWithNulls = ids.toSeq.map { case (g, groupIds) =>
      Row(g, groupIds.sorted.reverse.map(id => if (id % 10 == 0) null else id.toString))
    }
    val distinctDesc = ids.toSeq.map { case (g, groupIds) =>
      Row(g, groupIds.map(id => (100 - id) % 7).distinct.sorted.reverse)
    }
    // A STRING key other than the collected value, so the buffer copies each key.
    val byS = ids.toSeq.map { case (g, groupIds) =>
      Row(g, groupIds.sortBy(_.toString).map(100 - _))
    }

    // Hash- and sort-based paths, and a hash-based path that falls back after the first group.
    Seq(("true", "128"), ("true", "1"), ("false", "128")).foreach {
      case (useObjectHashAgg, fallbackThreshold) =>
        withSQLConf(
            SQLConf.USE_OBJECT_HASH_AGG.key -> useObjectHashAgg,
            SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD.key -> fallbackThreshold) {
          checkAnswer(
            df.groupBy("g").agg(expr("array_agg(s) WITHIN GROUP (ORDER BY ts)")),
            byTs)
          checkAnswer(
            df.groupBy("g").agg(expr("collect_list(ts) WITHIN GROUP (ORDER BY ts DESC)")),
            byTsDesc)
          checkAnswer(df.groupBy("g").agg(expr("array_agg(s ORDER BY ts)")), byTs)
          checkAnswer(
            df.groupBy("g").agg(expr(
              "array_agg(IF(ts % 10 = 0, NULL, s)) WITHIN GROUP (ORDER BY ts) RESPECT NULLS")),
            byTsWithNulls)
          checkAnswer(
            df.groupBy("g").agg(expr("array_agg(DISTINCT ts % 7 ORDER BY ts % 7 DESC)")),
            distinctDesc)
          checkAnswer(
            df.groupBy("g").agg(expr("array_agg(ts) WITHIN GROUP (ORDER BY s)")),
            byS)
        }
    }
  }

  test("SPARK-31500: collect_set() of BinaryType returns duplicate elements") {
    val bytesTest1 = "test1".getBytes
    val bytesTest2 = "test2".getBytes
    val df = Seq(bytesTest1, bytesTest1, bytesTest2).toDF("a")
    checkAnswer(df.select(size(collect_set($"a"))), Row(2) :: Nil)

    val a = "aa".getBytes
    val b = "bb".getBytes
    val c = "cc".getBytes
    val d = "dd".getBytes
    val df1 = Seq((a, b), (a, b), (c, d))
      .toDF("x", "y")
      .select(struct($"x", $"y").as("a"))
    checkAnswer(df1.select(size(collect_set($"a"))), Row(2) :: Nil)
  }

  test("collect_set functions cannot have maps") {
    val df = Seq((1, 3, 0), (2, 3, 0), (3, 4, 1))
      .toDF("a", "x", "y")
      .select($"a", map($"x", $"y").as("b"))
    val error = intercept[AnalysisException] {
      df.select(collect_set($"a"), collect_set($"b"))
    }
    checkError(
      exception = error,
      condition = "DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE",
      parameters = Map(
        "functionName" -> "`collect_set`",
        "dataType" -> "\"MAP\"",
        "sqlExpr" -> "\"collect_set(b)\""
      ),
      context = ExpectedContext(
        fragment = "collect_set",
        callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("SPARK-17641: collect functions should not collect null values") {
    val df = Seq(("1", 2), (null, 2), ("1", 4)).toDF("a", "b")
    checkAnswer(
      df.select(collect_list($"a"), collect_list($"b")),
      Seq(Row(Seq("1", "1"), Seq(2, 2, 4)))
    )
    checkAnswer(
      df.select(collect_set($"a"), collect_set($"b")),
      Seq(Row(Seq("1"), Seq(2, 4)))
    )
  }

  test("collect functions should be able to cast to array type with no null values") {
    val df = Seq(1, 2).toDF("a")
    checkAnswer(df.select(collect_list("a") cast ArrayType(IntegerType, false)),
      Seq(Row(Seq(1, 2))))
    checkAnswer(df.select(collect_set("a") cast ArrayType(FloatType, false)),
      Seq(Row(Seq(1.0, 2.0))))
  }

  test("SPARK-56155: collect functions sql() display RESPECT NULLS") {
    val df = Seq((1, Some(2)), (1, None), (1, Some(4))).toDF("a", "b")
    val collect_list_result = df.selectExpr("collect_list(b) RESPECT NULLS")
    val collect_list_result2 = df.selectExpr("collect_list(b)")
    assert(collect_list_result.columns.head == "collect_list(b) RESPECT NULLS")
    assert(collect_list_result2.columns.head == "collect_list(b)")

    val collect_set_result = df.selectExpr("collect_set(b) RESPECT NULLS")
    val collect_set_result2 = df.selectExpr("collect_set(b)")
    assert(collect_set_result.columns.head == "collect_set(b) RESPECT NULLS")
    assert(collect_set_result2.columns.head == "collect_set(b)")
  }

  test("SPARK-14664: Decimal sum/avg over window should work.") {
    checkAnswer(
      spark.sql("select sum(a) over () from values 1.0, 2.0, 3.0 T(a)"),
      Row(6.0) :: Row(6.0) :: Row(6.0) :: Nil)
    checkAnswer(
      spark.sql("select avg(a) over () from values 1.0, 2.0, 3.0 T(a)"),
      Row(2.0) :: Row(2.0) :: Row(2.0) :: Nil)
  }

  test("SQL decimal test (used for catching certain decimal handling bugs in aggregates)") {
    checkAnswer(
      decimalData.groupBy($"a" cast DecimalType(10, 2)).agg(avg($"b" cast DecimalType(10, 2))),
      Seq(Row(new java.math.BigDecimal(1), new java.math.BigDecimal("1.5")),
        Row(new java.math.BigDecimal(2), new java.math.BigDecimal("1.5")),
        Row(new java.math.BigDecimal(3), new java.math.BigDecimal("1.5"))))
  }

  test("SPARK-17616: distinct aggregate combined with a non-partial aggregate") {
    val df = Seq((1, 3, "a"), (1, 2, "b"), (3, 4, "c"), (3, 4, "c"), (3, 5, "d"))
      .toDF("x", "y", "z")
    checkAnswer(
      df.groupBy($"x").agg(count_distinct($"y"), sort_array(collect_list($"z"))),
      Seq(Row(1, 2, Seq("a", "b")), Row(3, 2, Seq("c", "c", "d"))))
  }

  test("SPARK-18004 limit + aggregates") {
    val df = Seq(("a", 1), ("b", 2), ("c", 1), ("d", 5)).toDF("id", "value")
    val limit2Df = df.limit(2)
    checkAnswer(
      limit2Df.groupBy("id").count().select($"id"),
      limit2Df.select($"id"))
  }

  test("SPARK-17237 remove backticks in a pivot result schema") {
    val df = Seq((2, 3, 4), (3, 4, 5)).toDF("a", "x", "y")
    withSQLConf(SQLConf.SUPPORT_QUOTED_REGEX_COLUMN_NAME.key -> "false") {
      checkAnswer(
        df.groupBy("a").pivot("x").agg(count("y"), avg("y")).na.fill(0),
        Seq(Row(3, 0, 0.0, 1, 5.0), Row(2, 1, 4.0, 0, 0.0))
      )
    }
  }

  test("aggregate function in GROUP BY") {
    checkError(
      exception = intercept[AnalysisException] {
        testData.groupBy(sum($"key")).count()
      },
      condition = "GROUP_BY_AGGREGATE",
      parameters = Map("sqlExpr" -> "sum(key)"),
      context = ExpectedContext(fragment = "sum", callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  private def assertNoExceptions(c: Column): Unit = {
    for ((wholeStage, useObjectHashAgg) <-
         Seq((true, true), (true, false), (false, true), (false, false))) {
      withSQLConf(
        (SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, wholeStage.toString),
        (SQLConf.USE_OBJECT_HASH_AGG.key, useObjectHashAgg.toString)) {

        val df = Seq(("1", 1), ("1", 2), ("2", 3), ("2", 4)).toDF("x", "y")

        // test case for HashAggregate
        val hashAggDF = df.groupBy("x").agg(c, sum("y"))
        hashAggDF.collect()
        val hashAggPlan = hashAggDF.queryExecution.executedPlan
        if (wholeStage) {
          assert(find(hashAggPlan) {
            case WholeStageCodegenExec(_: HashAggregateExec) => true
            case _ => false
          }.isDefined)
        } else {
          assert(stripAQEPlan(hashAggPlan).isInstanceOf[HashAggregateExec])
        }

        // test case for ObjectHashAggregate and SortAggregate
        val objHashAggOrSortAggDF = df.groupBy("x").agg(c, collect_list("y"))
        objHashAggOrSortAggDF.collect()
        val objHashAggOrSortAggPlan =
          stripAQEPlan(objHashAggOrSortAggDF.queryExecution.executedPlan)
        if (useObjectHashAgg) {
          assert(objHashAggOrSortAggPlan.isInstanceOf[ObjectHashAggregateExec])
        } else {
          assert(objHashAggOrSortAggPlan.isInstanceOf[SortAggregateExec])
        }
      }
    }
  }

  test("SPARK-19471: AggregationIterator does not initialize the generated result projection" +
    " before using it") {
    Seq(
      monotonically_increasing_id(), spark_partition_id(),
      rand(Random.nextLong()), randn(Random.nextLong())
    ).foreach(assertNoExceptions)
  }

  test("SPARK-21580 ints in aggregation expressions are taken as group-by ordinal.") {
    checkAnswer(
      testData2.groupBy(lit(3), lit(4)).agg(lit(6), lit(7), sum("b")),
      Seq(Row(3, 4, 6, 7, 9)))
    checkAnswer(
      testData2.groupBy(lit(3), lit(4)).agg(lit(6), $"b", sum("b")),
      Seq(Row(3, 4, 6, 1, 3), Row(3, 4, 6, 2, 6)))

    checkAnswer(
      spark.sql("SELECT 3, 4, SUM(b) FROM testData2 GROUP BY 1, 2"),
      Seq(Row(3, 4, 9)))
    checkAnswer(
      spark.sql("SELECT 3 AS c, 4 AS d, SUM(b) FROM testData2 GROUP BY c, d"),
      Seq(Row(3, 4, 9)))
  }

  test("SPARK-22223: ObjectHashAggregate should not introduce unnecessary shuffle") {
    withSQLConf(SQLConf.USE_OBJECT_HASH_AGG.key -> "true") {
      val df = Seq(("1", "2", 1), ("1", "2", 2), ("2", "3", 3), ("2", "3", 4)).toDF("a", "b", "c")
        .repartition(col("a"))

      val objHashAggDF = df
        .withColumn("d", expr("(a, b, c)"))
        .groupBy("a", "b").agg(collect_list("d").as("e"))
        .withColumn("f", expr("(b, e)"))
        .groupBy("a").agg(collect_list("f").as("g"))
      val aggPlan = objHashAggDF.queryExecution.executedPlan

      val sortAggPlans = collect(aggPlan) {
        case sortAgg: SortAggregateExec => sortAgg
      }
      assert(sortAggPlans.isEmpty)

      val objHashAggPlans = collect(aggPlan) {
        case objHashAgg: ObjectHashAggregateExec => objHashAgg
      }
      assert(objHashAggPlans.nonEmpty)

      val exchangePlans = collect(aggPlan) {
        case shuffle: ShuffleExchangeExec => shuffle
      }
      assert(exchangePlans.length == 1)
    }
  }

  testWithWholeStageCodegenOnAndOff("SPARK-22951: dropDuplicates on empty dataFrames " +
    "should produce correct aggregate") { _ =>
    // explicit global aggregations
    val emptyAgg = Map.empty[String, String]
    checkAnswer(spark.emptyDataFrame.agg(emptyAgg), Seq(Row()))
    checkAnswer(spark.emptyDataFrame.agg(emptyAgg), Seq(Row()))
    checkAnswer(spark.emptyDataFrame.agg(count("*")), Seq(Row(0)))
    checkAnswer(spark.emptyDataFrame.dropDuplicates().agg(emptyAgg), Seq(Row()))
    checkAnswer(spark.emptyDataFrame.dropDuplicates().agg(emptyAgg), Seq(Row()))
    checkAnswer(spark.emptyDataFrame.dropDuplicates().agg(count("*")), Seq(Row(0)))

    // global aggregation is converted to grouping aggregation:
    assert(spark.emptyDataFrame.dropDuplicates().count() == 0)
  }

  test("SPARK-21896: Window functions inside aggregate functions") {
    def checkWindowError(df: => DataFrame): Unit = {
      val thrownException = the [AnalysisException] thrownBy {
        df.queryExecution.analyzed
      }
      assert(thrownException.message.contains("not allowed to use a window function"))
    }

    checkWindowError(testData2.select(min(avg($"b").over(Window.partitionBy($"a")))))
    checkWindowError(testData2.agg(sum($"b"), max(rank().over(Window.orderBy($"a")))))
    checkWindowError(testData2.groupBy($"a").agg(sum($"b"), max(rank().over(Window.orderBy($"b")))))
    checkWindowError(testData2.groupBy($"a").agg(max(sum(sum($"b")).over(Window.orderBy($"a")))))
    checkWindowError(testData2.groupBy($"a").agg(
      sum($"b").as("s"), max(count("*").over())).where($"s" === 3))
    checkAnswer(testData2.groupBy($"a").agg(
      max($"b"), sum($"b").as("s"), count("*").over()).where($"s" === 3),
      Row(1, 2, 3, 3) :: Row(2, 2, 3, 3) :: Row(3, 2, 3, 3) :: Nil)

    checkWindowError(sql("SELECT MIN(AVG(b) OVER(PARTITION BY a)) FROM testData2"))
    checkWindowError(sql("SELECT SUM(b), MAX(RANK() OVER(ORDER BY a)) FROM testData2"))
    checkWindowError(sql("SELECT SUM(b), MAX(RANK() OVER(ORDER BY b)) FROM testData2 GROUP BY a"))
    checkWindowError(sql("SELECT MAX(SUM(SUM(b)) OVER(ORDER BY a)) FROM testData2 GROUP BY a"))
    checkWindowError(
      sql("SELECT MAX(RANK() OVER(ORDER BY b)) FROM testData2 GROUP BY a HAVING SUM(b) = 3"))
    checkAnswer(
      sql("SELECT a, MAX(b), RANK() OVER(ORDER BY a) FROM testData2 GROUP BY a HAVING SUM(b) = 3"),
      Row(1, 2, 1) :: Row(2, 2, 2) :: Row(3, 2, 3) :: Nil)
  }

  test("SPARK-24788: RelationalGroupedDataset.toString with unresolved exprs should not fail") {
    // Checks if these raise no exception
    assert(testData.groupBy($"key").toString.contains(
      "[grouping expressions: [key], value: [key: int, value: string], type: GroupBy]"))
    assert(testData.groupBy(col("key")).toString.contains(
      "[grouping expressions: [key], value: [key: int, value: string], type: GroupBy]"))
    assert(testData.groupBy(current_date()).toString.contains(
      "grouping expressions: ['current_date()], value: [key: int, value: string], " +
        "type: GroupBy]"))
  }

  test("SPARK-26021: NaN and -0.0 in grouping expressions") {
    checkAnswer(
      Seq(0.0f, -0.0f, 0.0f/0.0f, Float.NaN).toDF("f").groupBy("f").count(),
      Row(0.0f, 2) :: Row(Float.NaN, 2) :: Nil)
    checkAnswer(
      Seq(0.0d, -0.0d, 0.0d/0.0d, Double.NaN).toDF("d").groupBy("d").count(),
      Row(0.0d, 2) :: Row(Double.NaN, 2) :: Nil)

    // test with complicated type grouping expressions
    checkAnswer(
      Seq(0.0f, -0.0f, 0.0f/0.0f, Float.NaN).toDF("f")
        .groupBy(array("f"), struct("f")).count(),
      Row(Seq(0.0f), Row(0.0f), 2) ::
        Row(Seq(Float.NaN), Row(Float.NaN), 2) :: Nil)
    checkAnswer(
      Seq(0.0d, -0.0d, 0.0d/0.0d, Double.NaN).toDF("d")
        .groupBy(array("d"), struct("d")).count(),
      Row(Seq(0.0d), Row(0.0d), 2) ::
        Row(Seq(Double.NaN), Row(Double.NaN), 2) :: Nil)

    checkAnswer(
      Seq(0.0f, -0.0f, 0.0f/0.0f, Float.NaN).toDF("f")
        .groupBy(array(struct("f")), struct(array("f"))).count(),
      Row(Seq(Row(0.0f)), Row(Seq(0.0f)), 2) ::
        Row(Seq(Row(Float.NaN)), Row(Seq(Float.NaN)), 2) :: Nil)
    checkAnswer(
      Seq(0.0d, -0.0d, 0.0d/0.0d, Double.NaN).toDF("d")
        .groupBy(array(struct("d")), struct(array("d"))).count(),
      Row(Seq(Row(0.0d)), Row(Seq(0.0d)), 2) ::
        Row(Seq(Row(Double.NaN)), Row(Seq(Double.NaN)), 2) :: Nil)

    // test with complicated type grouping columns
    val df = Seq(
      (Array(-0.0f, 0.0f), Tuple2(-0.0d, Double.NaN), Seq(Tuple2(-0.0d, Double.NaN))),
      (Array(0.0f, -0.0f), Tuple2(0.0d, Double.NaN), Seq(Tuple2(0.0d, 0.0/0.0)))
    ).toDF("arr", "stru", "arrOfStru")
    checkAnswer(
      df.groupBy("arr", "stru", "arrOfStru").count(),
      Row(Seq(0.0f, 0.0f), Row(0.0d, Double.NaN), Seq(Row(0.0d, Double.NaN)), 2)
    )
  }

  test("SPARK-60150: filter above an aggregate sees normalized float/double grouping keys") {
    // Two rows, so that OptimizeOneRowPlan does not remove the aggregate.
    val df = Seq(-0.0d, -0.0d).toDF("x")
    val isNegZero = col("x").cast("string") === "-0.0"

    // The aggregate outputs -0.0 as 0.0, for which the predicate is false.
    checkAnswer(df.distinct().where(isNegZero), Nil)
    checkAnswer(df.groupBy("x").count().where(isNegZero), Nil)
    checkAnswer(df.dropDuplicates().where(isNegZero), Nil)
    checkAnswer(df.intersectAll(df).where(isNegZero), Nil)
    checkAnswer(df.except(Seq(1.0d).toDF("x")).where(isNegZero), Nil)
    checkAnswer(Seq(-0.0f, -0.0f).toDF("x").distinct().where(isNegZero), Nil)
    checkAnswer(
      df.select(struct(col("x")).as("s")).distinct().where(col("s.x").cast("string") === "-0.0"),
      Nil)

    withTempView("t") {
      df.createOrReplaceTempView("t")
      checkAnswer(
        sql("SELECT * FROM (SELECT DISTINCT x FROM t) WHERE cast(x AS STRING) = '-0.0'"),
        Nil)
      // An alias computed from the key is also evaluated on the normalized value.
      checkAnswer(
        sql("SELECT * FROM (SELECT cast(x AS STRING) AS s FROM t GROUP BY x) WHERE s = '-0.0'"),
        Nil)
    }

    // Reading the raw key below the aggregate would split the group and change the count.
    val zeros = Seq(-0.0d, 0.0d).toDF("x")
    checkAnswer(
      zeros.groupBy("x").count().where(col("x").cast("string") === "0.0"),
      Row(0.0d, 2))
    // Comparisons treat -0.0 and 0.0 as equal, so they are pushed down without normalization.
    checkAnswer(zeros.groupBy("x").count().where(col("x") === 0.0d), Row(0.0d, 2))
  }

  test("SPARK-60150: IN and NOT IN subqueries on a float/double grouping key") {
    withTempView("t", "u") {
      // Two rows, so that OptimizeOneRowPlan does not remove the aggregate. Nullable columns, so
      // that NOT IN is planned as a null-aware anti join.
      Seq(Some(0.0d), Some(0.0d)).toDF("x").createOrReplaceTempView("t")
      Seq(Some(-0.0d)).toDF("y").createOrReplaceTempView("u")

      // A float/double key is pushed unnormalized, and the join normalizes both sides.
      checkAnswer(
        sql("SELECT * FROM (SELECT DISTINCT x FROM t) WHERE x IN (SELECT y FROM u)"),
        Row(0.0d))
      checkAnswer(
        sql("SELECT * FROM (SELECT DISTINCT x FROM t) WHERE x NOT IN (SELECT y FROM u)"),
        Nil)
      // A struct key is pushed normalized, so the subquery side of the join must be normalized too,
      // so that 0.0 matches -0.0. The structs are nullable, like the columns above.
      def struct(c: String): String = s"IF($c IS NULL, NULL, named_struct('a', $c))"
      val structs = s"SELECT * FROM (SELECT DISTINCT ${struct("x")} AS s FROM t)"
      val structY = s"(SELECT ${struct("y")} FROM u)"
      checkAnswer(sql(s"$structs WHERE s IN $structY"), Row(Row(0.0d)))
      checkAnswer(sql(s"$structs WHERE s NOT IN $structY"), Nil)
    }
  }

  test("SPARK-60150: filter above a group only aggregate over at most one row or under LIMIT 1") {
    withTempView("t") {
      Seq(-0.0d).toDF("x").createOrReplaceTempView("t")
      // The child has at most one row (OptimizeOneRowPlan). The aggregate outputs 0.0.
      val oneRow =
        "SELECT cast(x AS STRING) FROM (SELECT DISTINCT x FROM (SELECT x FROM t LIMIT 1))"
      checkAnswer(sql(s"$oneRow WHERE cast(x AS STRING) = '0.0'"), Row("0.0"))
      checkAnswer(sql(s"$oneRow WHERE cast(x AS STRING) = '-0.0'"), Nil)
    }

    // LIMIT 1 above the aggregate (LimitPushDown).
    val distinct = Seq(-0.0d, -0.0d).toDF("x").distinct()
    val isZero = col("x").cast("string") === "0.0"
    checkAnswer(distinct.where(isZero).limit(1).select(col("x").cast("string")), Row("0.0"))
    assert(distinct.where(col("x").cast("string") === "-0.0").limit(1).collect().isEmpty)
    val first = distinct.where(isZero).first().getDouble(0)
    assert(first == 0.0d && 1.0d / first > 0, s"$first is not 0.0")
  }

  test("SPARK-60150: filter pushed below a DISTINCT that an upper aggregate makes redundant") {
    withTempView("t") {
      Seq(-0.0d, -0.0d).toDF("x").createOrReplaceTempView("t")
      // The DISTINCT outputs 0.0, which the filter keeps and the upper aggregate groups as '0.0'.
      checkAnswer(
        sql("SELECT cast(x AS STRING) AS k FROM (SELECT DISTINCT x FROM t) " +
          "WHERE cast(x AS STRING) = '0.0' GROUP BY 1"),
        Row("0.0"))
      // Without a filter too (SPARK-60093): the upper aggregate reads the DISTINCT's 0.0.
      checkAnswer(
        sql("SELECT cast(x AS STRING) AS k, max(x) AS m FROM " +
          "(SELECT DISTINCT x FROM VALUES (-0.0D), (0.0D) t(x)) GROUP BY 1"),
        Row("0.0", 0.0d))
    }

    withTempView("u") {
      Seq((-0.0d, 1), (0.0d, 2)).toDF("d", "a").createOrReplaceTempView("u")
      // The upper aggregate groups by the key directly and normalizes it itself, so the DISTINCT
      // is removed, with and without a filter pushed below it.
      val distinct = "(SELECT DISTINCT d, a FROM u)"
      val grouped = sql(s"SELECT cast(d AS STRING), max(a) FROM $distinct GROUP BY d")
      checkAnswer(grouped, Row("0.0", 2))
      assert(grouped.queryExecution.optimizedPlan.collect { case a: Aggregate => a }.size == 1)
      // The filter reads the DISTINCT's normalized 0.0, so it keeps both rows for '0.0' and none
      // for '-0.0'.
      checkAnswer(
        sql(s"SELECT cast(d AS STRING), max(a) FROM $distinct " +
          "WHERE cast(d AS STRING) = '0.0' GROUP BY d"),
        Row("0.0", 2))
      checkAnswer(
        sql(s"SELECT cast(d AS STRING), max(a) FROM $distinct " +
          "WHERE cast(d AS STRING) = '-0.0' GROUP BY d"),
        Nil)
    }
  }

  test("SPARK-60150: filter pushed through two aggregates whose upper key is computed") {
    withTempView("t") {
      Seq(-0.0d, -0.0d).toDF("x").createOrReplaceTempView("t")
      // The lower aggregate computes pow on the normalized key 0.0, so k is Infinity.
      checkAnswer(
        sql("SELECT * FROM (SELECT k, count(*) AS c FROM " +
          "(SELECT pow(x, -1) AS k FROM t GROUP BY x) GROUP BY k) " +
          "WHERE cast(k AS STRING) = 'Infinity'"),
        Row(Double.PositiveInfinity, 1L))
    }
  }

  test("SPARK-60150: comparisons on a FLOAT grouping key are pushed to the data source") {
    withTempPath { path =>
      Seq(-0.0f, 1.0f, 2.0f).toDF("f").write.parquet(path.getCanonicalPath)
      val df = spark.read.parquet(path.getCanonicalPath)
        .groupBy("f").count().where(col("f") > 1.5)
      checkAnswer(df, Row(2.0f, 1L))
      // The FLOAT key is compared with a DOUBLE value through a widening cast. That comparison is
      // pushed below the aggregate without normalizing the key, so the scan can still use it.
      val pushedFilters = df.queryExecution.sparkPlan.collectFirst {
        case scan: FileSourceScanExec => scan.metadata("PushedFilters")
      }
      assert(pushedFilters.exists(_.contains("GreaterThan(f,1.5)")), pushedFilters)
    }
  }

  test("SPARK-57329: mode normalizes -0.0/0.0 in the frequency buffer") {
    checkAnswer(
      Seq(0.0d, 0.0d, -0.0d, -0.0d, 9.0d, 9.0d, 9.0d).toDF("d").select(expr("mode(d)")),
      Row(0.0d))
    checkAnswer(
      Seq(0.0f, 0.0f, -0.0f, -0.0f, 9.0f, 9.0f, 9.0f).toDF("f").select(expr("mode(f)")),
      Row(0.0f))

    checkAnswer(
      Seq(Array(-0.0d), Array(-0.0d), Array(0.0d), Array(0.0d),
          Array(9.0d), Array(9.0d), Array(9.0d)).toDF("a").select(expr("mode(a)")),
      Row(Seq(0.0d)))

    // pandas_mode shares the same normalization path; cover it explicitly. It is an
    // internal expression, so invoke it via Column.internalFn rather than SQL.
    checkAnswer(
      Seq(0.0d, 0.0d, -0.0d, -0.0d, 9.0d).toDF("d")
        .select(Column.internalFn("pandas_mode", col("d"), lit(true))),
      Row(Seq(0.0d)))
    checkAnswer(
      Seq(0.0f, 0.0f, -0.0f, -0.0f, 9.0f).toDF("f")
        .select(Column.internalFn("pandas_mode", col("f"), lit(true))),
      Row(Seq(0.0f)))
    checkAnswer(
      Seq(Array(-0.0d), Array(-0.0d), Array(0.0d), Array(0.0d), Array(9.0d)).toDF("a")
        .select(Column.internalFn("pandas_mode", col("a"), lit(true))),
      Row(Seq(Seq(0.0d))))

    // Struct complex type: same recursive NormalizeFloatingNumbers path as the array case
    // above, but a different shape. -0.0/0.0 collapse to 4 occurrences, outvoting 9.0's 3.
    checkAnswer(
      sql("SELECT mode(named_struct('a', v)) FROM " +
        "VALUES (-0.0D), (-0.0D), (0.0D), (0.0D), (9.0D), (9.0D), (9.0D) AS t(v)"),
      Row(Row(0.0d)))

    // NaN with differing bit patterns nested in a complex type. The normalization lambda
    // canonicalizes the NaN bits so the two patterns collapse to 4 occurrences, outvoting
    // 9.0's 3. Without normalization each pattern forms its own group of 2 and 9.0 (3) wins,
    // so the expected NaN result genuinely distinguishes fixed from buggy behavior.
    val nan1 = java.lang.Double.longBitsToDouble(0x7ff8000000000000L)
    val nan2 = java.lang.Double.longBitsToDouble(0x7ff8000000000001L)
    assert(nan1.isNaN && nan2.isNaN &&
      java.lang.Double.doubleToRawLongBits(nan1) !=
        java.lang.Double.doubleToRawLongBits(nan2))
    checkAnswer(
      Seq(nan1, nan1, nan2, nan2, 9.0d, 9.0d, 9.0d).toDF("v")
        .select(struct(col("v")).as("s")).select(expr("mode(s)")),
      Row(Row(Double.NaN)))
  }

  test("SPARK-60309: mode compares binary values by content") {
    // X'02' occurs three times. Counting byte arrays by reference made every count 1, so mode()
    // returned an arbitrary value and mode() WITHIN GROUP the smallest one, X'01'.
    val values = Seq(2, 1, 1, 2, 2, 3).map(i => Array(i.toByte))
    def checkModes(df: DataFrame): Unit = {
      checkAnswer(
        df.selectExpr("mode(b)", "mode() WITHIN GROUP (ORDER BY b)"),
        Row(Array[Byte](2), Array[Byte](2)))
      // pandas_mode is an internal expression, so invoke it via Column.internalFn.
      checkAnswer(
        df.select(Column.internalFn("pandas_mode", col("b"), lit(true))),
        Row(Seq(Array[Byte](2))))
    }

    // One partition, aggregated in Complete mode (update only) or by adjacent Partial and Final
    // aggregates (which also serialize, deserialize and merge the buffer).
    val df = values.toDF("b").repartition(1)
    Seq(true, false).foreach { combine =>
      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> combine.toString) {
        checkModes(df)
      }
    }
    // Three partitions [X'02', X'01'], [X'01', X'02'] and [X'02', X'03']: each one sees X'02'
    // once, so only a merge that compares the deserialized keys by content counts it 3 times.
    checkModes(spark.sparkContext.parallelize(values, 3).toDF("b"))

    // X'7F' and X'80' tie as the most frequent values. Binary values compare as unsigned bytes,
    // so X'7F' is the smaller one.
    checkAnswer(
      sql("SELECT mode() WITHIN GROUP (ORDER BY b), mode() WITHIN GROUP (ORDER BY b DESC) " +
        "FROM VALUES (X'01'), (X'7F'), (X'7F'), (X'80'), (X'80'), (X'FF') AS t(b)"),
      Row(Array(0x7F.toByte), Array(0x80.toByte)))
  }

  test("SPARK-27581: DataFrame count_distinct(\"*\") shouldn't fail with AnalysisException") {
    val df = sql("select id % 100 from range(100000)")
    val distinctCount1 = df.select(expr("count(distinct(*))"))
    val distinctCount2 = df.select(countDistinct("*"))
    checkAnswer(distinctCount1, distinctCount2)

    val countAndDistinct = df.select(count("*"), countDistinct("*"))
    checkAnswer(countAndDistinct, Row(100000, 100))
  }

  test("max_by") {
    val yearOfMaxEarnings =
      sql("SELECT course, max_by(year, earnings) FROM courseSales GROUP BY course")
    checkAnswer(yearOfMaxEarnings, Row("dotNET", 2013) :: Row("Java", 2013) :: Nil)

    checkAnswer(
      courseSales.groupBy("course").agg(max_by(col("year"), col("earnings"))),
      Row("dotNET", 2013) :: Row("Java", 2013) :: Nil
    )

    checkAnswer(
      sql("SELECT max_by(x, y) FROM VALUES (('a', 10)), (('b', 50)), (('c', 20)) AS tab(x, y)"),
      Row("b") :: Nil
    )

    checkAnswer(
      sql("SELECT max_by(x, y) FROM VALUES (('a', 10)), (('b', null)), (('c', 20)) AS tab(x, y)"),
      Row("c") :: Nil
    )

    checkAnswer(
      sql("SELECT max_by(x, y) FROM VALUES (('a', null)), (('b', null)), (('c', 20)) AS tab(x, y)"),
      Row("c") :: Nil
    )

    checkAnswer(
      sql("SELECT max_by(x, y) FROM VALUES (('a', 10)), (('b', 50)), (('c', null)) AS tab(x, y)"),
      Row("b") :: Nil
    )

    checkAnswer(
      sql("SELECT max_by(x, y) FROM VALUES (('a', null)), (('b', null)) AS tab(x, y)"),
      Row(null) :: Nil
    )

    // structs as ordering value.
    checkAnswer(
      sql("select max_by(x, y) FROM VALUES (('a', (10, 20))), (('b', (10, 50))), " +
        "(('c', (10, 60))) AS tab(x, y)"),
      Row("c") :: Nil
    )

    checkAnswer(
      sql("select max_by(x, y) FROM VALUES (('a', (10, 20))), (('b', (10, 50))), " +
        "(('c', null)) AS tab(x, y)"),
      Row("b") :: Nil
    )

    withTempView("tempView") {
      val dfWithMap = Seq((0, "a"), (1, "b"), (2, "c"))
        .toDF("x", "y")
        .select($"x", map($"x", $"y").as("y"))
        .createOrReplaceTempView("tempView")
      val error = intercept[AnalysisException] {
        sql("SELECT max_by(x, y) FROM tempView").show()
      }
      checkError(
        exception = error,
        condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
        sqlState = None,
        parameters = Map(
          "functionName" -> "`max_by`",
          "dataType" -> "\"MAP<INT, STRING>\"",
          "sqlExpr" -> "\"max_by(x, y)\""
        ),
        context = ExpectedContext(fragment = "max_by(x, y)", start = 7, stop = 18)
      )
    }
  }

  test("min_by") {
    val yearOfMinEarnings =
      sql("SELECT course, min_by(year, earnings) FROM courseSales GROUP BY course")
    checkAnswer(yearOfMinEarnings, Row("dotNET", 2012) :: Row("Java", 2012) :: Nil)

    checkAnswer(
      courseSales.groupBy("course").agg(min_by(col("year"), col("earnings"))),
      Row("dotNET", 2012) :: Row("Java", 2012) :: Nil
    )

    checkAnswer(
      sql("SELECT min_by(x, y) FROM VALUES (('a', 10)), (('b', 50)), (('c', 20)) AS tab(x, y)"),
      Row("a") :: Nil
    )

    checkAnswer(
      sql("SELECT min_by(x, y) FROM VALUES (('a', 10)), (('b', null)), (('c', 20)) AS tab(x, y)"),
      Row("a") :: Nil
    )

    checkAnswer(
      sql("SELECT min_by(x, y) FROM VALUES (('a', null)), (('b', null)), (('c', 20)) AS tab(x, y)"),
      Row("c") :: Nil
    )

    checkAnswer(
      sql("SELECT min_by(x, y) FROM VALUES (('a', 10)), (('b', 50)), (('c', null)) AS tab(x, y)"),
      Row("a") :: Nil
    )

    checkAnswer(
      sql("SELECT min_by(x, y) FROM VALUES (('a', null)), (('b', null)) AS tab(x, y)"),
      Row(null) :: Nil
    )

    // structs as ordering value.
    checkAnswer(
      sql("select min_by(x, y) FROM VALUES (('a', (10, 20))), (('b', (10, 50))), " +
        "(('c', (10, 60))) AS tab(x, y)"),
      Row("a") :: Nil
    )

    checkAnswer(
      sql("select min_by(x, y) FROM VALUES (('a', null)), (('b', (10, 50))), " +
        "(('c', (10, 60))) AS tab(x, y)"),
      Row("b") :: Nil
    )

    withTempView("tempView") {
      val dfWithMap = Seq((0, "a"), (1, "b"), (2, "c"))
        .toDF("x", "y")
        .select($"x", map($"x", $"y").as("y"))
        .createOrReplaceTempView("tempView")
      val error = intercept[AnalysisException] {
        sql("SELECT min_by(x, y) FROM tempView").show()
      }
      checkError(
        exception = error,
        condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
        sqlState = None,
        parameters = Map(
          "functionName" -> "`min_by`",
          "dataType" -> "\"MAP<INT, STRING>\"",
          "sqlExpr" -> "\"min_by(x, y)\""
        ),
        context = ExpectedContext(fragment = "min_by(x, y)", start = 7, stop = 18)
      )
    }
  }

  test("max_by and min_by with k") {
    // Basic: string values, integer ordering
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 2), min_by(x, y, 2)
          |FROM VALUES (('a', 10)), (('b', 50)), (('c', 20)) AS tab(x, y)
        """.stripMargin),
      Row(Seq("b", "c"), Seq("a", "c")) :: Nil
    )

    // DataFrame API
    checkAnswer(
      spark.sql("SELECT * FROM VALUES (('a', 10)), (('b', 50)), (('c', 20)) AS tab(x, y)")
        .agg(max_by(col("x"), col("y"), 2), min_by(col("x"), col("y"), 2)),
      Row(Seq("b", "c"), Seq("a", "c")) :: Nil
    )

    // k larger than available rows
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 5), min_by(x, y, 5)
          |FROM VALUES (('a', 10)), (('b', 50)), (('c', 20)) AS tab(x, y)
        """.stripMargin),
      Row(Seq("b", "c", "a"), Seq("a", "c", "b")) :: Nil
    )

    // k = 1
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 1), min_by(x, y, 1)
          |FROM VALUES (('a', 10)), (('b', 50)), (('c', 20)) AS tab(x, y)
        """.stripMargin),
      Row(Seq("b"), Seq("a")) :: Nil
    )

    // NULL orderings are skipped
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 2), min_by(x, y, 2)
          |FROM VALUES (('a', 10)), (('b', null)), (('c', 20)) AS tab(x, y)
        """.stripMargin),
      Row(Seq("c", "a"), Seq("a", "c")) :: Nil
    )

    // All NULL orderings yields null
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 2), min_by(x, y, 2)
          |FROM VALUES (('a', null)), (('b', null)) AS tab(x, y)
        """.stripMargin),
      Row(null, null) :: Nil
    )

    // Empty input yields null
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 2), min_by(x, y, 2)
          |FROM VALUES (('a', 10)) AS tab(x, y) WHERE false
        """.stripMargin),
      Row(null, null) :: Nil
    )

    // Integer values, integer ordering
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 2), min_by(x, y, 2)
          |FROM VALUES ((1, 100)), ((2, 200)), ((3, 150)) AS tab(x, y)
        """.stripMargin),
      Row(Seq(2, 3), Seq(1, 3)) :: Nil
    )

    // 10 elements, k=3 - forces heap replacements
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 3), min_by(x, y, 3)
          |FROM VALUES ((1, 50)), ((2, 30)), ((3, 80)), ((4, 10)), ((5, 90)),
          |            ((6, 20)), ((7, 70)), ((8, 40)), ((9, 60)), ((10, 100))
          |AS tab(x, y)
        """.stripMargin),
      Row(Seq(10, 5, 3), Seq(4, 6, 2)) :: Nil
    )

    // descending input order (worst case for min-heap)
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 3)
          |FROM VALUES ((1, 100)), ((2, 90)), ((3, 80)), ((4, 70)), ((5, 60)),
          |            ((6, 50)), ((7, 40)), ((8, 30)), ((9, 20)), ((10, 10))
          |AS tab(x, y)
        """.stripMargin),
      Row(Seq(1, 2, 3)) :: Nil
    )

    // ascending input order (worst case for max-heap in min_by)
    checkAnswer(
      sql(
        """
          |SELECT min_by(x, y, 3)
          |FROM VALUES ((1, 10)), ((2, 20)), ((3, 30)), ((4, 40)), ((5, 50)),
          |            ((6, 60)), ((7, 70)), ((8, 80)), ((9, 90)), ((10, 100))
          |AS tab(x, y)
        """.stripMargin),
      Row(Seq(1, 2, 3)) :: Nil
    )

    // Large k with many elements
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 5), min_by(x, y, 5)
          |FROM VALUES ((1, 15)), ((2, 25)), ((3, 35)), ((4, 45)), ((5, 55)),
          |            ((6, 65)), ((7, 75)), ((8, 85))
          |AS tab(x, y)
        """.stripMargin),
      Row(Seq(8, 7, 6, 5, 4), Seq(1, 2, 3, 4, 5)) :: Nil
    )

    // Duplicate ordering values (non-deterministic order within ties, but set should match)
    val dupsResult = sql(
      """
        |SELECT max_by(x, y, 3)
        |FROM VALUES ((1, 50)), ((2, 50)), ((3, 50)), ((4, 10)), ((5, 90))
        |AS tab(x, y)
      """.stripMargin).collect()(0).getSeq[Int](0).toSet
    assert(dupsResult.contains(5))  // 90 is highest, must be included
    assert(dupsResult.size == 3)

    // Struct ordering
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 2), min_by(x, y, 2)
          |FROM VALUES (('a', (10, 20))), (('b', (10, 50))), (('c', (10, 60))) AS tab(x, y)
        """.stripMargin),
      Row(Seq("c", "b"), Seq("a", "b")) :: Nil
    )

    // Array ordering
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 2), min_by(x, y, 2)
          |FROM VALUES (('a', array(10, 20))), (('b', array(10, 50))), (('c', array(10, 60)))
          |AS tab(x, y)
        """.stripMargin),
      Row(Seq("c", "b"), Seq("a", "b")) :: Nil
    )

    // Struct values
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 2), min_by(x, y, 2)
          |FROM VALUES ((('a', 1), 10)), ((('b', 2), 50)), ((('c', 3), 20)) AS tab(x, y)
        """.stripMargin),
      Row(Seq(Row("b", 2), Row("c", 3)), Seq(Row("a", 1), Row("c", 3))) :: Nil
    )

    // Array values
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 2), min_by(x, y, 2)
          |FROM VALUES ((array(1, 2), 10)), ((array(3, 4), 50)), ((array(5, 6), 20)) AS tab(x, y)
        """.stripMargin),
      Row(Seq(Seq(3, 4), Seq(5, 6)), Seq(Seq(1, 2), Seq(5, 6))) :: Nil
    )

    // Map values
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 2), min_by(x, y, 2)
          |FROM VALUES ((map('a', 1), 10)), ((map('b', 2), 50)), ((map('c', 3), 20)) AS tab(x, y)
        """.stripMargin),
      Row(Seq(Map("b" -> 2), Map("c" -> 3)), Seq(Map("a" -> 1), Map("c" -> 3))) :: Nil
    )

    // GROUP BY
    checkAnswer(
      sql(
        """
          |SELECT course, max_by(year, earnings, 2), min_by(year, earnings, 2)
          |FROM VALUES
          |  (('Java', 2012, 20000)), (('Java', 2013, 30000)),
          |  (('dotNET', 2012, 15000)), (('dotNET', 2013, 48000))
          |AS tab(course, year, earnings)
          |GROUP BY course
          |ORDER BY course
        """.stripMargin),
      Row("Java", Seq(2013, 2012), Seq(2012, 2013)) ::
        Row("dotNET", Seq(2013, 2012), Seq(2012, 2013)) :: Nil
    )

    // Error: k must be a constant (not a column reference)
    Seq("max_by", "min_by").foreach { fn =>
      val error = intercept[AnalysisException] {
        sql(s"SELECT $fn(x, y, z) FROM VALUES (('a', 10, 2)) AS tab(x, y, z)").collect()
      }
      assert(error.getMessage.contains("NON_FOLDABLE_INPUT") ||
        error.getMessage.contains("constant integer"))
    }

    // Float k is implicitly cast to integer (truncated) - 2.5 becomes 2
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 2.5), min_by(x, y, 2.5)
          |FROM VALUES (('a', 10)), (('b', 50)), (('c', 20)) AS tab(x, y)
        """.stripMargin),
      Row(Seq("b", "c"), Seq("a", "c")) :: Nil
    )

    // Error: string k cannot be cast to integer
    Seq("max_by", "min_by").foreach { fn =>
      val error = intercept[Exception] {
        sql(s"SELECT $fn(x, y, 'two') FROM VALUES (('a', 10)) AS tab(x, y)").collect()
      }
      if (conf.ansiEnabled) {
        assert(error.getMessage.contains("CAST_INVALID_INPUT") ||
          error.getMessage.contains("cannot be cast"))
      } else {
        assert(error.getMessage.contains("VALUE_OUT_OF_RANGE"))
      }
    }

    // Error: k must be positive
    Seq("max_by", "min_by").foreach { fn =>
      val error = intercept[Exception] {
        sql(s"SELECT $fn(x, y, 0) FROM VALUES (('a', 10)) AS tab(x, y)").collect()
      }
      assert(error.getMessage.contains("VALUE_OUT_OF_RANGE") ||
        error.getMessage.contains("positive"))
    }

    // Error: non-orderable type (MAP)
    withTempView("tempView") {
      Seq((0, "a"), (1, "b"), (2, "c"))
        .toDF("x", "y")
        .select($"x", map($"x", $"y").as("y"))
        .createOrReplaceTempView("tempView")
      Seq("max_by", "min_by").foreach { fn =>
        val mapError = intercept[AnalysisException] {
          sql(s"SELECT $fn(x, y, 2) FROM tempView").collect()
        }
        assert(mapError.getMessage.contains("INVALID_ORDERING_TYPE") ||
          mapError.getMessage.contains("not orderable"))
      }
    }

    // Error: non-orderable type (ARRAY<MAP>)
    withTempView("tempView") {
      Seq((0, "a"), (1, "b"), (2, "c"))
        .toDF("x", "y")
        .select($"x", array(map($"x", $"y")).as("y"))
        .createOrReplaceTempView("tempView")
      Seq("max_by", "min_by").foreach { fn =>
        val error = intercept[AnalysisException] {
          sql(s"SELECT $fn(x, y, 2) FROM tempView").collect()
        }
        assert(error.getMessage.contains("INVALID_ORDERING_TYPE"))
      }
    }

    // Error: non-orderable type (VARIANT)
    withTempView("tempView") {
      sql("SELECT 'a' as x, parse_json('{\"k\": 1}') as y")
        .createOrReplaceTempView("tempView")
      Seq("max_by", "min_by").foreach { fn =>
        val error = intercept[AnalysisException] {
          sql(s"SELECT $fn(x, y, 2) FROM tempView").collect()
        }
        assert(error.getMessage.contains("INVALID_ORDERING_TYPE"))
      }
    }

    // Error: k exceeds maximum limit (100000)
    Seq("max_by", "min_by").foreach { fn =>
      val error = intercept[Exception] {
        sql(s"SELECT $fn(x, y, 100001) FROM VALUES (('a', 10)) AS tab(x, y)").collect()
      }
      assert(error.getMessage.contains("VALUE_OUT_OF_RANGE") ||
        error.getMessage.contains("100000"))
    }

    // Large k
    checkAnswer(
      sql(
        """
          |SELECT max_by(x, y, 100000), min_by(x, y, 100000)
          |FROM VALUES (('a', 10)), (('b', 50)), (('c', 20)) AS tab(x, y)
        """.stripMargin),
      Row(Seq("b", "c", "a"), Seq("a", "c", "b")) :: Nil
    )
  }

  test("percentile_like") {
    // percentile
    checkAnswer(
      courseSales.groupBy("course").agg(
        percentile(col("year"), lit(0.3)),
        percentile(col("year"), lit(Array(0.25, 0.75))),
        percentile(col("year"), lit(0.3), lit(2)),
        percentile(col("year"), lit(Array(0.25, 0.75)), lit(2))
      ),
      Row("Java", 2012.3, Seq(2012.25, 2012.75), 2012.0, Seq(2012.0, 2013.0)) ::
        Row("dotNET", 2012.0, Seq(2012.0, 2012.5), 2012.0, Seq(2012.0, 2012.75)) :: Nil
    )

    // median
    checkAnswer(
      courseSales.groupBy("course").agg(
        median(col("year"))
      ),
      Row("Java", 2012.5) ::
        Row("dotNET", 2012.0) :: Nil
    )
  }

  test("SPARK-45599: Neither 0.0 nor -0.0 should be dropped when computing percentile") {
    // To reproduce the bug described in SPARK-45599, we need exactly these rows in roughly
    // this order in a DataFrame with exactly 1 partition.
    // scalastyle:off line.size.limit
    // See: https://issues.apache.org/jira/browse/SPARK-45599?focusedCommentId=17806954&page=com.atlassian.jira.plugin.system.issuetabpanels%3Acomment-tabpanel#comment-17806954
    // scalastyle:on line.size.limit
    val spark45599Repro: DataFrame = Seq(
        0.0,
        2.0,
        153.0,
        168.0,
        3252411229536261.0,
        7.205759403792794e+16,
        1.7976931348623157e+308,
        0.25,
        Double.NaN,
        Double.NaN,
        -0.0,
        -128.0,
        Double.NaN,
        Double.NaN
      ).toDF("val").coalesce(1)

    checkAnswer(
      spark45599Repro.agg(
        percentile(col("val"), lit(0.1))
      ),
      // With the buggy implementation of OpenHashSet, this returns `0.050000000000000044`
      // instead of `-0.0`.
      List(Row(-0.0))
    )
  }

  test("any_value") {
    checkAnswer(
      courseSales.groupBy("course").agg(
        any_value(col("year")),
        any_value(col("year"), lit(true))
      ),
      Row("Java", 2012, 2012) :: Row("dotNET", 2012, 2012) :: Nil
    )
  }

  test("SPARK-61530: approximate percentiles with NaN across partitions") {
    val finite = Seq(1.0, 2.0, 3.0, 4.0)
    val partitions = Seq(finite, Seq(Double.NaN))
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      for (parts <- Seq(partitions, partitions.reverse, Seq(finite :+ Double.NaN))) {
        val df = spark.sparkContext.parallelize(parts, parts.size).flatMap(_.iterator).toDF("value")
        val expected = Seq(1.0, 3.0, Double.NaN)
        checkAnswer(
          df.selectExpr(
            "percentile_approx(value, array(0D, 0.5D, 1D), 1000000)",
            "approx_percentile(value, array(0D, 0.5D, 1D), 1000000)"),
          Row(expected, expected))
      }
    }
  }

  test("approx_percentile") {
    checkAnswer(
      courseSales.groupBy("course").agg(
        approx_percentile(col("earnings"), lit(0.3), lit(10000)),
        approx_percentile(col("earnings"), array(lit(0.3), lit(0.6)), lit(10000)),
        approx_percentile(col("earnings"), lit(0.3), lit(1)),
        approx_percentile(col("earnings"), array(lit(0.3), lit(0.6)), lit(1))
      ),
      Row("Java", 20000.0, Seq(20000.0, 30000.0), 20000.0, Seq(20000.0, 20000.0)) ::
        Row("dotNET", 5000.0, Seq(5000.0, 10000.0), 5000.0, Seq(5000.0, 5000.0)) :: Nil
    )
  }

  test("count_if") {
    withTempView("tempView") {
      Seq(("a", None), ("a", Some(1)), ("a", Some(2)), ("a", Some(3)),
        ("b", None), ("b", Some(4)), ("b", Some(5)), ("b", Some(6)))
        .toDF("x", "y")
        .createOrReplaceTempView("tempView")

      checkAnswer(
        sql("SELECT COUNT_IF(NULL), COUNT_IF(y % 2 = 0), COUNT_IF(y % 2 <> 0), " +
          "COUNT_IF(y IS NULL) FROM tempView"),
        Row(0L, 3L, 3L, 2L))

      checkAnswer(
        sql("SELECT x, COUNT_IF(NULL), COUNT_IF(y % 2 = 0), COUNT_IF(y % 2 <> 0), " +
          "COUNT_IF(y IS NULL) FROM tempView GROUP BY x"),
        Row("a", 0L, 1L, 2L, 1L) :: Row("b", 0L, 2L, 1L, 1L) :: Nil)

      checkAnswer(
        sql("SELECT x FROM tempView GROUP BY x HAVING COUNT_IF(y % 2 = 0) = 1"),
        Row("a"))

      checkAnswer(
        sql("SELECT x FROM tempView GROUP BY x HAVING COUNT_IF(y % 2 = 0) = 2"),
        Row("b"))

      checkAnswer(
        sql("SELECT x FROM tempView GROUP BY x HAVING COUNT_IF(y IS NULL) > 0"),
        Row("a") :: Row("b") :: Nil)

      checkAnswer(
        sql("SELECT x FROM tempView GROUP BY x HAVING COUNT_IF(NULL) > 0"),
        Nil)

      // When ANSI mode is on, it will implicit cast the string as boolean and throw a runtime
      // error. Here we simply test with ANSI mode off.
      if (!conf.ansiEnabled) {
        checkError(
          exception = intercept[AnalysisException] {
            sql("SELECT COUNT_IF(x) FROM tempView")
          },
          condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
          sqlState = None,
          parameters = Map(
            "sqlExpr" -> "\"count_if(x)\"",
            "paramIndex" -> "first",
            "inputSql" -> "\"x\"",
            "inputType" -> "\"STRING\"",
            "requiredType" -> "\"BOOLEAN\""),
          context = ExpectedContext(fragment = "COUNT_IF(x)", start = 7, stop = 17))
      }
    }

    checkAnswer(
      courseSales.groupBy("course").agg(
        count_if((col("earnings").gt(10000))),
        count_if(col("course").equalTo("Java").and(col("earnings").gt(10000)))
      ),
      Row("Java", 2, 2) :: Row("dotNET", 1, 0) :: Nil
    )
  }

  test("first_value") {
    checkAnswer(
      nullStrings.orderBy(col("n").desc).agg(
        first_value(col("s")),
        first_value(col("s"), lit(true))
      ),
      Row(null, "ABC") :: Nil
    )
  }

  test("last_value") {
    checkAnswer(
      nullStrings.agg(
        last_value(col("s")),
        last_value(col("s"), lit(true))
      ),
      Row(null, "ABC") :: Nil
    )
  }

  test("histogram_numeric") {
    checkAnswer(
      courseSales.groupBy("course").agg(
        histogram_numeric(col("earnings"), lit(5))
      ),
      Row("Java", Seq(Row(20000.0, 1.0), Row(30000.0, 1.0))) ::
        Row("dotNET", Seq(Row(5000.0, 1.0), Row(10000.0, 1.0), Row(48000.0, 1.0))) :: Nil
    )
  }

  Seq(true, false).foreach { value =>
    test(s"SPARK-31620: agg with subquery (whole-stage-codegen = $value)") {
      withSQLConf(
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> value.toString) {
        withTempView("t1", "t2") {
          sql("create temporary view t1 as select * from values (1, 2) as t1(a, b)")
          sql("create temporary view t2 as select * from values (3, 4) as t2(c, d)")

          // test without grouping keys
          checkAnswer(sql("select sum(if(c > (select a from t1), d, 0)) as csum from t2"),
            Row(4) :: Nil)

          // test with grouping keys
          checkAnswer(sql("select c, sum(if(c > (select a from t1), d, 0)) as csum from " +
            "t2 group by c"), Row(3, 4) :: Nil)

          // test with distinct
          checkAnswer(sql("select avg(distinct(d)), sum(distinct(if(c > (select a from t1)," +
            " d, 0))) as csum from t2 group by c"), Row(4, 4) :: Nil)

          // test subquery with agg
          checkAnswer(sql("select sum(distinct(if(c > (select sum(distinct(a)) from t1)," +
            " d, 0))) as csum from t2 group by c"), Row(4) :: Nil)

          // test SortAggregateExec
          var df = sql("select max(if(c > (select a from t1), 'str1', 'str2')) as csum from t2")
          assert(find(df.queryExecution.executedPlan)(_.isInstanceOf[SortAggregateExec]).isDefined)
          checkAnswer(df, Row("str1") :: Nil)

          // test ObjectHashAggregateExec
          df = sql("select collect_list(d), sum(if(c > (select a from t1), d, 0)) as csum from t2")
          assert(
            find(df.queryExecution.executedPlan)(_.isInstanceOf[ObjectHashAggregateExec]).isDefined)
          checkAnswer(df, Row(Array(4), 4) :: Nil)
        }
      }
    }
  }

  test("SPARK-32038: NormalizeFloatingNumbers should work on distinct aggregate") {
    withTempView("view") {
      val nan1 = java.lang.Float.intBitsToFloat(0x7f800001)
      val nan2 = java.lang.Float.intBitsToFloat(0x7fffffff)

      Seq(("mithunr", Float.NaN),
        ("mithunr", nan1),
        ("mithunr", nan2),
        ("abellina", 1.0f),
        ("abellina", 2.0f)).toDF("uid", "score").createOrReplaceTempView("view")

      val df = spark.sql("select uid, count(distinct score) from view group by 1 order by 1 asc")
      checkAnswer(df, Row("abellina", 2) :: Row("mithunr", 1) :: Nil)
    }
  }

  test("SPARK-32136: NormalizeFloatingNumbers should work on null struct") {
    val df = Seq(
      A(None),
      A(Some(B(None))),
      A(Some(B(Some(1.0))))).toDF()
    val groupBy = df.groupBy("b").agg(count("*"))
    checkAnswer(groupBy, Row(null, 1) :: Row(Row(null), 1) :: Row(Row(1.0), 1) :: Nil)
  }

  test("SPARK-32344: Unevaluable's set to FIRST/LAST ignoreNullsExpr in distinct aggregates") {
    val queryTemplate = (agg: String) =>
      s"SELECT $agg(DISTINCT v) FROM (SELECT v FROM VALUES 1, 2, 3 t(v) ORDER BY v)"
    checkAnswer(sql(queryTemplate("FIRST")), Row(1))
    checkAnswer(sql(queryTemplate("LAST")), Row(3))
  }

  test("SPARK-32906: struct field names should not change after normalizing floats") {
    val df = Seq(Tuple1(Tuple2(-0.0d, Double.NaN)), Tuple1(Tuple2(0.0d, Double.NaN))).toDF("k")
    val aggs = df.distinct().queryExecution.sparkPlan.collect { case a: HashAggregateExec => a }
    assert(aggs.length == 2)
    assert(aggs.head.output.map(_.dataType.simpleString).head ===
      aggs.last.output.map(_.dataType.simpleString).head)
  }

  test("SPARK-33726: Aggregation on a table where a column name is reused") {
    val query =
      """|with T as (
         |select id as a, -id as x from range(3)),
         |U as (
         |select id as b, cast(id as string) as x from range(3))
         |select T.x, U.x, min(a) as ma, min(b) as mb
         |from T join U on a=b
         |group by U.x, T.x
      """.stripMargin
    val df = spark.sql(query)
    checkAnswer(df, Row(0, "0", 0, 0) :: Row(-1, "1", 1, 1) :: Row(-2, "2", 2, 2) :: Nil)
  }

  test("SPARK-34713: group by CreateStruct with ExtractValue") {
    val structDF = Seq(Tuple1(1 -> 1)).toDF("col")
    checkAnswer(structDF.groupBy(struct($"col._1")).count().select("count"), Row(1))

    val arrayOfStructDF = Seq(Tuple1(Seq(1 -> 1))).toDF("col")
    checkAnswer(arrayOfStructDF.groupBy(struct($"col._1")).count().select("count"), Row(1))

    val mapDF = Seq(Tuple1(Map("a" -> "a"))).toDF("col")
    checkAnswer(mapDF.groupBy(struct($"col.a")).count().select("count"), Row(1))

    if (!conf.ansiEnabled) {
      val nonStringMapDF = Seq(Tuple1(Map(1 -> 1))).toDF("col")
      // Spark implicit casts string literal "a" to int to match the key type.
      checkAnswer(nonStringMapDF.groupBy(struct($"col.a")).count().select("count"), Row(1))
    }

    checkError(
      exception = intercept[AnalysisException] {
        Seq(Tuple1(Seq(1))).toDF("col").groupBy(struct($"col.a")).count()
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"col[a]\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"INTEGRAL\""),
      context = ExpectedContext(fragment = "$", callSitePattern = getCurrentClassCallSitePattern))
  }

  test("SPARK-34716: Support ANSI SQL intervals by the aggregate function `sum`") {
    val sumDF = intervalData.select(
      sum($"year-month"),
      sum($"year"),
      sum($"month"),
      sum($"day-second"),
      sum($"day-minute"),
      sum($"day-hour"),
      sum($"day"),
      sum($"hour-second"),
      sum($"hour-minute"),
      sum($"hour"),
      sum($"minute-second"),
      sum($"minute"),
      sum($"second"))
    checkAnswer(sumDF,
      Row(
        Period.of(2, 5, 0),
        Period.ofYears(28),
        Period.of(1, 1, 0),
        Duration.ofDays(9).plusHours(23).plusMinutes(29).plusSeconds(4),
        Duration.ofDays(23).plusHours(8).plusMinutes(27),
        Duration.ofDays(-8).plusHours(-7),
        Duration.ofDays(1),
        Duration.ofDays(1).plusHours(12).plusMinutes(2).plusSeconds(33),
        Duration.ofMinutes(43),
        Duration.ofHours(12),
        Duration.ofMinutes(18).plusSeconds(3),
        Duration.ofMinutes(52),
        Duration.ofSeconds(20)))
    assert(find(sumDF.queryExecution.executedPlan)(_.isInstanceOf[HashAggregateExec]).isDefined)
    assert(sumDF.schema == StructType(Seq(
      StructField("sum(year-month)", YearMonthIntervalType()),
      StructField("sum(year)", YearMonthIntervalType(YEAR)),
      StructField("sum(month)", YearMonthIntervalType(MONTH)),
      StructField("sum(day-second)", DayTimeIntervalType()),
      StructField("sum(day-minute)", DayTimeIntervalType(DAY, MINUTE)),
      StructField("sum(day-hour)", DayTimeIntervalType(DAY, HOUR)),
      StructField("sum(day)", DayTimeIntervalType(DAY)),
      StructField("sum(hour-second)", DayTimeIntervalType(HOUR, SECOND)),
      StructField("sum(hour-minute)", DayTimeIntervalType(HOUR, MINUTE)),
      StructField("sum(hour)", DayTimeIntervalType(HOUR)),
      StructField("sum(minute-second)", DayTimeIntervalType(MINUTE, SECOND)),
      StructField("sum(minute)", DayTimeIntervalType(MINUTE)),
      StructField("sum(second)", DayTimeIntervalType(SECOND)))))

    val sumDF2 =
      intervalData.groupBy($"class").agg(
        sum($"year-month"),
        sum($"year"),
        sum($"month"),
        sum($"day-second"),
        sum($"day-minute"),
        sum($"day-hour"),
        sum($"day"),
        sum($"hour-second"),
        sum($"hour-minute"),
        sum($"hour"),
        sum($"minute-second"),
        sum($"minute"),
        sum($"second"))
    checkAnswer(sumDF2,
      Row(1,
        Period.ofMonths(10),
        Period.ofYears(8),
        Period.ofMonths(10),
        Duration.ofDays(7).plusHours(13).plusMinutes(3).plusSeconds(18),
        Duration.ofDays(5).plusHours(21).plusMinutes(12),
        Duration.ofDays(1).plusHours(8),
        Duration.ofDays(10),
        Duration.ofHours(20).plusMinutes(11).plusSeconds(33),
        Duration.ofHours(3).plusMinutes(18),
        Duration.ofHours(13),
        Duration.ofMinutes(2).plusSeconds(59),
        Duration.ofMinutes(38),
        Duration.ofSeconds(5)) ::
      Row(2,
        Period.ofMonths(1),
        Period.ofYears(1),
        Period.ofMonths(1),
        Duration.ofSeconds(1),
        Duration.ofMinutes(1),
        Duration.ofHours(1),
        Duration.ofDays(1),
        Duration.ofSeconds(1),
        Duration.ofMinutes(1),
        Duration.ofHours(1),
        Duration.ofSeconds(1),
        Duration.ofMinutes(1),
        Duration.ofSeconds(1)) ::
      Row(3,
        Period.of(1, 6, 0),
        Period.ofYears(19),
        Period.ofMonths(2),
        Duration.ofDays(2).plusHours(10).plusMinutes(25).plusSeconds(45),
        Duration.ofDays(17).plusHours(11).plusMinutes(14),
        Duration.ofDays(-9).plusHours(-16),
        Duration.ofDays(-10),
        Duration.ofHours(15).plusMinutes(50).plusSeconds(59),
        Duration.ofHours(-2).plusMinutes(-36),
        Duration.ofHours(-2),
        Duration.ofMinutes(15).plusSeconds(3),
        Duration.ofMinutes(13),
        Duration.ofSeconds(14)) ::
      Nil)
    assert(find(sumDF2.queryExecution.executedPlan)(_.isInstanceOf[HashAggregateExec]).isDefined)
    val metadata = new MetadataBuilder().putString(AUTO_GENERATED_ALIAS, "true").build()
    assert(sumDF2.schema == StructType(Seq(StructField("class", IntegerType, false),
      StructField("sum(year-month)", YearMonthIntervalType(), metadata = metadata),
      StructField("sum(year)", YearMonthIntervalType(YEAR), metadata = metadata),
      StructField("sum(month)", YearMonthIntervalType(MONTH), metadata = metadata),
      StructField("sum(day-second)", DayTimeIntervalType(), metadata = metadata),
      StructField("sum(day-minute)", DayTimeIntervalType(DAY, MINUTE), metadata = metadata),
      StructField("sum(day-hour)", DayTimeIntervalType(DAY, HOUR), metadata = metadata),
      StructField("sum(day)", DayTimeIntervalType(DAY), metadata = metadata),
      StructField("sum(hour-second)", DayTimeIntervalType(HOUR, SECOND), metadata = metadata),
      StructField("sum(hour-minute)", DayTimeIntervalType(HOUR, MINUTE), metadata = metadata),
      StructField("sum(hour)", DayTimeIntervalType(HOUR), metadata = metadata),
      StructField("sum(minute-second)", DayTimeIntervalType(MINUTE, SECOND), metadata = metadata),
      StructField("sum(minute)", DayTimeIntervalType(MINUTE), metadata = metadata),
      StructField("sum(second)", DayTimeIntervalType(SECOND), metadata = metadata))))

    val df2 = Seq((Period.ofMonths(Int.MaxValue), Duration.ofDays(106751991)),
      (Period.ofMonths(10), Duration.ofDays(10)))
      .toDF("year-month", "day")

    checkError(
      exception = intercept[SparkArithmeticException] {
        checkAnswer(df2.select(sum($"year-month")), Nil)
      },
      condition = "INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION",
      parameters = Map("functionName" -> toSQLId("try_add"))
    )

    checkError(
      exception = intercept[SparkArithmeticException] {
        checkAnswer(df2.select(sum($"day")), Nil)
      },
      condition = "INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION",
      parameters = Map("functionName" -> toSQLId("try_add"))
    )
  }

  test("SPARK-34837: Support ANSI SQL intervals by the aggregate function `avg`") {
    val avgDF = intervalData.select(
      avg($"year-month"),
      avg($"year"),
      avg($"month"),
      avg($"day-second"),
      avg($"day-minute"),
      avg($"day-hour"),
      avg($"day"),
      avg($"hour-second"),
      avg($"hour-minute"),
      avg($"hour"),
      avg($"minute-second"),
      avg($"minute"),
      avg($"second"))
    checkAnswer(avgDF,
      Row(Period.ofMonths(7),
        Period.of(5, 7, 0),
        Period.ofMonths(3),
        Duration.ofDays(2).plusHours(11).plusMinutes(52).plusSeconds(16),
        Duration.ofDays(4).plusHours(16).plusMinutes(5).plusSeconds(24),
        Duration.ofDays(-1).plusHours(-15).plusMinutes(-48),
        Duration.ofHours(4).plusMinutes(48),
        Duration.ofHours(9).plusSeconds(38).plusMillis(250),
        Duration.ofMinutes(8).plusSeconds(36),
        Duration.ofHours(2).plusMinutes(24),
        Duration.ofMinutes(4).plusSeconds(30).plusMillis(750),
        Duration.ofMinutes(10).plusSeconds(24),
        Duration.ofSeconds(5)))
    assert(find(avgDF.queryExecution.executedPlan)(_.isInstanceOf[HashAggregateExec]).isDefined)
    assert(avgDF.schema == StructType(Seq(
      StructField("avg(year-month)", YearMonthIntervalType()),
      StructField("avg(year)", YearMonthIntervalType()),
      StructField("avg(month)", YearMonthIntervalType()),
      StructField("avg(day-second)", DayTimeIntervalType()),
      StructField("avg(day-minute)", DayTimeIntervalType()),
      StructField("avg(day-hour)", DayTimeIntervalType()),
      StructField("avg(day)", DayTimeIntervalType()),
      StructField("avg(hour-second)", DayTimeIntervalType()),
      StructField("avg(hour-minute)", DayTimeIntervalType()),
      StructField("avg(hour)", DayTimeIntervalType()),
      StructField("avg(minute-second)", DayTimeIntervalType()),
      StructField("avg(minute)", DayTimeIntervalType()),
      StructField("avg(second)", DayTimeIntervalType()))))

    val avgDF2 =
      intervalData.groupBy($"class").agg(
        avg($"year-month"),
        avg($"year"),
        avg($"month"),
        avg($"day-second"),
        avg($"day-minute"),
        avg($"day-hour"),
        avg($"day"),
        avg($"hour-second"),
        avg($"hour-minute"),
        avg($"hour"),
        avg($"minute-second"),
        avg($"minute"),
        avg($"second"))
    checkAnswer(avgDF2,
      Row(1,
        Period.ofMonths(10),
        Period.ofYears(8),
        Period.ofMonths(10),
        Duration.ofDays(7).plusHours(13).plusMinutes(3).plusSeconds(18),
        Duration.ofDays(5).plusHours(21).plusMinutes(12),
        Duration.ofDays(1).plusHours(8),
        Duration.ofDays(10),
        Duration.ofHours(20).plusMinutes(11).plusSeconds(33),
        Duration.ofHours(3).plusMinutes(18),
        Duration.ofHours(13),
        Duration.ofMinutes(2).plusSeconds(59),
        Duration.ofMinutes(38),
        Duration.ofSeconds(5)) ::
      Row(2,
        Period.ofMonths(1),
        Period.ofYears(1),
        Period.ofMonths(1),
        Duration.ofSeconds(1),
        Duration.ofMinutes(1),
        Duration.ofHours(1),
        Duration.ofDays(1),
        Duration.ofSeconds(1),
        Duration.ofMinutes(1),
        Duration.ofHours(1),
        Duration.ofSeconds(1),
        Duration.ofMinutes(1),
        Duration.ofSeconds(1)) ::
      Row(3,
        Period.ofMonths(9),
        Period.of(6, 4, 0),
        Period.ofMonths(1),
        Duration.ofDays(1).plusHours(5).plusMinutes(12).plusSeconds(52).plusMillis(500),
        Duration.ofDays(5).plusHours(19).plusMinutes(44).plusSeconds(40),
        Duration.ofDays(-3).plusHours(-5).plusMinutes(-20),
        Duration.ofDays(-3).plusHours(-8),
        Duration.ofHours(7).plusMinutes(55).plusSeconds(29).plusMillis(500),
        Duration.ofMinutes(-52),
        Duration.ofMinutes(-40),
        Duration.ofMinutes(7).plusSeconds(31).plusMillis(500),
        Duration.ofMinutes(4).plusSeconds(20),
        Duration.ofSeconds(7)) :: Nil)
    assert(find(avgDF2.queryExecution.executedPlan)(_.isInstanceOf[HashAggregateExec]).isDefined)
    val metadata = new MetadataBuilder().putString(AUTO_GENERATED_ALIAS, "true").build()
    assert(avgDF2.schema == StructType(Seq(
      StructField("class", IntegerType, false),
      StructField("avg(year-month)", YearMonthIntervalType(), metadata = metadata),
      StructField("avg(year)", YearMonthIntervalType(), metadata = metadata),
      StructField("avg(month)", YearMonthIntervalType(), metadata = metadata),
      StructField("avg(day-second)", DayTimeIntervalType(), metadata = metadata),
      StructField("avg(day-minute)", DayTimeIntervalType(), metadata = metadata),
      StructField("avg(day-hour)", DayTimeIntervalType(), metadata = metadata),
      StructField("avg(day)", DayTimeIntervalType(), metadata = metadata),
      StructField("avg(hour-second)", DayTimeIntervalType(), metadata = metadata),
      StructField("avg(hour-minute)", DayTimeIntervalType(), metadata = metadata),
      StructField("avg(hour)", DayTimeIntervalType(), metadata = metadata),
      StructField("avg(minute-second)", DayTimeIntervalType(), metadata = metadata),
      StructField("avg(minute)", DayTimeIntervalType(), metadata = metadata),
      StructField("avg(second)", DayTimeIntervalType(), metadata = metadata))))

    val df2 = Seq((Period.ofMonths(Int.MaxValue), Duration.ofDays(106751991)),
      (Period.ofMonths(10), Duration.ofDays(10)))
      .toDF("year-month", "day")

    checkError(
      exception = intercept[SparkArithmeticException] {
        checkAnswer(df2.select(avg($"year-month")), Nil)
      },
      condition = "INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION",
      parameters = Map("functionName" -> toSQLId("try_add"))
    )

    checkError(
      exception = intercept[SparkArithmeticException] {
        checkAnswer(df2.select(avg($"day")), Nil)
      },
      condition = "INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION",
      parameters = Map("functionName" -> toSQLId("try_add"))
    )

    val df3 = intervalData.filter($"class" > 4)
    val avgDF3 = df3.select(avg($"year-month"), avg($"day"))
    checkAnswer(avgDF3, Row(null, null) :: Nil)

    val avgDF4 = df3.groupBy($"class").agg(avg($"year-month"), avg($"day"))
    checkAnswer(avgDF4, Nil)
  }

  test("SPARK-35412: groupBy of year-month/day-time intervals should work") {
    val df1 = Seq(Duration.ofDays(1)).toDF("a").groupBy("a").count()
    checkAnswer(df1, Row(Duration.ofDays(1), 1))
    val df2 = Seq(Period.ofYears(1)).toDF("a").groupBy("a").count()
    checkAnswer(df2, Row(Period.ofYears(1), 1))
  }

  test("SPARK-36054: Support group by TimestampNTZ column") {
    val ts1 = "2021-01-01T00:00:00"
    val ts2 = "2021-01-01T00:00:01"
    val localDateTime = Seq(ts1, ts1, ts2).map(LocalDateTime.parse)
    val df = localDateTime.toDF("ts").groupBy("ts").count().orderBy("ts")
    val expectedSchema =
      new StructType().add(StructField("ts", TimestampNTZType)).add("count", LongType, false)
    assert (df.schema == expectedSchema)
    checkAnswer(df, Seq(Row(LocalDateTime.parse(ts1), 2), Row(LocalDateTime.parse(ts2), 1)))
  }

  test("SPARK-36926: decimal average mistakenly overflow") {
    val df = (1 to 10).map(_ => "9999999999.99").toDF("d")
    val res = df.select($"d".cast("decimal(12, 2)").as("d")).agg(avg($"d").cast("string"))
    checkAnswer(res, Row("9999999999.990000"))
  }

  test("SPARK-38185: Fix data incorrect if aggregate function is empty") {
    val emptyAgg = Map.empty[String, String]
    assert(spark.range(2).where("id > 2").agg(emptyAgg).limit(1).count() == 1)
  }

  test("SPARK-45685: group by `LazyList` of complex expressions should not fail") {
    val df = Seq(1).toDF("id").groupBy(LazyList($"id" + 1, $"id" + 2): _*).sum("id")
    checkAnswer(df, Row(2, 3, 1))
  }

  test("SPARK-38221: group by `Stream` of complex expressions should not fail") {
    @scala.annotation.nowarn("cat=deprecation")
    val df = Seq(1).toDF("id").groupBy(Stream($"id" + 1, $"id" + 2): _*).sum("id")
    checkAnswer(df, Row(2, 3, 1))
  }

  test("SPARK-40382: Distinct aggregation expression grouping by semantic equivalence") {
   Seq(
      (1, 1, 3),
      (1, 2, 3),
      (1, 2, 3),
      (2, 1, 1),
      (2, 2, 5)
    ).toDF("k", "c1", "c2").createOrReplaceTempView("df")

    // all distinct aggregation children are semantically equivalent
    val res1 = sql(
      """select k, sum(distinct c1 + 1), avg(distinct 1 + c1), count(distinct 1 + C1)
        |from df
        |group by k
        |""".stripMargin)
    checkAnswer(res1, Row(1, 5, 2.5, 2) :: Row(2, 5, 2.5, 2) :: Nil)

    // some distinct aggregation children are semantically equivalent
    val res2 = sql(
      """select k, sum(distinct c1 + 2), avg(distinct 2 + c1), count(distinct c2)
        |from df
        |group by k
        |""".stripMargin)
    checkAnswer(res2, Row(1, 7, 3.5, 1) :: Row(2, 7, 3.5, 2) :: Nil)

    // no distinct aggregation children are semantically equivalent
    val res3 = sql(
      """select k, sum(distinct c1 + 2), avg(distinct 3 + c1), count(distinct c2)
        |from df
        |group by k
        |""".stripMargin)
    checkAnswer(res3, Row(1, 7, 4.5, 1) :: Row(2, 7, 4.5, 2) :: Nil)
  }

  test("SPARK-41035: Reuse of literal in distinct aggregations should work") {
    val res = sql(
      """select a, count(distinct 100), count(distinct b, 100)
        |from values (1, 2), (4, 5), (4, 6) as data(a, b)
        |group by a;
        |""".stripMargin
    )
    checkAnswer(res, Row(1, 1, 1) :: Row(4, 1, 2) :: Nil)
  }

  test("SPARK-42851: common subexpression should consistently handle aggregate and result exprs") {
    val res = sql(
      "select max(transform(array(id), x -> x)), max(transform(array(id), x -> x)) from range(2)"
    )
    checkAnswer(res, Row(Array(1), Array(1)))
  }

  test("SPARK-16484: hll_*_agg + hll_union + hll_sketch_estimate positive tests") {

    val df1 = Seq(
      (1, "a"), (1, "a"), (1, "a"),
      (1, "b"),
      (1, "c"), (1, "c"),
      (1, "d")
    ).toDF("id", "value")
    df1.createOrReplaceTempView("df1")

    val df2 = Seq(
      (1, "a"),
      (1, "c"),
      (1, "d"), (1, "d"), (1, "d"),
      (1, "e"), (1, "e"),
      (1, "f")
    ).toDF("id", "value")
    df2.createOrReplaceTempView("df2")

    // first test hll_sketch_agg, hll_sketch_estimate via dataframe + sql,
    // with and without configs, via both DF and SQL implementations
    val res1 = df1.groupBy("id")
      .agg(
        count("value").as("count"),
        hll_sketch_agg("value").as("sketch_1"),
        hll_sketch_agg("value", 20).as("sketch_2")
      )
      .withColumn("distinct_count_1", hll_sketch_estimate("sketch_1"))
      .withColumn("distinct_count_2", hll_sketch_estimate("sketch_2"))
      .drop("sketch_1", "sketch_2")
    checkAnswer(res1, Row(1, 7, 4, 4))

    val res2 = sql(
      """with sketches as (
        |select
        | id,
        | count(value) as count,
        | hll_sketch_agg(value) as sketch_1,
        | hll_sketch_agg(value, 20) as sketch_2
        |from df1
        |group by 1
        |)
        |
        |select
        | id,
        | count,
        | hll_sketch_estimate(sketch_1) as distinct_count_1,
        | hll_sketch_estimate(sketch_2) as distinct_count_2
        |from
        | sketches
        |""".stripMargin)
    checkAnswer(res2, Row(1, 7, 4, 4))

    // now test hll_union_agg via dataframe + sql, with and without configs,
    // unioning together sketches with default, non-default and different configurations
    val df3 = df1.groupBy("id")
      .agg(
        count("value").as("count"),
        hll_sketch_agg("value").as("hllsketch_1"),
        hll_sketch_agg("value", 20).as("hllsketch_2"),
        hll_sketch_agg("value").as("hllsketch_3")
      )
    df3.createOrReplaceTempView("df3")

    val df4 = sql(
      """select
        | id,
        | count(value) as count,
        | hll_sketch_agg(value) as hllsketch_1,
        | hll_sketch_agg(value, 20) as hllsketch_2,
        | hll_sketch_agg(value, 20) as hllsketch_3
        |from df2
        |group by 1
        |""".stripMargin)
    df4.createOrReplaceTempView("df4")

    val res3 = df3.union(df4).groupBy("id")
      .agg(
        sum("count").as("count"),
        hll_sketch_estimate(hll_union_agg("hllsketch_1")).as("distinct_count_1"),
        hll_sketch_estimate(hll_union_agg("hllsketch_2")).as("distinct_count_2"),
        hll_sketch_estimate(hll_union_agg("hllsketch_3", true)).as("distinct_count_3")
      )
    checkAnswer(res3, Row(1, 15, 6, 6, 6))

    val res4 = sql(
      """select
        | id,
        | sum(count) as count,
        | hll_sketch_estimate(hll_union_agg(hllsketch_1)) as distinct_count_1,
        | hll_sketch_estimate(hll_union_agg(hllsketch_2)) as distinct_count_2,
        | hll_sketch_estimate(hll_union_agg(hllsketch_3, true)) as distinct_count_3
        |from (select * from df3 union all select * from df4)
        |group by 1
        |""".stripMargin)
    checkAnswer(res4, Row(1, 15, 6, 6, 6))

    // add tests to ensure hll_union works via both DF and SQL too
    val df5 = df3.drop("count")
    df5.createOrReplaceTempView("df5")

    val df6 = df4.drop("count")
      .withColumnRenamed("hllsketch_1", "hllsketch_4")
      .withColumnRenamed("hllsketch_2", "hllsketch_5")
      .withColumnRenamed("hllsketch_3", "hllsketch_6")
    df6.createOrReplaceTempView("df6")

    val res5 = df5.join(df6, "id")
      .withColumn("distinct_count_1",
        hll_sketch_estimate(hll_union("hllsketch_1", "hllsketch_4")))
      .withColumn("distinct_count_2",
        hll_sketch_estimate(hll_union("hllsketch_2", "hllsketch_5")))
      .withColumn("distinct_count_3",
        hll_sketch_estimate(hll_union("hllsketch_3", "hllsketch_6", true)))
      .drop("hllsketch_1", "hllsketch_2", "hllsketch_3",
        "hllsketch_4", "hllsketch_5", "hllsketch_6")
    checkAnswer(res5, Row(1, 6, 6, 6))

    val res6 = sql(
      """with joined as (
        |  select
        |    l.id,
        |    l.hllsketch_1,
        |    l.hllsketch_2,
        |    l.hllsketch_3,
        |    r.hllsketch_4,
        |    r.hllsketch_5,
        |    r.hllsketch_6
        |  from
        |    df5 l
        |    join
        |    df6 r
        |     on l.id = r.id
        | )
        |
        |select
        |  id,
        |  hll_sketch_estimate(hll_union(hllsketch_1, hllsketch_4)) as distinct_count_1,
        |  hll_sketch_estimate(hll_union(hllsketch_2, hllsketch_5)) as distinct_count_2,
        |  hll_sketch_estimate(hll_union(hllsketch_3, hllsketch_6, true)) as distinct_count_3
        |from
        | joined
        |""".stripMargin)
    checkAnswer(res6, Row(1, 6, 6, 6))

    val df7 = Seq(
      (1, "a"), (1, "a"), (1, "a"),
      (1, "b"),
      (1, null),
      (2, null), (2, null), (2, null)
    ).toDF("id", "value")

    // empty column test
    val res7 = df7.where(expr("id = 2")).groupBy("id")
      .agg(
        hll_sketch_estimate(hll_sketch_agg("value")).as("distinct_count")
      )
    checkAnswer(res7, Row(2, 0))

    // partial empty column test
    val res8 = df7.groupBy("id")
      .agg(
        hll_sketch_estimate(hll_sketch_agg("value")).as("distinct_count")
      )
    checkAnswer(res8, Seq(Row(1, 2), Row(2, 0)))
  }

  test("SPARK-16484: hll_*_agg + hll_union negative tests") {

    val df1 = Seq(
      (1, "a"), (1, "a"), (1, "a"),
      (1, "b"),
      (1, "c"), (1, "c"),
      (1, "d")
    ).toDF("id", "value")
    df1.createOrReplaceTempView("df1")

    val df2 = Seq(
      (1, "a"),
      (1, "c"),
      (1, "d"), (1, "d"), (1, "d"),
      (1, "e"), (1, "e"),
      (1, "f")
    ).toDF("id", "value")
    df2.createOrReplaceTempView("df2")

    // validate that the functions error out when lgConfigK < 4 or > 24
    checkError(
      exception = intercept[SparkRuntimeException] {
        df1.groupBy("id")
          .agg(
            hll_sketch_agg("value", 1).as("hllsketch")
          )
          .collect()
      },
      condition = "HLL_INVALID_LG_K",
      parameters = Map(
        "function" -> "`hll_sketch_agg`",
        "min" -> "4",
        "max" -> "21",
        "value" -> "1"
      ))

    checkError(
      exception = intercept[SparkRuntimeException] {
        df1.groupBy("id")
          .agg(
            hll_sketch_agg("value", 25).as("hllsketch")
          )
          .collect()
      },
      condition = "HLL_INVALID_LG_K",
      parameters = Map(
        "function" -> "`hll_sketch_agg`",
        "min" -> "4",
        "max" -> "21",
        "value" -> "25"
      ))

    // validate that unions error out by default for different lgConfigK sketches
    checkError(
      exception = intercept[SparkRuntimeException] {
        val i1 = df1.groupBy("id")
          .agg(
            hll_sketch_agg("value").as("hllsketch_left")
          )
        val i2 = df2.groupBy("id")
          .agg(
            hll_sketch_agg("value", 20).as("hllsketch_right")
          )
        i1.join(i2)
          .withColumn("union", hll_union("hllsketch_left", "hllsketch_right"))
          .collect()
      },
      condition = "HLL_UNION_DIFFERENT_LG_K",
      parameters = Map(
        "left" -> "12",
        "right" -> "20",
        "function" -> "`hll_union`"
      ))

    checkError(
      exception = intercept[SparkRuntimeException] {
        val i1 = df1.groupBy("id")
          .agg(
            hll_sketch_agg("value").as("hllsketch")
          )
        val i2 = df2.groupBy("id")
          .agg(
            hll_sketch_agg("value", 20).as("hllsketch")
          )
        i1.union(i2).groupBy("id")
          .agg(
            hll_union_agg("hllsketch")
          )
          .collect()
      },
      condition = "HLL_UNION_DIFFERENT_LG_K",
      parameters = Map(
        "left" -> "12",
        "right" -> "20",
        "function" -> "`hll_union_agg`"
      ))

    // validate that the functions error out when provided unexpected types
    checkError(
      exception = intercept[AnalysisException] {
        val res = sql(
          """
            |select
            | id,
            | hll_sketch_agg(value, 'text')
            |from
            | df1
            |group by 1
            |""".stripMargin)
        checkAnswer(res, Nil)
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"hll_sketch_agg(value, text)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"text\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"INT\""
      ),
      context = ExpectedContext(
        fragment = "hll_sketch_agg(value, 'text')",
        start = 14,
        stop = 42))

    checkError(
      exception = intercept[AnalysisException] {
        val res = sql(
          """with sketch_cte as (
            |select
            | id,
            | hll_sketch_agg(value) as sketch
            |from
            | df1
            |group by 1
            |)
            |
            |select hll_union_agg(sketch, 'Hll_4') from sketch_cte
            |""".stripMargin)
        checkAnswer(res, Nil)
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"hll_union_agg(sketch, Hll_4)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"Hll_4\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BOOLEAN\""
      ),
      context = ExpectedContext(
        fragment = "hll_union_agg(sketch, 'Hll_4')",
        start = 97,
        stop = 126))

    // validate that unions error out by default for different lgConfigK sketches
    checkError(
      exception = intercept[SparkRuntimeException] {
        sql(
          """with cte1 as (
            |select
            | id,
            | hll_sketch_agg(value) as sketch
            |from
            | df1
            |group by 1
            |),
            |
            |cte2 as (
            |select
            | id,
            | hll_sketch_agg(value, 20) as sketch
            |from
            | df2
            |group by 1
            |)
            |
            |select
            | cte1.id,
            | hll_union(cte1.sketch, cte2.sketch) as sketch
            |from
            | cte1 join cte2 on cte1.id = cte2.id
            |""".stripMargin).collect()
      },
      condition = "HLL_UNION_DIFFERENT_LG_K",
      parameters = Map(
        "left" -> "12",
        "right" -> "20",
        "function" -> "`hll_union`"
      ))

    checkError(
      exception = intercept[SparkRuntimeException] {
        sql(
          """with cte1 as (
            |select
            | id,
            | hll_sketch_agg(value) as sketch
            |from
            | df1
            |group by 1
            |),
            |
            |cte2 as (
            |select
            | id,
            | hll_sketch_agg(value, 20) as sketch
            |from
            | df2
            |group by 1
            |)
            |
            |select
            | id,
            | hll_union_agg(sketch) as sketch
            |from
            | (select * from cte1 union all select * from cte2)
            |group by 1
            |""".stripMargin).collect()
      },
      condition = "HLL_UNION_DIFFERENT_LG_K",
      parameters = Map(
        "left" -> "12",
        "right" -> "20",
        "function" -> "`hll_union_agg`"
      ))
  }

  test("SPARK-43876: Enable fast hashmap for distinct queries") {
    withSQLConf(SQLConf.ENABLE_TWOLEVEL_AGG_MAP.key -> "true") {
      val df = testData2.distinct()
      checkAnswer(df, testData2)
      val output = new java.io.ByteArrayOutputStream()
      Console.withOut(output) {
        df.explain("codegen")
      }
      assert(output.toString().contains("public class hashAgg_FastHashMap_0"))
    }
  }

  // Byte 3 of the serialized sketch holds lgConfigK, so SUBSTRING(hex(...), 7, 2) reads it as a
  // hex pair: 0x0F = 15, 0x0C = 12.
  private val allNullGroupSketches =
    """
      |with sketches as (
      |  select 'has_data' as grp, hll_sketch_agg(cast(id as string), 15) as sketch
      |  from (select explode(sequence(1, 1000)) as id)
      |  union all
      |  select 'all_null' as grp, cast(null as binary) as sketch
      |)
      |""".stripMargin

  test("hll_union_agg reports the default lgConfigK for a group with no non-NULL sketch") {
    // hll_union_agg has no lgConfigK parameter, and the all-NULL group holds no sketch to take one
    // from, so it cannot report the 15 the other group was built at. The estimate is correct either
    // way; the mismatched precision is what the next test has to cope with.
    checkAnswer(
      sql(allNullGroupSketches +
        """
          |select
          |  grp,
          |  substring(hex(hll_union_agg(sketch)), 7, 2) as lg_config_k,
          |  hll_sketch_estimate(hll_union_agg(sketch)) as estimate
          |from sketches
          |group by grp
          |""".stripMargin),
      Seq(Row("all_null", "0C", 0L), Row("has_data", "0F", 1000L)))
  }

  test("hll_union_agg and hll_union re-merge the empty sketch produced for an all-NULL group") {
    // The stored sketches are now an empty lgConfigK=12 one beside a populated lgConfigK=15 one.
    // Rolling them back up must not fail under default settings, because an empty sketch holds no
    // coupons and so cannot cost precision at any lgConfigK.
    val stored = sql(allNullGroupSketches +
      "select grp, hll_union_agg(sketch) as sketch from sketches group by grp")
      .collect()
      .map(row => row.getString(0) -> row.getAs[Array[Byte]]("sketch"))
      .toMap

    Seq(
      "empty sketch first" -> Seq(stored("all_null"), stored("has_data")),
      "empty sketch last" -> Seq(stored("has_data"), stored("all_null"))
    ).foreach { case (order, sketches) =>
      // One partition exercises update(); two exercise the partial-to-final merge() as well.
      Seq(1, 2).foreach { numPartitions =>
        withClue(s"hll_union_agg, $order, $numPartitions partition(s): ") {
          checkAnswer(
            sketches.toDF("sketch").repartition(numPartitions).selectExpr(
              "substring(hex(hll_union_agg(sketch)), 7, 2) as lg_config_k",
              "hll_sketch_estimate(hll_union_agg(sketch)) as estimate"),
            Seq(Row("0F", 1000L)))
        }
      }

      withClue(s"hll_union, $order: ") {
        checkAnswer(
          Seq((sketches.head, sketches.last)).toDF("left", "right").selectExpr(
            "substring(hex(hll_union(left, right)), 7, 2) as lg_config_k",
            "hll_sketch_estimate(hll_union(left, right)) as estimate"),
          Seq(Row("0F", 1000L)))
      }
    }
  }

  test("hll_sketch_agg") {
    val df = Seq(1, 1, 2, 2, 3).toDF("col")
    checkAnswer(
      df.selectExpr("hll_sketch_estimate(hll_sketch_agg(col, 12))"),
      Seq(Row(3))
    )
    checkAnswer(
      df.select(hll_sketch_estimate(hll_sketch_agg(col("col"), lit(12)))),
      Seq(Row(3))
    )
  }

  test("hll_union_agg") {
    val df = Seq(1).toDF("col")
    checkAnswer(
      df.selectExpr("hll_sketch_agg(col) as sketch").unionAll(
        df.selectExpr("hll_sketch_agg(col, 20) as sketch")).
        selectExpr("hll_sketch_estimate(hll_union_agg(sketch, true))"),
      Seq(Row(1))
    )
    checkAnswer(
      df.select(hll_sketch_agg(col("col")).as("sketch")).unionAll(
        df.select(hll_sketch_agg(col("col"), lit(20)).as("sketch"))).
        select(hll_sketch_estimate(hll_union_agg(col("sketch"), lit(true)))),
      Seq(Row(1))
    )
  }

  test("SPARK-52407: theta_sketch_agg + theta_union_agg + theta_sketch_estimate positive tests") {
    val df1 = Seq((1, "a"), (1, "a"), (1, "a"), (1, "b"), (1, "c"), (1, "c"), (1, "d"))
      .toDF("id", "value")
    df1.createOrReplaceTempView("df1")

    val df2 = Seq((1, "a"), (1, "c"), (1, "d"), (1, "d"), (1, "d"), (1, "e"), (1, "e"), (1, "f"))
      .toDF("id", "value")
    df2.createOrReplaceTempView("df2")

    // First test theta_sketch_agg, theta_sketch_estimate via dataframe + sql,
    // with and without configs, via both DF and SQL implementations.
    val res1 = df1
      .groupBy("id")
      .agg(
        count("value").as("count"),
        theta_sketch_agg("value").as("sketch_1"),
        theta_sketch_agg("value", 20).as("sketch_2"))
      .withColumn("distinct_count_1", theta_sketch_estimate("sketch_1"))
      .withColumn("distinct_count_2", theta_sketch_estimate("sketch_2"))
      .drop("sketch_1", "sketch_2")
    checkAnswer(res1, Row(1, 7, 4, 4))

    val res2 = sql("""with sketches as (
        |select
        | id,
        | count(value) as count,
        | theta_sketch_agg(value) as sketch_1,
        | theta_sketch_agg(value, 20) as sketch_2
        |from df1
        |group by 1
        |)
        |
        |select
        | id,
        | count,
        | theta_sketch_estimate(sketch_1) as distinct_count_1,
        | theta_sketch_estimate(sketch_2) as distinct_count_2
        |from
        | sketches
        |""".stripMargin)
    checkAnswer(res2, Row(1, 7, 4, 4))

    // Now test theta_union_agg via dataframe + sql, with and without configs,
    // unioning together sketches with default, non-default and different configurations
    val df3 = df1
      .groupBy("id")
      .agg(
        count("value").as("count"),
        theta_sketch_agg("value").as("thetasketch_1"),
        theta_sketch_agg("value", 20).as("thetasketch_2"),
        theta_sketch_agg("value").as("thetasketch_3"))
    df3.createOrReplaceTempView("df3")

    val df4 = sql("""select
        | id,
        | count(value) as count,
        | theta_sketch_agg(value) as thetasketch_1,
        | theta_sketch_agg(value, 20) as thetasketch_2,
        | theta_sketch_agg(value, 20) as thetasketch_3
        |from df2
        |group by 1
        |""".stripMargin)
    df4.createOrReplaceTempView("df4")

    val res3 = df3
      .union(df4)
      .groupBy("id")
      .agg(
        sum("count").as("count"),
        theta_sketch_estimate(theta_union_agg("thetasketch_1")).as("distinct_count_1"),
        theta_sketch_estimate(theta_union_agg("thetasketch_2")).as("distinct_count_2"),
        theta_sketch_estimate(theta_union_agg("thetasketch_3", 15)).as("distinct_count_3"))
    checkAnswer(res3, Row(1, 15, 6, 6, 6))

    val res4 = sql("""select
        | id,
        | sum(count) as count,
        | theta_sketch_estimate(theta_union_agg(thetasketch_1)) as distinct_count_1,
        | theta_sketch_estimate(theta_union_agg(thetasketch_2)) as distinct_count_2,
        | theta_sketch_estimate(theta_union_agg(thetasketch_3, 15)) as distinct_count_3
        |from (select * from df3 union all select * from df4)
        |group by 1
        |""".stripMargin)
    checkAnswer(res4, Row(1, 15, 6, 6, 6))

    // add tests to ensure theta_union works via both DF and SQL too
    val df5 = df3.drop("count")
    df5.createOrReplaceTempView("df5")

    val df6 = df4
      .drop("count")
      .withColumnRenamed("thetasketch_1", "thetasketch_4")
      .withColumnRenamed("thetasketch_2", "thetasketch_5")
      .withColumnRenamed("thetasketch_3", "thetasketch_6")
    df6.createOrReplaceTempView("df6")

    val res5 = df5
      .join(df6, "id")
      .withColumn(
        "distinct_count_1",
        theta_sketch_estimate(theta_union("thetasketch_1", "thetasketch_4")))
      .withColumn(
        "distinct_count_2",
        theta_sketch_estimate(theta_union("thetasketch_2", "thetasketch_5")))
      .withColumn(
        "distinct_count_3",
        theta_sketch_estimate(theta_union("thetasketch_3", "thetasketch_6", 15)))
      .drop(
        "thetasketch_1",
        "thetasketch_2",
        "thetasketch_3",
        "thetasketch_4",
        "thetasketch_5",
        "thetasketch_6")
    checkAnswer(res5, Row(1, 6, 6, 6))

    val res6 = sql("""with joined as (
        |  select
        |    l.id,
        |    l.thetasketch_1,
        |    l.thetasketch_2,
        |    l.thetasketch_3,
        |    r.thetasketch_4,
        |    r.thetasketch_5,
        |    r.thetasketch_6
        |  from
        |    df5 l
        |    join
        |    df6 r
        |     on l.id = r.id
        | )
        |
        |select
        |  id,
        |  theta_sketch_estimate(theta_union(thetasketch_1, thetasketch_4)) as distinct_count_1,
        |  theta_sketch_estimate(theta_union(thetasketch_2, thetasketch_5)) as distinct_count_2,
        |  theta_sketch_estimate(theta_union(thetasketch_3, thetasketch_6, 20))
        |  as distinct_count_3
        |from
        | joined
        |""".stripMargin)
    checkAnswer(res6, Row(1, 6, 6, 6))

    val df7 =
      Seq((1, "a"), (1, "a"), (1, "a"), (1, "b"), (1, null), (2, null), (2, null), (2, null))
        .toDF("id", "value")

    // empty column test
    val res7 = df7
      .where(expr("id = 2"))
      .groupBy("id")
      .agg(theta_sketch_estimate(theta_sketch_agg("value")).as("distinct_count"))
    checkAnswer(res7, Row(2, 0))

    // partial empty column test
    val res8 = df7
      .groupBy("id")
      .agg(theta_sketch_estimate(theta_sketch_agg("value")).as("distinct_count"))
    checkAnswer(res8, Seq(Row(1, 2), Row(2, 0)))
  }

  test("SPARK-52407: theta_sketch_agg + theta_union_agg + theta_union negative tests") {
    val df1 = Seq((1, "a"), (1, "a"), (1, "a"), (1, "b"), (1, "c"), (1, "c"), (1, "d"))
      .toDF("id", "value")
    df1.createOrReplaceTempView("df1")

    val df2 = Seq((1, "a"), (1, "c"), (1, "d"), (1, "d"), (1, "d"), (1, "e"), (1, "e"), (1, "f"))
      .toDF("id", "value")
    df2.createOrReplaceTempView("df2")

    // Validate that the functions error out when lgNomEntries < 4 or > 26.
    checkError(
      exception = intercept[SparkRuntimeException] {
        df1
          .groupBy("id")
          .agg(theta_sketch_agg("value", 1).as("thetasketch"))
          .collect()
      },
      condition = "SKETCH_INVALID_LG_NOM_ENTRIES",
      parameters = Map(
        "function" -> "`theta_sketch_agg`",
        "min" -> "4",
        "max" -> "26",
        "value" -> "1"
      )
    )

    checkError(
      exception = intercept[SparkRuntimeException] {
        df1
          .groupBy("id")
          .agg(theta_sketch_agg("value", 28).as("thetasketch"))
          .collect()
      },
      condition = "SKETCH_INVALID_LG_NOM_ENTRIES",
      parameters = Map(
        "function" -> "`theta_sketch_agg`",
        "min" -> "4",
        "max" -> "26",
        "value" -> "28"
      )
    )

    // Validate that the functions error out when provided unexpected types.
    checkError(
      exception = intercept[AnalysisException] {
        val res = sql("""
            |select
            | id,
            | theta_sketch_agg(value, 'text')
            |from
            | df1
            |group by 1
            |""".stripMargin)
        checkAnswer(res, Nil)
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"theta_sketch_agg(value, text)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"text\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"INT\""),
      context =
        ExpectedContext(fragment = "theta_sketch_agg(value, 'text')", start = 14, stop = 44))

    checkError(
      exception = intercept[AnalysisException] {
        val res = sql("""with sketch_cte as (
            |select
            | id,
            | theta_sketch_agg(value) as sketch
            |from
            | df1
            |group by 1
            |)
            |
            |select theta_union_agg(sketch, 'Theta_4') from sketch_cte
            |""".stripMargin)
        checkAnswer(res, Nil)
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"theta_union_agg(sketch, Theta_4)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"Theta_4\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"INT\""),
      context =
        ExpectedContext(fragment = "theta_union_agg(sketch, 'Theta_4')", start = 99, stop = 132))

    // Test invalid parameter types for theta_union
    checkError(
      exception = intercept[AnalysisException] {
        sql("""with sketches as (
          |select id, theta_sketch_agg(value) as sketch from df1 group by 1
          |)
          |select theta_union(sketch, 'invalid') from sketches
          |""".stripMargin).collect()
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"theta_union(sketch, invalid, 12)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"invalid\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BINARY\""),
      context =
        ExpectedContext(fragment = "theta_union(sketch, 'invalid')", start = 93, stop = 122))

    // Test theta_union with non-sketch input.
    checkError(
      exception = intercept[AnalysisException] {
        sql("select theta_union('not_a_sketch', 'also_not_a_sketch')").collect()
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"theta_union(not_a_sketch, also_not_a_sketch, 12)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"not_a_sketch\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BINARY\""),
      context = ExpectedContext(
        fragment = "theta_union('not_a_sketch', 'also_not_a_sketch')",
        start = 7,
        stop = 54))

  }
  test(
    "SPARK-52407: theta_difference + theta_intersection + theta_intersection_agg positive tests") {
    val df1 = Seq((1, "a"), (1, "a"), (1, "a"), (1, "b"), (1, "c"), (1, "c"), (1, "d"))
      .toDF("id", "value")
    df1.createOrReplaceTempView("df1")

    val df2 = Seq((1, "a"), (1, "c"), (1, "d"), (1, "d"), (1, "d"), (1, "e"), (1, "e"), (1, "f"))
      .toDF("id", "value")
    df2.createOrReplaceTempView("df2")

    val df3 = Seq((1, "c"), (1, "d"), (1, "g"), (1, "g"), (1, "h")).toDF("id", "value")
    df3.createOrReplaceTempView("df3")

    // Test theta_difference via DataFrame API.
    val sketches1 = df1
      .groupBy("id")
      .agg(
        theta_sketch_agg("value").as("sketch1"),
        theta_sketch_agg("value", 20).as("sketch1_20"))

    val sketches2 = df2
      .groupBy("id")
      .agg(
        theta_sketch_agg("value").as("sketch2"),
        theta_sketch_agg("value", 20).as("sketch2_20"))

    val res1 = sketches1
      .join(sketches2, "id")
      .withColumn(
        "difference_count_1",
        theta_sketch_estimate(theta_difference("sketch1", "sketch2")))
      .withColumn(
        "difference_count_2",
        theta_sketch_estimate(theta_difference("sketch1_20", "sketch2_20")))
      .select("id", "difference_count_1", "difference_count_2")

    // df1 has {a,b,c,d}, df2 has {a,c,d,e,f}, so df1 - df2 should be approximately {b}.
    checkAnswer(res1, Row(1, 1, 1))

    // Test theta_difference via SQL.
    val res2 = sql("""with sketches1 as (
      |select
      | id,
      | theta_sketch_agg(value) as sketch1,
      | theta_sketch_agg(value, 20) as sketch1_20
      |from df1
      |group by 1
      |),
      |sketches2 as (
      |select
      | id,
      | theta_sketch_agg(value) as sketch2,
      | theta_sketch_agg(value, 20) as sketch2_20
      |from df2
      |group by 1
      |)
      |
      |select
      | s1.id,
      | theta_sketch_estimate(theta_difference(s1.sketch1, s2.sketch2)) as difference_count_1,
      | theta_sketch_estimate(theta_difference(s1.sketch1_20, s2.sketch2_20)) as difference_count_2
      |from sketches1 s1
      |join sketches2 s2 on s1.id = s2.id
      |""".stripMargin)
    checkAnswer(res2, Row(1, 1, 1))

    // Test theta_intersection via DataFrame API.
    val res3 = sketches1
      .join(sketches2, "id")
      .withColumn(
        "intersection_count_1",
        theta_sketch_estimate(theta_intersection("sketch1", "sketch2")))
      .withColumn(
        "intersection_count_2",
        theta_sketch_estimate(theta_intersection("sketch1_20", "sketch2_20")))
      .select("id", "intersection_count_1", "intersection_count_2")

    // df1 has {a,b,c,d}, df2 has {a,c,d,e,f}, so intersection should be approximately {a,c,d} = 3.
    checkAnswer(res3, Row(1, 3, 3))

    // Test theta_intersection via SQL.
    val res4 = sql("""with sketches1 as (
      |select
      | id,
      | theta_sketch_agg(value) as sketch1,
      | theta_sketch_agg(value, 20) as sketch1_20
      |from df1
      |group by 1
      |),
      |sketches2 as (
      |select
      | id,
      | theta_sketch_agg(value) as sketch2,
      | theta_sketch_agg(value, 20) as sketch2_20
      |from df2
      |group by 1
      |)
      |
      |select
      | s1.id,
      | theta_sketch_estimate(theta_intersection(s1.sketch1, s2.sketch2)) as intersection_count_1,
      | theta_sketch_estimate(theta_intersection(s1.sketch1_20, s2.sketch2_20))
      | as intersection_count_2
      |from sketches1 s1
      |join sketches2 s2 on s1.id = s2.id
      |""".stripMargin)
    checkAnswer(res4, Row(1, 3, 3))

    // Test theta_intersection_agg via DataFrame API.
    val all_sketches = df1
      .groupBy("id")
      .agg(theta_sketch_agg("value").as("sketch"))
      .withColumn("source", lit("df1"))
      .union(
        df2
          .groupBy("id")
          .agg(theta_sketch_agg("value").as("sketch"))
          .withColumn("source", lit("df2")))
      .union(
        df3
          .groupBy("id")
          .agg(theta_sketch_agg("value").as("sketch"))
          .withColumn("source", lit("df3")))

    val res5 = all_sketches
      .groupBy("id")
      .agg(
        theta_sketch_estimate(theta_intersection_agg("sketch")).as("intersection_count_1")
      )

    // df1={a,b,c,d}, df2={a,c,d,e,f}, df3={c,d,g,h}, so intersection should be {c,d} = 2.
    checkAnswer(res5, Row(1, 2))

    // Test theta_intersection_agg via SQL.
    val res6 = sql("""with all_sketches as (
      |select id, theta_sketch_agg(value) as sketch, 'df1' as source from df1 group by 1
      |union all
      |select id, theta_sketch_agg(value) as sketch, 'df2' as source from df2 group by 1
      |union all
      |select id, theta_sketch_agg(value) as sketch, 'df3' as source from df3 group by 1
      |)
      |
      |select
      | id,
      | theta_sketch_estimate(theta_intersection_agg(sketch)) as intersection_count_1
      |from all_sketches
      |group by 1
      |""".stripMargin)
    checkAnswer(res6, Row(1, 2))

    // Test with different lgNomEntries parameters.
    val res7 = sql("""with sketches1 as (
      |select id, theta_sketch_agg(value, 12) as sketch1 from df1 group by 1
      |),
      |sketches2 as (
      |select id, theta_sketch_agg(value, 18) as sketch2 from df2 group by 1
      |)
      |
      |select
      | s1.id,
      | theta_sketch_estimate(theta_difference(s1.sketch1, s2.sketch2)) as difference_count,
      | theta_sketch_estimate(theta_intersection(s1.sketch1, s2.sketch2)) as intersection_count
      |from sketches1 s1
      |join sketches2 s2 on s1.id = s2.id
      |""".stripMargin)
    checkAnswer(res7, Row(1, 1, 3))

    // Test with null values.
    val df_with_nulls =
      Seq((1, "a"), (1, "b"), (1, null), (2, null), (2, null)).toDF("id", "value")
    df_with_nulls.createOrReplaceTempView("df_with_nulls")

    val res8 = sql("""with sketch1 as (
      |select id, theta_sketch_agg(value) as sketch from df_with_nulls where id = 1 group by 1
      |),
      |sketch2 as (
      |select id, theta_sketch_agg(value) as sketch from df_with_nulls where id = 2 group by 1
      |)
      |
      |select
      | s1.id,
      | theta_sketch_estimate(theta_difference(s1.sketch, s2.sketch)) as difference_count,
      | theta_sketch_estimate(theta_intersection(s1.sketch, s2.sketch)) as intersection_count
      |from sketch1 s1
      |cross join sketch2 s2
      |""".stripMargin)
    // sketch1 has {a,b}, sketch2 is empty, so difference = 2 and intersection = 0.
    checkAnswer(res8, Row(1, 2, 0))

    // Test empty intersection.
    val df_disjoint1 = Seq((1, "a"), (1, "b")).toDF("id", "value")
    val df_disjoint2 = Seq((1, "c"), (1, "d")).toDF("id", "value")
    df_disjoint1.createOrReplaceTempView("df_disjoint1")
    df_disjoint2.createOrReplaceTempView("df_disjoint2")

    val res9 = sql("""with sketch1 as (
      |select id, theta_sketch_agg(value) as sketch from df_disjoint1 group by 1
      |),
      |sketch2 as (
      |select id, theta_sketch_agg(value) as sketch from df_disjoint2 group by 1
      |)
      |
      |select
      | s1.id,
      | theta_sketch_estimate(theta_intersection(s1.sketch, s2.sketch)) as intersection_count
      |from sketch1 s1
      |join sketch2 s2 on s1.id = s2.id
      |""".stripMargin)
    checkAnswer(res9, Row(1, 0))
  }

  test(
    "SPARK-52407: theta_difference + theta_intersection + theta_intersection_agg negative tests") {
    val df1 = Seq((1, "a"), (1, "b"), (1, "c"), (1, "d")).toDF("id", "value")
    df1.createOrReplaceTempView("df1")

    // Test invalid parameter types for theta_difference.
    checkError(
      exception = intercept[AnalysisException] {
        sql("""with sketches as (
          |select id, theta_sketch_agg(value) as sketch from df1 group by 1
          |)
          |select theta_difference(sketch, 'invalid') from sketches
          |""".stripMargin).collect()
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"theta_difference(sketch, invalid)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"invalid\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BINARY\""),
      context =
        ExpectedContext(fragment = "theta_difference(sketch, 'invalid')", start = 93, stop = 127))

    // Test invalid parameter types for theta_intersection.
    checkError(
      exception = intercept[AnalysisException] {
        sql("""with sketches as (
          |select id, theta_sketch_agg(value) as sketch from df1 group by 1
          |)
          |select theta_intersection(sketch, 123) from sketches
          |""".stripMargin).collect()
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"theta_intersection(sketch, 123)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"123\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"BINARY\""),
      context =
        ExpectedContext(fragment = "theta_intersection(sketch, 123)", start = 93, stop = 123))

    // Test invalid parameter types for theta_intersection_agg.
    checkError(
      exception = intercept[AnalysisException] {
        sql("""with sketches as (
          |select id, theta_sketch_agg(value) as sketch from df1 group by 1
          |)
          |select theta_intersection_agg('invalid') from sketches
          |""".stripMargin).collect()
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"theta_intersection_agg(invalid)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"invalid\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BINARY\""),
      context = ExpectedContext(
        fragment = "theta_intersection_agg('invalid')",
        start = 93,
        stop = 125))

    // Test theta_difference with non-sketch input.
    checkError(
      exception = intercept[AnalysisException] {
        sql("select theta_difference('not_a_sketch', 'also_not_a_sketch')").collect()
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"theta_difference(not_a_sketch, also_not_a_sketch)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"not_a_sketch\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BINARY\""),
      context = ExpectedContext(
        fragment = "theta_difference('not_a_sketch', 'also_not_a_sketch')",
        start = 7,
        stop = 59))

    // Test theta_intersection with non-sketch input.
    checkError(
      exception = intercept[AnalysisException] {
        sql("select theta_intersection('not_a_sketch', 'also_not_a_sketch')").collect()
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"theta_intersection(not_a_sketch, also_not_a_sketch)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"not_a_sketch\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BINARY\""),
      context = ExpectedContext(
        fragment = "theta_intersection('not_a_sketch', 'also_not_a_sketch')",
        start = 7,
        stop = 61))
  }

  test("SPARK-52407: theta_union") {
    val df1 = Seq(1, 1, 2, 3).toDF("col")
    val df2 = Seq(1, 3, 4, 5).toDF("col")

    val sketch1 = df1.selectExpr("theta_sketch_agg(col, 12) as sketch1")
    val sketch2 = df2.selectExpr("theta_sketch_agg(col, 12) as sketch2")

    checkAnswer(
      sketch1
        .crossJoin(sketch2)
        .selectExpr("theta_sketch_estimate(theta_union(sketch1, sketch2))"),
      Seq(Row(5)) // {1,2,3} ∪ {1,3,4,5} = {1,2,3,4,5}
    )
    checkAnswer(
      sketch1
        .crossJoin(sketch2)
        .select(theta_sketch_estimate(
          theta_union(col("sketch1"), col("sketch2")))),
      Seq(Row(5)))
  }

  test("SPARK-52407: theta_difference") {
    val df1 = Seq(1, 1, 2, 3).toDF("col")
    val df2 = Seq(1, 4, 5).toDF("col")

    val sketch1 = df1.selectExpr("theta_sketch_agg(col, 12) as sketch1")
    val sketch2 = df2.selectExpr("theta_sketch_agg(col, 12) as sketch2")

    checkAnswer(
      sketch1
        .crossJoin(sketch2)
        .selectExpr("theta_sketch_estimate(theta_difference(sketch1, sketch2))"),
      Seq(Row(2)) // {1,2,3} - {1,4,5} = {2,3}
    )
    checkAnswer(
      sketch1
        .crossJoin(sketch2)
        .select(
          theta_sketch_estimate(theta_difference(col("sketch1"), col("sketch2")))),
      Seq(Row(2)))
  }

  test("SPARK-52407: theta_intersection") {
    val df1 = Seq(1, 1, 2, 3).toDF("col")
    val df2 = Seq(1, 3, 4, 5).toDF("col")

    val sketch1 = df1.selectExpr("theta_sketch_agg(col, 12) as sketch1")
    val sketch2 = df2.selectExpr("theta_sketch_agg(col, 12) as sketch2")

    checkAnswer(
      sketch1
        .crossJoin(sketch2)
        .selectExpr("theta_sketch_estimate(theta_intersection(sketch1, sketch2))"),
      Seq(Row(2)) // {1,2,3} ∩ {1,3,4,5} = {1,3}
    )
    checkAnswer(
      sketch1
        .crossJoin(sketch2)
        .select(theta_sketch_estimate(
          theta_intersection(col("sketch1"), col("sketch2")))),
      Seq(Row(2)))
  }

  test("SPARK-52407: theta_intersection_agg") {
    val df = Seq(1, 2).toDF("col")

    checkAnswer(
      df.selectExpr("theta_sketch_agg(col) as sketch")
        .unionAll(df.selectExpr("theta_sketch_agg(col, 20) as sketch"))
        .unionAll(df.filter(col("col") === 1).selectExpr("theta_sketch_agg(col) as sketch"))
        .selectExpr("theta_sketch_estimate(theta_intersection_agg(sketch))"),
      Seq(Row(1)) // The intersection of {1,2}, {1,2}, {1} = {1}.
    )
    checkAnswer(
      df.select(theta_sketch_agg(col("col")).as("sketch"))
        .unionAll(df.select(theta_sketch_agg(col("col"), lit(20)).as("sketch")))
        .unionAll(df.filter(col("col") === 1).select(theta_sketch_agg(col("col")).as("sketch")))
        .select(theta_sketch_estimate(theta_intersection_agg(col("sketch")))),
      Seq(Row(1)))
  }

  test("SPARK-52407: theta_sketch_agg") {
    val df = Seq(1, 1, 2, 2, 3).toDF("col")
    checkAnswer(df.selectExpr("theta_sketch_estimate(theta_sketch_agg(col, 12))"), Seq(Row(3)))
    checkAnswer(
      df.select(theta_sketch_estimate(theta_sketch_agg(col("col"), lit(12)))),
      Seq(Row(3)))
  }

  test("SPARK-52407: theta_union_agg") {
    val df = Seq(1).toDF("col")
    checkAnswer(
      df.selectExpr("theta_sketch_agg(col) as sketch")
        .unionAll(df.selectExpr("theta_sketch_agg(col, 20) as sketch"))
        .selectExpr("theta_sketch_estimate(theta_union_agg(sketch, 15))"),
      Seq(Row(1)))
    checkAnswer(
      df.select(theta_sketch_agg(col("col")).as("sketch"))
        .unionAll(df.select(theta_sketch_agg(col("col"), lit(20)).as("sketch")))
        .select(theta_sketch_estimate(theta_union_agg(col("sketch"), lit(15)))),
      Seq(Row(1)))
  }

  private def assertAggregateOnDataframe(
      df: => DataFrame,
      expected: Int): Unit = {
    val configurations = Seq(
      Seq(SQLConf.USE_HASH_AGG.key -> "true"),
      Seq(SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN",
        "spark.sql.TungstenAggregate.testFallbackStartsAt" -> "1, 10"),
      Seq("spark.sql.test.forceApplyObjectHashAggregate" -> "true"),
      Seq(
        "spark.sql.test.forceApplyObjectHashAggregate" -> "true",
        SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD.key -> "1"),
      Seq(SQLConf.USE_HASH_AGG.key -> "false"),
      Seq(
        SQLConf.USE_HASH_AGG.key -> "false",
        SQLConf.USE_OBJECT_HASH_AGG.key -> "false")
    )

    // Make tests faster
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3") {
      for (conf <- configurations) {
        withSQLConf(conf: _*) {
          assert(df.count() == expected, df.queryExecution.simpleString)
        }
      }
    }
  }

  test("SPARK-47430 Support GROUP BY MapType") {
    def genMapData(dataType: String): String = {
      s"""
        |case when id % 4 == 0 then map()
        |when id % 4 == 1 then map(cast(0 as $dataType), cast(0 as $dataType))
        |when id % 4 == 2 then map(cast(0 as $dataType), cast(0 as $dataType),
        |  cast(1 as $dataType), cast(1 as $dataType))
        |else map(cast(1 as $dataType), cast(1 as $dataType),
        |  cast(0 as $dataType), cast(0 as $dataType))
        |end
        |""".stripMargin
    }
    Seq("int", "long", "float", "double", "decimal(10, 2)", "string", "varchar(6)").foreach { dt =>
      withTempView("v") {
        spark.range(20)
          .selectExpr(
            s"cast(1 as $dt) as c1",
            s"${genMapData(dt)} as c2",
            "map(c1, null) as c3",
            s"cast(null as map<$dt, $dt>) as c4")
          .createOrReplaceTempView("v")

        assertAggregateOnDataframe(
          spark.sql("SELECT count(*) FROM v GROUP BY c2"),
          3)
        assertAggregateOnDataframe(
          spark.sql("SELECT c2, count(*) FROM v GROUP BY c2"),
          3)
        assertAggregateOnDataframe(
          spark.sql("SELECT c1, c2, count(*) FROM v GROUP BY c1, c2"),
          3)
        assertAggregateOnDataframe(
          spark.sql("SELECT map(c1, c1) FROM v GROUP BY map(c1, c1)"),
          1)
        assertAggregateOnDataframe(
          spark.sql("SELECT map(c1, c1), count(*) FROM v GROUP BY map(c1, c1)"),
          1)
        assertAggregateOnDataframe(
          spark.sql("SELECT c3, count(*) FROM v GROUP BY c3"),
          1)
        assertAggregateOnDataframe(
          spark.sql("SELECT c4, count(*) FROM v GROUP BY c4"),
          1)
        assertAggregateOnDataframe(
          spark.sql("SELECT c1, c2, c3, c4, count(*) FROM v GROUP BY c1, c2, c3, c4"),
          3)
      }
    }
  }

  test("SPARK-46536 Support GROUP BY CalendarIntervalType") {
    val numRows = 50

    val dfSame = (0 until numRows)
      .map(_ => Tuple1(new CalendarInterval(1, 2, 3)))
      .toDF("c0")
      .groupBy($"c0")
      .count()
    assertAggregateOnDataframe(dfSame, 1)

    val dfDifferent = (0 until numRows)
      .map(i => Tuple1(new CalendarInterval(i, i, i)))
      .toDF("c0")
      .groupBy($"c0")
      .count()
    assertAggregateOnDataframe(dfDifferent, numRows)
  }

  test("SPARK-46779: Group by subquery with a cached relation") {
    withTempView("data") {
      sql(
        """create or replace temp view data(c1, c2) as values
          |(1, 2),
          |(1, 3),
          |(3, 7)""".stripMargin)
      sql("cache table data")
      val df = sql(
        """select c1, (select count(*) from data d1 where d1.c1 = d2.c1), count(c2)
          |from data d2 group by all""".stripMargin)
      checkAnswer(df, Row(1, 2, 2) :: Row(3, 1, 1) :: Nil)
    }
  }

  private def assertDecimalSumOverflow(
      df: DataFrame, ansiEnabled: Boolean, fnName: String, expectedAnswer: Row): Unit = {
    if (!ansiEnabled) {
      checkAnswer(df, expectedAnswer)
    } else {
      val e = intercept[ArithmeticException] {
        df.collect()
      }
      assert(e.getMessage.contains("cannot be represented as Decimal") ||
        e.getMessage.contains(s"Overflow in sum of decimals. Use 'try_$fnName' to tolerate " +
          s"overflow and return NULL instead."))
    }
  }

  def checkAggResultsForDecimalOverflow(aggFn: Column => Column, fnName: String): Unit = {
    Seq("true", "false").foreach { wholeStageEnabled =>
      withSQLConf((SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, wholeStageEnabled)) {
        Seq(true, false).foreach { ansiEnabled =>
          withSQLConf((SQLConf.ANSI_ENABLED.key, ansiEnabled.toString)) {
            val df0 = Seq(
              (BigDecimal("10000000000000000000"), 1),
              (BigDecimal("10000000000000000000"), 1),
              (BigDecimal("10000000000000000000"), 2)).toDF("decNum", "intNum")
            val df1 = Seq(
              (BigDecimal("10000000000000000000"), 2),
              (BigDecimal("10000000000000000000"), 2),
              (BigDecimal("10000000000000000000"), 2),
              (BigDecimal("10000000000000000000"), 2),
              (BigDecimal("10000000000000000000"), 2),
              (BigDecimal("10000000000000000000"), 2),
              (BigDecimal("10000000000000000000"), 2),
              (BigDecimal("10000000000000000000"), 2),
              (BigDecimal("10000000000000000000"), 2)).toDF("decNum", "intNum")
            val df = df0.union(df1)
            val df2 = df.withColumnRenamed("decNum", "decNum2").
              join(df, "intNum").agg(aggFn($"decNum"))

            val expectedAnswer = Row(null)
            assertDecimalSumOverflow(df2, ansiEnabled, fnName, expectedAnswer)

            val decStr = "1" + "0".repeat(19)
            val d1 = spark.range(0, 12, 1, 1)
            val d2 = d1.select(expr(s"cast('$decStr' as decimal (38, 18)) as d")).agg(aggFn($"d"))
            assertDecimalSumOverflow(d2, ansiEnabled, fnName, expectedAnswer)

            val d3 = spark.range(0, 1, 1, 1).union(spark.range(0, 11, 1, 1))
            val d4 = d3.select(expr(s"cast('$decStr' as decimal (38, 18)) as d")).agg(aggFn($"d"))
            assertDecimalSumOverflow(d4, ansiEnabled, fnName, expectedAnswer)

            val d5 = d3.select(expr(s"cast('$decStr' as decimal (38, 18)) as d"),
              lit(1).as("key")).groupBy("key").agg(aggFn($"d").alias("aggd")).select($"aggd")
            assertDecimalSumOverflow(d5, ansiEnabled, fnName, expectedAnswer)

            val nullsDf = spark.range(1, 4, 1).select(expr(s"cast(null as decimal(38,18)) as d"))

            val largeDecimals = Seq(BigDecimal("1"* 20 + ".123"), BigDecimal("9"* 20 + ".123")).
              toDF("d")
            assertDecimalSumOverflow(
              nullsDf.union(largeDecimals).agg(aggFn($"d")), ansiEnabled, fnName, expectedAnswer)

            val df3 = Seq(
              (BigDecimal("10000000000000000000"), 1),
              (BigDecimal("50000000000000000000"), 1),
              (BigDecimal("10000000000000000000"), 2)).toDF("decNum", "intNum")

            val df4 = Seq(
              (BigDecimal("10000000000000000000"), 1),
              (BigDecimal("10000000000000000000"), 1),
              (BigDecimal("10000000000000000000"), 2)).toDF("decNum", "intNum")

            val df5 = Seq(
              (BigDecimal("10000000000000000000"), 1),
              (BigDecimal("10000000000000000000"), 1),
              (BigDecimal("20000000000000000000"), 2)).toDF("decNum", "intNum")

            val df6 = df3.union(df4).union(df5)
            val df7 = df6.groupBy("intNum").agg(aggFn($"decNum"), countDistinct("decNum")).
              filter("intNum == 1")
            assertDecimalSumOverflow(df7, ansiEnabled, fnName, Row(1, null, 2))
          }
        }
      }
    }
  }

  test("SPARK-28067: Aggregate sum should not return wrong results for decimal overflow") {
    checkAggResultsForDecimalOverflow(c => sum(c), "sum")
  }

  test("SPARK-35955: Aggregate avg should not return wrong results for decimal overflow") {
    checkAggResultsForDecimalOverflow(c => avg(c), "avg")
  }

  test("SPARK-28224: Aggregate sum big decimal overflow") {
    val largeDecimals = spark.sparkContext.parallelize(
      DecimalData(BigDecimal("1"* 20 + ".123"), BigDecimal("1"* 20 + ".123")) ::
        DecimalData(BigDecimal("9"* 20 + ".123"), BigDecimal("9"* 20 + ".123")) :: Nil).toDF()

    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf((SQLConf.ANSI_ENABLED.key, ansiEnabled.toString)) {
        val structDf = largeDecimals.select("a").agg(sum("a"))
        assertDecimalSumOverflow(structDf, ansiEnabled, "sum", Row(null))
      }
    }
  }

  test("SPARK-32761: aggregating multiple distinct CONSTANT columns") {
     checkAnswer(sql("select count(distinct 2), count(distinct 2,3)"), Row(1, 1))
  }

  test("aggregating with various distinct expressions") {
    abstract class AggregateTestCaseBase(
        val query: String,
        val resultSeq: Seq[Seq[Row]],
        val hasExpandNodeInPlan: Boolean)
    case class AggregateTestCase(
        override val query: String,
        override val resultSeq: Seq[Seq[Row]],
        override val hasExpandNodeInPlan: Boolean)
      extends AggregateTestCaseBase(query, resultSeq, hasExpandNodeInPlan)
    case class AggregateTestCaseDefault(
        override val query: String)
      extends AggregateTestCaseBase(
        query,
        Seq(Seq(Row(0)), Seq(Row(1)), Seq(Row(1))),
        hasExpandNodeInPlan = true)

    val t = "t"
    val testCases: Seq[AggregateTestCaseBase] = Seq(
      AggregateTestCaseDefault(
        s"""SELECT COUNT(DISTINCT "col") FROM $t"""
      ),
      AggregateTestCaseDefault(
        s"SELECT COUNT(DISTINCT 1) FROM $t"
      ),
      AggregateTestCaseDefault(
        s"SELECT COUNT(DISTINCT 1 + 2) FROM $t"
      ),
      AggregateTestCaseDefault(
        s"SELECT COUNT(DISTINCT 1, 2, 1 + 2) FROM $t"
      ),
      AggregateTestCase(
        s"SELECT COUNT(1), COUNT(DISTINCT 1) FROM $t",
        Seq(Seq(Row(0, 0)), Seq(Row(1, 1)), Seq(Row(2, 1))),
        hasExpandNodeInPlan = true
      ),
      AggregateTestCaseDefault(
        s"""SELECT COUNT(DISTINCT 1, "col") FROM $t"""
      ),
      AggregateTestCaseDefault(
        s"""SELECT COUNT(DISTINCT collation("abc")) FROM $t"""
      ),
      AggregateTestCaseDefault(
        s"""SELECT COUNT(DISTINCT current_date()) FROM $t"""
      ),
      AggregateTestCaseDefault(
        s"""SELECT COUNT(DISTINCT array(1, 2)[1]) FROM $t"""
      ),
      AggregateTestCaseDefault(
        s"""SELECT COUNT(DISTINCT map(1, 2)[1]) FROM $t"""
      ),
      AggregateTestCaseDefault(
        s"""SELECT COUNT(DISTINCT struct(1, 2).col1) FROM $t"""
      ),
      AggregateTestCase(
        s"SELECT COUNT(DISTINCT 1) FROM $t GROUP BY col",
        Seq(Seq(), Seq(Row(1)), Seq(Row(1), Row(1))),
        hasExpandNodeInPlan = false
      ),
      AggregateTestCaseDefault(
        s"SELECT COUNT(DISTINCT 1) FROM $t WHERE 1 = 1"
      ),
      AggregateTestCase(
        s"SELECT COUNT(DISTINCT 1) FROM $t WHERE 1 = 0",
        Seq(Seq(Row(0)), Seq(Row(0)), Seq(Row(0))),
        hasExpandNodeInPlan = false
      ),
      AggregateTestCase(
        s"SELECT SUM(DISTINCT 1) FROM (SELECT COUNT(DISTINCT 1) FROM $t)",
        Seq(Seq(Row(1)), Seq(Row(1)), Seq(Row(1))),
        hasExpandNodeInPlan = false
      ),
      AggregateTestCase(
        s"SELECT SUM(DISTINCT 1) FROM (SELECT COUNT(1) FROM $t)",
        Seq(Seq(Row(1)), Seq(Row(1)), Seq(Row(1))),
        hasExpandNodeInPlan = false
      ),
      AggregateTestCase(
        s"SELECT SUM(1) FROM (SELECT COUNT(DISTINCT 1) FROM $t)",
        Seq(Seq(Row(1)), Seq(Row(1)), Seq(Row(1))),
        hasExpandNodeInPlan = false
      ),
      AggregateTestCaseDefault(
        s"SELECT SUM(x) FROM (SELECT COUNT(DISTINCT 1) AS x FROM $t)"),
      AggregateTestCase(
        s"""SELECT COUNT(DISTINCT 1), COUNT(DISTINCT "col") FROM $t""",
        Seq(Seq(Row(0, 0)), Seq(Row(1, 1)), Seq(Row(1, 1))),
        hasExpandNodeInPlan = true
      ),
      AggregateTestCase(
        s"""SELECT COUNT(DISTINCT 1), COUNT(DISTINCT col) FROM $t""",
        Seq(Seq(Row(0, 0)), Seq(Row(1, 1)), Seq(Row(1, 2))),
        hasExpandNodeInPlan = true
      )
    )
    withTable(t) {
      sql(s"create table $t(col int) using parquet")
      Seq(0, 1, 2).foreach(columnValue => {
        if (columnValue != 0) {
          sql(s"insert into $t(col) values($columnValue)")
        }
        testCases.foreach(testCase => {
          val query = sql(testCase.query)
          checkAnswer(query, testCase.resultSeq(columnValue))
          val hasExpandNodeInPlan = query.queryExecution.optimizedPlan.collectFirst {
            case _: Expand => true
          }.nonEmpty
          assert(hasExpandNodeInPlan == testCase.hasExpandNodeInPlan)
        })
      })
    }
  }

  test("SPARK-49261: Literals in grouping expressions shouldn't result in unresolved aggregation") {
    val data = Seq((1, 1.001d, 2), (2, 3.001d, 4), (2, 3.001, 4)).toDF("a", "b", "c")
    withTempView("v1") {
      data.createOrReplaceTempView("v1")
      val df =
        sql("""SELECT
              |  ROUND(SUM(b), 6) AS sum1,
              |  COUNT(DISTINCT a) AS count1,
              |  COUNT(DISTINCT c) AS count2
              |FROM (
              |  SELECT
              |    6 AS gb,
              |    *
              |  FROM v1
              |)
              |GROUP BY a, gb
              |""".stripMargin)
      checkAnswer(df, Row(1.001d, 1, 1) :: Row(6.002d, 1, 1) :: Nil)
    }
  }

  test("SPARK-52626: Support group by Time column") {
    val ts1 = "15:00:00"
    val ts2 = "22:00:00"
    val localTime = Seq(ts1, ts1, ts2).map(LocalTime.parse)
    val df = localTime.toDF("t").groupBy("t").count().orderBy("t")
    val expectedSchema =
      new StructType().add(StructField("t", TimeType())).add("count", LongType, false)
    assert (df.schema == expectedSchema)
    checkAnswer(df, Seq(Row(LocalTime.parse(ts1), 2), Row(LocalTime.parse(ts2), 1)))
  }

  test("SPARK-52660: Support aggregation of Time column when codegen is split") {
    val res = sql(
      "SELECT max(expr), MIN(expr) " +
        "FROM VALUES TIME'22:01:00', " +
        "TIME'22:00:00', " +
        "TIME'15:00:00', " +
        "TIME'22:01:00', " +
        "TIME'13:22:01', " +
        "TIME'03:00:00', " +
        "TIME'22:00:00', " +
        "TIME'17:45:00' AS tab(expr);")
    checkAnswer(
      res,
      Row(LocalTime.of(22, 1, 0), LocalTime.of(3, 0, 0)))
  }

  test("SPARK-53155: global lower aggregation should not be removed") {
    val df = emptyTestData
      .groupBy().agg(lit(1).as("col1"), lit(2).as("col2"), lit(3).as("col3"))
      .groupBy($"col1").agg(max("col1"))
    checkAnswer(df, Seq(Row(1, 1)))
  }

  test("kll_sketch_agg_bigint basic functionality") {
    val df = Seq(1, 2, 3, 4, 5).toDF("value")

    // Test with default k
    val sketch1 = df.agg(kll_sketch_agg_bigint($"value")).collect()(0)(0)
    assert(sketch1 != null)
    assert(sketch1.asInstanceOf[Array[Byte]].length > 0)

    // Test with explicit k
    val sketch2 = df.agg(kll_sketch_agg_bigint($"value", 400)).collect()(0)(0)
    assert(sketch2 != null)
    assert(sketch2.asInstanceOf[Array[Byte]].length > 0)

    // Test with column name
    val sketch3 = df.agg(kll_sketch_agg_bigint("value")).collect()(0)(0)
    assert(sketch3 != null)
  }

  test("kll_sketch_agg_float basic functionality") {
    val df = Seq(1.0f, 2.0f, 3.0f, 4.0f, 5.0f).toDF("value")

    val sketch = df.agg(kll_sketch_agg_float($"value")).collect()(0)(0)
    assert(sketch != null)
    assert(sketch.asInstanceOf[Array[Byte]].length > 0)

    // Test with k parameter
    val sketch2 = df.agg(kll_sketch_agg_float($"value", 300)).collect()(0)(0)
    assert(sketch2 != null)
  }

  test("kll_sketch_agg_double basic functionality") {
    val df = Seq(1.0, 2.0, 3.0, 4.0, 5.0).toDF("value")

    val sketch = df.agg(kll_sketch_agg_double($"value")).collect()(0)(0)
    assert(sketch != null)
    assert(sketch.asInstanceOf[Array[Byte]].length > 0)
  }

  test("kll_sketch_to_string functions") {
    val df = Seq(1, 2, 3, 4, 5).toDF("value")
    val sketchDf = df.agg(kll_sketch_agg_bigint($"value").alias("sketch"))

    val result = sketchDf.select(kll_sketch_to_string_bigint($"sketch")).collect()(0)(0)
    assert(result != null)
    assert(result.asInstanceOf[String].length > 0)
    assert(result.asInstanceOf[String].toLowerCase(Locale.ROOT).contains("kll"))
  }

  test("kll_sketch_get_n functions") {
    val df = Seq(1, 2, 3, 4, 5).toDF("value")
    val sketchDf = df.agg(kll_sketch_agg_bigint($"value").alias("sketch"))

    val n = sketchDf.select(kll_sketch_get_n_bigint($"sketch")).collect()(0)(0)
    assert(n == 5L)
  }

  test("kll_sketch_merge_bigint") {
    val df = Seq(1, 2, 3).toDF("value")
    val sketchDf = df.agg(kll_sketch_agg_bigint($"value").alias("sketch"))

    val merged = sketchDf.select(
      kll_sketch_merge_bigint($"sketch", $"sketch").alias("merged")
    ).collect()(0)(0)
    assert(merged != null)
    assert(merged.asInstanceOf[Array[Byte]].length > 0)
  }

  test("kll_sketch_get_quantile_bigint") {
    val df = Seq(1, 2, 3, 4, 5).toDF("value")
    val sketchDf = df.agg(kll_sketch_agg_bigint($"value").alias("sketch"))

    val quantile = sketchDf.select(
      kll_sketch_get_quantile_bigint($"sketch", lit(0.5))
    ).collect()(0)(0)
    assert(quantile.asInstanceOf[Long] >= 1 && quantile.asInstanceOf[Long] <= 5)

    // Test with array of ranks
    val quantiles = sketchDf.select(
      kll_sketch_get_quantile_bigint($"sketch", array(lit(0.25), lit(0.5), lit(0.75)))
    ).collect()(0)(0)
    assert(quantiles != null)
  }

  test("kll_sketch_get_rank_bigint") {
    val df = Seq(1, 2, 3, 4, 5).toDF("value")
    val sketchDf = df.agg(kll_sketch_agg_bigint($"value").alias("sketch"))

    val rank = sketchDf.select(
      kll_sketch_get_rank_bigint($"sketch", lit(3))
    ).collect()(0)(0)
    assert(rank.asInstanceOf[Double] >= 0.0 && rank.asInstanceOf[Double] <= 1.0)
  }

  test("kll_sketch float variants") {
    val df = Seq(1.0f, 2.0f, 3.0f, 4.0f, 5.0f).toDF("value")
    val sketchDf = df.agg(kll_sketch_agg_float($"value").alias("sketch"))

    // Test to_string
    val str = sketchDf.select(kll_sketch_to_string_float($"sketch")).collect()(0)(0)
    assert(str.asInstanceOf[String].toLowerCase(Locale.ROOT).contains("kll"))

    // Test get_n
    val n = sketchDf.select(kll_sketch_get_n_float($"sketch")).collect()(0)(0)
    assert(n == 5L)

    // Test merge
    val merged = sketchDf.select(
      kll_sketch_merge_float($"sketch", $"sketch")
    ).collect()(0)(0)
    assert(merged != null)

    // Test get_quantile
    val quantile = sketchDf.select(
      kll_sketch_get_quantile_float($"sketch", lit(0.5))
    ).collect()(0)(0)
    assert(quantile != null)

    // Test get_rank
    val rank = sketchDf.select(
      kll_sketch_get_rank_float($"sketch", lit(3.0f))
    ).collect()(0)(0)
    assert(rank.asInstanceOf[Double] >= 0.0 && rank.asInstanceOf[Double] <= 1.0)
  }

  test("kll_sketch double variants") {
    val df = Seq(1.0, 2.0, 3.0, 4.0, 5.0).toDF("value")
    val sketchDf = df.agg(kll_sketch_agg_double($"value").alias("sketch"))

    // Test to_string
    val str = sketchDf.select(kll_sketch_to_string_double($"sketch")).collect()(0)(0)
    assert(str.asInstanceOf[String].toLowerCase(Locale.ROOT).contains("kll"))

    // Test get_n
    val n = sketchDf.select(kll_sketch_get_n_double($"sketch")).collect()(0)(0)
    assert(n == 5L)

    // Test merge
    val merged = sketchDf.select(
      kll_sketch_merge_double($"sketch", $"sketch")
    ).collect()(0)(0)
    assert(merged != null)

    // Test get_quantile
    val quantile = sketchDf.select(
      kll_sketch_get_quantile_double($"sketch", lit(0.5))
    ).collect()(0)(0)
    assert(quantile != null)

    // Test get_rank
    val rank = sketchDf.select(
      kll_sketch_get_rank_double($"sketch", lit(3.0))
    ).collect()(0)(0)
    assert(rank.asInstanceOf[Double] >= 0.0 && rank.asInstanceOf[Double] <= 1.0)
  }

  Seq("bigint", "float", "double").foreach { valueType =>
    test(s"kll_sketch_merge_$valueType result has the k of left and the smallest min K") {
      def agg(n: Int, k: Int, name: String): DataFrame = spark.range(n).selectExpr(
        s"kll_sketch_agg_$valueType(CAST(id AS $valueType), $k) AS $name")
      // small is compacted, so merging it into big lowers the min K.
      val df = agg(10, 1000, "big").crossJoin(agg(100000, 100, "small"))
      def kAndMinK(l: String, r: String): Seq[String] = {
        val summary = df.selectExpr(
          s"kll_sketch_to_string_$valueType(kll_sketch_merge_$valueType($l, $r))")
          .head().getString(0)
        Seq("K", "Dynamic min K").map { name =>
          s"(?m)^ *$name +: ([0-9]+)".r.findFirstMatchIn(summary).get.group(1)
        }
      }
      assert(kAndMinK("big", "small") == Seq("1000", "100"))
      assert(kAndMinK("small", "big") == Seq("100", "100"))
    }
  }

  Seq("bigint", "float", "double").foreach { valueType =>
    test(s"kll_sketch $valueType getters with NULL requests") {
      val sketchDf = spark.range(-10, 20, 10).agg(
        expr(s"kll_sketch_agg_$valueType(CAST(id AS $valueType))").as("sketch"))
      Seq(
        ("quantile", "double", "0.5D", Seq(-10, 0, -10)),
        ("rank", valueType, s"CAST(10 AS $valueType)", Seq(2.0 / 3.0, 1.0, 2.0 / 3.0))
      ).foreach { case (getter, requestType, request, expected) =>
        val function = s"kll_sketch_get_${getter}_$valueType"
        val nullScalar = s"CAST(NULL AS $requestType)"
        val nullArray = s"CAST(NULL AS ARRAY<$requestType>)"
        checkAnswer(
          sketchDf.selectExpr(
            s"$function(sketch, array(NULL, $request, NULL))",
            s"$function(sketch, array($nullScalar, $nullScalar))",
            s"$function(sketch, $nullScalar)",
            s"$function(sketch, $nullArray)",
            s"$function(CAST(NULL AS BINARY), CAST(0 AS $requestType))",
            s"$function(CAST(NULL AS BINARY), array(CAST(0 AS $requestType)))"),
          Row(expected, Seq(expected.head, expected.head), null, null, null, null))
      }
    }

    test(s"kll_sketch $valueType getters reject NULL arrays requiring implicit casts") {
      Seq(false, true).foreach { ansiEnabled =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
          val sketchDf = spark.range(-10, 20, 10).agg(
            expr(s"kll_sketch_agg_$valueType(CAST(id AS $valueType))").as("sketch"))
          val (rank, nextRank, rankInputType) = if (valueType == "bigint") {
            ("3", "4", "INT")
          } else {
            ("3.0", "4.0", "DECIMAL(2,1)")
          }
          Seq(
            ("quantile", "DOUBLE", "0.5", "0.25", "DECIMAL(1,1)", Seq(0, -10)),
            ("rank", valueType.toUpperCase(Locale.ROOT), rank, nextRank, rankInputType,
              Seq(2.0 / 3.0, 2.0 / 3.0))
          ).foreach { case (getter, requestType, request, nextRequest, inputType, expected) =>
            val function = s"kll_sketch_get_${getter}_$valueType"
            val query = s"$function(sketch, array($request, NULL))"
            checkError(
              exception = intercept[AnalysisException] {
                sketchDf.selectExpr(query)
              },
              condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
              parameters = Map(
                "sqlExpr" -> s""""$query"""",
                "paramIndex" -> "second",
                "inputSql" -> s""""array($request, NULL)"""",
                "inputType" -> s""""ARRAY<$inputType>"""",
                "requiredType" -> s"""("$requestType" or "ARRAY<$requestType>")"""),
              context = ExpectedContext(fragment = query, start = 0, stop = query.length - 1))
            checkAnswer(
              sketchDf.selectExpr(s"$function(sketch, array($request, $nextRequest))"),
              Row(expected))
          }
        }
      }
    }

    test(s"kll_sketch_get_quantile_$valueType returns NULL for an empty sketch") {
      withSQLConf(SQLConf.LEGACY_KLL_SKETCH_GET_QUANTILE_FAIL_ON_EMPTY_SKETCH.key -> "false") {
        val function = s"kll_sketch_get_quantile_$valueType"
        val sketchAgg = s"kll_sketch_agg_$valueType(CAST(v AS $valueType))"
        // kll_sketch_agg_* returns a valid empty sketch for a group whose values are all NULL.
        val grouped = Seq(("a", Some(-10L)), ("a", Some(0L)), ("a", Some(10L)), ("b", None))
          .toDF("k", "v").groupBy("k").agg(expr(sketchAgg).as("sketch"))
        val quantiles = grouped.selectExpr("k", s"kll_sketch_get_n_$valueType(sketch)",
          s"$function(sketch, 0.5D)", s"$function(sketch, array(0.0D, 1.0D))",
          s"$function(sketch, CAST(array() AS ARRAY<DOUBLE>))")
        checkAnswer(quantiles, Seq(
          Row("a", 3L, 0, Seq(-10, 10), Seq.empty), Row("b", 0L, null, null, null)))
        assert(quantiles.schema.drop(2).forall(_.nullable))
        Seq("1.5D", "array(0.5D, -0.5D)").foreach { rank =>
          checkError(
            exception = intercept[SparkRuntimeException] {
              grouped.where($"k" === "b").selectExpr(s"$function(sketch, $rank)").collect()
            },
            condition = "KLL_SKETCH_INVALID_QUANTILE_RANGE",
            parameters = Map("functionName" -> toSQLId(function)))
        }
      }
    }

    test(s"kll_sketch_get_quantile_$valueType fails on an empty sketch in legacy mode") {
      withSQLConf(SQLConf.LEGACY_KLL_SKETCH_GET_QUANTILE_FAIL_ON_EMPTY_SKETCH.key -> "true") {
        val function = s"kll_sketch_get_quantile_$valueType"
        val sketchAgg = s"kll_sketch_agg_$valueType(CAST(v AS $valueType))"
        val grouped = Seq(("a", Some(7L)), ("b", None)).toDF("k", "v")
          .groupBy("k").agg(expr(sketchAgg).as("sketch"))
        val emptyRankArray = "CAST(array() AS ARRAY<DOUBLE>)"
        val quantiles = grouped.where($"k" === "a").selectExpr(
          s"$function(sketch, 0.5D)",
          s"$function(sketch, array(0.0D, 1.0D))",
          s"$function(sketch, $emptyRankArray)",
          s"$function(CAST(NULL AS BINARY), 0.5D)",
          s"$function(sketch, CAST(NULL AS DOUBLE))")
        assert(quantiles.schema.map(_.nullable) == Seq(false, false, false, true, true))
        checkAnswer(quantiles, Row(7L, Seq(7L, 7L), Seq.empty, null, null))

        // The legacy DataSketches path checks emptiness before it checks any rank.
        val emptySketch = grouped.where($"k" === "b")
        Seq("0.5D", "array(0.5D)", emptyRankArray, "1.5D", "array(0.5D, -0.5D)").foreach { rank =>
          checkError(
            exception = intercept[SparkRuntimeException] {
              emptySketch.selectExpr(s"$function(sketch, $rank)").collect()
            },
            condition = "KLL_INVALID_INPUT_SKETCH_BUFFER",
            parameters = Map("function" -> toSQLId(function)))
        }
      }
    }
  }

  test("kll_sketch_get_quantile count excludes empty sketches") {
    withSQLConf(SQLConf.LEGACY_KLL_SKETCH_GET_QUANTILE_FAIL_ON_EMPTY_SKETCH.key -> "false") {
      val grouped = Seq(("a", Some(1L)), ("b", None)).toDF("k", "v")
        .groupBy("k").agg(kll_sketch_agg_bigint($"v").as("sketch"))
      // Without nullable metadata, the optimizer replaces these with count(1), returning 2.
      checkAnswer(grouped.selectExpr(
        "count(kll_sketch_get_quantile_bigint(sketch, 0.5D))",
        "count(kll_sketch_get_quantile_bigint(sketch, array(0.5D)))"), Row(1L, 1L))
    }
  }

  test("kll_sketch_get_quantile validates inputs for an empty sketch") {
    withSQLConf(SQLConf.LEGACY_KLL_SKETCH_GET_QUANTILE_FAIL_ON_EMPTY_SKETCH.key -> "false") {
      val function = "kll_sketch_get_quantile_bigint"
      val noRows = spark.range(0).agg(kll_sketch_agg_bigint($"id").as("sketch"))
      checkAnswer(noRows.selectExpr(
        s"$function(sketch, 0.5D)", s"$function(sketch, array(0.5D, NULL))",
        s"$function(CAST(NULL AS BINARY), 1.5D)"), Row(null, null, null))
      Seq("X''", "substr(sketch, 1, 4)").foreach { buffer =>
        checkError(
          exception = intercept[SparkRuntimeException] {
            noRows.selectExpr(s"$function($buffer, 1.5D)").collect()
          },
          condition = "KLL_INVALID_INPUT_SKETCH_BUFFER",
          parameters = Map("function" -> toSQLId(function)))
      }
    }
  }

  test("kll_sketch with null values") {
    val df = Seq(Some(1), None, Some(3), Some(4), None).toDF("value")
    val sketchDf = df.agg(kll_sketch_agg_bigint($"value").alias("sketch"))

    val n = sketchDf.select(kll_sketch_get_n_bigint($"sketch")).collect()(0)(0)
    // Should only count non-null values
    assert(n == 3L)
  }

  test("kll_merge_agg_bigint basic functionality") {
    // Create two separate sketches
    val df1 = Seq(1, 2, 3).toDF("value")
    val df2 = Seq(4, 5, 6).toDF("value")

    val sketch1 = df1.agg(kll_sketch_agg_bigint($"value").alias("sketch"))
    val sketch2 = df2.agg(kll_sketch_agg_bigint($"value").alias("sketch"))

    // Union the sketches and merge them
    val merged = sketch1.union(sketch2)
      .agg(kll_merge_agg_bigint($"sketch").alias("merged_sketch"))

    // Verify the merged sketch contains all values
    val n = merged.select(kll_sketch_get_n_bigint($"merged_sketch")).collect()(0)(0)
    assert(n == 6L)

    // Test with explicit k parameter
    val mergedWithK = sketch1.union(sketch2)
      .agg(kll_merge_agg_bigint($"sketch", 400).alias("merged_sketch"))
    assert(mergedWithK.collect()(0)(0) != null)

    // Test with column name
    val mergedWithName = sketch1.union(sketch2)
      .agg(kll_merge_agg_bigint("sketch").alias("merged_sketch"))
    val n2 = mergedWithName.select(kll_sketch_get_n_bigint($"merged_sketch")).collect()(0)(0)
    assert(n2 == 6L)
  }

  test("kll_merge_agg_float basic functionality") {
    // Create two separate sketches
    val df1 = Seq(1.0f, 2.0f, 3.0f).toDF("value")
    val df2 = Seq(4.0f, 5.0f, 6.0f).toDF("value")

    val sketch1 = df1.agg(kll_sketch_agg_float($"value").alias("sketch"))
    val sketch2 = df2.agg(kll_sketch_agg_float($"value").alias("sketch"))

    // Union the sketches and merge them
    val merged = sketch1.union(sketch2)
      .agg(kll_merge_agg_float($"sketch").alias("merged_sketch"))

    // Verify the merged sketch contains all values
    val n = merged.select(kll_sketch_get_n_float($"merged_sketch")).collect()(0)(0)
    assert(n == 6L)

    // Test with explicit k parameter
    val mergedWithK = sketch1.union(sketch2)
      .agg(kll_merge_agg_float($"sketch", 300).alias("merged_sketch"))
    assert(mergedWithK.collect()(0)(0) != null)
  }

  test("kll_merge_agg_double basic functionality") {
    // Create two separate sketches
    val df1 = Seq(1.0, 2.0, 3.0).toDF("value")
    val df2 = Seq(4.0, 5.0, 6.0).toDF("value")

    val sketch1 = df1.agg(kll_sketch_agg_double($"value").alias("sketch"))
    val sketch2 = df2.agg(kll_sketch_agg_double($"value").alias("sketch"))

    // Union the sketches and merge them
    val merged = sketch1.union(sketch2)
      .agg(kll_merge_agg_double($"sketch").alias("merged_sketch"))

    // Verify the merged sketch contains all values
    val n = merged.select(kll_sketch_get_n_double($"merged_sketch")).collect()(0)(0)
    assert(n == 6L)

    // Test quantile on merged sketch
    val quantile = merged.select(
      kll_sketch_get_quantile_double($"merged_sketch", lit(0.5))
    ).collect()(0)(0)
    assert(quantile != null)
  }

  test("kll_merge_agg with different k values") {
    withSQLConf(SQLConf.LEGACY_KLL_MERGE_AGG_FIRST_INPUT_K.key -> "false") {
      // Create sketches with different k values
      val df1 = Seq(1, 2, 3).toDF("value")
      val df2 = Seq(4, 5, 6).toDF("value")

      val sketch1 = df1.agg(kll_sketch_agg_bigint($"value", 200).alias("sketch"))
      val sketch2 = df2.agg(kll_sketch_agg_bigint($"value", 400).alias("sketch"))

      // The k = 400 sketch comes first, so a first-input rule would give k = 400.
      val merged = sketch2.union(sketch1)
        .agg(kll_merge_agg_bigint($"sketch").alias("merged_sketch"))

      val bytes = merged.select($"merged_sketch").collect()(0).getAs[Array[Byte]](0)
      val s = KllSketchTestUtils.heapify("bigint", bytes)
      assert((s.getK, s.getN) == ((200, 6L)))
    }
  }

  test("kll_merge_agg with null values") {
    val df1 = Seq(1, 2, 3).toDF("value")
    val dfNull = Seq(Some(4), None, Some(6)).toDF("value")

    val sketch1 = df1.agg(kll_sketch_agg_bigint($"value").alias("sketch"))
    val sketchNull = dfNull.agg(kll_sketch_agg_bigint($"value").alias("sketch"))

    // Merge sketch with null - null should be ignored
    val merged = sketch1.union(sketchNull)
      .agg(kll_merge_agg_bigint($"sketch").alias("merged_sketch"))

    val n = merged.select(kll_sketch_get_n_bigint($"merged_sketch")).collect()(0)(0)
    assert(n == 5L)
  }

  test("SPARK-54179: tuple_sketch_agg_double basic functionality") {
    val df = Seq((1, 1.5), (2, 2.5), (3, 3.5), (1, 0.5), (2, 1.0)).toDF("key", "summary")

    // Test with default parameters
    val sketch1 = df.agg(tuple_sketch_agg_double($"key", $"summary")).collect()(0)(0)
    assert(sketch1 != null)
    assert(sketch1.asInstanceOf[Array[Byte]].length > 0)

    // Test with explicit lgNomEntries
    val sketch2 = df.agg(tuple_sketch_agg_double($"key", $"summary", 10)).collect()(0)(0)
    assert(sketch2 != null)
    assert(sketch2.asInstanceOf[Array[Byte]].length > 0)

    // Test with lgNomEntries and mode
    val sketch3 = df.agg(tuple_sketch_agg_double($"key", $"summary", 10, "sum")).collect()(0)(0)
    assert(sketch3 != null)

    // Test with column names
    val sketch4 = df.agg(tuple_sketch_agg_double("key", "summary")).collect()(0)(0)
    assert(sketch4 != null)
  }

  test("SPARK-54179: tuple_sketch_agg_integer basic functionality") {
    val df = Seq((1, 10), (2, 20), (3, 30), (1, 5), (2, 15)).toDF("key", "summary")

    // Test with default parameters
    val sketch1 = df.agg(tuple_sketch_agg_integer($"key", $"summary")).collect()(0)(0)
    assert(sketch1 != null)
    assert(sketch1.asInstanceOf[Array[Byte]].length > 0)

    // Test with explicit lgNomEntries
    val sketch2 = df.agg(tuple_sketch_agg_integer($"key", $"summary", 10)).collect()(0)(0)
    assert(sketch2 != null)

    // Test with lgNomEntries and mode
    val sketch3 = df.agg(tuple_sketch_agg_integer($"key", $"summary", 10, "max")).collect()(0)(0)
    assert(sketch3 != null)

    // Test with column names
    val sketch4 = df.agg(tuple_sketch_agg_integer("key", "summary", 10, "min")).collect()(0)(0)
    assert(sketch4 != null)
  }

  test("SPARK-54179: tuple_sketch_estimate and summary functions - double") {
    val df = Seq((1, 1.5), (2, 2.5), (3, 3.5), (1, 0.5), (2, 1.0)).toDF("key", "summary")
    val sketchDf = df.agg(tuple_sketch_agg_double($"key", $"summary").alias("sketch"))

    // Test estimate
    val estimate = sketchDf.select(tuple_sketch_estimate_double($"sketch")).collect()(0)(0)
    assert(estimate == 3.0)

    // Test summary with default mode (sum)
    val summary1 = sketchDf.select(tuple_sketch_summary_double($"sketch")).collect()(0)(0)
    assert(summary1 == 9.0)

    // Test summary with explicit mode
    val summary2 = sketchDf.select(tuple_sketch_summary_double($"sketch", "min")).collect()(0)(0)
    assert(summary2 == 2.0)

    // Test theta
    val theta = sketchDf.select(tuple_sketch_theta_double($"sketch")).collect()(0)(0)
    assert(theta != null)
    assert(theta.asInstanceOf[Double] > 0.0 && theta.asInstanceOf[Double] <= 1.0)

    // Test with column names
    val estimate2 = sketchDf.select(tuple_sketch_estimate_double("sketch")).collect()(0)(0)
    assert(estimate2 != null)
  }

  test("SPARK-54179: tuple_sketch_estimate and summary functions - integer") {
    val df = Seq((1, 10), (2, 20), (3, 30), (1, 5), (2, 15)).toDF("key", "summary")
    val sketchDf = df.agg(tuple_sketch_agg_integer($"key", $"summary").alias("sketch"))

    // Test estimate
    val estimate = sketchDf.select(tuple_sketch_estimate_integer($"sketch")).collect()(0)(0)
    assert(estimate == 3.0)

    // Test summary with default mode (sum)
    val summary1 = sketchDf.select(tuple_sketch_summary_integer($"sketch")).collect()(0)(0)
    assert(summary1 == 80)

    // Test summary with explicit mode
    val summary2 = sketchDf.select(tuple_sketch_summary_integer($"sketch", "max")).collect()(0)(0)
    assert(summary2 == 35)

    // Test theta
    val theta = sketchDf.select(tuple_sketch_theta_integer($"sketch")).collect()(0)(0)
    assert(theta != null)
    assert(theta.asInstanceOf[Double] > 0.0 && theta.asInstanceOf[Double] <= 1.0)

    // Test with column names
    val summary3 = sketchDf.select(tuple_sketch_summary_integer("sketch", "min")).collect()(0)(0)
    assert(summary3 == 15)
  }

  test("SPARK-54179: tuple_union_double basic functionality") {
    val df1 = Seq((1, 1.5), (2, 2.5)).toDF("key", "summary")
    val df2 = Seq((3, 3.5), (4, 4.5)).toDF("key", "summary")

    val sketch1Df = df1.agg(tuple_sketch_agg_double($"key", $"summary").alias("sketch"))
    val sketch2Df = df2.agg(tuple_sketch_agg_double($"key", $"summary").alias("sketch"))

    val joined = sketch1Df.crossJoin(sketch2Df.withColumnRenamed("sketch", "sketch2"))

    // Test union with default parameters
    val union1 = joined.select(tuple_union_double($"sketch", $"sketch2")).collect()(0)(0)
    assert(union1 != null)
    assert(union1.asInstanceOf[Array[Byte]].length > 0)

    // Test union with lgNomEntries
    val union2 = joined.select(tuple_union_double($"sketch", $"sketch2", 10)).collect()(0)(0)
    assert(union2 != null)

    // Test union with lgNomEntries and mode
    val union3 =
      joined.select(tuple_union_double($"sketch", $"sketch2", 10, "sum")).collect()(0)(0)
    assert(union3 != null)

    // Test with column names
    val union4 = joined.select(tuple_union_double("sketch", "sketch2")).collect()(0)(0)
    assert(union4 != null)

    // Verify estimate from union
    val estimate = joined
      .select(tuple_sketch_estimate_double(tuple_union_double($"sketch", $"sketch2")))
      .collect()(0)(0)
    assert(estimate == 4.0)
  }

  test("SPARK-54179: tuple_union_integer basic functionality") {
    val df1 = Seq((1, 10), (2, 20)).toDF("key", "summary")
    val df2 = Seq((3, 30), (4, 40)).toDF("key", "summary")

    val sketch1Df = df1.agg(tuple_sketch_agg_integer($"key", $"summary").alias("sketch"))
    val sketch2Df = df2.agg(tuple_sketch_agg_integer($"key", $"summary").alias("sketch"))

    val joined = sketch1Df.crossJoin(sketch2Df.withColumnRenamed("sketch", "sketch2"))

    // Test union with default parameters
    val union1 = joined.select(tuple_union_integer($"sketch", $"sketch2")).collect()(0)(0)
    assert(union1 != null)

    // Test union with lgNomEntries and mode
    val union2 = joined
      .select(tuple_union_integer($"sketch", $"sketch2", 10, "max"))
      .collect()(0)(0)
    assert(union2 != null)

    // Test with column names
    val union3 = joined.select(tuple_union_integer("sketch", "sketch2", 10)).collect()(0)(0)
    assert(union3 != null)

    // Verify estimate from union
    val estimate = joined
      .select(tuple_sketch_estimate_integer(tuple_union_integer($"sketch", $"sketch2")))
      .collect()(0)(0)
    assert(estimate == 4.0)
  }

  test("SPARK-54179: tuple_intersection_double basic functionality") {
    val df1 = Seq((1, 1.5), (2, 2.5), (3, 3.5)).toDF("key", "summary")
    val df2 = Seq((2, 1.0), (3, 2.0), (4, 3.0)).toDF("key", "summary")

    val sketch1Df = df1.agg(tuple_sketch_agg_double($"key", $"summary").alias("sketch"))
    val sketch2Df = df2.agg(tuple_sketch_agg_double($"key", $"summary").alias("sketch"))

    val joined = sketch1Df.crossJoin(sketch2Df.withColumnRenamed("sketch", "sketch2"))

    // Test intersection with default mode
    val intersection1 = joined
      .select(tuple_intersection_double($"sketch", $"sketch2"))
      .collect()(0)(0)
    assert(intersection1 != null)
    assert(intersection1.asInstanceOf[Array[Byte]].length > 0)

    // Test intersection with mode
    val intersection2 = joined
      .select(tuple_intersection_double($"sketch", $"sketch2", "sum"))
      .collect()(0)(0)
    assert(intersection2 != null)

    // Test with column names
    val intersection3 = joined
      .select(tuple_intersection_double("sketch", "sketch2", "min"))
      .collect()(0)(0)
    assert(intersection3 != null)

    // Verify estimate from intersection (keys 2 and 3 are common)
    val estimate = joined
      .select(tuple_sketch_estimate_double(tuple_intersection_double($"sketch", $"sketch2")))
      .collect()(0)(0)
    assert(estimate == 2.0)
  }

  test("SPARK-54179: tuple_intersection_integer basic functionality") {
    val df1 = Seq((1, 10), (2, 20), (3, 30)).toDF("key", "summary")
    val df2 = Seq((2, 15), (3, 25), (4, 35)).toDF("key", "summary")

    val sketch1Df = df1.agg(tuple_sketch_agg_integer($"key", $"summary").alias("sketch"))
    val sketch2Df = df2.agg(tuple_sketch_agg_integer($"key", $"summary").alias("sketch"))

    val joined = sketch1Df.crossJoin(sketch2Df.withColumnRenamed("sketch", "sketch2"))

    // Test intersection with default mode
    val intersection1 = joined
      .select(tuple_intersection_integer($"sketch", $"sketch2"))
      .collect()(0)(0)
    assert(intersection1 != null)

    // Test intersection with mode
    val intersection2 = joined
      .select(tuple_intersection_integer($"sketch", $"sketch2", "max"))
      .collect()(0)(0)
    assert(intersection2 != null)

    // Test with column names
    val intersection3 = joined
      .select(tuple_intersection_integer("sketch", "sketch2"))
      .collect()(0)(0)
    assert(intersection3 != null)

    // Verify estimate from intersection (keys 2 and 3 are common)
    val estimate = joined
      .select(tuple_sketch_estimate_integer(tuple_intersection_integer($"sketch", $"sketch2")))
      .collect()(0)(0)
    assert(estimate == 2.0)
  }

  test("SPARK-54179: tuple_difference_double basic functionality") {
    val df1 = Seq((1, 1.5), (2, 2.5), (3, 3.5)).toDF("key", "summary")
    val df2 = Seq((2, 1.0), (3, 2.0)).toDF("key", "summary")

    val sketch1Df = df1.agg(tuple_sketch_agg_double($"key", $"summary").alias("sketch"))
    val sketch2Df = df2.agg(tuple_sketch_agg_double($"key", $"summary").alias("sketch"))

    val joined = sketch1Df.crossJoin(sketch2Df.withColumnRenamed("sketch", "sketch2"))

    // Test difference
    val difference = joined
      .select(tuple_difference_double($"sketch", $"sketch2"))
      .collect()(0)(0)
    assert(difference != null)
    assert(difference.asInstanceOf[Array[Byte]].length > 0)

    // Test with column names
    val difference2 = joined
      .select(tuple_difference_double("sketch", "sketch2"))
      .collect()(0)(0)
    assert(difference2 != null)

    // Verify estimate from difference (only key 1 is unique to df1)
    val estimate = joined
      .select(tuple_sketch_estimate_double(tuple_difference_double($"sketch", $"sketch2")))
      .collect()(0)(0)
    assert(estimate == 1.0)
  }

  test("SPARK-54179: tuple_difference_integer basic functionality") {
    val df1 = Seq((1, 10), (2, 20), (3, 30)).toDF("key", "summary")
    val df2 = Seq((2, 15), (3, 25)).toDF("key", "summary")

    val sketch1Df = df1.agg(tuple_sketch_agg_integer($"key", $"summary").alias("sketch"))
    val sketch2Df = df2.agg(tuple_sketch_agg_integer($"key", $"summary").alias("sketch"))

    val joined = sketch1Df.crossJoin(sketch2Df.withColumnRenamed("sketch", "sketch2"))

    // Test difference
    val difference = joined
      .select(tuple_difference_integer($"sketch", $"sketch2"))
      .collect()(0)(0)
    assert(difference != null)

    // Test with column names
    val difference2 = joined
      .select(tuple_difference_integer("sketch", "sketch2"))
      .collect()(0)(0)
    assert(difference2 != null)

    // Verify estimate from difference (only key 1 is unique to df1)
    val estimate = joined
      .select(tuple_sketch_estimate_integer(tuple_difference_integer($"sketch", $"sketch2")))
      .collect()(0)(0)
    assert(estimate == 1.0)
  }

  test("SPARK-55558: tuple_difference_theta_double basic functionality") {
    val df1 = Seq((1, 1.5), (2, 2.5), (3, 3.5), (5, 5.5)).toDF("key", "summary")
    val df2 = Seq(1, 2, 4).toDF("value")

    val tupleSketchDf = df1.agg(tuple_sketch_agg_double($"key", $"summary").alias("tuple_sketch"))
    val thetaSketchDf = df2.agg(theta_sketch_agg($"value").alias("theta_sketch"))

    val joined = tupleSketchDf.crossJoin(thetaSketchDf)

    // Test difference (keys in tuple_sketch but not in theta_sketch: 3 and 5)
    val difference = joined
      .select(tuple_difference_theta_double($"tuple_sketch", $"theta_sketch"))
      .collect()(0)(0)
    assert(difference != null)
    assert(difference.asInstanceOf[Array[Byte]].length > 0)

    // Test with column names
    val difference2 = joined
      .select(tuple_difference_theta_double("tuple_sketch", "theta_sketch"))
      .collect()(0)(0)
    assert(difference2 != null)

    // Verify estimate from difference (keys 3 and 5 remain)
    val estimate = joined
      .select(tuple_sketch_estimate_double(
        tuple_difference_theta_double($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(estimate == 2.0)

    // Verify summary value from difference (3.5 + 5.5 = 9.0)
    val summary = joined
      .select(tuple_sketch_summary_double(
        tuple_difference_theta_double($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(summary == 9.0)
  }

  test("SPARK-55558: tuple_difference_theta_integer basic functionality") {
    val df1 = Seq((1, 10), (2, 20), (3, 30), (5, 50)).toDF("key", "summary")
    val df2 = Seq(1, 2, 4).toDF("value")

    val tupleSketchDf = df1.agg(tuple_sketch_agg_integer($"key", $"summary").alias("tuple_sketch"))
    val thetaSketchDf = df2.agg(theta_sketch_agg($"value").alias("theta_sketch"))

    val joined = tupleSketchDf.crossJoin(thetaSketchDf)

    // Test difference (keys in tuple_sketch but not in theta_sketch: 3 and 5)
    val difference = joined
      .select(tuple_difference_theta_integer($"tuple_sketch", $"theta_sketch"))
      .collect()(0)(0)
    assert(difference != null)

    // Test with column names
    val difference2 = joined
      .select(tuple_difference_theta_integer("tuple_sketch", "theta_sketch"))
      .collect()(0)(0)
    assert(difference2 != null)

    // Verify estimate from difference (keys 3 and 5 remain)
    val estimate = joined
      .select(tuple_sketch_estimate_integer(
        tuple_difference_theta_integer($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(estimate == 2.0)

    // Verify summary value from difference (30 + 50 = 80)
    val summary = joined
      .select(tuple_sketch_summary_integer(
        tuple_difference_theta_integer($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(summary == 80)
  }

  test("SPARK-55558: tuple_intersection_theta_double basic functionality") {
    val df1 = Seq((1, 1.5), (2, 2.5), (3, 3.5)).toDF("key", "summary")
    val df2 = Seq(2, 3, 4).toDF("value")

    val tupleSketchDf = df1.agg(tuple_sketch_agg_double($"key", $"summary").alias("tuple_sketch"))
    val thetaSketchDf = df2.agg(theta_sketch_agg($"value").alias("theta_sketch"))

    val joined = tupleSketchDf.crossJoin(thetaSketchDf)

    // Test intersection with default mode
    val intersection1 = joined
      .select(tuple_intersection_theta_double($"tuple_sketch", $"theta_sketch"))
      .collect()(0)(0)
    assert(intersection1 != null)
    assert(intersection1.asInstanceOf[Array[Byte]].length > 0)

    // Test intersection with mode
    val intersection2 = joined
      .select(tuple_intersection_theta_double($"tuple_sketch", $"theta_sketch", "sum"))
      .collect()(0)(0)
    assert(intersection2 != null)

    // Test with column names and min mode
    val intersection3 = joined
      .select(tuple_intersection_theta_double("tuple_sketch", "theta_sketch", "min"))
      .collect()(0)(0)
    assert(intersection3 != null)

    // Verify estimate from intersection (keys 2 and 3 are common)
    val estimate = joined
      .select(tuple_sketch_estimate_double(
        tuple_intersection_theta_double($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(estimate == 2.0)

    // Verify summary value from intersection (2.5 + 3.5 = 6.0)
    val summary = joined
      .select(tuple_sketch_summary_double(
        tuple_intersection_theta_double($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(summary == 6.0)
  }

  test("SPARK-55558: tuple_intersection_theta_integer basic functionality") {
    val df1 = Seq((1, 10), (2, 20), (3, 30)).toDF("key", "summary")
    val df2 = Seq(2, 3, 4).toDF("value")

    val tupleSketchDf = df1.agg(tuple_sketch_agg_integer($"key", $"summary").alias("tuple_sketch"))
    val thetaSketchDf = df2.agg(theta_sketch_agg($"value").alias("theta_sketch"))

    val joined = tupleSketchDf.crossJoin(thetaSketchDf)

    // Test intersection with default mode
    val intersection1 = joined
      .select(tuple_intersection_theta_integer($"tuple_sketch", $"theta_sketch"))
      .collect()(0)(0)
    assert(intersection1 != null)

    // Test intersection with mode
    val intersection2 = joined
      .select(tuple_intersection_theta_integer($"tuple_sketch", $"theta_sketch", "max"))
      .collect()(0)(0)
    assert(intersection2 != null)

    // Test with column names
    val intersection3 = joined
      .select(tuple_intersection_theta_integer("tuple_sketch", "theta_sketch"))
      .collect()(0)(0)
    assert(intersection3 != null)

    // Verify estimate from intersection (keys 2 and 3 are common)
    val estimate = joined
      .select(tuple_sketch_estimate_integer(
        tuple_intersection_theta_integer($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(estimate == 2.0)

    // Verify summary value from intersection (20 + 30 = 50)
    val summary = joined
      .select(tuple_sketch_summary_integer(
        tuple_intersection_theta_integer($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(summary == 50)
  }

  test("SPARK-55558: tuple_union_theta_double basic functionality") {
    val df1 = Seq((1, 1.5), (2, 2.5)).toDF("key", "summary")
    val df2 = Seq(3, 4).toDF("value")

    val tupleSketchDf = df1.agg(tuple_sketch_agg_double($"key", $"summary").alias("tuple_sketch"))
    val thetaSketchDf = df2.agg(theta_sketch_agg($"value").alias("theta_sketch"))

    val joined = tupleSketchDf.crossJoin(thetaSketchDf)

    // Test union with default parameters
    val union1 = joined
      .select(tuple_union_theta_double($"tuple_sketch", $"theta_sketch"))
      .collect()(0)(0)
    assert(union1 != null)
    assert(union1.asInstanceOf[Array[Byte]].length > 0)

    // Test union with lgNomEntries
    val union2 = joined
      .select(tuple_union_theta_double($"tuple_sketch", $"theta_sketch", 10))
      .collect()(0)(0)
    assert(union2 != null)

    // Test union with lgNomEntries and mode
    val union3 = joined
      .select(tuple_union_theta_double($"tuple_sketch", $"theta_sketch", 10, "sum"))
      .collect()(0)(0)
    assert(union3 != null)

    // Test with column names
    val union4 = joined
      .select(tuple_union_theta_double("tuple_sketch", "theta_sketch"))
      .collect()(0)(0)
    assert(union4 != null)

    // Verify estimate from union (all 4 keys: 1, 2, 3, 4)
    val estimate = joined
      .select(tuple_sketch_estimate_double(
        tuple_union_theta_double($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(estimate == 4.0)

    // Verify summary value from union (1.5 + 2.5 + 0.0 + 0.0 = 4.0)
    // Theta sketch entries (3, 4) get default value 0.0 for sum mode
    val summary = joined
      .select(tuple_sketch_summary_double(
        tuple_union_theta_double($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(summary == 4.0)
  }

  test("SPARK-55558: tuple_union_theta_integer basic functionality") {
    val df1 = Seq((1, 10), (2, 20)).toDF("key", "summary")
    val df2 = Seq(3, 4).toDF("value")

    val tupleSketchDf = df1.agg(tuple_sketch_agg_integer($"key", $"summary").alias("tuple_sketch"))
    val thetaSketchDf = df2.agg(theta_sketch_agg($"value").alias("theta_sketch"))

    val joined = tupleSketchDf.crossJoin(thetaSketchDf)

    // Test union with default parameters
    val union1 = joined
      .select(tuple_union_theta_integer($"tuple_sketch", $"theta_sketch"))
      .collect()(0)(0)
    assert(union1 != null)

    // Test union with lgNomEntries and mode
    val union2 = joined
      .select(tuple_union_theta_integer($"tuple_sketch", $"theta_sketch", 10, "max"))
      .collect()(0)(0)
    assert(union2 != null)

    // Test with column names and lgNomEntries
    val union3 = joined
      .select(tuple_union_theta_integer("tuple_sketch", "theta_sketch", 10))
      .collect()(0)(0)
    assert(union3 != null)

    // Verify estimate from union (all 4 keys: 1, 2, 3, 4)
    val estimate = joined
      .select(tuple_sketch_estimate_integer(
        tuple_union_theta_integer($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(estimate == 4.0)

    // Verify summary value from union (10 + 20 + 0 + 0 = 30)
    // Theta sketch entries (3, 4) get default value 0 for sum mode
    val summary = joined
      .select(tuple_sketch_summary_integer(
        tuple_union_theta_integer($"tuple_sketch", $"theta_sketch")))
      .collect()(0)(0)
    assert(summary == 30)
  }

  test("SPARK-54179: tuple_union_agg_double basic functionality") {
    val df1 = Seq((1, 1, 1.5), (1, 2, 2.5)).toDF("id", "key", "summary")
    val df2 = Seq((1, 3, 3.5), (1, 4, 4.5)).toDF("id", "key", "summary")

    val sketch1Df = df1
      .groupBy("id")
      .agg(tuple_sketch_agg_double($"key", $"summary")
        .alias("sketch"))
    val sketch2Df = df2
      .groupBy("id")
      .agg(tuple_sketch_agg_double($"key", $"summary")
        .alias("sketch"))

    val combined = sketch1Df.union(sketch2Df)

    // Test union_agg with default parameters
    val union1 = combined
      .groupBy("id")
      .agg(tuple_union_agg_double($"sketch"))
      .collect()(0)(1)
    assert(union1 != null)
    assert(union1.asInstanceOf[Array[Byte]].length > 0)

    // Test union_agg with lgNomEntries
    val union2 = combined
      .groupBy("id")
      .agg(tuple_union_agg_double($"sketch", 10))
      .collect()(0)(1)
    assert(union2 != null)

    // Test union_agg with lgNomEntries and mode
    val union3 = combined
      .groupBy("id")
      .agg(tuple_union_agg_double($"sketch", 10, "sum"))
      .collect()(0)(1)
    assert(union3 != null)

    // Test with column name
    val union4 = combined
      .groupBy("id")
      .agg(tuple_union_agg_double("sketch"))
      .collect()(0)(1)
    assert(union4 != null)

    // Verify estimate from union_agg (keys 1, 2, 3, 4 should all be present)
    val estimateResult = combined
      .groupBy("id")
      .agg(tuple_union_agg_double($"sketch").alias("union_sketch"))
      .select(tuple_sketch_estimate_double($"union_sketch"))
      .collect()(0)(0)
    assert(estimateResult == 4.0)
  }

  test("SPARK-54179: tuple_union_agg_integer basic functionality") {
    val df1 = Seq((1, 1, 10), (1, 2, 20)).toDF("id", "key", "summary")
    val df2 = Seq((1, 3, 30), (1, 4, 40)).toDF("id", "key", "summary")

    val sketch1Df = df1
      .groupBy("id")
      .agg(tuple_sketch_agg_integer($"key", $"summary")
        .alias("sketch"))
    val sketch2Df = df2
      .groupBy("id")
      .agg(tuple_sketch_agg_integer($"key", $"summary")
        .alias("sketch"))

    val combined = sketch1Df.union(sketch2Df)

    // Test union_agg with default parameters
    val union1 = combined
      .groupBy("id")
      .agg(tuple_union_agg_integer($"sketch"))
      .collect()(0)(1)
    assert(union1 != null)

    // Test union_agg with lgNomEntries and mode
    val union2 = combined
      .groupBy("id")
      .agg(tuple_union_agg_integer($"sketch", 10, "max"))
      .collect()(0)(1)
    assert(union2 != null)

    // Test with column name
    val union3 = combined
      .groupBy("id")
      .agg(tuple_union_agg_integer("sketch", 10))
      .collect()(0)(1)
    assert(union3 != null)

    // Verify estimate from union_agg (keys 1, 2, 3, 4 should all be present)
    val estimateResult = combined
      .groupBy("id")
      .agg(tuple_union_agg_integer($"sketch").alias("union_sketch"))
      .select(tuple_sketch_estimate_integer($"union_sketch"))
      .collect()(0)(0)
    assert(estimateResult == 4.0)
  }

  test("SPARK-54179: tuple_intersection_agg_double basic functionality") {
    val df1 = Seq((1, 1, 1.5), (1, 2, 2.5), (1, 3, 3.5)).toDF("id", "key", "summary")
    val df2 = Seq((1, 2, 1.0), (1, 3, 2.0), (1, 4, 3.0)).toDF("id", "key", "summary")

    val sketch1Df = df1
      .groupBy("id")
      .agg(tuple_sketch_agg_double($"key", $"summary")
        .alias("sketch"))
    val sketch2Df = df2
      .groupBy("id")
      .agg(tuple_sketch_agg_double($"key", $"summary")
        .alias("sketch"))

    val combined = sketch1Df.union(sketch2Df)

    // Test intersection_agg with default mode
    val intersection1 = combined
      .groupBy("id")
      .agg(tuple_intersection_agg_double($"sketch"))
      .collect()(0)(1)
    assert(intersection1 != null)
    assert(intersection1.asInstanceOf[Array[Byte]].length > 0)

    // Test intersection_agg with mode
    val intersection2 = combined
      .groupBy("id")
      .agg(tuple_intersection_agg_double($"sketch", "sum"))
      .collect()(0)(1)
    assert(intersection2 != null)

    // Test with column name
    val intersection3 = combined
      .groupBy("id")
      .agg(tuple_intersection_agg_double("sketch", "min"))
      .collect()(0)(1)
    assert(intersection3 != null)

    // Verify estimate from intersection_agg (keys 2 and 3 are common)
    val estimateResult = combined
      .groupBy("id")
      .agg(tuple_intersection_agg_double($"sketch").alias("intersection_sketch"))
      .select(tuple_sketch_estimate_double($"intersection_sketch"))
      .collect()(0)(0)
    assert(estimateResult == 2.0)
  }

  test("SPARK-54179: tuple_intersection_agg_integer basic functionality") {
    val df1 = Seq((1, 1, 10), (1, 2, 20), (1, 3, 30)).toDF("id", "key", "summary")
    val df2 = Seq((1, 2, 15), (1, 3, 25), (1, 4, 35)).toDF("id", "key", "summary")

    val sketch1Df = df1
      .groupBy("id")
      .agg(tuple_sketch_agg_integer($"key", $"summary")
        .alias("sketch"))
    val sketch2Df = df2
      .groupBy("id")
      .agg(tuple_sketch_agg_integer($"key", $"summary")
        .alias("sketch"))

    val combined = sketch1Df.union(sketch2Df)

    // Test intersection_agg with default mode
    val intersection1 = combined
      .groupBy("id")
      .agg(tuple_intersection_agg_integer($"sketch"))
      .collect()(0)(1)
    assert(intersection1 != null)

    // Test intersection_agg with mode
    val intersection2 = combined
      .groupBy("id")
      .agg(tuple_intersection_agg_integer($"sketch", "max"))
      .collect()(0)(1)
    assert(intersection2 != null)

    // Test with column name
    val intersection3 = combined
      .groupBy("id")
      .agg(tuple_intersection_agg_integer("sketch"))
      .collect()(0)(1)
    assert(intersection3 != null)

    // Verify estimate from intersection_agg (keys 2 and 3 are common)
    val estimateResult = combined
      .groupBy("id")
      .agg(tuple_intersection_agg_integer($"sketch").alias("intersection_sketch"))
      .select(tuple_sketch_estimate_integer($"intersection_sketch"))
      .collect()(0)(0)
    assert(estimateResult == 2.0)
  }

  private val intersectionSketchFunctions = Map(
    "theta_intersection_agg" ->
      ("theta_sketch_agg(id)", "theta_intersection_agg", "theta_sketch_estimate"),
    "tuple_intersection_agg_double" ->
      ("tuple_sketch_agg_double(id, 1.0D)",
        "tuple_intersection_agg_double", "tuple_sketch_estimate_double"),
    "tuple_intersection_agg_integer" ->
      ("tuple_sketch_agg_integer(id, 1)",
        "tuple_intersection_agg_integer", "tuple_sketch_estimate_integer")
  )

  namedGridTest(
    "SPARK-59975: intersection returns an empty sketch for all-null input")(
    intersectionSketchFunctions) {
    case (_, intersection, estimate) =>
      val rows = spark.sparkContext.parallelize(Seq.fill(4)(Row(null)), 2)
      val schema = new StructType().add("sketch", BinaryType)
      withTempView("intersection_null_inputs") {
        spark.createDataFrame(rows, schema).createOrReplaceTempView("intersection_null_inputs")
        checkAnswer(
          sql(s"""
            |SELECT CAST($estimate($intersection(sketch)) AS DOUBLE)
            |FROM intersection_null_inputs
            |""".stripMargin),
          Row(0.0))
      }
  }

  namedGridTest(
    "SPARK-59975: intersection skips null-only partials for mixed groups")(
    intersectionSketchFunctions) {
    case (buildSketch, intersection, estimate) =>
      val sketch = sql(s"SELECT $buildSketch FROM range(1, 3)").head().getAs[Array[Byte]](0)
      // Group 0 is all-null. Group 1 has a null-only partial and a populated partial.
      val partitions = Seq(
        Seq(Row(0, null), Row(1, null)),
        Seq(Row(0, null), Row(1, sketch)))
      val rows = spark.sparkContext.parallelize(partitions, partitions.size).flatMap(_.iterator)
      val schema = new StructType().add("group_id", IntegerType).add("sketch", BinaryType)
      withTempView("intersection_mixed_inputs") {
        spark.createDataFrame(rows, schema).createOrReplaceTempView("intersection_mixed_inputs")
        checkAnswer(
          sql(s"""
            |SELECT group_id, CAST($estimate($intersection(sketch)) AS DOUBLE)
            |FROM intersection_mixed_inputs
            |GROUP BY group_id
            |""".stripMargin),
          Seq(Row(0, 0.0), Row(1, 2.0)))
      }
  }

  namedGridTest(
    "SPARK-59975: intersection skips empty partitions in a global aggregate")(
    intersectionSketchFunctions) {
    case (buildSketch, intersection, estimate) =>
      val sketch = sql(s"SELECT $buildSketch FROM range(1, 3)").head().getAs[Array[Byte]](0)
      // The first partition is empty, but a global aggregate still emits and serializes
      // a default partial buffer for it.
      val rows = spark.sparkContext.parallelize(Seq(Row(sketch)), 2)
      val schema = new StructType().add("sketch", BinaryType)
      withTempView("intersection_empty_partition") {
        spark.createDataFrame(rows, schema).createOrReplaceTempView("intersection_empty_partition")
        checkAnswer(
          sql(s"""
            |SELECT CAST($estimate($intersection(sketch)) AS DOUBLE)
            |FROM intersection_empty_partition
            |""".stripMargin),
          Row(2.0))
        // Zero input rows return an empty sketch.
        checkAnswer(
          sql(s"""
            |SELECT CAST($estimate($intersection(sketch)) AS DOUBLE)
            |FROM intersection_empty_partition
            |WHERE false
            |""".stripMargin),
          Row(0.0))
      }
  }

  namedGridTest(
    "SPARK-59975: intersection with multiple DISTINCT aggregates")(
    intersectionSketchFunctions) {
    case (buildSketch, intersection, estimate) =>
      val sketch = sql(s"SELECT $buildSketch FROM range(1, 3)").head().getAs[Array[Byte]](0)
      withTempView("intersection_distinct_inputs") {
        Seq((1, 10, sketch), (2, 20, sketch)).toDF("a", "b", "sketch")
          .createOrReplaceTempView("intersection_distinct_inputs")
        // RewriteDistinctAggregates sets the intersection input to NULL on the expanded rows
        // of each DISTINCT group, so the intersection sees all-NULL groups.
        val df = sql(s"""
          |SELECT
          |  CAST($estimate($intersection(sketch)) AS DOUBLE),
          |  count(DISTINCT a),
          |  count(DISTINCT b)
          |FROM intersection_distinct_inputs
          |""".stripMargin)
        assert(df.queryExecution.optimizedPlan.collectFirst { case e: Expand => e }.nonEmpty)
        checkAnswer(df, Row(2.0, 2L, 2L))
      }
  }

  namedGridTest(
    "SPARK-59975: intersection window aggregate over a frame with only null sketches")(
    intersectionSketchFunctions) {
    case (buildSketch, intersection, estimate) =>
      val sketch = sql(s"SELECT $buildSketch FROM range(1, 3)").head().getAs[Array[Byte]](0)
      withTempView("intersection_window_inputs") {
        Seq[(Int, Array[Byte])]((1, null), (2, sketch)).toDF("id", "sketch")
          .createOrReplaceTempView("intersection_window_inputs")
        // A window aggregate evaluates the frame buffer directly, without serializing it.
        checkAnswer(
          sql(s"""
            |SELECT
            |  id,
            |  CAST($estimate($intersection(sketch) OVER (
            |    ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW)) AS DOUBLE)
            |FROM intersection_window_inputs
            |""".stripMargin),
          Seq(Row(1, 0.0), Row(2, 2.0)))
      }
  }

  test("SPARK-54179: tuple_sketch_agg + operations + estimate comprehensive test - double") {
    val df1 = Seq((1, "a", 1.0), (1, "a", 2.0), (1, "b", 3.0), (1, "c", 4.0))
      .toDF("id", "key", "summary")
    df1.createOrReplaceTempView("tuple_df1")

    val df2 = Seq((1, "a", 0.5), (1, "c", 1.5), (1, "d", 2.5), (1, "e", 3.5))
      .toDF("id", "key", "summary")
    df2.createOrReplaceTempView("tuple_df2")

    // Test tuple_sketch_agg and estimate via DataFrame
    val res1 = df1
      .groupBy("id")
      .agg(tuple_sketch_agg_double($"key", $"summary").as("sketch"))
      .withColumn("estimate", tuple_sketch_estimate_double($"sketch"))
      .withColumn("summary_total", tuple_sketch_summary_double($"sketch"))

    val row1 = res1.collect()(0)
    assert(row1.getAs[Double]("estimate") >= 3.0) // at least 3 distinct keys
    assert(row1.getAs[Double]("summary_total") > 0.0)

    // Test via SQL
    val res2 = sql("""
      SELECT
        id,
        tuple_sketch_agg_double(key, summary) as sketch,
        tuple_sketch_estimate_double(tuple_sketch_agg_double(key, summary)) as estimate,
        tuple_sketch_summary_double(tuple_sketch_agg_double(key, summary)) as summary_total
      FROM tuple_df1
      GROUP BY id
    """)

    val row2 = res2.collect()(0)
    assert(row2.getAs[Double]("estimate") >= 3.0)
    assert(row2.getAs[Double]("summary_total") > 0.0)

    // Test union operations
    val sketch1 = df1
      .groupBy("id")
      .agg(tuple_sketch_agg_double($"key", $"summary")
        .as("sketch"))
    val sketch2 = df2
      .groupBy("id")
      .agg(tuple_sketch_agg_double($"key", $"summary")
        .as("sketch"))

    val unionResult = sketch1
      .union(sketch2)
      .groupBy("id")
      .agg(tuple_union_agg_double($"sketch").as("union_sketch"))
      .withColumn("union_estimate", tuple_sketch_estimate_double($"union_sketch"))

    val unionRow = unionResult.collect()(0)
    assert(unionRow.getAs[Double]("union_estimate") >= 5.0) // union should have 5 distinct keys

    // Test intersection
    val joined = sketch1.crossJoin(sketch2.withColumnRenamed("sketch", "sketch2"))
    val intersectionResult = joined
      .withColumn("intersection_sketch", tuple_intersection_double($"sketch", $"sketch2"))
      .withColumn("intersection_estimate", tuple_sketch_estimate_double($"intersection_sketch"))

    val intersectionRow = intersectionResult.collect()(0)
    assert(intersectionRow.getAs[Double]("intersection_estimate") >= 2.0) // a and c are common

    // Test difference
    val differenceResult = joined
      .withColumn("difference_sketch", tuple_difference_double($"sketch", $"sketch2"))
      .withColumn("difference_estimate", tuple_sketch_estimate_double($"difference_sketch"))

    val differenceRow = differenceResult.collect()(0)
    assert(differenceRow.getAs[Double]("difference_estimate") >= 1.0) // b is unique to df1
  }

  test("SPARK-54179: tuple_sketch_agg + operations + estimate comprehensive test - integer") {
    val df1 = Seq((1, "a", 10), (1, "a", 20), (1, "b", 30), (1, "c", 40))
      .toDF("id", "key", "summary")

    val df2 = Seq((1, "a", 5), (1, "c", 15), (1, "d", 25), (1, "e", 35))
      .toDF("id", "key", "summary")

    // Test tuple_sketch_agg and estimate
    val res1 = df1
      .groupBy("id")
      .agg(tuple_sketch_agg_integer($"key", $"summary").as("sketch"))
      .withColumn("estimate", tuple_sketch_estimate_integer($"sketch"))
      .withColumn("summary_total", tuple_sketch_summary_integer($"sketch"))

    val row1 = res1.collect()(0)
    assert(row1.getAs[Double]("estimate") >= 3.0)
    assert(row1.getAs[Long]("summary_total") > 0)

    // Test with different modes
    val resMax = df1
      .groupBy("id")
      .agg(tuple_sketch_agg_integer($"key", $"summary", 12, "max").as("sketch"))
      .withColumn("summary_max", tuple_sketch_summary_integer($"sketch", "max"))

    val rowMax = resMax.collect()(0)
    assert(rowMax.getAs[Long]("summary_max") > 0)

    // Test union with mode
    val sketch1 = df1
      .groupBy("id")
      .agg(tuple_sketch_agg_integer($"key", $"summary")
        .as("sketch"))
    val sketch2 = df2
      .groupBy("id")
      .agg(tuple_sketch_agg_integer($"key", $"summary")
        .as("sketch"))

    val unionResult = sketch1
      .union(sketch2)
      .groupBy("id")
      .agg(tuple_union_agg_integer($"sketch", 12, "sum").as("union_sketch"))
      .withColumn("union_estimate", tuple_sketch_estimate_integer($"union_sketch"))

    val unionRow = unionResult.collect()(0)
    assert(unionRow.getAs[Double]("union_estimate") >= 5.0)
  }

  test("SPARK-54179: tuple_sketch with null values") {
    val df = Seq((1, Some(10)), (2, Some(20)), (3, None)).toDF("key", "summary")

    // Null summaries should be handled
    val sketch = df.agg(tuple_sketch_agg_integer($"key", $"summary").alias("sketch"))
    val estimate = sketch
      .select(tuple_sketch_estimate_integer($"sketch"))
      .collect()(0)(0)
    assert(estimate != null)
    assert(estimate.asInstanceOf[Double] == 2.0)
  }

  // The (theta, (hash, summary) entries sorted by hash) of a serialized tuple sketch.
  private def tupleSketchContent(
      flavor: String,
      bytes: Array[Byte]): (Long, Seq[(Long, Double)]) = {
    val mem = Memory.wrap(bytes)
    val sketch = flavor match {
      case "double" => TupleSketches.heapifySketch(mem, new DoubleSummaryDeserializer())
      case "integer" => TupleSketches.heapifySketch(mem, new IntegerSummaryDeserializer())
    }
    val entries = ArrayBuffer.empty[(Long, Double)]
    val it = sketch.iterator()
    while (it.next()) {
      val value = it.getSummary match {
        case s: DoubleSummary => s.getValue
        case s: IntegerSummary => s.getValue.toDouble
      }
      entries += ((it.getHash, value))
    }
    (sketch.getThetaLong, entries.sortBy(_._1).toSeq)
  }

  // A Complete-mode aggregate serializes the update sketch directly, while Partial + Final merges
  // the partial sketches into a union, which trims to k entries. Both must return that sketch.
  for ((flavor, summType) <- Seq("double" -> "double", "integer" -> "int"); lg <- Seq(5, 10);
       completeConf <- Seq(
         SQLConf.BYPASS_PARTIAL_AGGREGATION.key,
         SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key)) {
    test(s"SPARK-60240: tuple_sketch_agg_$flavor with $completeConf returns the trimmed " +
        s"sketch of Partial + Final mode [lg=$lg]") {
      val k = 1 << lg
      val keysPerGroup = 3 * k
      // Each of the 3 groups gets keys 0 until keysPerGroup, each key twice. One input partition,
      // so that combineAdjacentAggregation needs no shuffle to collapse Partial and Final.
      val data = spark.range(0, 6L * keysPerGroup, 1, 1).toDF("id")
        .withColumn("pk", $"id" % 3)
        .withColumn("key", ($"id" / 3).cast("long") % keysPerGroup)
        .withColumn("summ", ($"id" % 100 + 1).cast(summType))

      def sketches(complete: Boolean): Map[Long, (Long, Seq[(Long, Double)])] = {
        val confs = Map(
          SQLConf.BYPASS_PARTIAL_AGGREGATION.key -> "false",
          SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") +
          (completeConf -> complete.toString)
        withSQLConf(confs.toSeq: _*) {
          val df = data.groupBy("pk").agg(expr(s"tuple_sketch_agg_$flavor(key, summ, $lg)"))
          val rows = df.collect()
          val modes = collect(df.queryExecution.executedPlan) {
            case a: BaseAggregateExec => a.aggregateExpressions.map(_.mode)
          }.flatten
          val expectedModes = if (complete) Set(Complete) else Set(Partial, Final)
          assert(modes.toSet == expectedModes,
            s"expected modes $expectedModes:\n${df.queryExecution.executedPlan}")
          rows.map(r => r.getLong(0) -> tupleSketchContent(flavor, r.getAs[Array[Byte]](1))).toMap
        }
      }

      val expected = sketches(complete = false)
      val actual = sketches(complete = true)
      assert(expected.size == 3)
      (expected.toSeq ++ actual.toSeq).foreach { case (pk, (theta, entries)) =>
        val retained = entries.size
        assert(theta < Long.MaxValue && retained == k,
          s"pk=$pk: expected an estimation-mode sketch with k=$k entries, got theta=$theta " +
            s"and $retained entries")
      }
      val same = actual == expected
      assert(same, "Complete mode must return the sketch of Partial + Final mode")
    }
  }

  // A window over the whole partition builds the same sketch as a GROUP BY of that partition.
  // Key `keyv % 100` leaves 90 distinct keys per partition, each seen twice, so at lg=5
  // distinct > 2 * 2^5 and both builds sample. The 3 partitions hold the same keys in different
  // orders.
  for ((flavor, summType) <- Seq("double" -> "double", "integer" -> "int");
       mode <- Seq("sum", "min", "max", "alwaysone")) {
    test(s"SPARK-60240: tuple_sketch_agg_$flavor window equals GROUP BY [estimation] mode=$mode") {
      val lg = 5
      withTempView("tuple_build_data") {
        spark.range(600).toDF("id")
          .withColumn("pk", $"id" % 3)
          .withColumn("keyv",
            when($"id" % 10 === 0, lit(null).cast("long")).otherwise($"id" % 400))
          .withColumn("summ",
            when($"id" % 7 === 0, lit(null).cast(summType))
              .otherwise(($"id" % 100 + 1).cast(summType)))
          .createOrReplaceTempView("tuple_build_data")

        val agg = s"tuple_sketch_agg_$flavor(keyv % 100, summ, $lg, '$mode')"
        val readBack =
          s"tuple_sketch_estimate_$flavor(sk), tuple_sketch_theta_$flavor(sk), " +
            s"CAST(tuple_sketch_summary_$flavor(sk, '$mode') AS DOUBLE)"
        def byPk(query: String): Map[Long, Seq[(Double, Double, Double)]] =
          sql(query).collect().toSeq
            .map(r => (r.getLong(0), (r.getDouble(1), r.getDouble(2), r.getDouble(3))))
            .groupBy(_._1).map { case (pk, rows) => pk -> rows.map(_._2).distinct }

        val distinctPerPk = sql(
          "SELECT pk, COUNT(DISTINCT keyv % 100) FROM tuple_build_data " +
            "WHERE keyv IS NOT NULL AND summ IS NOT NULL GROUP BY pk").collect()
        assert(
          distinctPerPk.length == 3 && distinctPerPk.forall(_.getLong(1) > 2 * (1 << lg)),
          s"expected > ${2 * (1 << lg)} distinct keys per pk, got ${distinctPerPk.mkString}")

        val window = byPk(s"SELECT pk, $readBack FROM " +
          s"(SELECT pk, $agg OVER (PARTITION BY pk) AS sk FROM tuple_build_data)")
        val groupBy = byPk(s"SELECT pk, $readBack FROM " +
          s"(SELECT pk, $agg AS sk FROM tuple_build_data GROUP BY pk)")
        assert(window.size == 3 && window.values.forall(_.size == 1),
          s"every row of a window partition must see the same sketch: $window")
        assert((window.values ++ groupBy.values).forall(_.forall(_._2 < 1.0)),
          "expected theta < 1 (estimation mode) for every sketch")
        // (estimate, theta, summary) per pk.
        assert(window == groupBy, s"window $window vs GROUP BY $groupBy")
      }
    }
  }

  // Numerical-equivalence property (sql-core layer).
  //
  // Sweeps the (p, p', s, n) lattice where the widened-cast SUM peel fires
  // and asserts that the optimized result matches an external java.math.BigDecimal
  // reference computed in pure Scala. Domain is restricted to the non-overflow
  // regime so the peeled LONG accumulator cannot wrap.
  //
  // Non-overflow bound: with |unscaled(x)| < 10^p, p <= 8, n <= 1000,
  // worst-case accumulator is 1000 * (10^8 - 1) < 10^12 << 2^63.
  //
  // A wide-target-scale fixed witness (p=8, p'=30, s=2) is exercised below
  // as a unit case to guarantee a hand-enumerated boundary even if the
  // property generator shrinks.

  private case class PeelDomain(p: Int, pPrime: Int, s: Int)

  private val peelDomainGen: Gen[PeelDomain] = (for {
    p <- Gen.choose(1, 8)
    pPrime <- Gen.choose(math.max(p + 1, 9), 28)
    s <- Gen.choose(0, p)
  } yield PeelDomain(p, pPrime, s))
    .retryUntil(d => d.p + 10 <= 18 && d.p < d.pPrime && d.pPrime + 10 <= 38)

  // Reference SUM via java.math.BigDecimal at the widened target scale.
  // Inside the non-overflow domain (|sum unscaled| < 10^(p+10)) this is
  // bit-exact equivalent to both the peeled and the baseline plan, so we
  // can pin the peeled result against an external oracle without depending
  // on a baseline plan we no longer exercise.
  private def referenceSum(
      unscaledLongs: Seq[Long], d: PeelDomain): java.math.BigDecimal = {
    if (unscaledLongs.isEmpty) {
      null
    } else {
      val acc = unscaledLongs
        .map(u => java.math.BigDecimal.valueOf(u, d.s))
        .foldLeft(java.math.BigDecimal.ZERO)(_.add(_))
      acc.setScale(d.s)
    }
  }

  private def sumCastResult(
      unscaledLongs: Seq[Long], d: PeelDomain): java.math.BigDecimal = {
    // Use an explicit DecimalType(p, s) schema rather than Scala-tuple
    // inference. createDataFrame on Tuple1[java.math.BigDecimal] infers
    // DecimalType.SYSTEM_DEFAULT (38, 18), which would force the subsequent
    // CAST to widen from (38, 18) -> (pPrime, s) rather than from the
    // intended narrow (p, s) -> (pPrime, s) widening, defeating the
    // WidenedDecimalChild trigger and silently exercising the wrong rule arm.
    val rows = unscaledLongs.map(u => Row(java.math.BigDecimal.valueOf(u, d.s)))
    val schema = StructType(StructField("x", DecimalType(d.p, d.s)) :: Nil)
    val df = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
    assert(df.schema("x").dataType == DecimalType(d.p, d.s),
      s"expected inner schema DecimalType(${d.p}, ${d.s}), got ${df.schema("x").dataType}")
    df.select(sum(col("x").cast(DecimalType(d.pPrime, d.s))).as("s"))
      .collect()(0).getDecimal(0)
  }

  test("SPARK-56627: DecimalAggregates widened-Cast SUM peel -- numerical " +
      "equivalence property (sql-core layer)") {
    val combinedGen: Gen[(PeelDomain, List[Long])] = for {
      d <- peelDomainGen
      upper = math.pow(10, d.p).toLong - 1
      n <- Gen.choose(1, 1000)
      xs <- Gen.listOfN(n, Gen.choose(-upper, upper))
    } yield (d, xs)
    forAll(combinedGen, minSuccessful(20), sizeRange(0)) { case (d, xs) =>
      val r = sumCastResult(xs, d)
      val ref = referenceSum(xs, d)
      assert(r.compareTo(ref) == 0,
        s"peel result diverges from BigDecimal reference for " +
          s"PeelDomain(p=${d.p}, pPrime=${d.pPrime}, s=${d.s}), n=${xs.size}, " +
          s"sample=${xs.take(3)}, got=$r ref=$ref")
    }
  }

  // Wide target-scale fixed witness: (p=8, p'=30, s=2). Hand-enumerated so a
  // wide target scale case is always exercised even if property shrinks.
  test("SPARK-56627: SUM(CAST(dec(8,2) AS dec(30,2))) matches BigDecimal " +
      "reference (wide-target-scale fixed witness, sql-core)") {
    val d = PeelDomain(8, 30, 2)
    val xs = Seq(0L, 1L, -1L, 99999999L, -99999999L, 12345678L, -87654321L)
    val r = sumCastResult(xs, d)
    val ref = referenceSum(xs, d)
    assert(r.compareTo(ref) == 0, s"got=$r ref=$ref")
  }

  // AVG widened-Cast peel: equivalence property (sql-core layer).
  //
  // Oracle: peel(AVG(CAST(x AS dec(pPrime, s)))) must be observationally
  // identical to the existing fast path on AVG(x) directly. Both arms in
  // Optimizer.DecimalAggregates produce
  //   Cast(Divide(Avg(UnscaledValue(<inner>)), Lit(10^s, Double)),
  //        DecimalType(<outerP>, s + 4))
  // and the peel arm makes <inner> equal to the user's column, so the
  // Double-divide dividends are bit-identical between the two paths; only
  // the outer Cast target precision differs (pPrime+4 vs p+4), a widening
  // precision Cast that preserves numerical value. We therefore assert
  // BigDecimal.compareTo == 0 (value equality across differing precisions).
  //
  // Domain: pPrime in [p+1, 11] -- the band where pPrime + 4 <= MAX_DOUBLE_DIGITS
  // so the new arm fires and the existing un-widened arm would also have
  // matched the outer Cast (allowing comparison against AVG(x) as oracle).
  // The inner DataFrame schema is constructed as DecimalType(p, s) explicitly
  // (NOT via tuple-inference, which would infer DecimalType.SYSTEM_DEFAULT and
  // silently route through a DIFFERENT rule arm than intended).
  private case class AvgDomain(p: Int, pPrime: Int, s: Int)

  private val avgDomainGen: Gen[AvgDomain] = (for {
    p <- Gen.choose(1, 10)
    pPrime <- Gen.choose(p + 1, 11)
    s <- Gen.choose(0, p)
  } yield AvgDomain(p, pPrime, s))

  private def avgInputDf(unscaledLongs: Seq[Long], d: AvgDomain) = {
    val rows = unscaledLongs.map(u => Row(java.math.BigDecimal.valueOf(u, d.s)))
    val schema = StructType(StructField("x", DecimalType(d.p, d.s)) :: Nil)
    val df = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
    assert(df.schema("x").dataType == DecimalType(d.p, d.s),
      s"expected inner schema DecimalType(${d.p}, ${d.s}), got ${df.schema("x").dataType}")
    df
  }

  private def avgCastResult(
      unscaledLongs: Seq[Long], d: AvgDomain): java.math.BigDecimal = {
    avgInputDf(unscaledLongs, d)
      .select(avg(col("x").cast(DecimalType(d.pPrime, d.s))).as("a"))
      .collect()(0).getDecimal(0)
  }

  private def avgDirectResult(
      unscaledLongs: Seq[Long], d: AvgDomain): java.math.BigDecimal = {
    avgInputDf(unscaledLongs, d)
      .select(avg(col("x")).as("a"))
      .collect()(0).getDecimal(0)
  }

  test("SPARK-56627: DecimalAggregates widened-Cast AVG peel -- " +
      "equivalence vs unpeeled AVG (sql-core)") {
    val combinedGen: Gen[(AvgDomain, List[Long])] = for {
      d <- avgDomainGen
      upper = math.pow(10, d.p).toLong - 1
      n <- Gen.choose(1, 1000)
      xs <- Gen.listOfN(n, Gen.choose(-upper, upper))
    } yield (d, xs)
    forAll(combinedGen, minSuccessful(20), sizeRange(0)) { case (d, xs) =>
      val peeled = avgCastResult(xs, d)
      val direct = avgDirectResult(xs, d)
      // BigDecimal.compareTo ignores trailing-zero precision differences:
      // peeled has output DecimalType(pPrime+4, s+4), direct has
      // DecimalType(p+4, s+4). Both wrap the same Double-divide bit pattern
      // so the underlying value is identical.
      assert(peeled.compareTo(direct) == 0,
        s"peeled AVG diverges from unpeeled AVG for " +
          s"AvgDomain(p=${d.p}, pPrime=${d.pPrime}, s=${d.s}), n=${xs.size}, " +
          s"sample=${xs.take(3)}, peeled=$peeled direct=$direct")
    }
  }

  // Wider-pPrime regime: when pPrime + 4 > MAX_DOUBLE_DIGITS the AVG peel arm
  // is intentionally NOT fired so the un-rewritten Decimal-exact path is
  // preserved. Witness: (p=4, p'=20, s=2) -- pPrime + 4 = 24 > 15. Asserts
  // non-null result and the expected widened output schema; rule shape is
  // covered by the catalyst-layer suite.
  test("SPARK-56627: AVG(CAST(dec(4,2) AS dec(20,2))) yields " +
      "widened output schema (Decimal-exact path preserved)") {
    val rows = Seq(123L, -456L, 789L, 0L)
      .map(u => Row(java.math.BigDecimal.valueOf(u, 2)))
    val schema = StructType(StructField("x", DecimalType(4, 2)) :: Nil)
    val df = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
      .select(avg(col("x").cast(DecimalType(20, 2))).as("a"))
    val row = df.collect()(0)
    assert(!row.isNullAt(0), s"expected non-null AVG, got null; df schema = ${df.schema}")
    val outType = df.schema("a").dataType.asInstanceOf[DecimalType]
    // Un-rewritten Average.dataType = bounded(pPrime + 4, s + 4) = (24, 6).
    assert(outType.precision == 24 && outType.scale == 6,
      s"expected DecimalType(24, 6) from un-rewritten AVG, got $outType")
  }

  private def objectHashAggs(df: DataFrame): Seq[ObjectHashAggregateExec] =
    collect(df.queryExecution.executedPlan) { case agg: ObjectHashAggregateExec => agg }

  private def sizeFallbacks(aggs: Seq[ObjectHashAggregateExec]): Long =
    aggs.map(_.metrics("numTasksFallBackedOnSize").value).sum

  // The largest, over `aggs`, of an aggregate's accounted hash map sizes, added up over its tasks
  // (0 when no task set it).
  private def peakAccountedSize(aggs: Seq[ObjectHashAggregateExec]): Long =
    aggs.map(_.metrics("peakAccountedHashMapSize").value).max

  private def withSizeFallbackConf(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.USE_OBJECT_HASH_AGG.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD.key -> "128",
        // One input partition needs no shuffle, so its Partial and Final aggregates combine into
        // one Complete aggregate.
        SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
      f
    }
  }

  // 20000 values of about 55 bytes in 4 groups: collect_list accounts about 2.5 MB for them.
  private def narrowValues(numPartitions: Int): DataFrame =
    spark.range(0, 20000, 1, numPartitions)
      .select(($"id" % 4).as("key"), concat(lit("v" * 50), $"id".cast("string")).as("value"))

  test("SPARK-62487: ObjectHashAggregate falls back to sort-based aggregation on the accounted " +
      "hash map size (Complete)") {
    def aggDf: DataFrame =
      narrowValues(1).groupBy($"key").agg(array_sort(collect_list($"value")).as("values"))
    withSizeFallbackConf {
      val expected = Seq("-1", "0").map { disabled =>
        withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> disabled) {
          val control = aggDf
          val rows = control.collect().toSeq
          val aggs = objectHashAggs(control)
          assert(aggs.flatMap(_.aggregateExpressions.map(_.mode)).toSet == Set(Complete))
          assert(aggs.map(_.metrics("numTasksFallBacked").value).sum == 0)
          assert(sizeFallbacks(aggs) == 0 && peakAccountedSize(aggs) == 0)
          rows
        }
      }.head
      assert(expected.length == 4)

      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "1g") {
        val tracked = aggDf
        checkAnswer(tracked, expected)
        val aggs = objectHashAggs(tracked)
        assert(aggs.map(_.metrics("numTasksFallBacked").value).sum == 0)
        // At least the 20000 values' bytes, at most the whole accounted map.
        assert(peakAccountedSize(aggs) > 20000L * 55 && peakAccountedSize(aggs) < 4L * 1000000)
      }

      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "64k") {
        val treatment = aggDf
        checkAnswer(treatment, expected)
        val aggs = objectHashAggs(treatment)
        assert(sizeFallbacks(aggs) == 1)
        assert(aggs.map(_.metrics("numTasksFallBacked").value).sum == 1)
        // Measured when the fallback happened: the first row at or above the threshold.
        assert(peakAccountedSize(aggs) >= 64 * 1024 && peakAccountedSize(aggs) < 64 * 1024 + 1024)
      }
    }
  }

  test("SPARK-62487: the size fallback in Partial and Final aggregates of collect_list and " +
      "collect_set") {
    // 4 input partitions, so a Partial aggregate per partition (about 0.6 MB each) and a Final
    // one that merges all of them (about 2.3 MB for collect_list, 2.7 MB for collect_set):
    // only the Final aggregate reaches 1 MB.
    withSizeFallbackConf {
      for (collectFn <- Seq[Column => Column](collect_list, collect_set)) {
        def aggDf: DataFrame =
          narrowValues(4).groupBy($"key").agg(array_sort(collectFn($"value")).as("values"))
        val expected = withSQLConf(
            SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "-1") {
          aggDf.collect().toSeq
        }
        withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "1m") {
          val df = aggDf
          checkAnswer(df, expected)
          val aggs = objectHashAggs(df)
          val (partial, others) = aggs.partition(_.aggregateExpressions.forall(_.mode == Partial))
          val (finalAgg, _) = others.partition(_.aggregateExpressions.forall(_.mode == Final))
          assert(partial.length == 1 && finalAgg.length == 1, df.queryExecution.executedPlan)
          assert(sizeFallbacks(partial) == 0)
          // The 4 Partial tasks' sizes, each under 1 MB, added up.
          assert(peakAccountedSize(partial) > 0 && peakAccountedSize(partial) < 4 * 1024 * 1024)
          assert(sizeFallbacks(finalAgg) == 1)
          assert(peakAccountedSize(finalAgg) >= 1024 * 1024)
        }
      }
    }
  }

  test("SPARK-62487: a few large values in one group trigger the size fallback") {
    // 20000 narrow values (about 2.5 MB) in 4 groups, then 20 values of 512 KB in group 0.
    withSizeFallbackConf {
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "4m") {
        val df = spark.range(0, 20020, 1, 1)
          .select(
            when($"id" >= 20000, lit(0L)).otherwise($"id" % 4).as("key"),
            when($"id" >= 20000, repeat(lit("x"), 512 * 1024))
              .otherwise(concat(lit("v" * 40), $"id".cast("string"))).as("value"))
          .groupBy($"key")
          .agg(sum(length($"value")).as("total"), size(collect_list($"value")).as("n"))
        checkAnswer(df, (0 until 4).map { key =>
          val ids = (key until 20000 by 4).map(_.toLong)
          val large = if (key == 0) 20 else 0
          Row(key.toLong, ids.map(40L + _.toString.length).sum + large * 512L * 1024,
            ids.length + large)
        })
        assert(sizeFallbacks(objectHashAggs(df)) == 1)
      }
    }
  }

  test("SPARK-62487: collect_list of structs built by an expression is accounted") {
    // struct(...) evaluates to a GenericInternalRow, which collect_list deep-copies.
    withSizeFallbackConf {
      def aggDf: DataFrame = narrowValues(1).groupBy($"key")
        .agg(size(collect_list(struct($"key", $"value"))).as("n"))
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "1g") {
        val df = aggDf
        checkAnswer(df, (0 until 4).map(key => Row(key.toLong, 5000)))
        // Each struct: its row, value array and string (the key's box is cached and counts 0),
        // over 100 bytes.
        assert(peakAccountedSize(objectHashAggs(df)) > 20000L * 100)
      }
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "64k") {
        val df = aggDf
        checkAnswer(df, (0 until 4).map(key => Row(key.toLong, 5000)))
        assert(sizeFallbacks(objectHashAggs(df)) == 1)
      }
    }
  }

  test("SPARK-62487: a hash map with a single group does not fall back on size") {
    withSizeFallbackConf {
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "1k") {
        val df = spark.range(0, 20000, 1, 1)
          .groupBy(($"id" % 1).as("key"))
          .agg(size(collect_list($"id")).as("n"))
        checkAnswer(df, Row(0L, 20000))
        val aggs = objectHashAggs(df)
        assert(aggs.map(_.metrics("numTasksFallBacked").value).sum == 0)
        // The ids read from the input column count: the boxes of all but the 128 the JVM caches,
        // at least 16 bytes each, several times what the list's slots alone reach.
        assert(peakAccountedSize(aggs) >= (20000 - 128) * 16L)
      }
    }
  }

  test("SPARK-62487: a hash map with exactly two groups falls back on size") {
    // Two groups from the first rows on: the map reaches 64 KB with two entries and input left.
    withSizeFallbackConf {
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "64k") {
        val df = spark.range(0, 20000, 1, 1)
          .select(($"id" % 2).as("key"), concat(lit("v" * 50), $"id".cast("string")).as("value"))
          .groupBy($"key")
          .agg(size(collect_list($"value")).as("n"))
        checkAnswer(df, Seq(Row(0L, 10000), Row(1L, 10000)))
        val aggs = objectHashAggs(df)
        assert(sizeFallbacks(aggs) == 1)
        assert(aggs.map(_.metrics("numTasksFallBacked").value).sum == 1)
      }
    }
  }

  test("SPARK-62487: a group past the size threshold alone falls back on a second group's row") {
    // Group 0's 2000 values (over 110 KB) pass 64 KB while the map holds that group alone, which
    // can't fall back. Group 1 has 2 rows: only on its first does the map hold two groups with
    // input left, so the fallback happens there, after all of group 0 was counted.
    withSizeFallbackConf {
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "64k") {
        val df = spark.range(0, 2002, 1, 1)
          .select(when($"id" < 2000, lit(0L)).otherwise(lit(1L)).as("key"),
            concat(lit("v" * 50), $"id".cast("string")).as("value"))
          .groupBy($"key")
          .agg(size(collect_list($"value")).as("n"))
        checkAnswer(df, Seq(Row(0L, 2000), Row(1L, 2)))
        val aggs = objectHashAggs(df)
        assert(sizeFallbacks(aggs) == 1)
        assert(peakAccountedSize(aggs) > 2000L * 55)
      }
    }
  }

  test("SPARK-62487: the size fallback needs input left after the row that reaches it") {
    // As above, but group 1 has only the last row: the map holds two groups past 64 KB only once
    // no input is left, when falling back would sort the whole map and free nothing.
    withSizeFallbackConf {
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "64k") {
        val df = spark.range(0, 2001, 1, 1)
          .select(when($"id" < 2000, lit(0L)).otherwise(lit(1L)).as("key"),
            concat(lit("v" * 50), $"id".cast("string")).as("value"))
          .groupBy($"key")
          .agg(size(collect_list($"value")).as("n"))
        checkAnswer(df, Seq(Row(0L, 2000), Row(1L, 1)))
        val aggs = objectHashAggs(df)
        assert(sizeFallbacks(aggs) == 0)
        assert(aggs.map(_.metrics("numTasksFallBacked").value).sum == 0)
        assert(peakAccountedSize(aggs) > 2000L * 55)
      }
    }
  }

  test("SPARK-62487: collect_set of collated strings gives the same rows with the size " +
      "threshold set") {
    // 3 partitions of 100 values, each in lower and upper case: the Final aggregate merges three
    // partial buffers of 28-30 byte strings, whose collation keys fill the key projection's
    // buffer, and the values that differ only in case collapse under UTF8_LCASE.
    withSizeFallbackConf {
      def aggDf: DataFrame = spark.range(0, 600, 1, 3)
        .select(concat(lit("p"), ($"id" / 2).cast("long").cast("string"), lit("-"),
          repeat(lit("x"), 25)).as("base"), ($"id" % 2 === 0).as("lower"))
        .select(lit(0L).as("key"),
          collate(when($"lower", $"base").otherwise(upper($"base")), "UTF8_LCASE").as("value"))
        .groupBy($"key")
        .agg(size(collect_set($"value")).as("n"))
      for (threshold <- Seq("-1", "1g")) {
        withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> threshold) {
          val df = aggDf
          checkAnswer(df, Row(0L, 300))
          assert(objectHashAggs(df).flatMap(_.aggregateExpressions.map(_.mode)).toSet ==
            Set(Partial, Final))
        }
      }
    }
  }

  test("SPARK-62487: the size threshold needs grouping keys and an accounted aggregate") {
    withSizeFallbackConf {
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "1") {
        val noGrouping = spark.range(0, 20000, 1, 1).agg(size(collect_list($"id")))
        // percentile_approx buffers are not accounted, so only the entry-count threshold applies.
        val notAccounted = spark.range(0, 20000, 1, 1).groupBy(($"id" % 4).as("key"))
          .agg(percentile_approx($"id", lit(0.5), lit(100)).as("p"))
        for ((df, numRows) <- Seq((noGrouping, 1), (notAccounted, 4))) {
          assert(df.collect().length == numRows)
          val aggs = objectHashAggs(df)
          assert(aggs.nonEmpty)
          assert(aggs.map(_.metrics("numTasksFallBacked").value).sum == 0)
          assert(sizeFallbacks(aggs) == 0 && peakAccountedSize(aggs) == 0)
        }
        checkAnswer(noGrouping, Row(20000))
      }
    }
  }

  test("SPARK-62487: an entry-count fallback in the accounted hash phase is not a size fallback") {
    // 4 groups, an entry-count threshold of 2 and a size threshold far above the map.
    withSizeFallbackConf {
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD.key -> "2",
          SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "1g") {
        val df = narrowValues(1).groupBy($"key").agg(size(collect_list($"value")).as("n"))
        checkAnswer(df, (0 until 4).map(key => Row(key.toLong, 5000)))
        val aggs = objectHashAggs(df)
        assert(aggs.map(_.metrics("numTasksFallBacked").value).sum == 1)
        assert(sizeFallbacks(aggs) == 0)
        // Recorded when the entry-count fallback ended the hash phase.
        assert(peakAccountedSize(aggs) > 0 && peakAccountedSize(aggs) < 1024 * 1024)
      }
    }
  }

  test("SPARK-62487: the grouping keys' bytes count toward the size fallback") {
    // 100 groups with keys of about 20 KB, whose values (cached boxes, 0 to 99) count only their
    // slots, about 80 KB in all: the keys alone reach the threshold.
    withSizeFallbackConf {
      def aggDf: DataFrame = spark.range(0, 20000, 1, 1)
        .select(concat(repeat(lit("k"), 20000), ($"id" % 100).cast("string")).as("key"),
          ($"id" % 100).as("value"))
        .groupBy($"key").agg(size(collect_list($"value")).as("n"))
      def expected: Seq[Row] = (0 until 100).map(i => Row("k" * 20000 + i, 200))
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "1g") {
        val df = aggDf
        checkAnswer(df, expected)
        val peak = peakAccountedSize(objectHashAggs(df))
        assert(peak >= 100L * 20000 && peak < 100L * 20000 + 512 * 1024, peak)
      }
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "1m") {
        val df = aggDf
        checkAnswer(df, expected)
        val aggs = objectHashAggs(df)
        assert(sizeFallbacks(aggs) == 1)
        // About 52 keys reach 1 MB, far below the entry-count threshold of 128.
        assert(peakAccountedSize(aggs) >= 1024 * 1024 && peakAccountedSize(aggs) < 1100 * 1024)
      }
    }
  }

  test("SPARK-62487: the size fallback sums every accounted aggregate of the operator") {
    // collect_list and collect_set each account about 2.5-3 MB for the values, under 4 MB alone;
    // together they reach it.
    withSizeFallbackConf {
      val grouped = narrowValues(1).groupBy($"key")
      val single = Seq(
        grouped.agg(size(collect_list($"value")).as("n")),
        grouped.agg(size(collect_set($"value")).as("n")))
      val both = grouped.agg(size(collect_list($"value")).as("n"),
        size(collect_set($"value")).as("m"))
      withSQLConf(SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key -> "4m") {
        for (df <- single) {
          checkAnswer(df, (0 until 4).map(key => Row(key.toLong, 5000)))
          val aggs = objectHashAggs(df)
          assert(aggs.map(_.metrics("numTasksFallBacked").value).sum == 0)
          assert(peakAccountedSize(aggs) > 2L * 1024 * 1024)
          assert(peakAccountedSize(aggs) < 4L * 1024 * 1024)
        }
        checkAnswer(both, (0 until 4).map(key => Row(key.toLong, 5000, 5000)))
        val aggs = objectHashAggs(both)
        assert(aggs.length == 1 && aggs.head.aggregateExpressions.length == 2)
        assert(sizeFallbacks(aggs) == 1)
        assert(peakAccountedSize(aggs) >= 4L * 1024 * 1024)
      }
    }
  }

  test("SPARK-60124: listagg(DISTINCT ...) with FILTER") {
    val df = Seq(
      ("b", 1), ("a", 1), ("a", 1), (null.asInstanceOf[String], 1), ("c", 0)
    ).toDF("s", "keep")

    checkAnswer(
      df.selectExpr("listagg(DISTINCT s, '|') WITHIN GROUP (ORDER BY s) FILTER (WHERE keep = 1)"),
      Seq(Row("a|b"))
    )
    checkAnswer(
      df.selectExpr(
        "count(DISTINCT keep)",
        "listagg(DISTINCT s, '|') WITHIN GROUP (ORDER BY s) FILTER (WHERE keep = 1)"
      ),
      Seq(Row(2, "a|b"))
    )
    // Regular listagg alongside two distinct groups forces RewriteDistinctAggregates to execute
    checkAnswer(
      df.selectExpr(
        "count(DISTINCT keep)",
        "count(DISTINCT s)",
        "listagg(s, '|') WITHIN GROUP (ORDER BY s)"
      ),
      Seq(Row(2, 3, "a|a|b|c"))
    )
  }

  test("SPARK-60124: listagg(DISTINCT ...) merged single-distinct path without FILTER") {
    val df = Seq(
      ("b", 1), ("a", 1), ("a", 1), (null.asInstanceOf[String], 1), ("c", 0)
    ).toDF("s", "keep")

    // count(DISTINCT s) with listagg(DISTINCT s) without FILTER
    checkAnswer(
      df.selectExpr(
        "count(DISTINCT s)",
        "listagg(DISTINCT s, '|') WITHIN GROUP (ORDER BY s)"
      ),
      Seq(Row(3, "a|b|c"))
    )

    // listagg(DISTINCT s) ASC alongside listagg(DISTINCT s) DESC without FILTER
    checkAnswer(
      df.selectExpr(
        "listagg(DISTINCT s, '|') WITHIN GROUP (ORDER BY s ASC)",
        "listagg(DISTINCT s, '|') WITHIN GROUP (ORDER BY s DESC)"
      ),
      Seq(Row("a|b|c", "c|b|a"))
    )
  }

  test("SPARK-60124: listagg with ORDER BY expression differing from aggregated column") {
    // 1. Regular listagg with ORDER BY separate column alongside two distinct groups
    // Note: 'b' has ord=1 and 'a' has ord=2 so ord order ("b" then "a") is opposite
    // alphabetical order ("a" then "b"). This verifies ord is used, not s.
    val df1 = Seq(
      ("b", 1, 1), ("a", 1, 2), ("a", 1, 2), (null.asInstanceOf[String], 1, 3), ("c", 0, 4)
    ).toDF("s", "keep", "ord")

    checkAnswer(
      df1.selectExpr(
        "count(DISTINCT keep)",
        "count(DISTINCT s)",
        "listagg(s, '|') WITHIN GROUP (ORDER BY ord ASC)"
      ),
      Seq(Row(2, 3, "b|a|a|c"))
    )

    checkAnswer(
      df1.selectExpr(
        "count(DISTINCT keep)",
        "count(DISTINCT s)",
        "listagg(s, '|') WITHIN GROUP (ORDER BY ord DESC)"
      ),
      Seq(Row(2, 3, "c|a|a|b"))
    )

    // 2. Distinct listagg ordered by i itself; it aggregates CAST(i AS STRING), so order is numeric
    // Numerically 9 < 10 ("9,10"), whereas lexicographically "10" < "9" ("10,9").
    val df2 = Seq((9, 1), (10, 1), (2, 0)).toDF("i", "keep")

    checkAnswer(
      df2.selectExpr(
        "listagg(DISTINCT i, ',') WITHIN GROUP (ORDER BY i) FILTER (WHERE keep = 1)"
      ),
      Seq(Row("9,10"))
    )
  }

  test("SPARK-60124: grouped distinct aggregates with constant WITHIN GROUP keys") {
    val df = Seq((1, "x"), (1, "y"), (2, "z")).toDF("k", "v")

    // 1. count(DISTINCT 'a') next to listagg(DISTINCT 'a', ',') WITHIN GROUP (ORDER BY 'a')
    checkAnswer(
      df.groupBy("k").agg(
        expr("count(DISTINCT 'a')"),
        expr("listagg(DISTINCT 'a', ',') WITHIN GROUP (ORDER BY 'a')")
      ),
      Seq(Row(1, 1, "a"), Row(2, 1, "a"))
    )

    // 2. Reversed order so either aggregate can supply the planner's single-distinct key
    checkAnswer(
      df.groupBy("k").agg(
        expr("listagg(DISTINCT 'a', ',') WITHIN GROUP (ORDER BY 'a')"),
        expr("count(DISTINCT 'a')")
      ),
      Seq(Row(1, "a", 1), Row(2, "a", 1))
    )

    // 3. Unordered listagg(DISTINCT 'a', ',') next to ordered listagg(DISTINCT 'a', ',')
    checkAnswer(
      df.groupBy("k").agg(
        expr("listagg(DISTINCT 'a', ',')"),
        expr("listagg(DISTINCT 'a', ',') WITHIN GROUP (ORDER BY 'a')")
      ),
      Seq(Row(1, "a", "a"), Row(2, "a", "a"))
    )

    // 4. Constant key originating from a subquery column projected as a literal
    checkAnswer(
      df.selectExpr("k", "'a' AS c").groupBy("k").agg(
        expr("count(DISTINCT c)"),
        expr("listagg(DISTINCT c, ',') WITHIN GROUP (ORDER BY c)")
      ),
      Seq(Row(1, 1, "a"), Row(2, 1, "a"))
    )

    // 5. listagg argument equal to delimiter with listagg listed first
    checkAnswer(
      df.groupBy("k").agg(
        expr("listagg(DISTINCT ',', ',') WITHIN GROUP (ORDER BY ',')"),
        expr("count(DISTINCT ',')")
      ),
      Seq(Row(1, ",", 1), Row(2, ",", 1))
    )

    // 6. ordered listagg listed before unordered listagg with argument equal to delimiter
    checkAnswer(
      df.groupBy("k").agg(
        expr("listagg(DISTINCT ',', ',') WITHIN GROUP (ORDER BY ',')"),
        expr("listagg(DISTINCT ',', ',')")
      ),
      Seq(Row(1, ",", ","), Row(2, ",", ","))
    )

    // 7. lone grouped listagg with argument equal to delimiter
    checkAnswer(
      df.groupBy("k").agg(
        expr("listagg(DISTINCT ',', ',') WITHIN GROUP (ORDER BY ',')")
      ),
      Seq(Row(1, ","), Row(2, ","))
    )

    // 8. projected literal column equal to delimiter
    checkAnswer(
      df.selectExpr("k", "',' AS c").groupBy("k").agg(
        expr("listagg(DISTINCT c, ',') WITHIN GROUP (ORDER BY c)"),
        expr("count(DISTINCT c)")
      ),
      Seq(Row(1, ",", 1), Row(2, ",", 1))
    )
  }

  test("SPARK-60124: global constant-only ordered DISTINCT LISTAGG on empty and non-empty input") {
    val emptyDf = Seq.empty[(Int, String)].toDF("v", "s")
    val nonEmptyDf = Seq((1, "a"), (2, "b"), (3, "c")).toDF("v", "s")

    // On empty input: returns NULL alone and NULL with sum(v)
    checkAnswer(
      emptyDf.selectExpr("listagg(DISTINCT 'x', ',') WITHIN GROUP (ORDER BY 'x')"),
      Seq(Row(null))
    )
    checkAnswer(
      emptyDf.selectExpr("listagg(DISTINCT 'x', ',') WITHIN GROUP (ORDER BY 'x')", "sum(v)"),
      Seq(Row(null, null))
    )
    checkAnswer(
      emptyDf.selectExpr("listagg(DISTINCT ',', ',') WITHIN GROUP (ORDER BY ',')"),
      Seq(Row(null))
    )
    checkAnswer(
      emptyDf.selectExpr("listagg(DISTINCT ',', ',') WITHIN GROUP (ORDER BY ',')", "sum(v)"),
      Seq(Row(null, null))
    )

    // On non-empty input: returns 'x' alone and 'x' with sum(v) = 6
    checkAnswer(
      nonEmptyDf.selectExpr("listagg(DISTINCT 'x', ',') WITHIN GROUP (ORDER BY 'x')"),
      Seq(Row("x"))
    )
    checkAnswer(
      nonEmptyDf.selectExpr("listagg(DISTINCT 'x', ',') WITHIN GROUP (ORDER BY 'x')", "sum(v)"),
      Seq(Row("x", 6))
    )
    checkAnswer(
      nonEmptyDf.selectExpr("listagg(DISTINCT ',', ',') WITHIN GROUP (ORDER BY ',')"),
      Seq(Row(","))
    )
    checkAnswer(
      nonEmptyDf.selectExpr("listagg(DISTINCT ',', ',') WITHIN GROUP (ORDER BY ',')", "sum(v)"),
      Seq(Row(",", 6))
    )
  }

  test("SPARK-62941: a filter after groupBy coerces a name re-resolved to a session variable") {
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      sql("DECLARE VARIABLE hav_thr DOUBLE DEFAULT 0.5")
      try {
        val df = sql("SELECT * FROM VALUES (1, 0), (2, 0), (2, 0) AS t(k, hav_thr)")
        checkAnswer(df.groupBy("k").count().filter("count * hav_thr >= 1"), Row(2, 2))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS hav_thr")
      }
    }
  }

  test("SPARK-62941: HAVING re-resolved to an alias with parameter markers bound by the analyzer") {
    // The analyzer keeps the type coercion for the column while a parameter marker is not bound,
    // so its plan differs from the single-pass analyzer's.
    withSQLConf(
        SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      withTempView("tv") {
        sql("SELECT * FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v)").createOrReplaceTempView("tv")
        val query = "SELECT k, CAST(k AS DOUBLE) AS v FROM tv GROUP BY k HAVING v >= "
        checkAnswer(spark.sql(query + ":thr", Map("thr" -> 1.5)), Row(2, 2.0))
        checkAnswer(spark.sql(query + "?", Array(1.5)), Row(2, 2.0))
      }
    }
  }

  test("SPARK-62941: ORDER BY over an aggregate re-resolved to a variable on both sides of a " +
      "self-join") {
    // The sort key references the alias `cnt` as an attribute, which `DeduplicateRelations` renews
    // on one side after the expression before type coercion is recorded.
    withSQLConf(
        SQLConf.LEGACY_CTE_PRECEDENCE_POLICY.key -> "LEGACY",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      sql("DECLARE VARIABLE hav_thr DOUBLE DEFAULT 0.5")
      try {
        val df = sql(
          """
            |WITH c AS (
            |  SELECT k, CAST(k AS BIGINT) AS cnt
            |  FROM VALUES (1, 0), (2, 0), (2, 0) AS t(k, hav_thr)
            |  GROUP BY k ORDER BY cnt * hav_thr)
            |SELECT a.k, b.cnt FROM c a JOIN c b ON a.k = b.k""".stripMargin)
        checkAnswer(df, Seq(Row(1, 1), Row(2, 2)))
        val sortKeys = df.queryExecution.analyzed.collect { case s: Sort => s.order.head.child }
        assert(sortKeys.length == 2, df.queryExecution.analyzed)
        sortKeys.foreach { key =>
          assert(key.dataType == DoubleType, key)
          assert(!key.exists {
            case Cast(_, LongType, _, _) => true
            case _ => false
          }, key)
        }
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS hav_thr")
      }
    }
  }

  test("SPARK-62941: HAVING re-resolved to an alias on both sides of a self-join") {
    withSQLConf(
        SQLConf.LEGACY_CTE_PRECEDENCE_POLICY.key -> "LEGACY",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      val df = sql(
        """
          |WITH c AS (
          |  SELECT k, w, CAST(k AS DOUBLE) AS v
          |  FROM (SELECT k, v, k + 1 AS w FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v)) s
          |  GROUP BY k, w HAVING v >= 1.5 AND max(w) > 0)
          |SELECT a.k, b.v FROM c a JOIN c b ON a.k = b.k""".stripMargin)
      checkAnswer(df, Row(2, 2.0))
      val conditions = df.queryExecution.analyzed.collect {
        case Filter(condition, _: Aggregate) => condition
      }
      assert(conditions.length == 2, df.queryExecution.analyzed)
      conditions.foreach { condition =>
        assert(condition.references.exists(a => a.name == "v" && a.dataType == DoubleType),
          condition)
        assert(!condition.exists {
          case Cast(a: AttributeReference, _, _, _) => a.name == "v"
          case _ => false
        }, condition)
      }
    }
  }

  test("SPARK-62941: HAVING re-resolved to an alias with a correlated subquery on both sides of " +
      "a self-join") {
    // `DeduplicateRelations` renews the attribute that the subquery correlates on, on one side,
    // after the expression before type coercion is recorded, so going back also brings the outer
    // references inside the plan of the recorded subquery current.
    withSQLConf(
        SQLConf.LEGACY_CTE_PRECEDENCE_POLICY.key -> "LEGACY",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      val df = sql(
        """
          |WITH c AS (
          |  SELECT k, w, CAST(k AS DOUBLE) AS v
          |  FROM (SELECT k, v, k + 1 AS w FROM VALUES (1, 2), (1, 3), (2, 4) AS t(k, v)) s
          |  GROUP BY k, w
          |  HAVING v >= 1.5 AND EXISTS (SELECT 1 FROM VALUES (2), (3) AS x(b) WHERE x.b = w))
          |SELECT a.k, b.v FROM c a JOIN c b ON a.k = b.k""".stripMargin)
      val subqueries = df.queryExecution.analyzed.collect {
        case Filter(condition, _: Aggregate) =>
          assert(condition.references.exists(a => a.name == "v" && a.dataType == DoubleType),
            condition)
          assert(!condition.exists {
            case Cast(a: AttributeReference, _, _, _) => a.name == "v"
            case _ => false
          }, condition)
          val subquery = condition.collect { case s: SubqueryExpression => s }
          assert(subquery.length == 1, condition)
          subquery.head
      }
      assert(subqueries.length == 2, df.queryExecution.analyzed)
      // The two sides correlate on different attributes, as `DeduplicateRelations` renewed one.
      val outerAttrs = subqueries.map(_.getOuterAttrs.flatMap(_.references).map(_.exprId).toSet)
      assert(outerAttrs.distinct.length == 2, subqueries)
      checkAnswer(df, Row(2, 2.0))
      subqueries.zip(outerAttrs).foreach { case (subquery, attrs) =>
        val outerRefs = subquery.plan.collectWithSubqueries { case p => p.expressions }.flatten
          .flatMap(_.collect { case OuterReference(a) => a.exprId }).toSet
        assert(outerRefs == attrs, subquery)
      }
    }
  }

  test("SPARK-62941: HAVING re-resolved to an alias with a subquery correlated to an enclosing " +
      "subquery") {
    // The outer reference of the nested subquery names an attribute of the plan of the enclosing
    // subquery, not of the input of the aggregation.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      val query = "SELECT k, CAST(k AS DOUBLE) / 2 AS v FROM VALUES (1, 2), (3, 3) AS t(k, v) " +
        "GROUP BY k HAVING v >= 1.2 AND EXISTS (SELECT 1 FROM VALUES (2), (3) AS x(b) " +
        "WHERE EXISTS (SELECT 1 FROM VALUES (3) AS y(c) WHERE y.c = x.b))"
      val castToLong = (dt: DataType) => dt == LongType
      withSQLConf(SQLConf.LEGACY_KEEP_INPUT_COLUMN_COERCION_ON_RE_RESOLUTION.key -> "true") {
        val df = sql(query)
        assert(hasCast(havingCondition(df))(castToLong), df.queryExecution.analyzed)
        checkAnswer(df, Seq.empty)
      }
      val df = sql(query)
      val condition = havingCondition(df)
      assert(subqueryOuterReferenceNames(condition) == Seq("b"), condition)
      checkAnswer(df, Row(3, 1.5))
      assert(!hasCast(condition)(castToLong), df.queryExecution.analyzed)
    }
  }

  test("SPARK-62941: HAVING re-resolved to an alias with a subquery correlated to an enclosing " +
      "subquery on both sides of a self-join") {
    // `DeduplicateRelations` renews the alias that the nested subquery correlates on, on one side,
    // after the enclosing subquery is resolved, while the recorded subquery keeps its own alias.
    withSQLConf(
        SQLConf.LEGACY_CTE_PRECEDENCE_POLICY.key -> "LEGACY",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      val df = sql(
        """
          |WITH c AS (
          |  SELECT k, CAST(k AS DOUBLE) / 2 AS v FROM VALUES (1, 2), (3, 3) AS t(k, v)
          |  GROUP BY k
          |  HAVING v >= 1.2 AND EXISTS (
          |    SELECT 1 FROM (SELECT b + 0 AS b2 FROM VALUES (2), (3) AS x(b)) x2
          |    WHERE EXISTS (SELECT 1 FROM VALUES (3) AS y(c) WHERE y.c = x2.b2)))
          |SELECT a.k, b.v FROM c a JOIN c b ON a.k = b.k""".stripMargin)
      val conditions = df.queryExecution.analyzed.collect {
        case Filter(condition, _: Aggregate) => condition
      }
      assert(conditions.length == 2, df.queryExecution.analyzed)
      conditions.foreach { condition =>
        assert(subqueryOuterReferenceNames(condition) == Seq("b2"), condition)
      }
      checkAnswer(df, Row(3, 1.5))
      conditions.foreach { condition =>
        assert(!hasCast(condition)(_ == LongType), condition)
      }
    }
  }

  // The distinct names of the outer references in the plans of the subqueries of `e`, at every
  // nesting level.
  private def subqueryOuterReferenceNames(e: Expression): Seq[String] =
    e.collect { case s: SubqueryExpression => s.plan }
      .flatMap(_.collectWithSubqueries { case p => p.expressions }).flatten
      .flatMap(_.collect { case OuterReference(a) => a.name }).distinct

  private def havingCondition(df: DataFrame): Expression = {
    val conditions = df.queryExecution.analyzed.collect {
      case Filter(condition, _: Aggregate) => condition
    }
    assert(conditions.length == 1, df.queryExecution.analyzed)
    conditions.head
  }

  private def hasCast(e: Expression)(isTarget: DataType => Boolean): Boolean = e.exists {
    case c: Cast => isTarget(c.dataType)
    case _ => false
  }

  test("SPARK-62941: HAVING coerces a name re-resolved from a collated input column for the " +
      "collation of the alias") {
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      withTable("t") {
        sql("CREATE TABLE t (k INT, c STRING COLLATE UTF8_LCASE, str_col STRING COLLATE UNICODE) " +
          "USING parquet")
        sql("INSERT INTO t VALUES (1, 'x', 'ab'), (2, 'y', 'AB')")
        val query = "SELECT k, str_col AS c FROM t GROUP BY k, str_col HAVING c = 'AB'"
        val castToInputCollation = (dt: DataType) => dt == StringType("UTF8_LCASE")
        withSQLConf(SQLConf.LEGACY_KEEP_INPUT_COLUMN_COERCION_ON_RE_RESOLUTION.key -> "true") {
          val df = sql(query)
          assert(hasCast(havingCondition(df))(castToInputCollation), df.queryExecution.analyzed)
          checkAnswer(df, Seq(Row(1, "ab"), Row(2, "AB")))
        }
        val df = sql(query)
        checkAnswer(df, Row(2, "AB"))
        assert(!hasCast(havingCondition(df))(castToInputCollation), df.queryExecution.analyzed)
      }
    }
  }

  Seq("a literal" -> "c = 'ab '", "an IN subquery" -> "c IN (SELECT s FROM s_t)").foreach {
    case (operand, having) =>
      test("SPARK-62941: HAVING coerces a name re-resolved from a collated CHAR input column " +
          s"for the type of the alias, compared with $operand") {
        withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
          withTable("t", "s_t") {
            sql("CREATE TABLE t (k INT, c CHAR(5) COLLATE UTF8_LCASE, " +
              "str_col STRING COLLATE UTF8_LCASE) USING parquet")
            sql("INSERT INTO t VALUES (1, 'x', 'ab '), (2, 'y', 'ab')")
            sql("CREATE TABLE s_t (s CHAR(3) COLLATE UTF8_LCASE) USING parquet")
            sql("INSERT INTO s_t VALUES ('ab')")
            val query = s"SELECT k, str_col AS c FROM t GROUP BY k, str_col HAVING $having"
            val castToChar = (dt: DataType) => dt.isInstanceOf[CharType]
            withSQLConf(
                SQLConf.LEGACY_KEEP_INPUT_COLUMN_COERCION_ON_RE_RESOLUTION.key -> "true") {
              val df = sql(query)
              assert(hasCast(havingCondition(df))(castToChar), df.queryExecution.analyzed)
              checkAnswer(df, Seq(Row(1, "ab "), Row(2, "ab")))
            }
            val df = sql(query)
            checkAnswer(df, Row(1, "ab "))
            assert(!hasCast(havingCondition(df))(castToChar), df.queryExecution.analyzed)
          }
        }
      }
  }

  test("SPARK-62941: HAVING coerces a name re-resolved from a collated CHAR input column for the " +
      "type of the alias in an IN subquery of a view with a default collation") {
    // When the collation casts don't run before alias assignment, `ApplyDefaultCollation` casts
    // the resolved subquery for the column's type before `ResolveAggregateFunctions` goes back.
    withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
        SQLConf.RUN_COLLATION_TYPE_CASTS_BEFORE_ALIAS_ASSIGNMENT.key -> "false") {
      withTable("t", "s_t") {
        sql("CREATE TABLE t (k INT, c CHAR(5) COLLATE UTF8_LCASE, " +
          "str_col STRING COLLATE UTF8_LCASE) USING parquet")
        sql("INSERT INTO t VALUES (1, 'x', 'ab '), (2, 'y', 'ab')")
        sql("CREATE TABLE s_t (s CHAR(3) COLLATE UTF8_LCASE) USING parquet")
        sql("INSERT INTO s_t VALUES ('ab')")
        withTempView("tv", "v") {
          spark.table("t").createOrReplaceTempView("tv")
          // The literal gets the default collation, so `ApplyDefaultCollation` changes the plan.
          val createView = "CREATE OR REPLACE TEMPORARY VIEW v DEFAULT COLLATION UTF8_LCASE AS " +
            "SELECT k, str_col AS c, 'lit' AS z FROM tv GROUP BY k, str_col " +
            "HAVING c IN (SELECT s FROM s_t)"
          def subqueryCastsToChar(df: DataFrame): Boolean =
            havingCondition(df).exists {
              case s: SubqueryExpression =>
                s.plan.exists(_.expressions.exists(hasCast(_)(_.isInstanceOf[CharType])))
              case _ => false
            }
          withSQLConf(SQLConf.LEGACY_KEEP_INPUT_COLUMN_COERCION_ON_RE_RESOLUTION.key -> "true") {
            sql(createView)
            val df = spark.table("v")
            assert(subqueryCastsToChar(df), df.queryExecution.analyzed)
            checkAnswer(df, Seq(Row(1, "ab ", "lit"), Row(2, "ab", "lit")))
          }
          sql(createView)
          val df = spark.table("v")
          checkAnswer(df, Row(1, "ab ", "lit"))
          assert(!subqueryCastsToChar(df), df.queryExecution.analyzed)
        }
      }
    }
  }
}


case class B(c: Option[Double])
case class A(b: Option[B])
