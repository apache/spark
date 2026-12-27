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

import java.io.File
import java.lang.management.ManagementFactory
import java.net.{MalformedURLException, URI}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.sql.{Date, Timestamp}
import java.time.{Duration, Period}
import java.util.Locale
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}

import scala.collection.mutable

import org.apache.spark.{AccumulatorSuite, SPARK_DOC_ROOT, SparkArithmeticException, SparkDateTimeException, SparkException, SparkNumberFormatException, SparkRuntimeException}
import org.apache.spark.internal.config.LEGACY_RANGE_PARTITIONER_RDD_ID_SEED
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.catalyst.{ExtendedAnalysisException, InternalRow}
import org.apache.spark.sql.catalyst.expressions.{Alias, ArrayFilter, ArrayTransform, Attribute, AttributeReference, Cast, CodegenObjectFactoryMode, EqualNullSafe, ExactDecimalBound, ExactDecimalComparison, Expression, ExprId, GenericRow, GreaterThan, Hex, IsNotNull, Rand, ScalaUDF, With}
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.aggregate.{Complete, Partial}
import org.apache.spark.sql.catalyst.optimizer.{ConvertToLocalRelation, EliminateOffsets, NestedColumnAliasingSuite, RewriteWithExpression}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.planning.{ExtractEquiJoinKeys, ExtractRangeJoinKeys}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalLimit, LocalRelation, LogicalPlan, Project, RepartitionByExpression, Sort, Union}
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.{CommandResultExec, FileSourceScanExec, FilterExec, OneRowRelationExec, SortExec, UnionExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.aggregate._
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, InsertIntoHadoopFsRelationCommand, LogicalRelation, LogicalRelationWithTable}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.datasources.v2.orc.OrcScan
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetScan
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, CartesianProductExec, SortMergeJoinExec}
import org.apache.spark.sql.expressions.Aggregator
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.test.SQLTestData._
import org.apache.spark.sql.types._
import org.apache.spark.tags.ExtendedSQLTest
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}
import org.apache.spark.util.{ResetSystemProperties, SparkTestUtils, Utils}

@ExtendedSQLTest
class SQLQuerySuite extends SharedSparkSession with AdaptiveSparkPlanHelper
    with ResetSystemProperties {
  import testImplicits._

  setupTestData()

  test("SPARK-8010: promote numeric to string") {
    withTempView("src") {
      val df = Seq((1, 1)).toDF("key", "value")
      df.createOrReplaceTempView("src")
      val queryCaseWhen = sql("select case when true then 1.0 else '1' end from src ")
      val queryCoalesce = sql("select coalesce(null, 1, '1') from src ")

      if (!conf.ansiEnabled) {
        checkAnswer(queryCaseWhen, Row("1.0") :: Nil)
        checkAnswer(queryCoalesce, Row("1") :: Nil)
      }
    }
  }

  test("describe functions") {
    checkKeywordsExist(sql("describe function extended upper"),
      "Function: upper",
      "Class: org.apache.spark.sql.catalyst.expressions.Upper",
      "Usage: upper(str) - Returns `str` with all characters changed to uppercase",
      "Extended Usage:",
      "Examples:",
      "> SELECT upper('SparkSql');",
      "SPARKSQL")

    checkKeywordsExist(sql("describe functioN Upper"),
      "Function: upper",
      "Class: org.apache.spark.sql.catalyst.expressions.Upper",
      "Usage: upper(str) - Returns `str` with all characters changed to uppercase")

    checkKeywordsNotExist(sql("describe functioN Upper"), "Extended Usage")

    val sqlText = "describe functioN abcadf"
    checkError(
      exception = intercept[AnalysisException](sql(sqlText)),
      condition = "UNRESOLVED_ROUTINE",
      parameters = Map(
        "routineName" -> "`abcadf`",
        "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"),
      context = ExpectedContext(
        fragment = "abcadf",
        start = 18,
        stop = 23))
  }

  test("SPARK-34678: describe functions for table-valued functions") {
    checkKeywordsExist(sql("describe function range"),
      "Function: range",
      "Class: org.apache.spark.sql.catalyst.plans.logical.Range",
      "range(start[, end[, step[, numSlices]]])",
      "range(end)",
      "Returns a table of values within a specified range."
    )
  }

  test("SPARK-14415: All functions should have own descriptions") {
    val excludedBuiltins = Seq("cube", "grouping", "grouping_id", "rollup").map { name =>
      s"${CatalogManager.SYSTEM_CATALOG_NAME}.${CatalogManager.BUILTIN_NAMESPACE}.$name"
    }
    // DESCRIBE FUNCTION does not find the OBJECT constructor while the type is disabled.
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      for (f <- spark.sessionState.functionRegistry.listFunction()) {
        if (!excludedBuiltins.contains(f.unquotedString)) {
          // Use quotedString so special characters (e.g. ^) in function names are valid in SQL.
          checkKeywordsNotExist(sql(s"describe function ${f.quotedString}"), "N/A.")
        }
      }
    }
  }

  test("SPARK-6743: no columns from cache") {
    withTempView("cachedData") {
      Seq(
        (83, 0, 38),
        (26, 0, 79),
        (43, 81, 24)
      ).toDF("a", "b", "c").createOrReplaceTempView("cachedData")

      spark.catalog.cacheTable("cachedData")
      withSQLConf(SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
        checkAnswer(
          sql("SELECT t1.b FROM cachedData, cachedData t1 GROUP BY t1.b"),
          Row(0) :: Row(81) :: Nil)
      }
    }
  }

  test("self join with aliases") {
    withTempView("df") {
      Seq(1, 2, 3).map(i => (i, i.toString)).toDF("int", "str").createOrReplaceTempView("df")

      checkAnswer(
        sql(
          """
            |SELECT x.str, COUNT(*)
            |FROM df x JOIN df y ON x.str = y.str
            |GROUP BY x.str
        """.stripMargin),
        Row("1", 1) :: Row("2", 1) :: Row("3", 1) :: Nil)
    }
  }

  test("support table.star") {
    checkAnswer(
      sql(
        """
          |SELECT r.*
          |FROM testData l join testData2 r on (l.key = r.a)
        """.stripMargin),
      Row(1, 1) :: Row(1, 2) :: Row(2, 1) :: Row(2, 2) :: Row(3, 1) :: Row(3, 2) :: Nil)
  }

  test("self join with alias in agg") {
    withTempView("df") {
      Seq(1, 2, 3)
        .map(i => (i, i.toString))
        .toDF("int", "str")
        .groupBy("str")
        .agg($"str", count("str").as("strCount"))
        .createOrReplaceTempView("df")

      checkAnswer(
        sql(
          """
            |SELECT x.str, SUM(x.strCount)
            |FROM df x JOIN df y ON x.str = y.str
            |GROUP BY x.str
        """.stripMargin),
        Row("1", 1) :: Row("2", 1) :: Row("3", 1) :: Nil)
    }
  }

  test("SPARK-8668 expr function") {
    checkAnswer(Seq((1, "Bobby G."))
      .toDF("id", "name")
      .select(expr("length(name)"), expr("abs(id)")), Row(8, 1))

    checkAnswer(Seq((1, "building burrito tunnels"), (1, "major projects"))
      .toDF("id", "saying")
      .groupBy(expr("length(saying)"))
      .count(), Row(24, 1) :: Row(14, 1) :: Nil)
  }

  test("SPARK-4625 support SORT BY in SimpleSQLParser & DSL") {
    checkAnswer(
      sql("SELECT a FROM testData2 SORT BY a"),
      Seq(1, 1, 2, 2, 3, 3).map(Row(_))
    )
  }

  test("SPARK-7158 collect and take return different results") {
    import java.util.UUID

    val df = Seq(Tuple1(1), Tuple1(2), Tuple1(3)).toDF("index")
    // we except the id is materialized once
    val idUDF = org.apache.spark.sql.functions.udf(() => UUID.randomUUID().toString)

    val dfWithId = df.withColumn("id", idUDF())
    // Make a new DataFrame (actually the same reference to the old one)
    val cached = dfWithId.cache()
    // Trigger the cache
    val d0 = dfWithId.collect()
    val d1 = cached.collect()
    val d2 = cached.collect()

    // Since the ID is only materialized once, then all of the records
    // should come from the cache, not by re-computing. Otherwise, the ID
    // will be different
    assert(d0.map(_(0)) === d2.map(_(0)))
    assert(d0.map(_(1)) === d2.map(_(1)))

    assert(d1.map(_(0)) === d2.map(_(0)))
    assert(d1.map(_(1)) === d2.map(_(1)))
  }

  test("grouping on nested fields") {
    withTempView("rows") {
      spark.read
        .json(Seq("""{"nested": {"attribute": 1}, "value": 2}""").toDS())
       .createOrReplaceTempView("rows")

      checkAnswer(
        sql(
          """
            |select attribute, sum(cnt)
            |from (
            |  select nested.attribute, count(*) as cnt
            |  from rows
            |  group by nested.attribute) a
            |group by attribute
        """.stripMargin),
        Row(1, 1) :: Nil)
    }
  }

  test("SPARK-6201 IN type conversion") {
    withTempView("d") {
      spark.read
        .json(Seq("{\"a\": \"1\"}}", "{\"a\": \"2\"}}", "{\"a\": \"3\"}}").toDS())
        .createOrReplaceTempView("d")

      checkAnswer(
        sql("select * from d where d.a in (1,2)"),
        Seq(Row("1"), Row("2")))
    }
  }

  test("SPARK-11226 Skip empty line in json file") {
    withTempView("d") {
      spark.read
        .json(Seq("{\"a\": \"1\"}}", "{\"a\": \"2\"}}", "{\"a\": \"3\"}}", "").toDS())
        .createOrReplaceTempView("d")

      checkAnswer(
        sql("select count(1) from d"),
        Seq(Row(3)))
    }
  }

  test("SPARK-8828 sum should return null if all input values are null") {
    checkAnswer(
      sql("select sum(a), avg(a) from allNulls"),
      Seq(Row(null, null))
    )
  }

  test("SPARK-43522: Fix creating struct column name with index of array") {
    val df = Seq("a=b,c=d,d=f").toDF().withColumn("key_value", split(Symbol("value"), ","))
      .withColumn("map_entry", transform(col("key_value"), x => struct(split(x, "=")
        .getItem(0), split(x, "=").getItem(1)))).select("map_entry")

    checkAnswer(df, Row(Seq(Row("a", "b"), Row("c", "d"), Row("d", "f"))))
  }

  private def testCodeGen(sqlText: String, expectedResults: Seq[Row]): Unit = {
    val df = sql(sqlText)
    // First, check if we have GeneratedAggregate.
    val hasGeneratedAgg = df.queryExecution.sparkPlan
      .collect { case _: HashAggregateExec => true }
      .nonEmpty
    if (!hasGeneratedAgg) {
      fail(
        s"""
           |Codegen is enabled, but query $sqlText does not have HashAggregate in the plan.
           |${df.queryExecution.simpleString}
         """.stripMargin)
    }
    // Then, check results.
    checkAnswer(df, expectedResults)
  }

  test("aggregation with codegen") {
    // Prepare a table that we can group some rows.
    spark.table("testData")
      .union(spark.table("testData"))
      .union(spark.table("testData"))
      .createOrReplaceTempView("testData3x")

    try {
      // Just to group rows.
      testCodeGen(
        "SELECT key FROM testData3x GROUP BY key",
        (1 to 100).map(Row(_)))
      // COUNT
      testCodeGen(
        "SELECT key, count(value) FROM testData3x GROUP BY key",
        (1 to 100).map(i => Row(i, 3)))
      testCodeGen(
        "SELECT count(key) FROM testData3x",
        Row(300) :: Nil)
      // COUNT DISTINCT ON int
      testCodeGen(
        "SELECT value, count(distinct key) FROM testData3x GROUP BY value",
        (1 to 100).map(i => Row(i.toString, 1)))
      testCodeGen(
        "SELECT count(distinct key) FROM testData3x",
        Row(100) :: Nil)
      // SUM
      testCodeGen(
        "SELECT value, sum(key) FROM testData3x GROUP BY value",
        (1 to 100).map(i => Row(i.toString, 3 * i)))
      testCodeGen(
        "SELECT sum(key), SUM(CAST(key as Double)) FROM testData3x",
        Row(5050 * 3, 5050 * 3.0) :: Nil)
      // AVERAGE
      testCodeGen(
        "SELECT value, avg(key) FROM testData3x GROUP BY value",
        (1 to 100).map(i => Row(i.toString, i)))
      testCodeGen(
        "SELECT avg(key) FROM testData3x",
        Row(50.5) :: Nil)
      // MAX
      testCodeGen(
        "SELECT value, max(key) FROM testData3x GROUP BY value",
        (1 to 100).map(i => Row(i.toString, i)))
      testCodeGen(
        "SELECT max(key) FROM testData3x",
        Row(100) :: Nil)
      // MIN
      testCodeGen(
        "SELECT value, min(key) FROM testData3x GROUP BY value",
        (1 to 100).map(i => Row(i.toString, i)))
      testCodeGen(
        "SELECT min(key) FROM testData3x",
        Row(1) :: Nil)
      // Some combinations.
      testCodeGen(
        """
          |SELECT
          |  value,
          |  sum(key),
          |  max(key),
          |  min(key),
          |  avg(key),
          |  count(key),
          |  count(distinct key)
          |FROM testData3x
          |GROUP BY value
        """.stripMargin,
        (1 to 100).map(i => Row(i.toString, i*3, i, i, i, 3, 1)))
      testCodeGen(
        "SELECT max(key), min(key), avg(key), count(key), count(distinct key) FROM testData3x",
        Row(100, 1, 50.5, 300, 100) :: Nil)
      // Aggregate with Code generation handling all null values.
      // If ANSI mode is on, there will be an error since 'a' cannot converted as Numeric.
      // Here we simply test it when ANSI mode is off.
      if (!conf.ansiEnabled) {
        testCodeGen(
          "SELECT  sum('a'), avg('a'), count(null) FROM testData",
          Row(null, null, 0) :: Nil)
      }
    } finally {
      spark.catalog.dropTempView("testData3x")
    }
  }

  test("Add Parser of SQL COALESCE()") {
    checkAnswer(
      sql("""SELECT COALESCE(1, 2)"""),
      Row(1))
    checkAnswer(
      sql("SELECT COALESCE(null, 1, 1.5)"),
      Row(BigDecimal(1)))
    checkAnswer(
      sql("SELECT COALESCE(null, null, null)"),
      Row(null))
  }

  test("SPARK-3176 Added Parser of SQL LAST()") {
    checkAnswer(
      sql("SELECT LAST(n) FROM lowerCaseData"),
      Row(4))
  }

  test("SPARK-2041 column name equals tablename") {
    checkAnswer(
      sql("SELECT tableName FROM tableName"),
      Row("test"))
  }

  test("SQRT") {
    checkAnswer(
      sql("SELECT SQRT(key) FROM testData"),
      (1 to 100).map(x => Row(math.sqrt(x.toDouble))).toSeq
    )
  }

  test("SQRT with automatic string casts") {
    checkAnswer(
      sql("SELECT SQRT(CAST(key AS STRING)) FROM testData"),
      (1 to 100).map(x => Row(math.sqrt(x.toDouble))).toSeq
    )
  }

  test("SPARK-2407 Added Parser of SQL SUBSTR()") {
    checkAnswer(
      sql("SELECT substr(tableName, 1, 2) FROM tableName"),
      Row("te"))
    checkAnswer(
      sql("SELECT substr(tableName, 3) FROM tableName"),
      Row("st"))
    checkAnswer(
      sql("SELECT substring(tableName, 1, 2) FROM tableName"),
      Row("te"))
    checkAnswer(
      sql("SELECT substring(tableName, 3) FROM tableName"),
      Row("st"))
  }

  test("SPARK-3173 Timestamp support in the parser") {
    withTempView("timestamps") {
      (0 to 3).map(i => Tuple1(new Timestamp(i))).toDF("time").createOrReplaceTempView("timestamps")

      checkAnswer(sql(
        "SELECT time FROM timestamps WHERE time='1969-12-31 16:00:00.0'"),
        Row(Timestamp.valueOf("1969-12-31 16:00:00")))

      checkAnswer(sql(
        "SELECT time FROM timestamps WHERE time=CAST('1969-12-31 16:00:00.001' AS TIMESTAMP)"),
        Row(Timestamp.valueOf("1969-12-31 16:00:00.001")))

      checkAnswer(sql(
        "SELECT time FROM timestamps WHERE time='1969-12-31 16:00:00.001'"),
        Row(Timestamp.valueOf("1969-12-31 16:00:00.001")))

      checkAnswer(sql(
        "SELECT time FROM timestamps WHERE '1969-12-31 16:00:00.001'=time"),
        Row(Timestamp.valueOf("1969-12-31 16:00:00.001")))

      checkAnswer(sql(
        """SELECT time FROM timestamps WHERE time<'1969-12-31 16:00:00.003'
          AND time>'1969-12-31 16:00:00.001'"""),
        Row(Timestamp.valueOf("1969-12-31 16:00:00.002")))

      checkAnswer(sql(
        """
          |SELECT time FROM timestamps
          |WHERE time IN ('1969-12-31 16:00:00.001','1969-12-31 16:00:00.002')
      """.stripMargin),
        Seq(Row(Timestamp.valueOf("1969-12-31 16:00:00.001")),
          Row(Timestamp.valueOf("1969-12-31 16:00:00.002"))))

      if (!conf.ansiEnabled) {
        checkAnswer(sql(
          "SELECT time FROM timestamps WHERE time='123'"),
          Nil)
      }
    }
  }

  test("left semi greater than predicate") {
    withSQLConf(SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      checkAnswer(
        sql("SELECT * FROM testData2 x LEFT SEMI JOIN testData2 y ON x.a >= y.a + 2"),
        Seq(Row(3, 1), Row(3, 2))
      )
    }
  }

  test("left semi greater than predicate and equal operator") {
    checkAnswer(
      sql("SELECT * FROM testData2 x LEFT SEMI JOIN testData2 y ON x.b = y.b and x.a >= y.a + 2"),
      Seq(Row(3, 1), Row(3, 2))
    )

    checkAnswer(
      sql("SELECT * FROM testData2 x LEFT SEMI JOIN testData2 y ON x.b = y.a and x.a >= y.b + 1"),
      Seq(Row(2, 1), Row(2, 2), Row(3, 1), Row(3, 2))
    )
  }

  test("select *") {
    checkAnswer(
      sql("SELECT * FROM testData"),
      testData.collect().toSeq)
  }

  test("simple select") {
    checkAnswer(
      sql("SELECT value FROM testData WHERE key = 1"),
      Row("1"))
  }

  def sortTest(): Unit = {
    checkAnswer(
      sql("SELECT * FROM testData2 ORDER BY a ASC, b ASC"),
      Seq(Row(1, 1), Row(1, 2), Row(2, 1), Row(2, 2), Row(3, 1), Row(3, 2)))

    checkAnswer(
      sql("SELECT * FROM testData2 ORDER BY a ASC, b DESC"),
      Seq(Row(1, 2), Row(1, 1), Row(2, 2), Row(2, 1), Row(3, 2), Row(3, 1)))

    checkAnswer(
      sql("SELECT * FROM testData2 ORDER BY a DESC, b DESC"),
      Seq(Row(3, 2), Row(3, 1), Row(2, 2), Row(2, 1), Row(1, 2), Row(1, 1)))

    checkAnswer(
      sql("SELECT * FROM testData2 ORDER BY a DESC, b ASC"),
      Seq(Row(3, 1), Row(3, 2), Row(2, 1), Row(2, 2), Row(1, 1), Row(1, 2)))

    checkAnswer(
      sql("SELECT b FROM binaryData ORDER BY a ASC"),
      (1 to 5).map(Row(_)))

    checkAnswer(
      sql("SELECT b FROM binaryData ORDER BY a DESC"),
      (1 to 5).map(Row(_)).toSeq.reverse)

    checkAnswer(
      sql("SELECT * FROM arrayData ORDER BY data[0] ASC"),
      arrayData.collect().sortBy(_.getAs[Seq[Int]](0)(0)).toSeq)

    checkAnswer(
      sql("SELECT * FROM arrayData ORDER BY data[0] DESC"),
      arrayData.collect().sortBy(_.getAs[Seq[Int]](0)(0)).reverse.toSeq)

    checkAnswer(
      sql("SELECT * FROM mapData ORDER BY data[1] ASC"),
      mapData.collect().sortBy(_.getAs[Map[Int, String]](0)(1)).toSeq)

    checkAnswer(
      sql("SELECT * FROM mapData ORDER BY data[1] DESC"),
      mapData.collect().sortBy(_.getAs[Map[Int, String]](0)(1)).reverse.toSeq)
  }

  test("external sorting") {
    sortTest()
  }

  test("CTE feature") {
    checkAnswer(
      sql("with q1 as (select * from testData limit 10) select * from q1"),
      testData.take(10).toSeq)

    checkAnswer(
      sql("""
        |with q1 as (select * from testData where key= '5'),
        |q2 as (select * from testData where key = '4')
        |select * from q1 union all select * from q2""".stripMargin),
      Row(5, "5") :: Row(4, "4") :: Nil)

    // inner CTE relation refers to outer CTE relation.
    withSQLConf(SQLConf.LEGACY_CTE_PRECEDENCE_POLICY.key -> "CORRECTED") {
      checkAnswer(
        sql(
          """
            |with temp1 as (select 1 col),
            |temp2 as (
            |  with temp1 as (select col + 1 AS col from temp1),
            |  temp3 as (select col + 1 from temp1)
            |  select * from temp3
            |)
            |select * from temp2
            |""".stripMargin),
        Row(3))
      }
  }

  test("Allow only a single WITH clause per query") {
    intercept[ParseException] {
      sql(
        "with q1 as (select * from testData) with q2 as (select * from q1) select * from q2")
    }
  }

  test("date row") {
    checkAnswer(sql(
      """select cast("2015-01-28" as date) from testData limit 1"""),
      Row(Date.valueOf("2015-01-28"))
    )
  }

  test("from follow multiple brackets") {
    checkAnswer(sql(
      """
        |select key from ((select * from testData)
        |  union all (select * from testData)) x limit 1
      """.stripMargin),
      Row(1)
    )

    checkAnswer(sql(
      "select key from (select * from testData) x limit 1"),
      Row(1)
    )

    checkAnswer(sql(
      """
        |select key from
        |  (select * from testData union all select * from testData) x
        |  limit 1
      """.stripMargin),
      Row(1)
    )
  }

  test("average") {
    checkAnswer(
      sql("SELECT AVG(a) FROM testData2"),
      Row(2.0))
  }

  test("average overflow") {
    checkAnswer(
      sql("SELECT AVG(a),b FROM largeAndSmallInts group by b"),
      Seq(Row(2147483645.0, 1), Row(2.0, 2)))
  }

  test("count") {
    checkAnswer(
      sql("SELECT COUNT(*) FROM testData2"),
      Row(testData2.count()))
  }

  test("count distinct") {
    checkAnswer(
      sql("SELECT COUNT(DISTINCT b) FROM testData2"),
      Row(2))
  }

  test("approximate count distinct") {
    checkAnswer(
      sql("SELECT APPROX_COUNT_DISTINCT(a) FROM testData2"),
      Row(3))
  }

  test("approximate count distinct with user provided standard deviation") {
    checkAnswer(
      sql("SELECT APPROX_COUNT_DISTINCT(a, 0.04) FROM testData2"),
      Row(3))
  }

  test("null count") {
    checkAnswer(
      sql("SELECT a, COUNT(b) FROM testData3 GROUP BY a"),
      Seq(Row(1, 0), Row(2, 1)))

    checkAnswer(
      sql(
        "SELECT COUNT(a), COUNT(b), COUNT(1), COUNT(DISTINCT a), COUNT(DISTINCT b) FROM testData3"),
      Row(2, 1, 2, 2, 1))
  }

  test("count of empty table") {
    withTempView("t") {
      Seq.empty[(Int, Int)].toDF("a", "b").createOrReplaceTempView("t")
      checkAnswer(
        sql("select count(a) from t"),
        Row(0))
    }
  }

  test("inner join where, one match per row") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkAnswer(
        sql("SELECT * FROM uppercasedata JOIN lowercasedata WHERE n = N"),
        Seq(
          Row(1, "A", 1, "a"),
          Row(2, "B", 2, "b"),
          Row(3, "C", 3, "c"),
          Row(4, "D", 4, "d")))
    }
  }

  test("inner join ON, one match per row") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkAnswer(
        sql("SELECT * FROM uppercasedata JOIN lowercasedata ON n = N"),
        Seq(
          Row(1, "A", 1, "a"),
          Row(2, "B", 2, "b"),
          Row(3, "C", 3, "c"),
          Row(4, "D", 4, "d")))
    }
  }

  test("inner join, where, multiple matches") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkAnswer(
        sql(
          """
          |SELECT * FROM
          |  (SELECT * FROM testdata2 WHERE a = 1) x JOIN
          |  (SELECT * FROM testdata2 WHERE a = 1) y
          |WHERE x.a = y.a""".stripMargin),
        Row(1, 1, 1, 1) ::
        Row(1, 1, 1, 2) ::
        Row(1, 2, 1, 1) ::
        Row(1, 2, 1, 2) :: Nil)
    }
  }

  test("inner join, no matches") {
    checkAnswer(
      sql(
        """
          |SELECT * FROM
          |  (SELECT * FROM testData2 WHERE a = 1) x JOIN
          |  (SELECT * FROM testData2 WHERE a = 2) y
          |WHERE x.a = y.a""".stripMargin),
      Nil)
  }

  test("big inner join, 4 matches per row") {
    checkAnswer(
      sql(
        """
          |SELECT * FROM
          |  (SELECT * FROM testData UNION ALL
          |   SELECT * FROM testData UNION ALL
          |   SELECT * FROM testData UNION ALL
          |   SELECT * FROM testData) x JOIN
          |  (SELECT * FROM testData UNION ALL
          |   SELECT * FROM testData UNION ALL
          |   SELECT * FROM testData UNION ALL
          |   SELECT * FROM testData) y
          |WHERE x.key = y.key""".stripMargin),
      testData.rdd.flatMap { row =>
        Seq.fill(16)(new GenericRow(Seq(row, row).flatMap(_.toSeq).toArray))
      }.collect().toSeq)
  }

  test("cartesian product join") {
    withSQLConf(SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      checkAnswer(
        testData3.join(testData3),
        Row(1, null, 1, null) ::
          Row(1, null, 2, 2) ::
          Row(2, 2, 1, null) ::
          Row(2, 2, 2, 2) :: Nil)
    }
  }

  test("left outer join") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkAnswer(
        sql("SELECT * FROM uppercasedata LEFT OUTER JOIN lowercasedata ON n = N"),
        Row(1, "A", 1, "a") ::
          Row(2, "B", 2, "b") ::
          Row(3, "C", 3, "c") ::
          Row(4, "D", 4, "d") ::
          Row(5, "E", null, null) ::
          Row(6, "F", null, null) :: Nil)
    }
  }

  test("right outer join") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkAnswer(
        sql("SELECT * FROM lowercasedata RIGHT OUTER JOIN uppercasedata ON n = N"),
        Row(1, "a", 1, "A") ::
          Row(2, "b", 2, "B") ::
          Row(3, "c", 3, "C") ::
          Row(4, "d", 4, "D") ::
          Row(null, null, 5, "E") ::
          Row(null, null, 6, "F") :: Nil)
    }
  }

  test("full outer join") {
    checkAnswer(
      sql(
        """
          |SELECT * FROM
          |  (SELECT * FROM upperCaseData WHERE N <= 4) leftTable FULL OUTER JOIN
          |  (SELECT * FROM upperCaseData WHERE N >= 3) rightTable
          |    ON leftTable.N = rightTable.N
        """.stripMargin),
      Row(1, "A", null, null) ::
      Row(2, "B", null, null) ::
      Row(3, "C", 3, "C") ::
      Row (4, "D", 4, "D") ::
      Row(null, null, 5, "E") ::
      Row(null, null, 6, "F") :: Nil)
  }

  test("SPARK-11111 null-safe join should not use cartesian product") {
    val df = sql("select count(*) from testData a join testData b on (a.key <=> b.key)")
    val cp = df.queryExecution.sparkPlan.collect {
      case cp: CartesianProductExec => cp
    }
    assert(cp.isEmpty, "should not use CartesianProduct for null-safe join")
    val smj = df.queryExecution.sparkPlan.collectFirst {
      case smj: SortMergeJoinExec => smj
      case j: BroadcastHashJoinExec => j
    }
    assert(smj.nonEmpty, "should use SortMergeJoin or BroadcastHashJoin")
    checkAnswer(df, Row(100) :: Nil)
  }

  test("SPARK-3349 partitioning after limit") {
    withTempView("subset1", "subset2") {
      sql("SELECT DISTINCT n FROM lowerCaseData ORDER BY n DESC")
        .limit(2)
        .createOrReplaceTempView("subset1")
      sql("SELECT DISTINCT n FROM lowerCaseData ORDER BY n ASC")
        .limit(2)
        .createOrReplaceTempView("subset2")
      checkAnswer(
        sql("SELECT * FROM lowerCaseData INNER JOIN subset1 ON subset1.n = lowerCaseData.n"),
        Row(3, "c", 3) ::
        Row(4, "d", 4) :: Nil)
      checkAnswer(
        sql("SELECT * FROM lowerCaseData INNER JOIN subset2 ON subset2.n = lowerCaseData.n"),
        Row(1, "a", 1) ::
        Row(2, "b", 2) :: Nil)
    }
  }

  test("mixed-case keywords") {
    checkAnswer(
      sql(
        """
          |SeleCT * from
          |  (select * from upperCaseData WherE N <= 4) leftTable fuLL OUtER joiN
          |  (sElEcT * FROM upperCaseData whERe N >= 3) rightTable
          |    oN leftTable.N = rightTable.N
        """.stripMargin),
      Row(1, "A", null, null) ::
      Row(2, "B", null, null) ::
      Row(3, "C", 3, "C") ::
      Row(4, "D", 4, "D") ::
      Row(null, null, 5, "E") ::
      Row(null, null, 6, "F") :: Nil)
  }

  test("select with table name as qualifier") {
    checkAnswer(
      sql("SELECT testData.value FROM testData WHERE testData.key = 1"),
      Row("1"))
  }

  test("inner join ON with table name as qualifier") {
    checkAnswer(
      sql("SELECT * FROM upperCaseData JOIN lowerCaseData ON lowerCaseData.n = upperCaseData.N"),
      Seq(
        Row(1, "A", 1, "a"),
        Row(2, "B", 2, "b"),
        Row(3, "C", 3, "c"),
        Row(4, "D", 4, "d")))
  }

  test("qualified select with inner join ON with table name as qualifier") {
    checkAnswer(
      sql("SELECT upperCaseData.N, upperCaseData.L FROM upperCaseData JOIN lowerCaseData " +
        "ON lowerCaseData.n = upperCaseData.N"),
      Seq(
        Row(1, "A"),
        Row(2, "B"),
        Row(3, "C"),
        Row(4, "D")))
  }

  test("system function upper()") {
    checkAnswer(
      sql("SELECT n,UPPER(l) FROM lowerCaseData"),
      Seq(
        Row(1, "A"),
        Row(2, "B"),
        Row(3, "C"),
        Row(4, "D")))

    checkAnswer(
      sql("SELECT n, UPPER(s) FROM nullStrings"),
      Seq(
        Row(1, "ABC"),
        Row(2, "ABC"),
        Row(3, null)))
  }

  test("system function lower()") {
    checkAnswer(
      sql("SELECT N,LOWER(L) FROM upperCaseData"),
      Seq(
        Row(1, "a"),
        Row(2, "b"),
        Row(3, "c"),
        Row(4, "d"),
        Row(5, "e"),
        Row(6, "f")))

    checkAnswer(
      sql("SELECT n, LOWER(s) FROM nullStrings"),
      Seq(
        Row(1, "abc"),
        Row(2, "abc"),
        Row(3, null)))
  }

  test("UNION") {
    checkAnswer(
      sql("SELECT * FROM lowerCaseData UNION SELECT * FROM upperCaseData"),
      Row(1, "A") :: Row(1, "a") :: Row(2, "B") :: Row(2, "b") :: Row(3, "C") :: Row(3, "c") ::
      Row(4, "D") :: Row(4, "d") :: Row(5, "E") :: Row(6, "F") :: Nil)
    checkAnswer(
      sql("SELECT * FROM lowerCaseData UNION SELECT * FROM lowerCaseData"),
      Row(1, "a") :: Row(2, "b") :: Row(3, "c") :: Row(4, "d") :: Nil)
    checkAnswer(
      sql("SELECT * FROM lowerCaseData UNION ALL SELECT * FROM lowerCaseData"),
      Row(1, "a") :: Row(1, "a") :: Row(2, "b") :: Row(2, "b") :: Row(3, "c") :: Row(3, "c") ::
      Row(4, "d") :: Row(4, "d") :: Nil)
  }

  test("UNION with column mismatches") {
    // Column name mismatches are allowed.
    checkAnswer(
      sql("SELECT n,l FROM lowerCaseData UNION SELECT N as x1, L as x2 FROM upperCaseData"),
      Row(1, "A") :: Row(1, "a") :: Row(2, "B") :: Row(2, "b") :: Row(3, "C") :: Row(3, "c") ::
      Row(4, "D") :: Row(4, "d") :: Row(5, "E") :: Row(6, "F") :: Nil)
    // Column type mismatches are not allowed, forcing a type coercion.
    // When ANSI mode is on, the String input will be cast as Int in the following Union, which will
    // cause a runtime error. Here we simply test the case when ANSI mode is off.
    if (!conf.ansiEnabled) {
      checkAnswer(
        sql("SELECT n FROM lowerCaseData UNION SELECT L FROM upperCaseData"),
        ("1" :: "2" :: "3" :: "4" :: "A" :: "B" :: "C" :: "D" :: "E" :: "F" :: Nil).map(Row(_)))
    }
    // Column type mismatches where a coercion is not possible, in this case between integer
    // and array types, trigger a TreeNodeException.
    intercept[AnalysisException] {
      sql("SELECT data FROM arrayData UNION SELECT 1 FROM arrayData").collect()
    }
  }

  test("EXCEPT") {
    checkAnswer(
      sql("SELECT * FROM lowerCaseData EXCEPT SELECT * FROM upperCaseData"),
      Row(1, "a") ::
      Row(2, "b") ::
      Row(3, "c") ::
      Row(4, "d") :: Nil)
    checkAnswer(
      sql("SELECT * FROM lowerCaseData EXCEPT SELECT * FROM lowerCaseData"), Nil)
    checkAnswer(
      sql("SELECT * FROM upperCaseData EXCEPT SELECT * FROM upperCaseData"), Nil)
  }

  test("MINUS") {
    checkAnswer(
      sql("SELECT * FROM lowerCaseData MINUS SELECT * FROM upperCaseData"),
      Row(1, "a") :: Row(2, "b") :: Row(3, "c") :: Row(4, "d") :: Nil)
    checkAnswer(
      sql("SELECT * FROM lowerCaseData MINUS SELECT * FROM lowerCaseData"), Nil)
    checkAnswer(
      sql("SELECT * FROM upperCaseData MINUS SELECT * FROM upperCaseData"), Nil)
  }

  test("INTERSECT") {
    checkAnswer(
      sql("SELECT * FROM lowerCaseData INTERSECT SELECT * FROM lowerCaseData"),
      Row(1, "a") ::
      Row(2, "b") ::
      Row(3, "c") ::
      Row(4, "d") :: Nil)
    checkAnswer(
      sql("SELECT * FROM lowerCaseData INTERSECT SELECT * FROM upperCaseData"), Nil)
  }

  test("apply schema") {
    withTempView("applySchema1", "applySchema2", "applySchema3") {
      val schema1 = StructType(
        StructField("f1", IntegerType, false) ::
        StructField("f2", StringType, false) ::
        StructField("f3", BooleanType, false) ::
        StructField("f4", IntegerType, true) :: Nil)

      val rowRDD1 = unparsedStrings.as[String].rdd.map { r =>
        val values = r.split(",").map(_.trim)
        val v4 = try values(3).toInt catch {
          case _: NumberFormatException => null
        }
        Row(values(0).toInt, values(1), values(2).toBoolean, v4)
      }

      val df1 = spark.createDataFrame(rowRDD1, schema1)
      df1.createOrReplaceTempView("applySchema1")
      checkAnswer(
        sql("SELECT * FROM applySchema1"),
        Row(1, "A1", true, null) ::
        Row(2, "B2", false, null) ::
        Row(3, "C3", true, null) ::
        Row(4, "D4", true, 2147483644) :: Nil)

      checkAnswer(
        sql("SELECT f1, f4 FROM applySchema1"),
        Row(1, null) ::
        Row(2, null) ::
        Row(3, null) ::
        Row(4, 2147483644) :: Nil)

      val schema2 = StructType(
        StructField("f1", StructType(
          StructField("f11", IntegerType, false) ::
          StructField("f12", BooleanType, false) :: Nil), false) ::
        StructField("f2", MapType(StringType, IntegerType, true), false) :: Nil)

      val rowRDD2 = unparsedStrings.as[String].rdd.map { r =>
        val values = r.split(",").map(_.trim)
        val v4 = try values(3).toInt catch {
          case _: NumberFormatException => null
        }
        Row(Row(values(0).toInt, values(2).toBoolean), Map(values(1) -> v4))
      }

      val df2 = spark.createDataFrame(rowRDD2, schema2)
      df2.createOrReplaceTempView("applySchema2")
      checkAnswer(
        sql("SELECT * FROM applySchema2"),
        Row(Row(1, true), Map("A1" -> null)) ::
        Row(Row(2, false), Map("B2" -> null)) ::
        Row(Row(3, true), Map("C3" -> null)) ::
        Row(Row(4, true), Map("D4" -> 2147483644)) :: Nil)

      // If ANSI mode is on, there will be an error "Key D4 does not exist".
      if (!conf.ansiEnabled) {
        checkAnswer(
          sql("SELECT f1.f11, f2['D4'] FROM applySchema2"),
          Row(1, null) ::
            Row(2, null) ::
            Row(3, null) ::
            Row(4, 2147483644) :: Nil)

        // The value of a MapType column can be a mutable map.
        val rowRDD3 = unparsedStrings.as[String].rdd.map { r =>
          val values = r.split(",").map(_.trim)
          val v4 = try values(3).toInt catch {
            case _: NumberFormatException => null
          }
          Row(Row(values(0).toInt, values(2).toBoolean),
            scala.collection.mutable.Map(values(1) -> v4))
        }

        val df3 = spark.createDataFrame(rowRDD3, schema2)
        df3.createOrReplaceTempView("applySchema3")

        checkAnswer(
          sql("SELECT f1.f11, f2['D4'] FROM applySchema3"),
          Row(1, null) ::
            Row(2, null) ::
            Row(3, null) ::
            Row(4, 2147483644) :: Nil)
      }
    }
  }

  test("SPARK-3423 BETWEEN") {
    checkAnswer(
      sql("SELECT key, value FROM testData WHERE key BETWEEN 5 and 7"),
      Seq(Row(5, "5"), Row(6, "6"), Row(7, "7"))
    )

    checkAnswer(
      sql("SELECT key, value FROM testData WHERE key BETWEEN 7 and 7"),
      Row(7, "7")
    )

    checkAnswer(
      sql("SELECT key, value FROM testData WHERE key BETWEEN 9 and 7"),
      Nil
    )
  }

  test("cast boolean to string") {
    // TODO Ensure true/false string letter casing is consistent with Hive in all cases.
    checkAnswer(
      sql("SELECT CAST(TRUE AS STRING), CAST(FALSE AS STRING) FROM testData LIMIT 1"),
      Row("true", "false"))
  }

  test("metadata is propagated correctly") {
    withTempView("personWithMeta") {
      val person: DataFrame = sql("SELECT * FROM person")
      val schema = person.schema
      val docKey = "doc"
      val docValue = "first name"
      val metadata = new MetadataBuilder()
        .putString(docKey, docValue)
        .build()
      val schemaWithMeta = new StructType(Array(
        schema("id"), schema("name").copy(metadata = metadata), schema("age")))
      val personWithMeta = spark.createDataFrame(person.rdd, schemaWithMeta)
      def validateMetadata(rdd: DataFrame): Unit = {
        assert(rdd.schema("name").metadata.getString(docKey) == docValue)
      }
      personWithMeta.createOrReplaceTempView("personWithMeta")
      validateMetadata(personWithMeta.select($"name"))
      validateMetadata(personWithMeta.select($"name"))
      validateMetadata(personWithMeta.select($"id", $"name"))
      validateMetadata(sql("SELECT * FROM personWithMeta"))
      validateMetadata(sql("SELECT id, name FROM personWithMeta"))
      validateMetadata(sql("SELECT * FROM personWithMeta JOIN salary ON id = personId"))
      validateMetadata(sql(
        "SELECT name, salary FROM personWithMeta JOIN salary ON id = personId"))
    }
  }

  test("SPARK-3371 Renaming a function expression with group by gives error") {
    spark.udf.register("len", (s: String) => s.length)
    checkAnswer(
      sql("SELECT len(value) as temp FROM testData WHERE key = 1 group by len(value)"),
      Row(1))
  }

  test("SPARK-3813 CASE a WHEN b THEN c [WHEN d THEN e]* [ELSE f] END") {
    checkAnswer(
      sql("SELECT CASE key WHEN 1 THEN 1 ELSE 0 END FROM testData WHERE key = 1 group by key"),
      Row(1))
  }

  test("SPARK-3813 CASE WHEN a THEN b [WHEN c THEN d]* [ELSE e] END") {
    checkAnswer(
      sql("SELECT CASE WHEN key = 1 THEN 1 ELSE 2 END FROM testData WHERE key = 1 group by key"),
      Row(1))
  }

  testQuietly(
    "SPARK-16748: SparkExceptions during planning should not wrapped in TreeNodeException") {
    intercept[SparkException] {
      val df = spark.range(0, 5).map(x => (1 / x).toString).toDF("a").orderBy("a")
      df.queryExecution.toRdd // force physical planning, but not execution of the plan
    }
  }

  test("Multiple join") {
    checkAnswer(
      sql(
        """SELECT a.key, b.key, c.key
          |FROM testData a
          |JOIN testData b ON a.key = b.key
          |JOIN testData c ON a.key = c.key
        """.stripMargin),
      (1 to 100).map(i => Row(i, i, i)))
  }

  test("SPARK-3483 Special chars in column names") {
    withTempView("records") {
      val data = Seq("""{"key?number1": "value1", "key.number2": "value2"}""").toDS()
      spark.read.json(data).createOrReplaceTempView("records")
      withSQLConf(SQLConf.SUPPORT_QUOTED_REGEX_COLUMN_NAME.key -> "false") {
        sql("SELECT `key?number1`, `key.number2` FROM records")
      }
    }
  }

  test("SPARK-3814 Support Bitwise & operator") {
    checkAnswer(sql("SELECT key&1 FROM testData WHERE key = 1 "), Row(1))
  }

  test("SPARK-3814 Support Bitwise | operator") {
    checkAnswer(sql("SELECT key|0 FROM testData WHERE key = 1 "), Row(1))
  }

  test("SPARK-3814 Support Bitwise ^ operator") {
    checkAnswer(sql("SELECT key^0 FROM testData WHERE key = 1 "), Row(1))
  }

  test("SPARK-3814 Support Bitwise ~ operator") {
    checkAnswer(sql("SELECT ~key FROM testData WHERE key = 1 "), Row(-2))
  }

  test("SPARK-4120 Join of multiple tables does not work in SparkSQL") {
    checkAnswer(
      sql(
        """SELECT a.key, b.key, c.key
          |FROM testData a,testData b,testData c
          |where a.key = b.key and a.key = c.key
        """.stripMargin),
      (1 to 100).map(i => Row(i, i, i)))
  }

  test("SPARK-4154 Query does not work if it has 'not between' in Spark SQL and HQL") {
    checkAnswer(sql("SELECT key FROM testData WHERE key not between 0 and 10 order by key"),
        (11 to 100).map(i => Row(i)))
  }

  test("SPARK-4207 Query which has syntax like 'not like' is not working in Spark SQL") {
    checkAnswer(sql("SELECT key FROM testData WHERE value not like '100%' order by key"),
        (1 to 99).map(i => Row(i)))
  }

  test("SPARK-4322 Grouping field with struct field as sub expression") {
    spark.read.json(Seq("""{"a": {"b": [{"c": 1}]}}""").toDS())
      .createOrReplaceTempView("data")
    checkAnswer(sql("SELECT a.b[0].c FROM data GROUP BY a.b[0].c"), Row(1))
    spark.catalog.dropTempView("data")

    spark.read.json(Seq("""{"a": {"b": 1}}""").toDS())
      .createOrReplaceTempView("data")
    checkAnswer(sql("SELECT a.b + 1 FROM data GROUP BY a.b + 1"), Row(2))
    spark.catalog.dropTempView("data")
  }

  test("SPARK-4432 Fix attribute reference resolution error when using ORDER BY") {
    checkAnswer(
      sql("SELECT a + b FROM testData2 ORDER BY a"),
      Seq(2, 3, 3, 4, 4, 5).map(Row(_))
    )
  }

  test("order by asc by default when not specify ascending and descending") {
    checkAnswer(
      sql("SELECT a, b FROM testData2 ORDER BY a desc, b"),
      Seq(Row(3, 1), Row(3, 2), Row(2, 1), Row(2, 2), Row(1, 1), Row(1, 2))
    )
  }

  test("Supporting relational operator '<=>' in Spark SQL") {
    withTempView("nulldata1", "nulldata2") {
      val nullCheckData1 = TestData(1, "1") :: TestData(2, null) :: Nil
      val rdd1 = sparkContext.parallelize((0 to 1).map(i => nullCheckData1(i)))
      rdd1.toDF().createOrReplaceTempView("nulldata1")
      val nullCheckData2 = TestData(1, "1") :: TestData(2, null) :: Nil
      val rdd2 = sparkContext.parallelize((0 to 1).map(i => nullCheckData2(i)))
      rdd2.toDF().createOrReplaceTempView("nulldata2")
      checkAnswer(sql("SELECT nulldata1.key FROM nulldata1 join " +
        "nulldata2 on nulldata1.value <=> nulldata2.value"),
        (1 to 2).map(i => Row(i)))
    }
  }

  test("Multi-column COUNT(DISTINCT ...)") {
    withTempView("distinctData") {
      val data = TestData(1, "val_1") :: TestData(2, "val_2") :: Nil
      val rdd = sparkContext.parallelize((0 to 1).map(i => data(i)))
      rdd.toDF().createOrReplaceTempView("distinctData")
      checkAnswer(sql("SELECT COUNT(DISTINCT key,value) FROM distinctData"), Row(2))
    }
  }

  test("SPARK-4699 case sensitivity SQL query") {
    withTempView("testTable1") {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        val data = TestData(1, "val_1") :: TestData(2, "val_2") :: Nil
        val rdd = sparkContext.parallelize((0 to 1).map(i => data(i)))
        rdd.toDF().createOrReplaceTempView("testTable1")
        checkAnswer(sql("SELECT VALUE FROM TESTTABLE1 where KEY = 1"), Row("val_1"))
      }
    }
  }

  test("SPARK-6145: ORDER BY test for nested fields") {
    withTempView("nestedOrder") {
      spark.read
        .json(Seq("""{"a": {"b": 1, "a": {"a": 1}}, "c": [{"d": 1}]}""").toDS())
        .createOrReplaceTempView("nestedOrder")

      checkAnswer(sql("SELECT 1 FROM nestedOrder ORDER BY a.b"), Row(1))
      checkAnswer(sql("SELECT a.b FROM nestedOrder ORDER BY a.b"), Row(1))
      checkAnswer(sql("SELECT 1 FROM nestedOrder ORDER BY a.a.a"), Row(1))
      checkAnswer(sql("SELECT a.a.a FROM nestedOrder ORDER BY a.a.a"), Row(1))
      checkAnswer(sql("SELECT 1 FROM nestedOrder ORDER BY c[0].d"), Row(1))
      checkAnswer(sql("SELECT c[0].d FROM nestedOrder ORDER BY c[0].d"), Row(1))
    }
  }

  test("SPARK-6145: special cases") {
    withTempView("t") {
      spark.read
        .json(Seq("""{"a": {"b": [1]}, "b": [{"a": 1}], "_c0": {"a": 1}}""").toDS())
        .createOrReplaceTempView("t")

      checkAnswer(sql("SELECT a.b[0] FROM t ORDER BY _c0.a"), Row(1))
      checkAnswer(sql("SELECT b[0].a FROM t ORDER BY _c0.a"), Row(1))
    }
  }

  test("SPARK-6898: complete support for special chars in column names") {
    withTempView("t") {
      spark.read
        .json(Seq("""{"a": {"c.b": 1}, "b.$q": [{"a@!.q": 1}], "q.w": {"w.i&": [1]}}""").toDS())
        .createOrReplaceTempView("t")

      withSQLConf(SQLConf.SUPPORT_QUOTED_REGEX_COLUMN_NAME.key -> "false") {
        checkAnswer(sql("SELECT a.`c.b`, `b.$q`[0].`a@!.q`, `q.w`.`w.i&`[0] FROM t"), Row(1, 1, 1))
      }
    }
  }

  test("SPARK-6583 order by aggregated function") {
    withTempView("orderByData") {
      Seq("1" -> 3, "1" -> 4, "2" -> 7, "2" -> 8, "3" -> 5, "3" -> 6, "4" -> 1, "4" -> 2)
        .toDF("a", "b").createOrReplaceTempView("orderByData")

      checkAnswer(
        sql(
          """
            |SELECT a
            |FROM orderByData
            |GROUP BY a
            |ORDER BY sum(b)
        """.stripMargin),
        Row("4") :: Row("1") :: Row("3") :: Row("2") :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT sum(b)
            |FROM orderByData
            |GROUP BY a
            |ORDER BY sum(b)
        """.stripMargin),
        Row(3) :: Row(7) :: Row(11) :: Row(15) :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT sum(b)
            |FROM orderByData
            |GROUP BY a
            |ORDER BY sum(b), max(b)
        """.stripMargin),
        Row(3) :: Row(7) :: Row(11) :: Row(15) :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT a, sum(b)
            |FROM orderByData
            |GROUP BY a
            |ORDER BY sum(b)
        """.stripMargin),
        Row("4", 3) :: Row("1", 7) :: Row("3", 11) :: Row("2", 15) :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT a, sum(b)
            |FROM orderByData
            |GROUP BY a
            |ORDER BY sum(b) + 1
          """.stripMargin),
        Row("4", 3) :: Row("1", 7) :: Row("3", 11) :: Row("2", 15) :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT count(*)
            |FROM orderByData
            |GROUP BY a
            |ORDER BY count(*)
          """.stripMargin),
        Row(2) :: Row(2) :: Row(2) :: Row(2) :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT a
            |FROM orderByData
            |GROUP BY a
            |ORDER BY a, count(*), sum(b)
          """.stripMargin),
        Row("1") :: Row("2") :: Row("3") :: Row("4") :: Nil)
    }
  }

  test("SPARK-7952: fix the equality check between boolean and numeric types") {
    // If ANSI mode is on, Spark disallows comparing Int with Boolean.
    if (!conf.ansiEnabled) {
      withTempView("t") {
        // numeric field i, boolean field j, result of i = j, result of i <=> j
        Seq[(Integer, java.lang.Boolean, java.lang.Boolean, java.lang.Boolean)](
          (1, true, true, true),
          (0, false, true, true),
          (2, true, false, false),
          (2, false, false, false),
          (null, true, null, false),
          (null, false, null, false),
          (0, null, null, false),
          (1, null, null, false),
          (null, null, null, true)
        ).toDF("i", "b", "r1", "r2").createOrReplaceTempView("t")

        checkAnswer(sql("select i = b from t"), sql("select r1 from t"))
        checkAnswer(sql("select i <=> b from t"), sql("select r2 from t"))
      }
    }
  }

  test("SPARK-7067: order by queries for complex ExtractValue chain") {
    withTempView("t") {
      spark.read
        .json(Seq("""{"a": {"b": [{"c": 1}]}, "b": [{"d": 1}]}""").toDS())
        .createOrReplaceTempView("t")
      checkAnswer(sql("SELECT a.b FROM t ORDER BY b[0].d"), Row(Seq(Row(1))))
    }
  }

  test("SPARK-8782: ORDER BY NULL") {
    withTempView("t") {
      Seq((1, 2), (1, 2)).toDF("a", "b").createOrReplaceTempView("t")
      checkAnswer(sql("SELECT * FROM t ORDER BY NULL"), Seq(Row(1, 2), Row(1, 2)))
    }
  }

  test("SPARK-49200: Fix null type non-codegen ordering exception") {
    withSQLConf(
        SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.NO_CODEGEN.toString,
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
          "org.apache.spark.sql.catalyst.optimizer.EliminateSorts") {
      checkAnswer(
        sql("SELECT * FROM range(3) ORDER BY array(null)"),
        Seq(Row(0), Row(1), Row(2)))
    }
  }

  test("SPARK-8837: use keyword in column name") {
    withTempView("t") {
      val df = Seq(1 -> "a").toDF("count", "sort")
      checkAnswer(df.filter("count > 0"), Row(1, "a"))
      df.createOrReplaceTempView("t")
      checkAnswer(sql("select count, sort from t"), Row(1, "a"))
    }
  }

  test("SPARK-8753: add interval type") {
    import org.apache.spark.unsafe.types.CalendarInterval

    val ymDF = sql("select interval 3 years -3 month")
    checkAnswer(ymDF, Row(Period.of(2, 9, 0)))

    val dtDF = sql("select interval 5 days 8 hours 12 minutes 50 seconds")
    checkAnswer(dtDF, Row(Duration.ofDays(5).plusHours(8).plusMinutes(12).plusSeconds(50)))

    withSQLConf(SQLConf.LEGACY_INTERVAL_ENABLED.key -> "true") {
      val df = sql("select interval 3 years -3 month 7 week 123 microseconds")
      checkAnswer(df, Row(new CalendarInterval(12 * 3 - 3, 7 * 7, 123)))
    }
  }

  test("SPARK-8945: add and subtract expressions for interval type") {
    withSQLConf(SQLConf.LEGACY_INTERVAL_ENABLED.key -> "true") {
      val df = sql("select interval 3 years -3 month 7 week 123 microseconds as i")
      checkAnswer(df, Row(new CalendarInterval(12 * 3 - 3, 7 * 7, 123)))

      checkAnswer(df.select(df("i") + new CalendarInterval(2, 1, 123)),
        Row(new CalendarInterval(12 * 3 - 3 + 2, 7 * 7 + 1, 123 + 123)))

      checkAnswer(df.select(df("i") - new CalendarInterval(2, 1, 123)),
        Row(new CalendarInterval(12 * 3 - 3 - 2, 7 * 7 - 1, 123 - 123)))

      // unary minus
      checkAnswer(df.select(-df("i")),
        Row(new CalendarInterval(-(12 * 3 - 3), -7 * 7, -123)))
    }
  }

  test("aggregation with codegen updates peak execution memory") {
    AccumulatorSuite.verifyPeakExecutionMemorySet(sparkContext, "aggregation with codegen") {
      testCodeGen(
        "SELECT key, count(value) FROM testData GROUP BY key",
        (1 to 100).map(i => Row(i, 1)))
    }
  }

  test("SPARK-10215 Div of Decimal returns null") {
    val d = Decimal(1.12321).toBigDecimal
    val df = Seq((d, 1)).toDF("a", "b")

    checkAnswer(
      df.selectExpr("b * a / b"),
      Seq(Row(d)))
    checkAnswer(
      df.selectExpr("b * a / b / b"),
      Seq(Row(d)))
    checkAnswer(
      df.selectExpr("b * a + b"),
      Seq(Row(BigDecimal("2.12321"))))
    checkAnswer(
      df.selectExpr("b * a - b"),
      Seq(Row(BigDecimal("0.12321"))))
    checkAnswer(
      df.selectExpr("b * a * b"),
      Seq(Row(d)))
  }

  test("precision smaller than scale") {
    checkAnswer(sql("select 10.00"), Row(BigDecimal("10.00")))
    checkAnswer(sql("select 1.00"), Row(BigDecimal("1.00")))
    checkAnswer(sql("select 0.10"), Row(BigDecimal("0.10")))
    checkAnswer(sql("select 0.01"), Row(BigDecimal("0.01")))
    checkAnswer(sql("select 0.001"), Row(BigDecimal("0.001")))
    checkAnswer(sql("select -0.01"), Row(BigDecimal("-0.01")))
    checkAnswer(sql("select -0.001"), Row(BigDecimal("-0.001")))
  }

  test("external sorting updates peak execution memory") {
    AccumulatorSuite.verifyPeakExecutionMemorySet(sparkContext, "external sort") {
      sql("SELECT * FROM testData2 ORDER BY a ASC, b ASC").collect()
    }
  }

  test("SPARK-9511: error with table starting with number") {
    withTempView("1one") {
      sparkContext.parallelize(1 to 10).map(i => (i, i.toString))
        .toDF("num", "str")
        .createOrReplaceTempView("1one")
      checkAnswer(sql("select count(num) from 1one"), Row(10))
    }
  }

  test("specifying database name for a temporary view is not allowed") {
    withTempPath { dir =>
      withTempView("db.t") {
        val path = dir.toURI.toString
        val df =
          sparkContext.parallelize(1 to 10).map(i => (i, i.toString)).toDF("num", "str")
        df
          .write
          .format("parquet")
          .save(path)

        // We don't support creating a temporary table while specifying a database
        intercept[ParseException] {
          spark.sql(
            s"""
              |CREATE TEMPORARY VIEW db.t
              |USING parquet
              |OPTIONS (
              |  path '$path'
              |)
             """.stripMargin)
        }.getMessage

        // If you use backticks to quote the name then it's OK.
        spark.sql(
          s"""
            |CREATE TEMPORARY VIEW `db.t`
            |USING parquet
            |OPTIONS (
            |  path '$path'
            |)
           """.stripMargin)
        checkAnswer(spark.table("`db.t`"), df)
      }
    }
  }

  test("SPARK-10130 type coercion for IF should have children resolved first") {
    withTempView("src") {
      Seq((1, 1), (-1, 1)).toDF("key", "value").createOrReplaceTempView("src")
      checkAnswer(
        sql("SELECT IF(a > 0, a, 0) FROM (SELECT key a FROM src) temp"), Seq(Row(1), Row(0)))
    }
  }

  test("SPARK-10389: order by non-attribute grouping expression on Aggregate") {
    withTempView("src") {
      Seq((1, 1), (-1, 1)).toDF("key", "value").createOrReplaceTempView("src")
      checkAnswer(sql("SELECT MAX(value) FROM src GROUP BY key + 1 ORDER BY key + 1"),
        Seq(Row(1), Row(1)))
      checkAnswer(sql("SELECT MAX(value) FROM src GROUP BY key + 1 ORDER BY (key + 1) * 2"),
        Seq(Row(1), Row(1)))
    }
  }

  test("SPARK-23281: verify the correctness of sort direction on composite order by clause") {
    withTempView("src") {
      Seq[(Integer, Integer)](
        (1, 1),
        (1, 3),
        (2, 3),
        (3, 3),
        (4, null),
        (5, null)
      ).toDF("key", "value").createOrReplaceTempView("src")

      checkAnswer(sql(
        """
          |SELECT MAX(value) as value, key as col2
          |FROM src
          |GROUP BY key
          |ORDER BY value desc, key
        """.stripMargin),
        Seq(Row(3, 1), Row(3, 2), Row(3, 3), Row(null, 4), Row(null, 5)))

      checkAnswer(sql(
        """
          |SELECT MAX(value) as value, key as col2
          |FROM src
          |GROUP BY key
          |ORDER BY value desc, key desc
        """.stripMargin),
        Seq(Row(3, 3), Row(3, 2), Row(3, 1), Row(null, 5), Row(null, 4)))

      checkAnswer(sql(
        """
          |SELECT MAX(value) as value, key as col2
          |FROM src
          |GROUP BY key
          |ORDER BY value asc, key desc
        """.stripMargin),
        Seq(Row(null, 5), Row(null, 4), Row(3, 3), Row(3, 2), Row(3, 1)))
    }
  }

  test("run sql directly on files") {
    val df = spark.range(100).toDF()
    withTempPath(f => {
      df.write.json(f.getCanonicalPath)
      checkAnswer(sql(s"select id from json.`${f.getCanonicalPath}`"),
        df)
      checkAnswer(sql(s"select id from `org.apache.spark.sql.json`.`${f.getCanonicalPath}`"),
        df)
      checkAnswer(sql(s"select a.id from json.`${f.getCanonicalPath}` as a"),
        df)
    })

    var e = intercept[AnalysisException] {
      sql("select * from in_valid_table")
    }
    checkErrorTableNotFound(e, "`in_valid_table`",
      ExpectedContext("in_valid_table", 14, 13 + "in_valid_table".length))

    e = intercept[AnalysisException] {
      sql("select * from no_db.no_table").show()
    }
    checkErrorTableNotFound(e, "`no_db`.`no_table`",
      ExpectedContext("no_db.no_table", 14, 13 + "no_db.no_table".length))

    checkError(
      exception = intercept[AnalysisException] {
        sql("select * from json.invalid_file")
      },
      condition = "PATH_NOT_FOUND",
      parameters = Map("path" -> "file:/.*invalid_file"),
      matchPVals = true
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql(s"select id from `org.apache.spark.sql.hive.orc`.`file_path`")
      },
      condition = "ORC_DATA_SOURCE_REQUIRES_HIVE_SUPPORT"
    )

    e = intercept[AnalysisException] {
      sql(s"select id from `org.apache.spark.sql.sources.HadoopFsRelationProvider`.`file_path`")
    }
    checkErrorTableNotFound(e,
      "`org.apache.spark.sql.sources.HadoopFsRelationProvider`.`file_path`",
    ExpectedContext("`org.apache.spark.sql.sources.HadoopFsRelationProvider`.`file_path`", 15,
      14 + "`org.apache.spark.sql.sources.HadoopFsRelationProvider`.`file_path`".length))

    e = intercept[AnalysisException] {
      sql(s"select id from `Jdbc`.`file_path`")
    }
    assert(e.message.contains("Unsupported data source type for direct query on files: Jdbc"))

    e = intercept[AnalysisException] {
      sql(s"select id from `org.apache.spark.sql.execution.datasources.jdbc`.`file_path`")
    }
    assert(e.message.contains("Unsupported data source type for direct query on files: " +
      "org.apache.spark.sql.execution.datasources.jdbc"))

    // Test for empty and whitespace-only paths
    Seq("", " ", "\t", "\n", "\t\n", " \t ").foreach { file_path =>
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"select id from json.`$file_path`")
        },
        condition = "INVALID_EMPTY_LOCATION",
        parameters = Map("location" -> file_path),
        queryContext = Array(ExpectedContext(
          fragment = s"json.`$file_path`",
          start = 15,
          stop = 15 + s"json.`$file_path`".length - 1)))
    }
  }

  test("SortMergeJoin returns wrong results when using UnsafeRows") {
    // This test is for the fix of https://issues.apache.org/jira/browse/SPARK-10737.
    // This bug will be triggered when Tungsten is enabled and there are multiple
    // SortMergeJoin operators executed in the same task.
    val confs = SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1" :: Nil
    withSQLConf(confs: _*) {
      val df1 = (1 to 50).map(i => (s"str_$i", i)).toDF("i", "j")
      val df2 =
        df1
          .join(df1.select(df1("i")), "i")
          .select(df1("i"), df1("j"))

      val df3 = df2.withColumnRenamed("i", "i1").withColumnRenamed("j", "j1")
      val df4 =
        df2
          .join(df3, df2("i") === df3("i1"))
          .withColumn("diff", $"j" - $"j1")
          .select(df2("i"), df2("j"), $"diff")

      checkAnswer(
        df4,
        df1.withColumn("diff", lit(0)))
    }
  }

  test("SPARK-11303: filter should not be pushed down into sample") {
    val df = spark.range(100)
    List(true, false).foreach { withReplacement =>
      val sampled = df.sample(withReplacement, 0.1, 1)
      val sampledOdd = sampled.filter("id % 2 != 0")
      val sampledEven = sampled.filter("id % 2 = 0")
      assert(sampled.count() == sampledOdd.count() + sampledEven.count())
    }
  }

  test("Struct Star Expansion") {
    withTempView("structTable", "nestedStructTable", "specialCharacterTable", "nameConflict") {
      val structDf = testData2.select("a", "b").as("record")

      checkAnswer(
        structDf.select($"record.a", $"record.b"),
        Row(1, 1) :: Row(1, 2) :: Row(2, 1) :: Row(2, 2) :: Row(3, 1) :: Row(3, 2) :: Nil)

      checkAnswer(
        structDf.select($"record.*"),
        Row(1, 1) :: Row(1, 2) :: Row(2, 1) :: Row(2, 2) :: Row(3, 1) :: Row(3, 2) :: Nil)

      checkAnswer(
        structDf.select($"record.*", $"record.*"),
        Row(1, 1, 1, 1) :: Row(1, 2, 1, 2) :: Row(2, 1, 2, 1) :: Row(2, 2, 2, 2) ::
          Row(3, 1, 3, 1) :: Row(3, 2, 3, 2) :: Nil)

      checkAnswer(
        sql("select struct(a, b) as r1, struct(b, a) as r2 from testData2")
          .select($"r1.*", $"r2.*"),
        Row(1, 1, 1, 1) :: Row(1, 2, 2, 1) :: Row(2, 1, 1, 2) :: Row(2, 2, 2, 2) ::
          Row(3, 1, 1, 3) :: Row(3, 2, 2, 3) :: Nil)

      // Try with a temporary view
      sql("select struct(a, b) as record from testData2").createOrReplaceTempView("structTable")
      checkAnswer(
        sql("SELECT record.* FROM structTable"),
        Row(1, 1) :: Row(1, 2) :: Row(2, 1) :: Row(2, 2) :: Row(3, 1) :: Row(3, 2) :: Nil)

      checkAnswer(sql(
        """
          | SELECT min(struct(record.*)) FROM
          |   (select struct(a,b) as record from testData2) tmp
      """.stripMargin),
        Row(Row(1, 1)) :: Nil)

      // Try with an alias on the select list
      checkAnswer(sql(
        """
          | SELECT max(struct(record.*)) as r FROM
          |   (select struct(a,b) as record from testData2) tmp
      """.stripMargin).select($"r.*"),
        Row(3, 2) :: Nil)

      // With GROUP BY
      checkAnswer(sql(
        """
          | SELECT min(struct(record.*)) FROM
          |   (select a as a, struct(a,b) as record from testData2) tmp
          | GROUP BY a
      """.stripMargin),
        Row(Row(1, 1)) :: Row(Row(2, 1)) :: Row(Row(3, 1)) :: Nil)

      // With GROUP BY and alias
      checkAnswer(sql(
        """
          | SELECT max(struct(record.*)) as r FROM
          |   (select a as a, struct(a,b) as record from testData2) tmp
          | GROUP BY a
      """.stripMargin).select($"r.*"),
        Row(1, 2) :: Row(2, 2) :: Row(3, 2) :: Nil)

      // With GROUP BY and alias and additional fields in the struct
      checkAnswer(sql(
        """
          | SELECT max(struct(a, record.*, b)) as r FROM
          |   (select a as a, b as b, struct(a,b) as record from testData2) tmp
          | GROUP BY a
      """.stripMargin).select($"r.*"),
        Row(1, 1, 2, 2) :: Row(2, 2, 2, 2) :: Row(3, 3, 2, 2) :: Nil)

      // Create a data set that contains nested structs.
      val nestedStructData = sql(
        """
          | SELECT struct(r1, r2) as record FROM
          |   (SELECT struct(a, b) as r1, struct(b, a) as r2 FROM testData2) tmp
      """.stripMargin)

      checkAnswer(nestedStructData.select($"record.*"),
        Row(Row(1, 1), Row(1, 1)) :: Row(Row(1, 2), Row(2, 1)) :: Row(Row(2, 1), Row(1, 2)) ::
          Row(Row(2, 2), Row(2, 2)) :: Row(Row(3, 1), Row(1, 3)) :: Row(Row(3, 2), Row(2, 3)) ::
          Nil)
      checkAnswer(nestedStructData.select($"record.r1"),
        Row(Row(1, 1)) :: Row(Row(1, 2)) :: Row(Row(2, 1)) :: Row(Row(2, 2)) ::
          Row(Row(3, 1)) :: Row(Row(3, 2)) :: Nil)
      checkAnswer(
        nestedStructData.select($"record.r1.*"),
        Row(1, 1) :: Row(1, 2) :: Row(2, 1) :: Row(2, 2) :: Row(3, 1) :: Row(3, 2) :: Nil)

      // Try with a temporary view
      withTempView("nestedStructTable") {
        nestedStructData.createOrReplaceTempView("nestedStructTable")
        checkAnswer(
          sql("SELECT record.* FROM nestedStructTable"),
          nestedStructData.select($"record.*"))
        checkAnswer(
          sql("SELECT record.r1 FROM nestedStructTable"),
          nestedStructData.select($"record.r1"))
        checkAnswer(
          sql("SELECT record.r1.* FROM nestedStructTable"),
          nestedStructData.select($"record.r1.*"))

        // Try resolving something not there.
        checkError(
          exception = intercept[AnalysisException]{
            sql("SELECT abc.* FROM nestedStructTable")
          },
          condition = "CANNOT_RESOLVE_STAR_EXPAND",
          parameters = Map("targetString" -> "`abc`", "columns" -> "`record`"),
          context = ExpectedContext(fragment = "abc.*", start = 7, stop = 11))
      }

      // Create paths with unusual characters
      withSQLConf(SQLConf.SUPPORT_QUOTED_REGEX_COLUMN_NAME.key -> "false") {
        val specialCharacterPath = sql(
          """
          | SELECT struct(`col$.a_`, `a.b.c.`) as `r&&b.c` FROM
          |   (SELECT struct(a, b) as `col$.a_`, struct(b, a) as `a.b.c.` FROM testData2) tmp
      """.stripMargin)
        withTempView("specialCharacterTable") {
          specialCharacterPath.createOrReplaceTempView("specialCharacterTable")
          checkAnswer(
            specialCharacterPath.select($"`r&&b.c`.*"),
            nestedStructData.select($"record.*"))
          checkAnswer(
          sql(
            "SELECT `r&&b.c`.`col$.a_` FROM specialCharacterTable"),
          nestedStructData.select($"record.r1"))
          checkAnswer(
            sql("SELECT `r&&b.c`.`a.b.c.` FROM specialCharacterTable"),
            nestedStructData.select($"record.r2"))
          checkAnswer(
            sql("SELECT `r&&b.c`.`col$.a_`.* FROM specialCharacterTable"),
            nestedStructData.select($"record.r1.*"))
        }
      }

      // Try star expanding a scalar. This should fail.
      checkError(
        exception = intercept[AnalysisException]{
          sql("select a.* from testData2")
        },
        condition = "STAR_EXPAND_NON_STRUCT_TYPE",
        sqlState = Some("42K09"),
        parameters = Map("attribute" -> "`a`", "dataType" -> "\"INT\""),
        queryContext = Array(ExpectedContext(fragment = "a.*", start = 7, stop = 9)))
    }
  }

  test("Struct Star Expansion - Name conflict") {
    // Create a data set that contains a naming conflict
    val nameConflict = sql("SELECT struct(a, b) as nameConflict, a as a FROM testData2")
    withTempView("nameConflict") {
      nameConflict.createOrReplaceTempView("nameConflict")
      // Unqualified should resolve to table.
      checkAnswer(sql("SELECT nameConflict.* FROM nameConflict"),
        Row(Row(1, 1), 1) :: Row(Row(1, 2), 1) :: Row(Row(2, 1), 2) :: Row(Row(2, 2), 2) ::
          Row(Row(3, 1), 3) :: Row(Row(3, 2), 3) :: Nil)
      // Qualify the struct type with the table name.
      checkAnswer(sql("SELECT nameConflict.nameConflict.* FROM nameConflict"),
        Row(1, 1) :: Row(1, 2) :: Row(2, 1) :: Row(2, 2) :: Row(3, 1) :: Row(3, 2) :: Nil)
    }
  }

  test("Star Expansion - group by") {
    withSQLConf(SQLConf.DATAFRAME_RETAIN_GROUP_COLUMNS.key -> "false") {
      checkAnswer(
        testData2.groupBy($"a", $"b").agg($"*"),
        sql("SELECT * FROM testData2 group by a, b"))
    }
  }

  test("Star Expansion - table with zero column") {
    withTempView("temp_table_no_cols") {
      val rddNoCols = sparkContext.parallelize(1 to 10).map(_ => Row.empty)
      val dfNoCols = spark.createDataFrame(rddNoCols, StructType(Seq.empty))
      dfNoCols.createTempView("temp_table_no_cols")

      // ResolvedStar
      checkAnswer(
        dfNoCols,
        dfNoCols.select(dfNoCols.col("*")))

      // UnresolvedStar
      checkAnswer(
        dfNoCols,
        sql("SELECT * FROM temp_table_no_cols"))
      checkAnswer(
        dfNoCols,
        dfNoCols.select($"*"))

      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT a.* FROM temp_table_no_cols a")
        },
        condition = "CANNOT_RESOLVE_STAR_EXPAND",
        parameters = Map("targetString" -> "`a`", "columns" -> ""),
        context = ExpectedContext(fragment = "a.*", start = 7, stop = 9))

      checkError(
        exception = intercept[AnalysisException] {
          dfNoCols.select($"b.*")
        },
        condition = "CANNOT_RESOLVE_STAR_EXPAND",
        parameters = Map("targetString" -> "`b`", "columns" -> ""),
        context = ExpectedContext(
          fragment = "$",
          callSitePattern = getCurrentClassCallSitePattern))
    }
  }

  test("Common subexpression elimination") {
    // TODO: support subexpression elimination in whole stage codegen
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      // select from a table to prevent constant folding.
      val df = sql("SELECT a, b from testData2 limit 1")
      checkAnswer(df, Row(1, 1))

      checkAnswer(df.selectExpr("a + 1", "a + 1"), Row(2, 2))
      checkAnswer(df.selectExpr("a + 1", "a + 1 + 1"), Row(2, 3))

      // This does not work because the expressions get grouped like (a + a) + 1
      checkAnswer(df.selectExpr("a + 1", "a + a + 1"), Row(2, 3))
      checkAnswer(df.selectExpr("a + 1", "a + (a + 1)"), Row(2, 3))

      // Identity udf that tracks the number of times it is called.
      val countAcc = sparkContext.longAccumulator("CallCount")
      spark.udf.register("testUdf", (x: Int) => {
        countAcc.add(1)
        x
      })

      // Evaluates df, verifying it is equal to the expectedResult and the accumulator's value
      // is correct.
      def verifyCallCount(df: DataFrame, expectedResult: Row, expectedCount: Int): Unit = {
        countAcc.setValue(0)
        QueryTest.checkAnswer(
          df, Seq(expectedResult), checkToRDD = false /* avoid duplicate exec */)
        assert(countAcc.value == expectedCount)
      }

      verifyCallCount(df.selectExpr("testUdf(a)"), Row(1), 1)
      verifyCallCount(df.selectExpr("testUdf(a)", "testUdf(a)"), Row(1, 1), 1)
      verifyCallCount(df.selectExpr("testUdf(a + 1)", "testUdf(a + 1)"), Row(2, 2), 1)
      verifyCallCount(df.selectExpr("testUdf(a + 1)", "testUdf(a)"), Row(2, 1), 2)
      verifyCallCount(
        df.selectExpr("testUdf(a + 1) + testUdf(a + 1)", "testUdf(a + 1)"), Row(4, 2), 1)

      verifyCallCount(
        df.selectExpr("testUdf(a + 1) + testUdf(1 + b)", "testUdf(a + 1)"), Row(4, 2), 2)

      val testUdf = functions.udf((x: Int) => {
        countAcc.add(1)
        x
      })
      verifyCallCount(
        df.agg(sum(testUdf($"b") + testUdf($"b") + testUdf($"b"))), Row(3.0), 1)

      verifyCallCount(
        df.selectExpr("testUdf(a + 1) + testUdf(1 + a)", "testUdf(a + 1)"), Row(4, 2), 1)

      // Try disabling it via configuration.
      spark.conf.set(SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key, "false")
      verifyCallCount(df.selectExpr("testUdf(a)", "testUdf(a)"), Row(1, 1), 2)
      spark.conf.set(SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key, "true")
      verifyCallCount(df.selectExpr("testUdf(a)", "testUdf(a)"), Row(1, 1), 1)
    }
  }

  test("SPARK-10707: nullability should be correctly propagated through set operations (1)") {
    // This test produced an incorrect result of 1 before the SPARK-10707 fix because of the
    // NullPropagation rule: COUNT(v) got replaced with COUNT(1) because the output column of
    // UNION was incorrectly considered non-nullable:
    checkAnswer(
      sql("""SELECT count(v) FROM (
            |  SELECT v FROM (
            |    SELECT 'foo' AS v UNION ALL
            |    SELECT NULL AS v
            |  ) my_union WHERE isnull(v)
            |) my_subview""".stripMargin),
      Seq(Row(0)))
  }

  test("SPARK-10707: nullability should be correctly propagated through set operations (2)") {
    // This test uses RAND() to stop column pruning for Union and checks the resulting isnull
    // value. This would produce an incorrect result before the fix in SPARK-10707 because the "v"
    // column of the union was considered non-nullable.
    checkAnswer(
      sql(
        """
          |SELECT a FROM (
          |  SELECT ISNULL(v) AS a, RAND() FROM (
          |    SELECT 'foo' AS v UNION ALL SELECT null AS v
          |  ) my_union
          |) my_view
        """.stripMargin),
      Row(false) :: Row(true) :: Nil)
  }

  test("filter on a grouping column that is not presented in SELECT") {
    checkAnswer(
      sql("select count(1) from (select 1 as a) t group by a having a > 0"),
      Row(1) :: Nil)
  }

  test("SPARK-13056: Null in map value causes NPE") {
    val df = Seq(1 -> Map("abc" -> "somestring", "cba" -> null)).toDF("key", "value")
    withTempView("maptest") {
      df.createOrReplaceTempView("maptest")
      // local optimization will by pass codegen code, so we should keep the filter `key=1`
      checkAnswer(sql("SELECT value['abc'] FROM maptest where key = 1"), Row("somestring"))
      checkAnswer(sql("SELECT value['cba'] FROM maptest where key = 1"), Row(null))
    }
  }

  test("hash function") {
    val df = Seq(1 -> "a", 2 -> "b").toDF("i", "j")
    withTempView("tbl") {
      df.createOrReplaceTempView("tbl")
      checkAnswer(
        df.select(hash($"i", $"j")),
        sql("SELECT hash(i, j) from tbl")
      )
    }
  }

  test("SPARK-27619: Throw analysis exception when hash and xxhash64 is used on MapType") {
    Seq("hash", "xxhash64").foreach {
      case hashExpression =>
        intercept[AnalysisException] {
          spark.createDataset(Map(1 -> 10, 2 -> 20) :: Nil).selectExpr(s"$hashExpression(*)")
        }
    }
  }

  test(s"SPARK-27619: When ${SQLConf.LEGACY_ALLOW_HASH_ON_MAPTYPE.key} is true, hash can be " +
    "used on Maptype") {
    Seq("hash", "xxhash64").foreach {
      case hashExpression =>
        withSQLConf(SQLConf.LEGACY_ALLOW_HASH_ON_MAPTYPE.key -> "true") {
          val df = spark.createDataset(Map() :: Nil)
          checkAnswer(df.selectExpr(s"$hashExpression(*)"), sql(s"SELECT $hashExpression(map())"))
        }
    }
  }

  test("xxhash64 function") {
    val df = Seq(1 -> "a", 2 -> "b").toDF("i", "j")
    withTempView("tbl") {
      df.createOrReplaceTempView("tbl")
      checkAnswer(
        df.select(xxhash64($"i", $"j")),
        sql("SELECT xxhash64(i, j) from tbl")
      )
    }
  }

  test("join with using clause") {
    val df1 = Seq(("r1c1", "r1c2", "t1r1c3"),
      ("r2c1", "r2c2", "t1r2c3"), ("r3c1x", "r3c2", "t1r3c3")).toDF("c1", "c2", "c3")
    val df2 = Seq(("r1c1", "r1c2", "t2r1c3"),
      ("r2c1", "r2c2", "t2r2c3"), ("r3c1y", "r3c2", "t2r3c3")).toDF("c1", "c2", "c3")
    val df3 = Seq((null, "r1c2", "t3r1c3"),
      ("r2c1", "r2c2", "t3r2c3"), ("r3c1y", "r3c2", "t3r3c3")).toDF("c1", "c2", "c3")
    withTempView("t1", "t2", "t3") {
      df1.createOrReplaceTempView("t1")
      df2.createOrReplaceTempView("t2")
      df3.createOrReplaceTempView("t3")
      // inner join with one using column
      checkAnswer(
        sql("SELECT * FROM t1 join t2 using (c1)"),
        Row("r1c1", "r1c2", "t1r1c3", "r1c2", "t2r1c3") ::
          Row("r2c1", "r2c2", "t1r2c3", "r2c2", "t2r2c3") :: Nil)

      // inner join with two using columns
      checkAnswer(
        sql("SELECT * FROM t1 join t2 using (c1, c2)"),
        Row("r1c1", "r1c2", "t1r1c3", "t2r1c3") ::
          Row("r2c1", "r2c2", "t1r2c3", "t2r2c3") :: Nil)

      // Left outer join with one using column.
      checkAnswer(
        sql("SELECT * FROM t1 left join t2 using (c1)"),
        Row("r1c1", "r1c2", "t1r1c3", "r1c2", "t2r1c3") ::
          Row("r2c1", "r2c2", "t1r2c3", "r2c2", "t2r2c3") ::
          Row("r3c1x", "r3c2", "t1r3c3", null, null) :: Nil)

      // Right outer join with one using column.
      checkAnswer(
        sql("SELECT * FROM t1 right join t2 using (c1)"),
        Row("r1c1", "r1c2", "t1r1c3", "r1c2", "t2r1c3") ::
          Row("r2c1", "r2c2", "t1r2c3", "r2c2", "t2r2c3") ::
          Row("r3c1y", null, null, "r3c2", "t2r3c3") :: Nil)

      // Full outer join with one using column.
      checkAnswer(
        sql("SELECT * FROM t1 full outer join t2 using (c1)"),
        Row("r1c1", "r1c2", "t1r1c3", "r1c2", "t2r1c3") ::
          Row("r2c1", "r2c2", "t1r2c3", "r2c2", "t2r2c3") ::
          Row("r3c1x", "r3c2", "t1r3c3", null, null) ::
          Row("r3c1y", null,
            null, "r3c2", "t2r3c3") :: Nil)

      // Full outer join with null value in join column.
      checkAnswer(
        sql("SELECT * FROM t1 full outer join t3 using (c1)"),
        Row("r1c1", "r1c2", "t1r1c3", null, null) ::
          Row("r2c1", "r2c2", "t1r2c3", "r2c2", "t3r2c3") ::
          Row("r3c1x", "r3c2", "t1r3c3", null, null) ::
          Row("r3c1y", null, null, "r3c2", "t3r3c3") ::
          Row(null, null, null, "r1c2", "t3r1c3") :: Nil)

      // Self join with using columns.
      checkAnswer(
        sql("SELECT * FROM t1 join t1 using (c1)"),
        Row("r1c1", "r1c2", "t1r1c3", "r1c2", "t1r1c3") ::
          Row("r2c1", "r2c2", "t1r2c3", "r2c2", "t1r2c3") ::
          Row("r3c1x", "r3c2", "t1r3c3", "r3c2", "t1r3c3") :: Nil)
    }
  }

  test("SPARK-15327: fail to compile generated code with complex data structure") {
    withTempDir { dir =>
      val json =
        """
          |{"h": {"b": {"c": [{"e": "adfgd"}], "a": [{"e": "testing", "count": 3}],
          |"b": [{"e": "test", "count": 1}]}}, "d": {"b": {"c": [{"e": "adfgd"}],
          |"a": [{"e": "testing", "count": 3}], "b": [{"e": "test", "count": 1}]}},
          |"c": {"b": {"c": [{"e": "adfgd"}], "a": [{"count": 3}],
          |"b": [{"e": "test", "count": 1}]}}, "a": {"b": {"c": [{"e": "adfgd"}],
          |"a": [{"count": 3}], "b": [{"e": "test", "count": 1}]}},
          |"e": {"b": {"c": [{"e": "adfgd"}], "a": [{"e": "testing", "count": 3}],
          |"b": [{"e": "test", "count": 1}]}}, "g": {"b": {"c": [{"e": "adfgd"}],
          |"a": [{"e": "testing", "count": 3}], "b": [{"e": "test", "count": 1}]}},
          |"f": {"b": {"c": [{"e": "adfgd"}], "a": [{"e": "testing", "count": 3}],
          |"b": [{"e": "test", "count": 1}]}}, "b": {"b": {"c": [{"e": "adfgd"}],
          |"a": [{"count": 3}], "b": [{"e": "test", "count": 1}]}}}'
          |
        """.stripMargin
      spark.read.json(Seq(json).toDS()).write.mode("overwrite").parquet(dir.toString)
      spark.read.parquet(dir.toString).collect()
    }
  }

  test("data source table created in InMemoryCatalog should be able to read/write") {
    withTable("tbl") {
      val provider = spark.sessionState.conf.defaultDataSourceName
      sql(s"CREATE TABLE tbl(i INT, j STRING) USING $provider")
      checkAnswer(sql("SELECT i, j FROM tbl"), Nil)

      Seq(1 -> "a", 2 -> "b").toDF("i", "j").write.mode("overwrite").insertInto("tbl")
      checkAnswer(sql("SELECT i, j FROM tbl"), Row(1, "a") :: Row(2, "b") :: Nil)

      Seq(3 -> "c", 4 -> "d").toDF("i", "j").write.mode("append").saveAsTable("tbl")
      checkAnswer(
        sql("SELECT i, j FROM tbl"),
        Row(1, "a") :: Row(2, "b") :: Row(3, "c") :: Row(4, "d") :: Nil)
    }
  }

  test("Eliminate noop ordinal ORDER BY") {
    withSQLConf(SQLConf.ORDER_BY_ORDINAL.key -> "true") {
      val plan1 = sql("SELECT 1.0, 'abc', year(current_date()) ORDER BY 1, 2, 3")
      val plan2 = sql("SELECT 1.0, 'abc', year(current_date())")
      comparePlans(plan1.queryExecution.optimizedPlan, plan2.queryExecution.optimizedPlan)
    }
  }

  test("check code injection is prevented") {
    // The end of comment (*/) should be escaped.
    var literal =
      """|*/
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    var expected =
      """|*/
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    // `\u002A` is `*` and `\u002F` is `/`
    // so if the end of comment consists of those characters in queries, we need to escape them.
    literal =
      """|\\u002A/
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      s"""|${"\\u002A/"}
          |{
          |  new Object() {
          |    void f() { throw new RuntimeException("This exception is injected."); }
          |  }.f();
          |}
          |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    literal =
      """|\\\\u002A/
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      """|\\u002A/
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    literal =
      """|\\u002a/
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      s"""|${"\\u002a/"}
          |{
          |  new Object() {
          |    void f() { throw new RuntimeException("This exception is injected."); }
          |  }.f();
          |}
          |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    literal =
      """|\\\\u002a/
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      """|\\u002a/
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    literal =
      """|*\\u002F
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      s"""|${"*\\u002F"}
          |{
          |  new Object() {
          |    void f() { throw new RuntimeException("This exception is injected."); }
          |  }.f();
          |}
          |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    literal =
      """|*\\\\u002F
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      """|*\\u002F
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    literal =
      """|*\\u002f
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      s"""|${"*\\u002f"}
          |{
          |  new Object() {
          |    void f() { throw new RuntimeException("This exception is injected."); }
          |  }.f();
          |}
          |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    literal =
      """|*\\\\u002f
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      """|*\\u002f
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    literal =
      """|\\u002A\\u002F
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      s"""|${"\\u002A\\u002F"}
          |{
          |  new Object() {
          |    void f() { throw new RuntimeException("This exception is injected."); }
          |  }.f();
          |}
          |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    literal =
      """|\\\\u002A\\u002F
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      s"""|${"\\\\u002A\\u002F"}
          |{
          |  new Object() {
          |    void f() { throw new RuntimeException("This exception is injected."); }
          |  }.f();
          |}
          |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    literal =
      """|\\u002A\\\\u002F
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      s"""|${"\\u002A\\\\u002F"}
          |{
          |  new Object() {
          |    void f() { throw new RuntimeException("This exception is injected."); }
          |  }.f();
          |}
          |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)

    literal =
      """|\\\\u002A\\\\u002F
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    expected =
      """|\\u002A\\u002F
         |{
         |  new Object() {
         |    void f() { throw new RuntimeException("This exception is injected."); }
         |  }.f();
         |}
         |/*""".stripMargin
    checkAnswer(
      sql(s"SELECT '$literal' AS DUMMY"),
      Row(s"$expected") :: Nil)
  }

  test("SPARK-15752 optimize metadata only query for datasource table") {
    withSQLConf(SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true") {
      withTable("srcpart_15752") {
        val data = (1 to 10).map(i => (i, s"data-$i", i % 2, if ((i % 2) == 0) "a" else "b"))
          .toDF("col1", "col2", "partcol1", "partcol2")
        data.write.partitionBy("partcol1", "partcol2").mode("append").saveAsTable("srcpart_15752")
        checkAnswer(
          sql("select partcol1 from srcpart_15752 group by partcol1"),
          Row(0) :: Row(1) :: Nil)
        checkAnswer(
          sql("select partcol1 from srcpart_15752 where partcol1 = 1 group by partcol1"),
          Row(1))
        checkAnswer(
          sql("select partcol1, count(distinct partcol2) from srcpart_15752 group by partcol1"),
          Row(0, 1) :: Row(1, 1) :: Nil)
        checkAnswer(
          sql("select partcol1, count(distinct partcol2) from srcpart_15752  where partcol1 = 1 " +
            "group by partcol1"),
          Row(1, 1) :: Nil)
        checkAnswer(sql("select distinct partcol1 from srcpart_15752"), Row(0) :: Row(1) :: Nil)
        checkAnswer(sql("select distinct partcol1 from srcpart_15752 where partcol1 = 1"), Row(1))
        checkAnswer(
          sql("select distinct col from (select partcol1 + 1 as col from srcpart_15752 " +
            "where partcol1 = 1) t"),
          Row(2))
        checkAnswer(sql("select max(partcol1) from srcpart_15752"), Row(1))
        checkAnswer(sql("select max(partcol1) from srcpart_15752 where partcol1 = 1"), Row(1))
        checkAnswer(sql("select max(partcol1) from (select partcol1 from srcpart_15752) t"), Row(1))
        checkAnswer(
          sql("select max(col) from (select partcol1 + 1 as col from srcpart_15752 " +
            "where partcol1 = 1) t"),
          Row(2))
      }
    }
  }

  test("SPARK-16975: Column-partition path starting '_' should be handled correctly") {
    withTempDir { dir =>
      val dataDir = new File(dir, "data").getCanonicalPath
      spark.range(10).withColumn("_col", $"id").write.partitionBy("_col").save(dataDir)
      spark.read.load(dataDir)
    }
  }

  test("SPARK-16644: Aggregate should not put aggregate expressions to constraints") {
    withTable("tbl") {
      sql("CREATE TABLE tbl(a INT, b INT) USING parquet")
      checkAnswer(sql(
        """
          |SELECT
          |  a,
          |  MAX(b) AS c1,
          |  b AS c2
          |FROM tbl
          |WHERE a = b
          |GROUP BY a, b
          |HAVING c1 = 1
        """.stripMargin), Nil)
    }
  }

  test("SPARK-16674: field names containing dots for both fields and partitioned fields") {
    withTempPath { path =>
      val data = (1 to 10).map(i => (i, s"data-$i", i % 2, if ((i % 2) == 0) "a" else "b"))
        .toDF("col.1", "col.2", "part.col1", "part.col2")
      data.write
        .format("parquet")
        .partitionBy("part.col1", "part.col2")
        .save(path.getCanonicalPath)
      val readBack = spark.read.format("parquet").load(path.getCanonicalPath)
      checkAnswer(
        readBack.selectExpr("`part.col1`", "`col.1`"),
        data.selectExpr("`part.col1`", "`col.1`"))
    }
  }

  test("SPARK-17515: CollectLimit.execute() should perform per-partition limits") {
    val numRecordsRead = spark.sparkContext.longAccumulator
    spark.range(1, 100, 1, numPartitions = 10).map { x =>
      numRecordsRead.add(1)
      x
    }.limit(1).queryExecution.toRdd.count()
    assert(numRecordsRead.value === 10)
  }

  test("CREATE TABLE USING should not fail if a same-name temp view exists") {
    withTable("same_name") {
      withTempView("same_name") {
        spark.range(10).createTempView("same_name")
        sql("CREATE TABLE same_name(i int) USING json")
        checkAnswer(spark.table("same_name"), spark.range(10).toDF())
        assert(spark.table("default.same_name").collect().isEmpty)
      }
    }
  }

  test("SPARK-18053: ARRAY equality is broken") {
    withTable("array_tbl") {
      spark.range(10).select(array($"id").as("arr")).write.saveAsTable("array_tbl")
      assert(sql("SELECT * FROM array_tbl where arr = ARRAY(1L)").count() == 1)
    }
  }

  test("SPARK-19157: should be able to change spark.sql.runSQLOnFiles at runtime") {
    withTempPath { path =>
      Seq(1 -> "a").toDF("i", "j").write.parquet(path.getCanonicalPath)

      val newSession = spark.newSession()
      val newSqlConf = newSession.sessionState.conf
      val originalValue = newSession.sessionState.conf.runSQLonFile

      try {
        newSqlConf.setConf(SQLConf.RUN_SQL_ON_FILES, false)
        intercept[AnalysisException] {
          newSession.sql(s"SELECT i, j FROM parquet.`${path.getCanonicalPath}`")
        }

        newSqlConf.setConf(SQLConf.RUN_SQL_ON_FILES, true)
        checkAnswer(
          newSession.sql(s"SELECT i, j FROM parquet.`${path.getCanonicalPath}`"),
          Row(1, "a"))
      } finally {
        newSqlConf.setConf(SQLConf.RUN_SQL_ON_FILES, originalValue)
      }
    }
  }

  test("should be able to resolve a persistent view") {
    withTable("t1", "t2") {
      withView("v1") {
        sql("CREATE TABLE `t1` USING parquet AS SELECT * FROM VALUES(1, 1) AS t1(a, b)")
        sql("CREATE TABLE `t2` USING parquet AS SELECT * FROM VALUES('a', 2, 1.0) AS t2(d, e, f)")
        sql("CREATE VIEW `v1`(x, y) AS SELECT * FROM t1")
        checkAnswer(spark.table("v1").orderBy("x"), Row(1, 1))

        sql("ALTER VIEW `v1` AS SELECT * FROM t2")
        checkAnswer(spark.table("v1").orderBy("f"), Row("a", 2, 1.0))
      }
    }
  }

  test("SPARK-19059: read file based table whose name starts with underscore") {
    withTable("_tbl") {
      sql("CREATE TABLE `_tbl`(i INT) USING parquet")
      sql("INSERT INTO `_tbl` VALUES (1), (2), (3)")
      checkAnswer( sql("SELECT * FROM `_tbl`"), Row(1) :: Row(2) :: Row(3) :: Nil)
    }
  }

  test("SPARK-19334: check code injection is prevented") {
    // The end of comment (*/) should be escaped.
    val badQuery =
      """|SELECT inline(array(cast(struct(1) AS
         |  struct<`=
         |    new Object() {
         |      {f();}
         |      public void f() {throw new RuntimeException("This exception is injected.");}
         |      public int x;
         |    }.x
         |  `:int>)))""".stripMargin.replaceAll("\n", "")

    checkAnswer(sql(badQuery), Row(1) :: Nil)
  }

  test("SPARK-19650: An action on a Command should not trigger a Spark job") {
    // Create a listener that checks if new jobs have started.
    val jobStarted = new AtomicBoolean(false)
    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
        jobStarted.set(true)
      }
    }

    // Make sure no spurious job starts are pending in the listener bus.
    sparkContext.listenerBus.waitUntilEmpty()
    sparkContext.addSparkListener(listener)
    try {
      // Execute the command.
      sql("show databases").head()

      // Make sure we have seen all events triggered by DataFrame.show()
      sparkContext.listenerBus.waitUntilEmpty()
    } finally {
      sparkContext.removeSparkListener(listener)
    }
    assert(!jobStarted.get(), "Command should not trigger a Spark job.")
  }

  test("SPARK-20164: ExtendedAnalysisException should be tolerant to null query plan") {
    try {
      throw new ExtendedAnalysisException(
        new AnalysisException(
          errorClass = "_LEGACY_ERROR_USER_RAISED_EXCEPTION",
          messageParameters = Map("errorMessage" -> "null query plan")),
        plan = null)
    } catch {
      case ae: ExtendedAnalysisException =>
        assert(ae.plan == None && ae.getMessage == ae.getSimpleMessage)
    }
  }

  test("SPARK-12868: Allow adding jars from hdfs ") {
    val jarFromHdfs = "hdfs://doesnotmatter/test.jar"
    val jarFromInvalidFs = "fffs://doesnotmatter/test.jar"

    // if 'hdfs' is not supported, MalformedURLException will be thrown
    new URI(jarFromHdfs).toURL

    intercept[MalformedURLException] {
      new URI(jarFromInvalidFs).toURL
    }
  }

  test("RuntimeReplaceable functions should not take extra parameters") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT nvl(1, 2, 3)")
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> toSQLId("nvl"),
        "expectedNum" -> "2",
        "actualNum" -> "3",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot
      ),
      context = ExpectedContext(
        start = 7,
        stop = 18,
        fragment = "nvl(1, 2, 3)"
      )
    )
  }

  test("SPARK-21228: InSet incorrect handling of structs") {
    withTempView("A") {
      // reduce this from the default of 10 so the repro query text is not too long
      withSQLConf((SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "3")) {
        // a relation that has 1 column of struct type with values (1,1), ..., (9, 9)
        spark.range(1, 10).selectExpr("named_struct('a', id, 'b', id) as a")
          .createOrReplaceTempView("A")
        val df = sql(
          """
            |SELECT * from
            | (SELECT MIN(a) as minA FROM A) AA -- this Aggregate will return UnsafeRows
            | -- the IN will become InSet with a Set of GenericInternalRows
            | -- a GenericInternalRow is never equal to an UnsafeRow so the query would
            | -- returns 0 results, which is incorrect
            | WHERE minA IN (NAMED_STRUCT('a', 1L, 'b', 1L), NAMED_STRUCT('a', 2L, 'b', 2L),
            |   NAMED_STRUCT('a', 3L, 'b', 3L))
          """.stripMargin)
        checkAnswer(df, Row(Row(1, 1)))
      }
    }
  }

  test("SPARK-21247: Allow case-insensitive type equality in Set operation") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      sql("SELECT struct(1 a) UNION ALL (SELECT struct(2 A))")
      sql("SELECT struct(1 a) EXCEPT (SELECT struct(2 A))")

      withTable("t", "S") {
        sql("CREATE TABLE t(c struct<f:int>) USING parquet")
        sql("CREATE TABLE S(C struct<F:int>) USING parquet")
        Seq(("c", "C"), ("C", "c"), ("c.f", "C.F"), ("C.F", "c.f")).foreach {
          case (left, right) =>
            checkAnswer(sql(s"SELECT * FROM t, S WHERE t.$left = S.$right"), Seq.empty)
        }
      }
    }

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      // Union resolves nested columns by position too.
      checkAnswer(sql("SELECT struct(1 a) UNION ALL (SELECT struct(2 A))"),
        Row(Row(1)) :: Row(Row(2)) :: Nil)

      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT struct(1 a) EXCEPT (SELECT struct(2 A))")
        },
        condition = "INCOMPATIBLE_COLUMN_TYPE",
        parameters = Map(
          "tableOrdinalNumber" -> "second",
          "columnOrdinalNumber" -> "first",
          "dataType2" -> "\"STRUCT<a: INT NOT NULL>\"",
          "operator" -> "EXCEPT",
          "hint" -> "",
          "dataType1" -> "\"STRUCT<A: INT NOT NULL>\""),
        context = ExpectedContext(
          fragment = "SELECT struct(1 a) EXCEPT (SELECT struct(2 A))",
          start = 0,
          stop = 45)
      )
    }
  }

  test("SPARK-21743: top-most limit should not cause memory leak") {
    // In unit test, Spark will fail the query if memory leak detected.
    spark.range(100).groupBy("id").count().limit(1).collect()
  }

  test("SPARK-21652: rule confliction of InferFiltersFromConstraints and ConstantPropagation") {
    withTempView("t1", "t2") {
      Seq((1, 1)).toDF("col1", "col2").createOrReplaceTempView("t1")
      Seq(1, 2).toDF("col").createOrReplaceTempView("t2")
      val df = sql(
        """
          |SELECT *
          |FROM t1, t2
          |WHERE t1.col1 = 1 AND 1 = t1.col2 AND t1.col1 = t2.col AND t1.col2 = t2.col
        """.stripMargin)
      checkAnswer(df, Row(1, 1, 1))
    }
  }

  test("SPARK-23079: constraints should be inferred correctly with aliases") {
    withTable("t") {
      spark.range(5).write.saveAsTable("t")
      val t = spark.read.table("t")
      val left = t.withColumn("xid", $"id" + lit(1)).as("x")
      val right = t.withColumnRenamed("id", "xid").as("y")
      val df = left.join(right, "xid").filter("id = 3").toDF()
      checkAnswer(df, Row(4, 3))
    }
  }

  test("SPARK-22266: the same aggregate function was calculated multiple times") {
    val query = "SELECT a, max(b+1), max(b+1) + 1 FROM testData2 GROUP BY a"
    val df = sql(query)
    val physical = df.queryExecution.sparkPlan
    val aggregateExpressions = physical.collectFirst {
      case agg : HashAggregateExec => agg.aggregateExpressions
      case agg : SortAggregateExec => agg.aggregateExpressions
    }
    assert (aggregateExpressions.isDefined)
    assert (aggregateExpressions.get.size == 1)
    checkAnswer(df, Row(1, 3, 4) :: Row(2, 3, 4) :: Row(3, 3, 4) :: Nil)
  }

  test("Support filter clause for aggregate function with hash aggregate") {
    Seq(("COUNT(a)", 3), ("COLLECT_LIST(a)", Seq(1, 2, 3))).foreach { funcToResult =>
      val query = s"SELECT ${funcToResult._1} FILTER (WHERE b > 1) FROM testData2"
      val df = sql(query)
      val physical = df.queryExecution.sparkPlan
      val aggregateExpressions = physical.collect {
        case agg: HashAggregateExec => agg.aggregateExpressions
        case agg: ObjectHashAggregateExec => agg.aggregateExpressions
      }.flatten
      aggregateExpressions.foreach { expr =>
        if (expr.mode == Complete || expr.mode == Partial) {
          assert(expr.filter.isDefined)
        } else {
          assert(expr.filter.isEmpty)
        }
      }
      checkAnswer(df, Row(funcToResult._2))
    }
  }

  test("Support filter clause for aggregate function uses SortAggregateExec") {
    withSQLConf(SQLConf.USE_OBJECT_HASH_AGG.key -> "false") {
      val df = sql("SELECT PERCENTILE(a, 1) FILTER (WHERE b > 1) FROM testData2")
      val physical = df.queryExecution.sparkPlan
      val aggregateExpressions = physical.collect {
        case agg: SortAggregateExec => agg.aggregateExpressions
      }.flatten
      aggregateExpressions.foreach { expr =>
        if (expr.mode == Complete || expr.mode == Partial) {
          assert(expr.filter.isDefined)
        } else {
          assert(expr.filter.isEmpty)
        }
      }
      checkAnswer(df, Row(3))
    }
  }

  test("Non-deterministic aggregate functions should not be deduplicated") {
    withUserDefinedFunction("sumND" -> true) {
      spark.udf.register("sumND", udaf(new Aggregator[Long, Long, Long] {
        def zero: Long = 0L
        def reduce(b: Long, a: Long): Long = b + a
        def merge(b1: Long, b2: Long): Long = b1 + b2
        def finish(r: Long): Long = r
        def bufferEncoder: Encoder[Long] = Encoders.scalaLong
        def outputEncoder: Encoder[Long] = Encoders.scalaLong
      }).asNondeterministic())

      val query = "SELECT a, sumND(b), sumND(b) + 1 FROM testData2 GROUP BY a"
      val df = sql(query)
      val physical = df.queryExecution.sparkPlan
      val aggregateExpressions = physical.collectFirst {
        case agg: BaseAggregateExec => agg.aggregateExpressions
      }
      assert(aggregateExpressions.isDefined)
      assert(aggregateExpressions.get.size == 2)
    }
  }

  test("SPARK-22356: overlapped columns between data and partition schema in data source tables") {
    withTempPath { path =>
      Seq((1, 1, 1), (1, 2, 1)).toDF("i", "p", "j")
        .write.mode("overwrite").parquet(new File(path, "p=1").getCanonicalPath)
      withTable("t") {
        sql(s"create table t using parquet options(path='${path.getCanonicalPath}')")
        // We should respect the column order in data schema.
        assert(spark.table("t").columns === Array("i", "p", "j"))
        checkAnswer(spark.table("t"), Row(1, 1, 1) :: Row(1, 1, 1) :: Nil)
        // The DESC TABLE should report same schema as table scan.
        assert(sql("desc t").select("col_name")
          .as[String].collect().mkString(",").contains("i,p,j"))
      }
    }
  }

  test("SPARK-24696 ColumnPruning rule fails to remove extra Project") {
    withTable("fact_stats", "dim_stats") {
      val factData = Seq((1, 1, 99, 1), (2, 2, 99, 2), (3, 1, 99, 3), (4, 2, 99, 4))
      val storeData = Seq((1, "BW", "DE"), (2, "AZ", "US"))
      spark.udf.register("filterND", udf((value: Int) => value > 2).asNondeterministic())
      factData.toDF("date_id", "store_id", "product_id", "units_sold")
        .write.mode("overwrite").partitionBy("store_id").format("parquet").saveAsTable("fact_stats")
      storeData.toDF("store_id", "state_province", "country")
        .write.mode("overwrite").format("parquet").saveAsTable("dim_stats")
      val df = sql(
        """
          |SELECT f.date_id, f.product_id, f.store_id FROM
          |(SELECT date_id, product_id, store_id
          |   FROM fact_stats WHERE filterND(date_id)) AS f
          |JOIN dim_stats s
          |ON f.store_id = s.store_id WHERE s.country = 'DE'
        """.stripMargin)
      checkAnswer(df, Seq(Row(3, 99, 1)))
    }
  }


  test("SPARK-24940: coalesce and repartition hint") {
    withTempView("nums1") {
      val numPartitionsSrc = 10
      spark.range(0, 100, 1, numPartitionsSrc).createOrReplaceTempView("nums1")
      assert(spark.table("nums1").rdd.getNumPartitions == numPartitionsSrc)

      withTable("nums") {
        sql("CREATE TABLE nums (id INT) USING parquet")

        Seq(5, 20, 2).foreach { numPartitions =>
          sql(
            s"""
               |INSERT OVERWRITE TABLE nums
               |SELECT /*+ REPARTITION($numPartitions) */ *
               |FROM nums1
             """.stripMargin)
          assert(spark.table("nums").inputFiles.length == numPartitions)

          sql(
            s"""
               |INSERT OVERWRITE TABLE nums
               |SELECT /*+ COALESCE($numPartitions) */ *
               |FROM nums1
             """.stripMargin)
          // Coalesce can not increase the number of partitions
          assert(spark.table("nums").inputFiles.length == Seq(numPartitions, numPartitionsSrc).min)
        }
      }
    }
  }

  test("SPARK-25084: 'distribute by' on multiple columns may lead to codegen issue") {
    withView("spark_25084") {
      val count = 1000
      val df = spark.range(count)
      val columns = (0 until 400).map{ i => s"id as id$i" }
      val distributeExprs = (0 until 100).map(c => s"id$c").mkString(",")
      df.selectExpr(columns : _*).createTempView("spark_25084")
      assert(
        spark.sql(s"select * from spark_25084 distribute by ($distributeExprs)").count() === count)
    }
  }

  test("SPARK-25144 'distinct' causes memory leak") {
    val ds = List(Foo(Some("bar"))).toDS()
    val result = ds.flatMap(_.bar).distinct()
    result.rdd.isEmpty()
  }

  test("SPARK-25454: decimal division with negative scale") {
    // TODO: completely fix this issue even when LITERAL_PRECISE_PRECISION is true.
    withSQLConf(SQLConf.LITERAL_PICK_MINIMUM_PRECISION.key -> "false") {
      checkAnswer(sql("select 26393499451 / (1e6 * 1000)"), Row(BigDecimal("26.3934994510000")))
    }
  }

  test("SPARK-25988: self join with aliases on partitioned tables #1") {
    withTempView("tmpView1", "tmpView2") {
      withTable("tab1", "tab2") {
        sql(
          """
            |CREATE TABLE `tab1` (`col1` INT, `TDATE` DATE)
            |USING CSV
            |PARTITIONED BY (TDATE)
          """.stripMargin)
        spark.table("tab1").where("TDATE >= '2017-08-15'").createOrReplaceTempView("tmpView1")
        sql("CREATE TABLE `tab2` (`TDATE` DATE) USING parquet")
        sql(
          """
            |CREATE OR REPLACE TEMPORARY VIEW tmpView2 AS
            |SELECT N.tdate, col1 AS aliasCol1
            |FROM tmpView1 N
            |JOIN tab2 Z
            |ON N.tdate = Z.tdate
          """.stripMargin)
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "0") {
          sql("SELECT * FROM tmpView2 x JOIN tmpView2 y ON x.tdate = y.tdate").collect()
        }
      }
    }
  }

  test("SPARK-25988: self join with aliases on partitioned tables #2") {
    withTempView("tmp") {
      withTable("tab1", "tab2") {
        sql(
          """
            |CREATE TABLE `tab1` (`EX` STRING, `TDATE` DATE)
            |USING parquet
            |PARTITIONED BY (tdate)
          """.stripMargin)
        sql("CREATE TABLE `tab2` (`TDATE` DATE) USING parquet")
        sql(
          """
            |CREATE OR REPLACE TEMPORARY VIEW TMP as
            |SELECT  N.tdate, EX AS new_ex
            |FROM tab1 N
            |JOIN tab2 Z
            |ON N.tdate = Z.tdate
          """.stripMargin)
        sql(
          """
            |SELECT * FROM TMP x JOIN TMP y
            |ON x.tdate = y.tdate
          """.stripMargin).queryExecution.executedPlan
      }
    }
  }

  test("SPARK-26366: verify ReplaceExceptWithFilter") {
    Seq(true, false).foreach { enabled =>
      withSQLConf(SQLConf.REPLACE_EXCEPT_WITH_FILTER.key -> enabled.toString) {
        val df = spark.createDataFrame(
          sparkContext.parallelize(Seq(Row(0, 3, 5),
            Row(0, 3, null),
            Row(null, 3, 5),
            Row(0, null, 5),
            Row(0, null, null),
            Row(null, null, 5),
            Row(null, 3, null),
            Row(null, null, null))),
          StructType(Seq(StructField("c1", IntegerType),
            StructField("c2", IntegerType),
            StructField("c3", IntegerType))))
        val where = "c2 >= 3 OR c1 >= 0"
        val whereNullSafe =
          """
            |(c2 IS NOT NULL AND c2 >= 3)
            |OR (c1 IS NOT NULL AND c1 >= 0)
          """.stripMargin

        val df_a = df.filter(where)
        val df_b = df.filter(whereNullSafe)
        checkAnswer(df.except(df_a), df.except(df_b))

        val whereWithIn = "c2 >= 3 OR c1 in (2)"
        val whereWithInNullSafe =
          """
            |(c2 IS NOT NULL AND c2 >= 3)
          """.stripMargin
        val dfIn_a = df.filter(whereWithIn)
        val dfIn_b = df.filter(whereWithInNullSafe)
        checkAnswer(df.except(dfIn_a), df.except(dfIn_b))
      }
    }
  }

  test("SPARK-26402: accessing nested fields with different cases in case insensitive mode") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkError(
        exception = intercept[AnalysisException] {
          withTable("t") {
            sql("create table t (s struct<i: Int>) using json")
            checkAnswer(sql("select s.I from t group by s.i"), Nil)
          }
        },
        condition = "FIELD_NOT_FOUND",
        parameters = Map("fieldName" -> "`I`", "fields" -> "`i`"),
        context = ExpectedContext(
          fragment = "s.I",
          start = 7,
          stop = 9))
    }

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      withTable("t") {
        sql("create table t (s struct<i: Int>) using json")
        checkAnswer(sql("select s.I from t group by s.i"), Nil)
      }
    }
  }

  test("SPARK-27699 Validate pushed down filters") {
    def checkPushedFilters(format: String, df: DataFrame, filters: Array[sources.Filter]): Unit = {
      val scan = df.queryExecution.sparkPlan
        .find(_.isInstanceOf[BatchScanExec]).get.asInstanceOf[BatchScanExec]
        .scan
      format match {
        case "orc" =>
          assert(scan.isInstanceOf[OrcScan])
          assert(scan.asInstanceOf[OrcScan].pushedFilters === filters)
        case "parquet" =>
          assert(scan.isInstanceOf[ParquetScan])
          assert(scan.asInstanceOf[ParquetScan].pushedFilters === filters)
        case _ =>
          fail(s"unknown format $format")
      }
    }

    Seq("orc", "parquet").foreach { format =>
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "",
        SQLConf.PARQUET_FILTER_PUSHDOWN_STRING_PREDICATE_ENABLED.key -> "false") {
        withTempPath { dir =>
          spark.range(10).map(i => (i, i.toString)).toDF("id", "s")
            .write
            .format(format)
            .save(dir.getCanonicalPath)
          val df = spark.read.format(format).load(dir.getCanonicalPath)
          checkPushedFilters(
            format,
            df.where(($"id" < 2 and $"s".contains("foo")) or
              ($"id" > 10 and $"s".contains("bar"))),
            Array(
              sources.IsNotNull("id"),
              sources.IsNotNull("s"),
              sources.Or(sources.LessThan("id", 2), sources.GreaterThan("id", 10))))
          checkPushedFilters(
            format,
            df.where($"s".contains("foo") or
              ($"id" > 10 and $"s".contains("bar"))),
            Array(sources.IsNotNull("s")))
          checkPushedFilters(
            format,
            df.where($"id" < 2 and not($"id" > 10 and $"s".contains("bar"))),
            Array(sources.IsNotNull("id"), sources.LessThan("id", 2)))
        }
      }
    }
  }

  test("SPARK-26709: OptimizeMetadataOnlyQuery does not handle empty records correctly") {
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      Seq(true, false).foreach { enableOptimizeMetadataOnlyQuery =>
        withSQLConf(SQLConf.OPTIMIZER_METADATA_ONLY.key ->
          enableOptimizeMetadataOnlyQuery.toString) {
          withTable("t") {
            sql("CREATE TABLE t (col1 INT, p1 INT) USING PARQUET PARTITIONED BY (p1)")
            sql("INSERT INTO TABLE t PARTITION (p1 = 5) SELECT ID FROM range(1, 1)")
            if (enableOptimizeMetadataOnlyQuery) {
              // The result is wrong if we enable the configuration.
              checkAnswer(sql("SELECT MAX(p1) FROM t"), Row(5))
            } else {
              checkAnswer(sql("SELECT MAX(p1) FROM t"), Row(null))
            }
            checkAnswer(sql("SELECT MAX(col1) FROM t"), Row(null))
          }

          withTempPath { path =>
            val tabLocation = path.getCanonicalPath
            val partLocation1 = tabLocation + "/p=3"
            val partLocation2 = tabLocation + "/p=1"
            // SPARK-23271 empty RDD when saved should write a metadata only file
            val df = spark.emptyDataFrame.select(lit(1).as("col"))
            df.write.parquet(partLocation1)
            val df2 = spark.range(10).toDF("col")
            df2.write.parquet(partLocation2)
            val readDF = spark.read.parquet(tabLocation)
            if (enableOptimizeMetadataOnlyQuery) {
              // The result is wrong if we enable the configuration.
              checkAnswer(readDF.selectExpr("max(p)"), Row(3))
            } else {
              checkAnswer(readDF.selectExpr("max(p)"), Row(1))
            }
            checkAnswer(readDF.selectExpr("max(col)"), Row(9))
          }
        }
      }
    }
  }

  test("reset command should not fail with cache") {
    withTable("tbl") {
      val provider = spark.sessionState.conf.defaultDataSourceName
      sql(s"CREATE TABLE tbl(i INT, j STRING) USING $provider")
      sql("reset")
      sql("cache table tbl")
      sql("reset")
    }
  }

  test("string date comparison") {
    withTempView("t1") {
      spark.range(1).selectExpr("date '2000-01-01' as d").createOrReplaceTempView("t1")
      val result = Date.valueOf("2000-01-01")
      checkAnswer(sql("select * from t1 where d < '2000'"), Nil)
      checkAnswer(sql("select * from t1 where d < '2001'"), Row(result))
      checkAnswer(sql("select * from t1 where d < '2000-01'"), Nil)
      checkAnswer(sql("select * from t1 where d < '2000-01-01'"), Nil)
      checkAnswer(sql("select * from t1 where d < '2000-1-1'"), Nil)
      checkAnswer(sql("select * from t1 where d <= '2000-1-1'"), Row(result))
      checkAnswer(sql("select * from t1 where d <= '1999-12-30'"), Nil)
      checkAnswer(sql("select * from t1 where d = '2000-1-1'"), Row(result))
      checkAnswer(sql("select * from t1 where d = '2000-01-01'"), Row(result))
      checkAnswer(sql("select * from t1 where d = '2000-1-02'"), Nil)
      checkAnswer(sql("select * from t1 where d > '2000-01-01'"), Nil)
      checkAnswer(sql("select * from t1 where d > '1999'"), Row(result))
      checkAnswer(sql("select * from t1 where d >= '2000'"), Row(result))
      checkAnswer(sql("select * from t1 where d >= '2000-1'"), Row(result))
      checkAnswer(sql("select * from t1 where d >= '2000-1-1'"), Row(result))
      checkAnswer(sql("select * from t1 where d >= '2000-1-01'"), Row(result))
      checkAnswer(sql("select * from t1 where d >= '2000-01-1'"), Row(result))
      checkAnswer(sql("select * from t1 where d >= '2000-01-01'"), Row(result))
      checkAnswer(sql("select * from t1 where d >= '2000-01-02'"), Nil)
      checkAnswer(sql("select * from t1 where '2000' >= d"), Row(result))
      if (!conf.ansiEnabled) {
        checkAnswer(sql("select * from t1 where d > '2000-13'"), Nil)
      }

      withSQLConf(SQLConf.LEGACY_CAST_DATETIME_TO_STRING.key -> "true") {
        checkAnswer(sql("select * from t1 where d < '2000'"), Nil)
        checkAnswer(sql("select * from t1 where d < '2001'"), Row(result))
        checkAnswer(sql("select * from t1 where d <= '1999'"), Nil)
        checkAnswer(sql("select * from t1 where d >= '2000'"), Row(result))
        if (!conf.ansiEnabled) {
          checkAnswer(sql("select * from t1 where d < '2000-1-1'"), Row(result))
          checkAnswer(sql("select * from t1 where d > '1999-13'"), Row(result))
          checkAnswer(sql("select to_date('2000-01-01') > '1'"), Row(true))
        }
      }
    }
  }

  test("string timestamp comparison") {
    spark.range(1)
      .selectExpr("timestamp '2000-01-01 01:10:00.000' as d")
      .createOrReplaceTempView("t1")
    val result = Timestamp.valueOf("2000-01-01 01:10:00")
    checkAnswer(sql("select * from t1 where d < '2000'"), Nil)
    checkAnswer(sql("select * from t1 where d < '2001'"), Row(result))
    checkAnswer(sql("select * from t1 where d < '2000-01'"), Nil)
    checkAnswer(sql("select * from t1 where d < '2000-1-1'"), Nil)
    checkAnswer(sql("select * from t1 where d < '2000-01-01 01:10:00.000'"), Nil)
    checkAnswer(sql("select * from t1 where d < '2000-01-01 02:10:00.000'"), Row(result))
    checkAnswer(sql("select * from t1 where d <= '2000-1-1 01:10:00'"), Row(result))
    checkAnswer(sql("select * from t1 where d <= '2000-1-1 01:00:00'"), Nil)
    checkAnswer(sql("select * from t1 where d = '2000-1-1 01:10:00.000'"), Row(result))
    checkAnswer(sql("select * from t1 where d = '2000-01-01 01:10:00.000'"), Row(result))
    checkAnswer(sql("select * from t1 where d = '2000-1-02 01:10:00.000'"), Nil)
    checkAnswer(sql("select * from t1 where d > '2000'"), Row(result))
    checkAnswer(sql("select * from t1 where d > '2000-1'"), Row(result))
    checkAnswer(sql("select * from t1 where d > '2000-1-1'"), Row(result))
    checkAnswer(sql("select * from t1 where d > '2000-1-1 01:00:00.000'"), Row(result))
    checkAnswer(sql("select * from t1 where d > '2001'"), Nil)
    checkAnswer(sql("select * from t1 where d > '2000-01-02'"), Nil)
    checkAnswer(sql("select * from t1 where d >= '2000-1-01'"), Row(result))
    checkAnswer(sql("select * from t1 where d >= '2000-01-1'"), Row(result))
    checkAnswer(sql("select * from t1 where d >= '2000-01-01'"), Row(result))
    checkAnswer(sql("select * from t1 where d >= '2000-01-01 01:10:00.000'"), Row(result))
    checkAnswer(sql("select * from t1 where d >= '2000-01-02 01:10:00.000'"), Nil)
    checkAnswer(sql("select * from t1 where '2000' >= d"), Nil)
    if (!conf.ansiEnabled) {
      checkAnswer(sql("select * from t1 where d > '2000-13'"), Nil)
    }

    withSQLConf(SQLConf.LEGACY_CAST_DATETIME_TO_STRING.key -> "true") {
      checkAnswer(sql("select * from t1 where d < '2000'"), Nil)
      checkAnswer(sql("select * from t1 where d < '2001'"), Row(result))
      checkAnswer(sql("select * from t1 where d <= '2000-01-02'"), Row(result))
      checkAnswer(sql("select * from t1 where d <= '1999'"), Nil)
      checkAnswer(sql("select * from t1 where d >= '2000'"), Row(result))
      if (!conf.ansiEnabled) {
        checkAnswer(sql("select * from t1 where d <= '2000-1-1'"), Row(result))
        checkAnswer(sql("select * from t1 where d > '1999-13'"), Row(result))
        checkAnswer(sql("select to_timestamp('2000-01-01 01:10:00') > '1'"), Row(true))
      }
    }
    sql("DROP VIEW t1")
  }

  test("SPARK-28156: self-join should not miss cached view") {
    withTable("table1") {
      withView("table1_vw") {
        withTempView("cachedview") {
          val df = Seq.tabulate(5) { x => (x, x + 1, x + 2, x + 3) }.toDF("a", "b", "c", "d")
          df.write.mode("overwrite").format("orc").saveAsTable("table1")
          sql("drop view if exists table1_vw")
          sql("create view table1_vw as select * from table1")

          val cachedView = sql("select a, b, c, d from table1_vw")

          cachedView.createOrReplaceTempView("cachedview")
          cachedView.persist()

          val queryDf = sql(
            s"""select leftside.a, leftside.b
               |from cachedview leftside
               |join cachedview rightside
               |on leftside.a = rightside.a
           """.stripMargin)

          val inMemoryTableScan = collect(queryDf.queryExecution.executedPlan) {
            case i: InMemoryTableScanExec => i
          }
          assert(inMemoryTableScan.size == 2)
          checkAnswer(queryDf, Row(0, 1) :: Row(1, 2) :: Row(2, 3) :: Row(3, 4) :: Row(4, 5) :: Nil)
        }
      }
    }

  }

  test("SPARK-29000: arithmetic computation overflow when don't allow decimal precision loss ") {
    withSQLConf(SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> "false") {
      val df1 = sql("select case when 1=2 then 1 else 100.000000000000000000000000 end * 1")
      checkAnswer(df1, Array(Row(100)))
      val df2 = sql("select case when 1=2 then 1 else 100.000000000000000000000000 end * " +
        "case when 1=2 then 2 else 1 end")
      checkAnswer(df2, Array(Row(100)))
      val df3 = sql("select case when 1=2 then 1 else 1.000000000000000000000001 end / 10")
      checkAnswer(df3, Array(Row(new java.math.BigDecimal("0.100000000000000000000000100"))))
    }
  }

  test("SPARK-62676: decimal comparison whose common type exceeds the max precision compares " +
      "exactly") {
    withSQLConf(SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST.key -> "false") {
      // (a DECIMAL(38, 6), b DECIMAL(38, 3), z DECIMAL(38, 0), q BIGINT, d DECIMAL(38, 20)). The
      // common type of a and b is DECIMAL(38, 3), of a and z DECIMAL(38, 0) and of q and d
      // DECIMAL(38, 18), so casting to it would round a and d.
      val rows = Seq(
        ("1.000500", "1.001", "1", 5L, "5.00000000000000000001"),
        ("149.999600", "150.000", "150", 7L, "7"),
        ("0.650000", "0.650", "1", 5L, "4.99999999999999999999"),
        ("1.270400", "1.270", "1", -5L, "-5.00000000000000000001"),
        ("-1.000500", "-1.001", "-1", -5L, "-4.99999999999999999999"),
        ("-1.000400", "-1.000", "-1", 3L, "3.00000000000000000005"),
        ("2.000000", "1.999", "2", 3L, "2.99999999999999999995"))
      def compare(x: BigDecimal, y: BigDecimal): Seq[Boolean] = {
        val c = x.compare(y)
        Seq(c == 0, c < 0, c <= 0, c > 0, c >= 0)
      }
      def equal(x: String, y: String): Boolean = BigDecimal(x).compare(BigDecimal(y)) == 0
      withTable("t") {
        sql("CREATE TABLE t (id INT, a DECIMAL(38, 6), b DECIMAL(38, 3), z DECIMAL(38, 0), " +
          "q BIGINT, d DECIMAL(38, 20)) USING parquet")
        val values = rows.zipWithIndex.map { case (r, i) =>
          (i +: r.productIterator.toSeq).mkString("(", ", ", ")")
        }
        sql(s"INSERT INTO t VALUES ${values.mkString(", ")}, (97, NULL, NULL, NULL, NULL, NULL), " +
          "(98, NULL, 1.0, 1, NULL, 1.0), (99, 1.0, NULL, NULL, 1, NULL)")
        val df = sql("SELECT id, a = b, a < b, a <= b, a > b, a >= b, b > a, b <= a, a <=> b, " +
          "a IN (b), a NOT IN (b, 0), a = z, a < z, q = d, q < d, q <= d, q > d, q >= d, d > q, " +
          "d <= q, q <=> d FROM t")
        val expected = rows.zipWithIndex.map { case ((a, b, z, q, d), i) =>
          val ab = compare(BigDecimal(a), BigDecimal(b))
          val az = compare(BigDecimal(a), BigDecimal(z))
          val qd = compare(BigDecimal(q), BigDecimal(d))
          Row(Seq(i) ++ ab ++ Seq(ab(1), ab(4), ab(0), ab(0), !ab(0)) ++ az.take(2) ++
            qd ++ Seq(qd(1), qd(4), qd(0)): _*)
        } ++ Seq(97 -> true, 98 -> false, 99 -> false).map { case (i, bothNull) =>
          Row(Seq(i) ++ Seq.fill(7)(null) ++ Seq(bothNull) ++ Seq.fill(11)(null) ++
            Seq(bothNull): _*)
        }
        checkAnswer(df, expected)
        // The rewrite keeps the names of unaliased columns.
        assert(df.columns.slice(1, 3).toSeq == Seq("(a = b)", "(a < b)"))
        assert(df.columns(9) == "(a IN (b))")

        // Each form of IN: the value is rounded, literal items are rounded, or neither alone.
        def in(value: Option[BigDecimal], items: Seq[Option[BigDecimal]]): Any = {
          if (value.isEmpty) null
          else if (items.flatten.exists(_.compare(value.get) == 0)) true
          else if (items.contains(None)) null
          else false
        }
        def decimal(s: String): Option[BigDecimal] = Option(s).map(BigDecimal(_))
        val nullRows = Seq((97, None, None, None), (98, None, decimal("1.0"), decimal("1")),
          (99, decimal("1.0"), None, None))
        val dataRows = rows.zipWithIndex.map { case ((a, b, z, _, _), i) =>
          (i, decimal(a), decimal(b), decimal(z))
        }
        val inForms = sql("SELECT id, a IN (b, NULL), b IN (1.0010, 0.6505, NULL), " +
          "b IN (0.6505), b NOT IN (1.2700, 1.0005), b IN (a, z), " +
          "a IN (CAST(1.001 AS DECIMAL(38, 3)), CAST(2 AS DECIMAL(38, 3)), NULL) FROM t")
        // The last IN rounds only the value, so it compares the floor and ceiling of the value.
        assert(inForms.queryExecution.analyzed.exists(_.expressions.exists(_.exists {
          case EqualNullSafe(_: ExactDecimalBound, _: ExactDecimalBound) => true
          case _ => false
        })), inForms.queryExecution.analyzed)
        checkAnswer(
          inForms,
          (dataRows ++ nullRows).map { case (i, a, b, z) =>
            val notIn = in(b, Seq(decimal("1.27"), decimal("1.0005"))) match {
              case x: Boolean => !x
              case _ => null
            }
            Row(i, in(a, Seq(b, None)), in(b, Seq(decimal("1.001"), decimal("0.6505"), None)),
              in(b, Seq(decimal("0.6505"))), notIn, in(b, Seq(a, z)),
              in(a, Seq(decimal("1.001"), decimal("2"), None)))
          })
        // BIGINT vs DECIMAL(38, 20), whose common type DECIMAL(38, 18) rounds d.
        val columns = Seq("a", "b", "z", "q", "d")
        val table: Seq[(Int, Map[String, Option[BigDecimal]])] = rows.zipWithIndex.map {
          case (r, i) => i -> columns.zip(r.productIterator.map(v => decimal(v.toString))).toMap
        } ++ Seq(
          97 -> columns.map(_ -> None).toMap,
          98 -> Map("a" -> None, "b" -> decimal("1.0"), "z" -> decimal("1"), "q" -> None,
            "d" -> decimal("1.0")),
          99 -> Map("a" -> decimal("1.0"), "b" -> None, "z" -> None, "q" -> decimal("1"),
            "d" -> None))
        def not(x: Any): Any = x match {
          case b: Boolean => !b
          case _ => null
        }
        checkAnswer(
          sql("SELECT id, q IN (d), q IN (d, NULL), d IN (q, 7), q NOT IN (d, 0), " +
            "q IN (5.00000000000000000001, 7.00000000000000000000) FROM t"),
          table.map { case (i, r) =>
            Row(i, in(r("q"), Seq(r("d"))), in(r("q"), Seq(r("d"), None)),
              in(r("d"), Seq(r("q"), decimal("7"))), not(in(r("q"), Seq(r("d"), decimal("0")))),
              in(r("q"), Seq(decimal("5.00000000000000000001"), decimal("7"))))
          })

        // Expressions built from comparisons.
        checkAnswer(
          sql("SELECT id, a BETWEEN b AND b, NULLIF(a, b), CASE a WHEN b THEN 1 ELSE 0 END, " +
            "decode(a, b, 1, 0), q BETWEEN d AND d FROM t"),
          rows.zipWithIndex.map { case ((a, b, _, q, d), i) =>
            val ab = equal(a, b)
            Row(i, ab, if (ab) null else BigDecimal(a), if (ab) 1 else 0, if (ab) 1 else 0,
              equal(q.toString, d))
          } ++ Seq(Row(97, null, null, 0, 1, null), Row(98, null, null, 0, 0, null),
            Row(99, null, BigDecimal("1.000000"), 0, 0, null)))
        checkAnswer(
          sql("SELECT id, map_contains_key(map(a, 0), b), map_contains_key(map(b, 0), a), " +
            "map_contains_key(map(q, 0), d), map_contains_key(map(d, 0), q) FROM t " +
            "WHERE id < 97"),
          rows.zipWithIndex.map { case ((a, b, _, q, d), i) =>
            Row(i, equal(a, b), equal(a, b), equal(q.toString, d), equal(q.toString, d))
          })
        checkAnswer(
          sql("SELECT map_contains_key(map(a, 0), CAST(NULL AS DECIMAL(38, 3))) FROM t " +
            "WHERE id = 0"),
          Row(null))
        // Map keys of DECIMAL(1, -37) looked up with a DECIMAL(38, 2) value, and the reverse: a
        // DECIMAL(1, -37) value looked up in DECIMAL(38, 2) map keys, which can equal it only
        // when it is 0, as the map keys cannot hold a multiple of 10^37.
        withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
          checkAnswer(
            sql("SELECT map_contains_key(map(0E37BD, 1), CAST(0 AS DECIMAL(38, 2))), " +
              "map_contains_key(map(0E37BD, 1), CAST(0.01 AS DECIMAL(38, 2))), " +
              "map_contains_key(map(1E37BD, 1), CAST(0 AS DECIMAL(38, 2))), " +
              "map_contains_key(map(CAST(0 AS DECIMAL(38, 2)), 1), 0E37BD), " +
              "map_contains_key(map(CAST(0.01 AS DECIMAL(38, 2)), 1), 0E37BD), " +
              "map_contains_key(map(CAST(0 AS DECIMAL(38, 2)), 1), 1E37BD)"),
            Row(true, false, false, true, false, false))
        }

        val as = rows.map(_._1) :+ "1.0"
        val bs = rows.map(_._2) :+ "1.0"
        val joinCount = as.flatMap(a => bs.map(equal(a, _))).count(identity)
        checkAnswer(sql("SELECT count(*) FROM t l JOIN t r ON l.a = r.b"), Row(joinCount))
        // A correlated <=> compares both bounds null-safely, so rows where both are NULL match.
        checkAnswer(
          sql("SELECT id FROM t l WHERE EXISTS " +
            "(SELECT 1 FROM t r WHERE r.id = l.id AND r.b <=> l.a)"),
          table.filter { case (_, r) =>
            (r("a"), r("b")) match {
              case (Some(x), Some(y)) => x.compare(y) == 0
              case (x, y) => x.isEmpty && y.isEmpty
            }
          }.map(r => Row(r._1)))
        // IN / NOT IN subqueries with the rounded column (a, d) as the value, as in a IN
        // (SELECT b), and as the subquery column, as in b IN (SELECT a): uncorrelated, correlated,
        // empty, and with a NULL in the subquery, with and without a match.
        Seq("a" -> "b", "b" -> "a", "d" -> "q", "q" -> "d").foreach { case (v, c) =>
          def ids(matches: Map[String, Option[BigDecimal]] => Boolean): Seq[Row] =
            table.filter(r => matches(r._2)).map(r => Row(r._1))
          val all = table.map(_._2(c))
          checkAnswer(sql(s"SELECT id FROM t WHERE $v IN (SELECT $c FROM t)"),
            ids(r => in(r(v), all) == true))
          checkAnswer(
            sql(s"SELECT id FROM t WHERE $v NOT IN (SELECT $c FROM t WHERE $c IS NOT NULL)"),
            ids(r => in(r(v), all.filter(_.nonEmpty)) == false))
          checkAnswer(
            sql(s"SELECT id FROM t l WHERE $v IN (SELECT $c FROM t r WHERE r.id = l.id)"),
            ids(r => in(r(v), Seq(r(c))) == true))
          checkAnswer(
            sql(s"SELECT id FROM t l WHERE $v NOT IN (SELECT $c FROM t r WHERE r.id = l.id)"),
            ids(r => in(r(v), Seq(r(c))) == false))
          checkAnswer(
            sql(s"SELECT id, $v IN (SELECT $c FROM t WHERE id < 0), " +
              s"$v NOT IN (SELECT $c FROM t WHERE id < 0) FROM t"),
            table.map(r => Row(r._1, false, true)))
          // Outside a filter, an IN subquery is planned as an existence join and returns false
          // rather than NULL, whatever the types: IN is true if a row matches, and NOT IN is
          // false if a row matches or a NULL is involved.
          val withNull = Seq(1, 2, 97).map(i => table.toMap.apply(i)(c))
          checkAnswer(
            sql(s"SELECT id, $v IN (SELECT $c FROM t WHERE id IN (1, 2, 97)), " +
              s"$v NOT IN (SELECT $c FROM t WHERE id IN (1, 2, 97)) FROM t"),
            table.map { case (i, r) =>
              Row(i, in(r(v), withNull) == true, in(r(v), withNull) == false)
            })
          checkAnswer(
            sql(s"SELECT id FROM t WHERE $v NOT IN (SELECT $c FROM t WHERE id IN (1, 2, 97))"),
            Nil)
        }
        // The same as with a common type that does not round.
        val inSubqueryWithNull = "SELECT id, %s IN (SELECT %s FROM t WHERE id IN (1, 2, 97)), " +
          "%s NOT IN (SELECT %s FROM t WHERE id IN (1, 2, 97)) FROM t"
        checkAnswer(sql(inSubqueryWithNull.format("a", "b", "a", "b")),
          sql(inSubqueryWithNull.format("CAST(a AS DECIMAL(20, 6))", "CAST(b AS DECIMAL(20, 3))",
            "CAST(a AS DECIMAL(20, 6))", "CAST(b AS DECIMAL(20, 3))")).collect().toSeq)
      }
    }
  }

  test("SPARK-62676: decimal comparisons that are not rewritten to compare exactly") {
    withSQLConf(SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST.key -> "false") {
      def roundings(df: DataFrame): Seq[Expression] = df.queryExecution.analyzed.flatMap {
        _.expressions.flatMap(_.collect { case e: ExactDecimalBound => e })
      }
      def narrowingCasts(df: DataFrame): Seq[Expression] = df.queryExecution.analyzed.flatMap {
        _.expressions.flatMap(_.collect {
          case c @ Cast(DecimalExpression(_, childScale), DecimalType.Fixed(_, s), _, _)
              if childScale > s => c
        })
      }
      withTable("t") {
        sql("CREATE TABLE t (a DECIMAL(38, 6), b DECIMAL(38, 3), c DECIMAL(20, 3)) USING parquet")
        val exact = sql("SELECT a = b, a < b, a IN (b, 1.5), a IN (SELECT b FROM t) FROM t")
        assert(roundings(exact).nonEmpty)
        // A nondeterministic operand keeps the rounding cast to the common type.
        Seq("CAST(rand(7) AS DECIMAL(38, 6)) = b", "CAST(rand(7) AS DECIMAL(38, 6)) < b",
            "CAST(rand(7) AS DECIMAL(38, 6)) IN (b)",
            "CAST(rand(7) AS DECIMAL(38, 6)) IN (SELECT b FROM t)").foreach { predicate =>
          val df = sql(s"SELECT $predicate FROM t")
          assert(roundings(df).isEmpty, predicate)
          assert(narrowingCasts(df).nonEmpty, predicate)
        }
        // BETWEEN and NULLIF evaluate their first argument once, so they compare it exactly even
        // when it is nondeterministic.
        withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
          Seq("CAST(rand(7) AS DECIMAL(38, 6)) BETWEEN b AND b",
              "NULLIF(CAST(rand(7) AS DECIMAL(38, 6)), b)").foreach { expression =>
            val df = sql(s"SELECT $expression FROM t")
            assert(roundings(df).nonEmpty, expression)
          }
        }
        // An equality or IN reads its operands twice, so an operand that holds a subquery keeps
        // the rounding cast. An inequality reads it once, so it is rewritten.
        Seq("a = (SELECT max(b) FROM t)", "a <=> (SELECT max(b) FROM t)",
            "a IN ((SELECT max(b) FROM t), 1.5)",
            "map_contains_key(map(b, 1), (SELECT max(a) FROM t))").foreach { predicate =>
          val df = sql(s"SELECT $predicate FROM t")
          assert(roundings(df).isEmpty, predicate)
          assert(narrowingCasts(df).nonEmpty, predicate)
        }
        // An explicit cast to the common type keeps the rounding comparison.
        val explicitCast = sql("SELECT CAST(CAST(1.0005 AS DECIMAL(38, 6)) AS DECIMAL(38, 3)) = " +
          "CAST(1.001 AS DECIMAL(38, 3)), " +
          "CAST(1.0005 AS DECIMAL(38, 6)) = CAST(1.001 AS DECIMAL(38, 3))")
        val Seq(withCast, withoutCast) = explicitCast.queryExecution.analyzed.expressions
        assert(!withCast.exists(_.isInstanceOf[ExactDecimalBound]), withCast)
        assert(withoutCast.exists(_.isInstanceOf[ExactDecimalBound]), withoutCast)
        checkAnswer(explicitCast, Row(true, false))
        val subqueryInequality = sql("SELECT b > (SELECT avg(b) FROM t) FROM t")
        assert(roundings(subqueryInequality).nonEmpty)
        assert(narrowingCasts(subqueryInequality).isEmpty)
        // Comparisons whose common type fits in the max precision are not rewritten.
        Seq("SELECT a = c, a < c, a IN (c, 1.5), a IN (SELECT c FROM t) FROM t",
            "SELECT b = c FROM t").foreach { query =>
          val df = sql(query)
          assert(roundings(df).isEmpty, query)
          assert(narrowingCasts(df).isEmpty, query)
        }
        // Result types of other expressions keep rounding to the common type.
        assert(sql("SELECT a FROM t UNION ALL SELECT b FROM t").schema.head.dataType ==
          DecimalType(38, 3))
        assert(sql("SELECT coalesce(a, b), CASE WHEN a > 0 THEN a ELSE b END FROM t").schema
          .map(_.dataType) == Seq(DecimalType(38, 3), DecimalType(38, 3)))
        // The exact comparisons of NOT NULL operands are NOT NULL, as the comparisons they
        // replace, and those of nullable operands are nullable.
        val nonNull = sql("SELECT CAST(id AS DECIMAL(38, 6)) = CAST(id AS DECIMAL(38, 3)), " +
          "CAST(id AS DECIMAL(38, 6)) < CAST(id AS DECIMAL(38, 3)), " +
          "CAST(id AS DECIMAL(38, 6)) IN (CAST(id AS DECIMAL(38, 3)), 1.5), " +
          "CAST(id AS DECIMAL(38, 3)) IN (1.0005), " +
          "CAST(id AS DECIMAL(38, 6)) IN (SELECT CAST(id AS DECIMAL(38, 3)) FROM range(1)) " +
          "FROM range(2)")
        assert(nonNull.schema.forall(!_.nullable), nonNull.schema)
        checkAnswer(nonNull, Seq(Row(true, false, true, false, true),
          Row(true, false, true, false, false)))
        assert(sql("SELECT a = b, a IN (b, 1.5) FROM t").schema.forall(_.nullable))
      }
    }
  }

  test("SPARK-62676: exact decimal comparisons in map_contains_key, subqueries and plans") {
    withSQLConf(SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST.key -> "false") {
      // map_contains_key never casts a key or a map key to a type it overflows, so it returns
      // false without an error or a NULL.
      checkAnswer(
        sql("SELECT map_contains_key(map(CAST(1E32 AS DECIMAL(38, 3)), 1), " +
          "CAST(1 AS DECIMAL(38, 6))), " +
          "map_contains_key(map(CAST(1 AS DECIMAL(38, 6)), 1), CAST(1E32 AS DECIMAL(38, 3))), " +
          "map_contains_key(map(CAST(1E18 AS BIGINT), 1), CAST(1.5 AS DECIMAL(38, 20))), " +
          "map_contains_key(map(CAST(1E18 AS BIGINT), 1), CAST(1E18 AS DECIMAL(38, 19))), " +
          "map_contains_key(map(1L, 1), CAST(9300000000000000000 AS DECIMAL(38, 19))), " +
          "map_contains_key(map(CAST(1 AS DECIMAL(38, 20)), 1), -9223372036854775808L), " +
          "map_contains_key(map(CAST(-9223372036854775808 AS DECIMAL(38, 19)), 1), " +
          "-9223372036854775808L), " +
          "map_contains_key(map(-9223372036854775808L, 1), " +
          "CAST(-9223372036854775808 AS DECIMAL(38, 19))), " +
          "map_contains_key(map(9223372036854775807L, 1), " +
          "CAST(9223372036854775807 AS DECIMAL(38, 19))), " +
          "map_contains_key(map(1L, 1), CAST(-9300000000000000000 AS DECIMAL(38, 19)))"),
        Row(false, false, false, true, false, false, true, true, true, false))
      checkAnswer(sql("SELECT map_contains_key(map(CAST(id AS DECIMAL(38, 6)), 1), " +
        "CAST(id AS DECIMAL(38, 3))) FROM range(3)"), Seq.fill(3)(Row(true)))

      withTable("t") {
        sql("CREATE TABLE t (id INT, a DECIMAL(38, 6), b DECIMAL(38, 3), " +
          "m MAP<DECIMAL(38, 6), INT>) USING parquet")
        sql("INSERT INTO t VALUES (0, 1.000500, 1.001, map(1.000500, 1)), " +
          "(1, 1.001000, 1.001, map(1.001000, 1)), (2, NULL, 2.000, map(2.000000, 1)), " +
          "(3, 2.000000, NULL, NULL)")
        // The lookup is chosen during analysis, so a later change of the legacy common type
        // does not change it.
        val expected = Seq(Row(0, false), Row(1, true), Row(2, true), Row(3, null))
        val lookup = sql("SELECT id, map_contains_key(m, b) FROM t")
        lookup.queryExecution.analyzed
        // A key of 10^32 overflows the legacy common type DECIMAL(38, 6), so a lookup chosen
        // again under the legacy setting would not return false.
        val largeKey = sql("SELECT map_contains_key(map(CAST(id AS DECIMAL(38, 6)), 1), " +
          "CAST(1E32 AS DECIMAL(38, 3))) FROM range(1)")
        assert(largeKey.queryExecution.analyzed.exists(_.expressions.exists(_.exists(
          _.isInstanceOf[ExactDecimalComparison]))), largeKey.queryExecution.analyzed)
        withView("v") {
          sql("CREATE VIEW v AS SELECT id, map_contains_key(m, b) AS found FROM t")
          withSQLConf(SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST.key -> "true") {
            checkAnswer(lookup, expected)
            checkAnswer(sql("SELECT * FROM v"), expected)
            checkAnswer(largeKey, Row(false))
          }
        }
        checkAnswer(lookup, expected)
        assert(lookup.queryExecution.optimizedPlan.expressions.forall(!_.exists {
          case _: ArrayFilter | _: ArrayTransform => true
          case _ => false
        }))

        // An inequality with a subquery operand is rewritten: avg(a) is DECIMAL(38, 10), so the
        // common type DECIMAL(38, 3) would round 1.0005 to 1.001.
        checkAnswer(sql("SELECT id FROM t WHERE b > (SELECT avg(a) FROM t WHERE id = 0)"),
          Seq(Row(0), Row(1), Row(2)))
        checkAnswer(sql("SELECT id FROM t WHERE b <= (SELECT avg(a) FROM t WHERE id = 0)"), Nil)

        // Unaliased correlated IN subqueries keep their names.
        val names = sql("SELECT a IN (SELECT b FROM t r WHERE r.id = l.id), " +
          "a NOT IN (SELECT b FROM t r WHERE r.id = l.id), " +
          "b IN (SELECT a FROM t r WHERE r.id = l.id) FROM t l").columns.toSeq
        assert(names == Seq("(a IN (listquery(id)))", "(NOT (a IN (listquery(id))))",
          "(b IN (listquery(id)))"))

        // The subquery checks recognize an exact equality as a correlated equality.
        val correlatedIn = "SELECT id FROM t l WHERE l.id IN (SELECT max(r.id) FROM t r " +
          "WHERE r.b = l.a)"
        checkAnswer(sql(correlatedIn), Row(1))
        withSQLConf(SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "false") {
          checkAnswer(sql(correlatedIn), Row(1))
        }
        val groupedScalar = "SELECT id, (SELECT sum(r.id) FROM t r WHERE r.b = l.a " +
          "GROUP BY r.b) FROM t l"
        val scalarRows = Seq(Row(0, null), Row(1, 1L), Row(2, null), Row(3, 2L))
        checkAnswer(sql(groupedScalar), scalarRows)
        withSQLConf(SQLConf.SCALAR_SUBQUERY_USE_SINGLE_JOIN.key -> "false") {
          checkAnswer(sql(groupedScalar), scalarRows)
        }

        // The optimizer infers that the rounded operand of a join key is not NULL.
        val join = sql("SELECT l.id, r.id FROM t l JOIN t r ON l.a = r.b")
        checkAnswer(join, Seq(Row(1, 0), Row(1, 1), Row(3, 2)))
        assert(join.queryExecution.optimizedPlan.exists(_.expressions.exists(_.exists {
          case IsNotNull(attribute: Attribute) => attribute.name == "a"
          case _ => false
        })))
        // The exact equality has one equi-join key, the rounding cast of a, as the rounding
        // equality had.
        val joinKeys = join.queryExecution.optimizedPlan.collect {
          case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) => (leftKeys, rightKeys)
        }
        assert(joinKeys.length == 1 && joinKeys.head._1.length == 1, joinKeys)
        assert(joinKeys.head._1.head.exists {
          case Cast(attribute: Attribute, DecimalType.Fixed(38, 3), _, _) => attribute.name == "a"
          case _ => false
        }, joinKeys)
        // An IN between join sides adds no equi-join key, with one item or a repeated one.
        Seq("l.a IN (r.b)", "l.a IN (r.b, r.b)").foreach { in =>
          val inJoin = sql(s"SELECT l.id, r.id FROM t l JOIN t r ON l.id = r.id AND $in")
          checkAnswer(inJoin, Row(1, 1))
          val inJoinKeys = inJoin.queryExecution.optimizedPlan.collect {
            case ExtractEquiJoinKeys(_, leftKeys, _, _, _, _, _, _) => leftKeys
          }
          assert(inJoinKeys.map(_.length) == Seq(1), inJoin.queryExecution.optimizedPlan)
        }
        // A broadcast range join takes the exact bound, not the relaxed cast comparison, as its
        // range key.
        withSQLConf(SQLConf.BROADCAST_RANGE_JOIN_ENABLED.key -> "true") {
          val rangeJoin = sql("SELECT l.id, r.id FROM t l JOIN t r ON l.a < r.b")
          checkAnswer(rangeJoin, Seq(Row(0, 0), Row(0, 1), Row(0, 2), Row(1, 2)))
          val rangeKeys = rangeJoin.queryExecution.optimizedPlan.collect {
            case ExtractRangeJoinKeys(leftKeys, _, _) => leftKeys
          }
          assert(rangeKeys.nonEmpty && rangeKeys.forall(_.exists(_.exists {
            case _: ExactDecimalBound => true
            case _ => false
          })), rangeJoin.queryExecution.optimizedPlan)
        }
        // With ANSI mode off, constraint inference carries a filter on b across the cast
        // equality to the rounded side, as it did for the rounding equality.
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          val filtered = sql("SELECT l.id, r.id FROM t l JOIN t r ON l.a = r.b WHERE r.b > 1.5")
          checkAnswer(filtered, Row(3, 2))
          assert(filtered.queryExecution.optimizedPlan.exists {
            case Filter(condition, _) => condition.exists {
              case GreaterThan(Cast(attribute: Attribute, _, _, _), _) => attribute.name == "a"
              case _ => false
            }
            case _ => false
          }, filtered.queryExecution.optimizedPlan)
        }
        // A comparison of constants stays a constant during analysis.
        checkAnswer(sql("SELECT sort_array(array(2, 1), " +
          "CAST(1.0005 AS DECIMAL(38, 6)) < CAST(1.001 AS DECIMAL(38, 3)))"), Row(Seq(1, 2)))
        checkAnswer(sql("SELECT * FROM range(5) " +
          "LIMIT IF(CAST(2 AS DECIMAL(38, 6)) < CAST(1.001 AS DECIMAL(38, 3)), 1, 2)"),
          Seq(Row(0L), Row(1L)))
        checkAnswer(sql("SELECT * FROM range(5) LIMIT IF(CAST(1.0005 AS DECIMAL(38, 6)) " +
          "IN (CAST(1.001 AS DECIMAL(38, 3)), 2), 1, 2)"), Seq(Row(0L), Row(1L)))
        // Typed NULL items, which only the Dataset API produces, keep the NULL semantics of IN.
        val typedNull = typedLit[java.math.BigDecimal](null)
        checkAnswer(spark.table("t").select(col("b").isin(typedNull),
          !col("b").isin(lit(BigDecimal("1.0005")), typedNull)), Seq.fill(4)(Row(null, null)))

        // An IN that rounds only the value, of constant items, reads the floor of the value once,
        // with no With and whatever spark.sql.alwaysInlineCommonExpr is, in a projection and in
        // a filter.
        def floors(df: DataFrame): Seq[Expression] =
          df.queryExecution.optimizedPlan.flatMap(_.expressions.flatMap(_.collect {
            case f @ ExactDecimalBound(_, _, false) => f
          }))
        Seq("true", "false").foreach { alwaysInline =>
          withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> alwaysInline) {
            val constants = "(CAST(1.001 AS DECIMAL(38, 3)), 1.5)"
            val in = sql(s"SELECT id, a IN $constants FROM t")
            checkAnswer(in, Seq(Row(0, false), Row(1, true), Row(2, null), Row(3, false)))
            assert(!in.queryExecution.analyzed.exists(_.expressions.exists(_.exists {
              case _: With => true
              case _ => false
            })))
            assert(floors(in).length == 1, in.queryExecution.optimizedPlan)
            val filtered = sql(s"SELECT id FROM t WHERE a IN $constants")
            checkAnswer(filtered, Row(1))
            assert(floors(filtered).length == 1, filtered.queryExecution.optimizedPlan)
          }
        }
        // With a column item, it compares the value with each item exactly.
        checkAnswer(sql("SELECT id, a IN (b, 1.5), a NOT IN (b, 1.5) FROM t"),
          Seq(Row(0, false, true), Row(1, true, false), Row(2, null, null),
            Row(3, null, null)))
        // A correlated subquery keeps an IN of an outer column among its predicates, so that
        // decorrelation pulls it up into the join, with or without the decorrelation framework.
        Seq("true", "false").foreach { decorrelate =>
          withSQLConf(SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> decorrelate) {
            Seq(
              "SELECT id FROM t l WHERE EXISTS " +
                "(SELECT 1 FROM t r WHERE r.id = l.id AND l.a IN (r.b, 1.5))",
              "SELECT id FROM t l WHERE l.id IN " +
                "(SELECT r.id FROM t r WHERE r.id = l.id AND l.a IN (r.b, 1.5))"
            ).foreach { query =>
              val df = sql(query)
              checkAnswer(df, Row(1))
              assert(!df.queryExecution.optimizedPlan.exists {
                case p: Project => p.projectList.exists(_.exists(_.isInstanceOf[ExactDecimalBound]))
                case _ => false
              }, df.queryExecution.optimizedPlan)
            }
          }
        }
        // Rewritten comparisons without the cast comparison, here with a scalar subquery
        // operand, still give the rounded column an inferred IS NOT NULL filter.
        val subqueryBound = sql("SELECT id FROM t WHERE a > (SELECT min(b) FROM t)")
        checkAnswer(subqueryBound, Row(3))
        assert(subqueryBound.queryExecution.optimizedPlan.exists(_.expressions.exists(_.exists {
          case IsNotNull(attribute: Attribute) => attribute.name == "a"
          case _ => false
        })), subqueryBound.queryExecution.optimizedPlan)
        // The scalar subquery checks of the single-pass resolver see the exact equality in a
        // CTE body as a correlated equality.
        withSQLConf(SQLConf.SCALAR_SUBQUERY_USE_SINGLE_JOIN.key -> "false") {
          val cteSubquery = withSQLConf(
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
            val df = sql("SELECT id, (WITH cte AS (SELECT r.b, count(*) AS cnt FROM t r " +
              "WHERE r.b = l.a GROUP BY r.b) SELECT cnt FROM cte) FROM t l")
            df.queryExecution.assertAnalyzed()
            df
          }
          checkAnswer(cteSubquery, Seq(Row(0, null), Row(1, 2L), Row(2, null), Row(3, 1L)))
        }
        // The single-pass resolver resolves rewritten IN subqueries itself.
        Seq(
          "SELECT id FROM t WHERE a IN (SELECT b FROM t)" -> Seq(Row(1), Row(3)),
          "SELECT id FROM t WHERE a NOT IN (SELECT b FROM t WHERE b IS NOT NULL)" -> Seq(Row(0)),
          "SELECT id FROM t l WHERE l.a IN (SELECT r.b FROM t r WHERE r.id = l.id)" -> Seq(Row(1))
        ).foreach { case (query, expectedRows) =>
          val df = withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
            val df = sql(query)
            df.queryExecution.assertAnalyzed()
            df
          }
          checkAnswer(df, expectedRows)
        }
      }
    }
  }

  test("SPARK-62676: exact decimal comparisons take their nullability from their inputs") {
    // ROLLUP and the outer joins of a Dataset make an operand nullable after type coercion.
    withSQLConf(SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST.key -> "false") {
      Seq("true", "false").foreach { codegen =>
        withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
          val comparison = sql("SELECT d, d = CAST(0 AS DECIMAL(38, 3)), " +
            "(d = CAST(0 AS DECIMAL(38, 3))) IS NULL " +
            "FROM (SELECT CAST(id AS DECIMAL(38, 6)) AS d FROM range(1)) GROUP BY ROLLUP(d)")
          assert(comparison.schema(1).nullable)
          checkAnswer(comparison, Seq(Row(BigDecimal("0.000000"), true, false),
            Row(null, null, true)))
          checkAnswer(
            sql("SELECT c, c IN (1.0005), c NOT IN (1.0005) " +
              "FROM (SELECT CAST(id AS DECIMAL(38, 3)) AS c FROM range(1)) GROUP BY ROLLUP(c)"),
            Seq(Row(BigDecimal("0.000"), false, true), Row(null, null, null)))
          // Grouping by a literal item replaces it with a nullable column.
          checkAnswer(
            sql("SELECT a, b, a IN (b, 1.5) FROM VALUES " +
              "(CAST(1.0005 AS DECIMAL(38, 6)), CAST(2 AS DECIMAL(38, 3))) AS v(a, b) " +
              "GROUP BY ROLLUP(a, b, 1.5)"),
            Seq(Row(BigDecimal("1.000500"), BigDecimal("2.000"), false),
              Row(BigDecimal("1.000500"), BigDecimal("2.000"), null),
              Row(BigDecimal("1.000500"), null, null), Row(null, null, null)))
          // Also in an IN that rounds only the value, whose items are constants.
          val valueRounded = sql("SELECT a, a IN (CAST(1.001 AS DECIMAL(38, 3)), 1.5) FROM " +
            "VALUES (CAST(1.0005 AS DECIMAL(38, 6))) AS v(a) GROUP BY ROLLUP(a, 1.5)")
          assert(valueRounded.queryExecution.analyzed.exists(_.expressions.exists(_.exists {
            case EqualNullSafe(_: ExactDecimalBound, _: ExactDecimalBound) => true
            case _ => false
          })), valueRounded.queryExecution.analyzed)
          checkAnswer(valueRounded, Seq(Row(BigDecimal("1.000500"), false),
            Row(BigDecimal("1.000500"), null), Row(null, null)))
          checkAnswer(
            sql("SELECT c, c IN (1.0005) " +
              "FROM (SELECT CAST(id AS DECIMAL(38, 3)) AS c FROM range(1)) " +
              "GROUP BY ROLLUP(c, 1.0005)"),
            Seq(Row(BigDecimal("0.000"), false), Row(BigDecimal("0.000"), null),
              Row(null, null)))

          val left = spark.createDataFrame(
            java.util.Arrays.asList(Row(0L, new java.math.BigDecimal("1.000500")),
              Row(1L, new java.math.BigDecimal("1.000500"))),
            new StructType().add("id", LongType, nullable = false)
              .add("d6", DecimalType(38, 6), nullable = false))
          val right = spark.createDataFrame(
            java.util.Arrays.asList(Row(0L, new java.math.BigDecimal("1.001"),
              new java.math.BigDecimal("0.000500"),
              Map(new java.math.BigDecimal("1.000500") -> 1))),
            new StructType().add("id", LongType, nullable = false)
              .add("d3", DecimalType(38, 3), nullable = false)
              .add("r6", DecimalType(38, 6), nullable = false)
              .add("m", MapType(DecimalType(38, 6), IntegerType), nullable = false))
          val joined = left.join(right, left("id") === right("id"), "left_outer")
          // The unmatched row's NULL item makes NOT IN NULL, so the filter drops it.
          checkAnswer(joined.filter(!left("d6").isin(right("d3"))).select(left("id")), Row(0L))
          val zero = lit(new java.math.BigDecimal("0.000")).cast(DecimalType(38, 3))
          val bigKey = lit(new java.math.BigDecimal("100000000000000000000000000000000"))
            .cast(DecimalType(38, 3))
          checkAnswer(
            joined.select(left("id"), right("r6") === zero, (right("r6") === zero).isNull,
              map_contains_key(right("m"), bigKey)),
            Seq(Row(0L, false, false, false), Row(1L, null, true, null)))
        }
      }
    }
  }

  test("SPARK-29239: Subquery should not cause NPE when eliminating subexpression") {
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
        SQLConf.SUBQUERY_REUSE_ENABLED.key -> "false",
        SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY",
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConvertToLocalRelation.ruleName) {
      withTempView("t1", "t2") {
        sql("create temporary view t1 as select * from values ('val1a', 10L) as t1(t1a, t1b)")
        sql("create temporary view t2 as select * from values ('val3a', 110L) as t2(t2a, t2b)")
        val df = sql("SELECT min, min from (SELECT (SELECT min(t2b) FROM t2) min " +
          "FROM t1 WHERE t1a = 'val1c')")
        assert(df.collect().length == 0)
      }
    }
  }

  test("SPARK-58211: subexpression elimination respects AND/OR short-circuit with chained ANDs") {
    // A subexpression (1 / id) repeated inside a short-circuited operand of a chained AND/OR
    // must not be hoisted and eagerly evaluated. For id = 0, `id != 0` is false, so the second
    // operand should never be evaluated and no divide-by-zero should be raised. The subexpression
    // is duplicated *inside* operand 2 (not split across operands 2 and 3) so the failure shape
    // does not depend on how many operands the one-level peel happened to drop, and operand 3 is
    // non-foldable to keep it in the plan. skipForShortcutExpr must peel every leading AND/OR
    // operand, not just one, to make this hold for three or more operands. ANSI mode is pinned
    // because that is what turns the extra evaluation into a failure: with it off the division
    // returns null and both answers hold either way.
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true",
      SQLConf.SUBEXPRESSION_ELIMINATION_SKIP_FOR_SHORTCUT_EXPR.key -> "true") {
      val andQuery =
        "select id != 0 and (1 / id + 1 / id) > 0 and id >= 0 from range(0, 1, 1, 1)"
      checkAnswer(sql(andQuery), Row(false))

      val orQuery =
        "select id == 0 or (1 / id + 1 / id) > 0 or id < 0 from range(0, 1, 1, 1)"
      checkAnswer(sql(orQuery), Row(true))
    }
  }

  test("SPARK-59579: subexpression elimination respects a conditional the shortcut peel reaches") {
    // The peel walks the leading AND operands to reach the CASE WHEN / IF, which is the one operand
    // that is always evaluated. `1 / id` is repeated inside a single branch body, so it is shared
    // with no other branch and runs only when that branch does. For id = 0 the other branch runs,
    // so `1 / id` should never be computed. Recursing into every child of the expression the peel
    // lands on hoisted it out of the branch, computing it for id = 0 and raising [DIVIDE_BY_ZERO].
    // ANSI mode is pinned on because that is what turns the extra evaluation into a failure: with
    // it off the division returns null, the branch still yields false, and the test would pass
    // either way in the scheduled non-ANSI build.
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true",
      SQLConf.SUBEXPRESSION_ELIMINATION_SKIP_FOR_SHORTCUT_EXPR.key -> "true") {
      val caseWhenQuery = "select (case when id = 0 then false " +
        "else (1 / id + 1 / id) > 0 end) and id >= 0 from range(0, 1, 1, 1)"
      checkAnswer(sql(caseWhenQuery), Row(false))

      val ifQuery =
        "select if(id = 0, false, (1 / id + 1 / id) > 0) and id >= 0 from range(0, 1, 1, 1)"
      checkAnswer(sql(ifQuery), Row(false))
    }
  }

  test("SPARK-60418: subexpression elimination respects IN short-circuit") {
    // `IN` evaluates the list elements until one matches, so an element past the match is never
    // evaluated. `1 / id` is repeated inside such an element, so it is a common subexpression
    // that only that element needs. For id = 0 the first element matches, so `1 / id` should
    // never be computed; recursing into every child of the `IN` hoisted it out of the list and
    // raised [DIVIDE_BY_ZERO]. The second query is the shape the JIRA reported, where two `IN`s
    // share the element, so the element is common while neither `IN` is. ANSI mode is pinned on
    // because that is what turns the extra evaluation into a failure: with it off the division
    // returns null and both answers hold either way.
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true",
      SQLConf.SUBEXPRESSION_ELIMINATION_SKIP_FOR_SHORTCUT_EXPR.key -> "true") {
      val inQuery = "select id in (id, 1 / id + 1 / id) from range(0, 1, 1, 1)"
      checkAnswer(sql(inQuery), Row(true))

      val sharedQuery = "select id in (id, 1 / id), id in (id, 1 / id, 7) " +
        "from range(0, 1, 1, 1)"
      checkAnswer(sql(sharedQuery), Row(true, true))
    }
  }

  test("SPARK-60178: subexpression elimination does not re-associate floating-point and " +
    "maximum-precision decimal arithmetic") {
    // Floating-point + and * are not associative: with a = 1.0E16, b = -1.0E16, c = 1.0,
    // (a + b) + c = 1.0 but a + (b + c) = 0.0; with x = y = 1.0E200, z = 1.0E-200, (x * y) * z
    // overflows to Infinity but x * (y * z) does not. Sums and products of DECIMAL(38, 7) and
    // DECIMAL(38, 10) values have the maximum precision and round to 6 digits after the point:
    // (d1 + d2) + d3 = 3.000000 but d1 + (d2 + d3) = 2.999999, and (e1 * e2) * e3 = 0.000000 but
    // e1 * (e2 * e3) = 0.000001. Products of DECIMAL(30, 10) values are capped the same way.
    val query =
      """
        |SELECT (a + b) + c, a + (b + c), (x * y) * z, x * (y * z),
        |       (d1 + d2) + d3, d1 + (d2 + d3), (e1 * e2) * e3, e1 * (e2 * e3),
        |       (f1 * f2) * f3, f1 * (f2 * f3)
        |FROM (
        |  SELECT CAST(id AS DOUBLE) + 1.0E16 AS a,
        |         CAST(id AS DOUBLE) - 1.0E16 AS b,
        |         CAST(id AS DOUBLE) + 1.0 AS c,
        |         CAST(id AS DOUBLE) + 1.0E200 AS x,
        |         CAST(id AS DOUBLE) + 1.0E200 AS y,
        |         CAST(id AS DOUBLE) + 1.0E-200 AS z,
        |         CAST(id + 1.9999994 AS DECIMAL(38, 7)) AS d1,
        |         CAST(id + 0.0000001 AS DECIMAL(38, 7)) AS d2,
        |         CAST(id + 1.0000000 AS DECIMAL(38, 7)) AS d3,
        |         CAST(id + 0.0000005 AS DECIMAL(38, 10)) AS e1,
        |         CAST(id + 0.5 AS DECIMAL(38, 10)) AS e2,
        |         CAST(id + 2 AS DECIMAL(38, 10)) AS e3,
        |         CAST(id + 0.0000005 AS DECIMAL(30, 10)) AS f1,
        |         CAST(id + 0.5 AS DECIMAL(30, 10)) AS f2,
        |         CAST(id + 2 AS DECIMAL(30, 10)) AS f3
        |  FROM range(0, 1, 1, 1))
      """.stripMargin
    val expected = Row(1.0, 0.0, (1.0E200 * 1.0E200) * 1.0E-200, 1.0E200 * (1.0E200 * 1.0E-200),
      BigDecimal("3.000000"), BigDecimal("2.999999"),
      BigDecimal("0.000000"), BigDecimal("0.000001"),
      BigDecimal("0.000000"), BigDecimal("0.000001"))
    Seq("true", "false").foreach { cse =>
      Seq("true", "false").foreach { wholeStage =>
        withSQLConf(
          SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> cse,
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
          checkAnswer(sql(query), expected)
        }
      }
    }
  }

  test("SPARK-60178: GROUP BY does not match re-associated floating-point and " +
    "maximum-precision decimal arithmetic") {
    withTempView("t") {
      sql("SELECT CAST(id AS DOUBLE) AS a, CAST(id AS DOUBLE) AS b, CAST(id AS DOUBLE) AS c, " +
        "id AS i, id AS j, id AS k, CAST(id AS DECIMAL(38, 18)) AS d, " +
        "CAST(id AS DECIMAL(38, 18)) AS e, CAST(id AS DECIMAL(38, 18)) AS f, " +
        "CAST(id AS DECIMAL(10, 2)) AS s, CAST(id AS DECIMAL(10, 2)) AS u, " +
        "CAST(id AS DECIMAL(10, 2)) AS v, CAST(id AS DECIMAL(36, 0)) AS g, " +
        "CAST(id AS DECIMAL(36, 0)) AS h, CAST(id AS DECIMAL(36, 0)) AS l, " +
        "CAST(id AS DECIMAL(12, 2)) AS m, CAST(id AS DECIMAL(12, 2)) AS n, " +
        "CAST(id AS DECIMAL(12, 2)) AS o FROM range(0, 2)").createOrReplaceTempView("t")

      val reassociated = Seq(
        "SELECT a + b + c FROM t GROUP BY c + b + a" -> Seq(Row(0.0), Row(3.0)),
        "SELECT d + e + f FROM t GROUP BY d + (e + f)" ->
          Seq(Row(BigDecimal("0")), Row(BigDecimal("3"))))
      reassociated.foreach { case (query, _) =>
        val ex = intercept[AnalysisException] {
          sql(query).collect()
        }
        assert(ex.getCondition === "MISSING_AGGREGATION")
      }
      withSQLConf(SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC.key -> "true") {
        reassociated.foreach { case (query, expected) => checkAnswer(sql(query), expected) }
      }

      // Commuting the operands of a single operator is still semantically equal.
      checkAnswer(sql("SELECT a + b FROM t GROUP BY b + a"), Seq(Row(0.0), Row(2.0)))
      // Integral arithmetic and decimal arithmetic below the maximum precision keep re-associating.
      checkAnswer(sql("SELECT i + j + k FROM t GROUP BY k + j + i"), Seq(Row(0L), Row(3L)))
      checkAnswer(sql("SELECT s + u + v FROM t GROUP BY s + (u + v)"),
        Seq(Row(BigDecimal("0.00")), Row(BigDecimal("3.00"))))
      // Exact decimal steps whose result has 38 digits keep re-associating too.
      checkAnswer(sql("SELECT g + h + l FROM t GROUP BY l + h + g"),
        Seq(Row(BigDecimal("0")), Row(BigDecimal("3"))))
      checkAnswer(sql("SELECT m * n * o FROM t GROUP BY o * n * m"),
        Seq(Row(BigDecimal("0.000000")), Row(BigDecimal("1.000000"))))
    }
  }

  test("SPARK-60178: GROUP BY matches commuted floating-point operands with equal hashes") {
    // With these settings the canonical forms of the two inner sums have equal hashes.
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> "true") {
      val sum = (0.06D + 0.73D) + (1.17D + 5.67D)
      checkAnswer(
        sql("SELECT CAST(id AS DOUBLE) + ((0.06D + 0.73D) + (1.17D + 5.67D)) FROM range(2) " +
          "GROUP BY CAST(id AS DOUBLE) + ((1.17D + 5.67D) + (0.06D + 0.73D))"),
        Seq(Row(sum), Row(1.0 + sum)))
    }
  }

  test("SPARK-60178: operands with equal hashes keep the order of an integral chain") {
    // The operands with 1 and -2 have equal hashes. Long.MaxValue + 1 overflows, but
    // Long.MaxValue - 2 + 1 does not.
    val query =
      """
        |SELECT
        |  try_add(try_add(id ^ 9223372036854775807L, id ^ 1L), id ^ -2L),
        |  try_add(try_add(id ^ 9223372036854775807L, id ^ -2L), id ^ 1L)
        |FROM range(0, 1, 1, 1)
      """.stripMargin
    for (cse <- Seq("true", "false"); wholeStage <- Seq("true", "false")) {
      withSQLConf(
        SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> cse,
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
        checkAnswer(sql(query), Row(null, 9223372036854775806L))
      }
    }
  }

  // Runs `f` with a view `t` of the columns `b` and `c`. The hash of `b` is greater than the one of
  // `first`, whatever expression IDs are in use, so that `first` is not the last operand of a
  // canonical sum with `b` and `c`. If it were, the sum could have another type.
  private def withOperandsAfter(first: String, b: DecimalType, c: DecimalType)(f: => Unit): Unit = {
    val firstHash = sql(s"SELECT $first").queryExecution.analyzed.expressions.head
      .children.head.canonicalized.hashCode()
    val attributes = Iterator.from(1).map(id => AttributeReference("b", b)(ExprId(id)))
    val bAttribute = attributes.find(_.canonicalized.hashCode() > firstHash).get
    val cAttribute = AttributeReference("c", c)(ExprId(0))
    val rows = Seq(0, 1).map { i =>
      InternalRow(Decimal(i, b.precision, 0), Decimal(i, c.precision, 0))
    }
    withTempView("t") {
      classic.Dataset.ofRows(spark, LocalRelation(Seq(bAttribute, cAttribute), rows))
        .createOrReplaceTempView("t")
      f
    }
  }

  test("SPARK-60178: GROUP BY matches a re-associated exact decimal sum of mixed precisions") {
    val first = "(1000000052BD - 1000000001BD)"
    for (ansi <- Seq("true", "false"); reassociate <- Seq("true", "false")) {
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansi,
        SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> "true",
        SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC.key -> reassociate) {
        withOperandsAfter(first, DecimalType(10, 0), DecimalType(9, 0)) {
          checkAnswer(
            sql(s"SELECT ($first + b) + c FROM t GROUP BY ($first + c) + b"),
            Seq(Row(BigDecimal(51)), Row(BigDecimal(53))))
        }
      }
    }
  }

  test("SPARK-60178: GROUP BY matches commuted operands that only differ in association") {
    val sum1 = "((a + b) + c)"
    val sum2 = "(a + (b + c))"
    val subquery1 = "(SELECT max((x + y) + z) FROM VALUES (1.0D, 2.0D, 3.0D) AS q(x, y, z))"
    val subquery2 = "(SELECT max(x + (y + z)) FROM VALUES (1.0D, 2.0D, 3.0D) AS q(x, y, z))"
    for {
      (selected, grouping, expected) <- Seq(
        (s"$sum1 * $sum2", s"$sum2 * $sum1", 0.0),
        (s"$sum1 = $sum2", s"$sum2 = $sum1", false),
        (s"0.0D IN ($sum1, $sum2)", s"0.0D IN ($sum2, $sum1)", true),
        (s"a * ($subquery1 * $subquery2)", s"($subquery2 * $subquery1) * a", 3.6E17))
    } {
      withSQLConf(SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC.key -> "false") {
        checkAnswer(
          sql(s"SELECT $selected FROM VALUES (1.0E16D, -1.0E16D, 1.0D) AS t(a, b, c) " +
            s"GROUP BY $grouping"),
          Row(expected))
      }
    }
  }

  test("SPARK-60178: a nested floating-point sum keeps the order of an integral chain") {
    // The canonical casts of the two nested sums, which are 1 and -2, have equal hashes.
    // Long.MaxValue + 1 overflows, but Long.MaxValue - 2 + 1 does not.
    val z = "(id ^ 9223372036854775807L)"
    val x = "CAST((id ^ 1L) + (-2D) + (id ^ 2L) AS BIGINT)"
    val y = "CAST(((id ^ 2L) + (-2D)) + (id ^ -2L) AS BIGINT)"
    val query = s"SELECT try_add(try_add($z, $x), $y), try_add(try_add($z, $y), $x) " +
      "FROM range(0, 1, 1, 1)"
    for (cse <- Seq("true", "false"); wholeStage <- Seq("true", "false")) {
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> "true",
        SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> cse,
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
        checkAnswer(sql(query), Row(null, 9223372036854775806L))
      }
    }
  }

  test("SPARK-60178: ROLLUP keeps the grouping expressions that it kept before") {
    // Grouping expressions that are semantically equal are dropped, which changes the IDs.
    // The two products have equal hashes. The two decimal sums are exact, but re-associating them
    // changes their type.
    val x = "(0.06D + 0.73D)"
    val y = "(1.17D + 5.67D)"
    val p = "CAST(2 AS DECIMAL(20, 18))"
    val qr = "(CAST(1 AS DECIMAL(10, 0)) + CAST(2 AS DECIMAL(18, 0)))"
    for {
      (first, second) <- Seq((s"$x * $y", s"$y * $x"), (s"$p + $qr", s"$qr + $p"))
      reassociate <- Seq("true", "false")
    } {
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> "true",
        SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC.key -> reassociate) {
        checkAnswer(
          sql(s"SELECT grouping_id() FROM VALUES (1) AS t(a) GROUP BY ROLLUP($first, $second)"),
          Seq(Row(0L), Row(1L), Row(3L)))
      }
    }
  }

  test("SPARK-60178: GROUP BY matches an exact decimal sum above a sum that keeps its order") {
    val p = "CAST(2 AS DECIMAL(20, 18))"
    val q = "CAST(1 AS DECIMAL(10, 0))"
    val r = "CAST(2 AS DECIMAL(18, 0))"
    val e = s"CAST((($p + ($q + $r)) - 6) AS DECIMAL(11, 0))"
    // Outside ANSI mode, the hash of the inner sum depends on the identity hash of a class, so
    // `c` has a type with which every order of the operands has the same type.
    for {
      (ansi, cPrecision) <- Seq("true" -> 9, "false" -> 11)
      reassociate <- Seq("true", "false")
    } {
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansi,
        SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> "true",
        SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC.key -> reassociate) {
        withOperandsAfter(e, DecimalType(10, 0), DecimalType(cPrecision, 0)) {
          checkAnswer(
            sql(s"SELECT ($e + b) + c FROM t GROUP BY ($e + c) + b"),
            Seq(Row(BigDecimal(-1)), Row(BigDecimal(1))))
        }
      }
    }
  }

  test("SPARK-60178: the legacy setting of the reading session applies to a persisted view") {
    withTable("t") {
      withView("v") {
        sql("CREATE TABLE t USING parquet AS SELECT CAST(id AS DOUBLE) AS a, " +
          "CAST(id AS DOUBLE) AS b, CAST(id AS DOUBLE) AS c FROM range(0, 2)")
        // A view created before the change, which the new matching rejects.
        withSQLConf(SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC.key -> "true") {
          sql("CREATE VIEW v AS SELECT a + b + c AS s FROM t GROUP BY c + b + a")
        }
        withSQLConf(SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC.key -> "false") {
          val ex = intercept[AnalysisException] {
            sql("SELECT * FROM v").collect()
          }
          assert(ex.getCondition === "MISSING_AGGREGATION")
        }
        withSQLConf(SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC.key -> "true") {
          checkAnswer(sql("SELECT * FROM v"), Seq(Row(0.0), Row(3.0)))
        }
      }
    }
  }

  test("SPARK-29213: FilterExec should not throw NPE") {
    // Under ANSI mode, casting string '' as numeric will cause runtime error
    if (!conf.ansiEnabled) {
      withTempView("t1", "t2", "t3") {
        sql("SELECT ''").as[String].map(identity).toDF("x").createOrReplaceTempView("t1")
        sql("SELECT * FROM VALUES 0, CAST(NULL AS BIGINT)")
          .as[java.lang.Long]
          .map(identity)
          .toDF("x")
          .createOrReplaceTempView("t2")
        sql("SELECT ''").as[String].map(identity).toDF("x").createOrReplaceTempView("t3")
        sql(
          """
            |SELECT t1.x
            |FROM t1
            |LEFT JOIN (
            |    SELECT x FROM (
            |        SELECT x FROM t2
            |        UNION ALL
            |        SELECT SUBSTR(x,5) x FROM t3
            |    ) a
            |    WHERE LENGTH(x)>0
            |) t3
            |ON t1.x=t3.x
        """.stripMargin).collect()
      }
    }
  }

  test("SPARK-29682: Conflicting attributes in Expand are resolved") {
    val numsDF = Seq(1, 2, 3).toDF("nums")
    val cubeDF = numsDF.cube("nums").agg(max(lit(0)).as("agcol"))

    checkAnswer(
      cubeDF.join(cubeDF, "nums"),
      Row(1, 0, 0) :: Row(2, 0, 0) :: Row(3, 0, 0) :: Nil)
  }

  test("SPARK-29860: Fix dataType mismatch issue for InSubquery") {
    withTempView("ta", "tb", "tc", "td", "te", "tf") {
      sql("CREATE TEMPORARY VIEW ta AS SELECT * FROM VALUES(CAST(1 AS DECIMAL(8, 0))) AS ta(id)")
      sql("CREATE TEMPORARY VIEW tb AS SELECT * FROM VALUES(CAST(1 AS DECIMAL(7, 2))) AS tb(id)")
      sql("CREATE TEMPORARY VIEW tc AS SELECT * FROM VALUES(CAST(1 AS DOUBLE)) AS tc(id)")
      sql("CREATE TEMPORARY VIEW td AS SELECT * FROM VALUES(CAST(1 AS FLOAT)) AS td(id)")
      sql("CREATE TEMPORARY VIEW te AS SELECT * FROM VALUES(CAST(1 AS BIGINT)) AS te(id)")
      val df1 = sql("SELECT id FROM ta WHERE id IN (SELECT id FROM tb)")
      checkAnswer(df1, Row(new java.math.BigDecimal(1)))
      val df2 = sql("SELECT id FROM ta WHERE id IN (SELECT id FROM tc)")
      checkAnswer(df2, Row(new java.math.BigDecimal(1)))
      val df3 = sql("SELECT id FROM ta WHERE id IN (SELECT id FROM td)")
      checkAnswer(df3, Row(new java.math.BigDecimal(1)))
      val df4 = sql("SELECT id FROM ta WHERE id IN (SELECT id FROM te)")
      checkAnswer(df4, Row(new java.math.BigDecimal(1)))
      if (!conf.ansiEnabled) {
        sql(
          "CREATE TEMPORARY VIEW tf AS SELECT * FROM VALUES(CAST(1 AS DECIMAL(38, 38))) AS tf(id)")
        val df5 = sql("SELECT id FROM ta WHERE id IN (SELECT id FROM tf)")
        checkAnswer(df5, Array.empty[Row])
      }
    }
  }

  test("SPARK-30447: fix constant propagation inside NOT") {
    withTempView("t") {
      Seq[Integer](1, null).toDF("c").createOrReplaceTempView("t")
      val df = sql("SELECT * FROM t WHERE NOT(c = 1 AND c + 1 = 1)")

      checkAnswer(df, Row(1))
    }
  }

  test("SPARK-26218: Fix the corner case when casting float to Integer") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      intercept[ArithmeticException](
        sql("SELECT CAST(CAST(2147483648 as FLOAT) as Integer)").collect()
      )
      intercept[ArithmeticException](
        sql("SELECT CAST(CAST(2147483648 as DOUBLE) as Integer)").collect()
      )
    }
  }

  test("SPARK-30870: Column pruning shouldn't alias a nested column for the whole structure") {
    withTable("t") {
      val df = sql(
        """
          |SELECT value
          |FROM VALUES array(named_struct('field', named_struct('a', 1, 'b', 2))) AS (value)
        """.stripMargin)
      df.write.format("parquet").saveAsTable("t")

      val df2 = spark.table("t")
        .limit(100)
        .select(size(col("value.field")))
      val projects = df2.queryExecution.optimizedPlan.collect {
        case p: Project => p
      }
      assert(projects.length == 1)
      val aliases = NestedColumnAliasingSuite.collectGeneratedAliases(projects(0))
      assert(aliases.length == 0)
    }
  }

  test("SPARK-30955: Exclude Generate output when aliasing in nested column pruning") {
    val df1 = sql(
      """
        |SELECT explodedvalue.*
        |FROM VALUES array(named_struct('nested', named_struct('a', 1, 'b', 2))) AS (value)
        |LATERAL VIEW explode(value) AS explodedvalue
      """.stripMargin)
    checkAnswer(df1, Row(Row(1, 2)) :: Nil)

    val df2 = sql(
      """
        |SELECT explodedvalue.nested.a
        |FROM VALUES array(named_struct('nested', named_struct('a', 1, 'b', 2))) AS (value)
        |LATERAL VIEW explode(value) AS explodedvalue
      """.stripMargin)
    checkAnswer(df2, Row(1) :: Nil)
  }

  test("SPARK-30279 Support 32 or more grouping attributes for GROUPING_ID()") {
    withTempView("t") {
      sql("CREATE TEMPORARY VIEW t AS SELECT * FROM " +
        s"VALUES(${(0 until 65).map { _ => 1 }.mkString(", ")}, 3) AS " +
        s"t(${(0 until 65).map { i => s"k$i" }.mkString(", ")}, v)")

      def testGroupingIDs(numGroupingSet: Int, expectedIds: Seq[Any] = Nil): Unit = {
        val groupingCols = (0 until numGroupingSet).map { i => s"k$i" }
        val df = sql("SELECT GROUPING_ID(), SUM(v) FROM t GROUP BY " +
          s"GROUPING SETS ((${groupingCols.mkString(",")}), (${groupingCols.init.mkString(",")}))")
        checkAnswer(df, expectedIds.map { id => Row(id, 3) })
      }

      withSQLConf(SQLConf.LEGACY_INTEGER_GROUPING_ID.key -> "true") {
        testGroupingIDs(32, Seq(0, 1))
      }

      withSQLConf(SQLConf.LEGACY_INTEGER_GROUPING_ID.key -> "false") {
        testGroupingIDs(64, Seq(0L, 1L))
      }
    }
  }

  test("SPARK-36339: References to grouping attributes should be replaced") {
    withTempView("t") {
      Seq("a", "a", "b").toDF("x").createOrReplaceTempView("t")
      checkAnswer(
        sql(
          """
            |select count(x) c, x from t
            |group by x grouping sets(x)
          """.stripMargin),
        Seq(Row(2, "a"), Row(1, "b")))
    }
  }

  test("SPARK-31166: UNION map<null, null> and other maps should not fail") {
    checkAnswer(
      sql("(SELECT map()) UNION ALL (SELECT map(1, 2))"),
      Seq(Row(Map[Int, Int]()), Row(Map(1 -> 2))))
  }

  test("SPARK-31242: clone SparkSession should respect sessionInitWithConfigDefaults") {
    // Note, only the conf explicitly set in SparkConf(e.g. in SharedSparkSessionBase) would cause
    // problem before the fix.
    withSQLConf(SQLConf.CODEGEN_FALLBACK.key -> "true") {
      val cloned = spark.cloneSession()
      SparkSession.setActiveSession(cloned)
      assert(SQLConf.get.getConf(SQLConf.CODEGEN_FALLBACK) === true)
    }
  }

  test("SPARK-31594: Do not display the seed of rand/randn with no argument in output schema") {
    def checkIfSeedExistsInExplain(df: DataFrame): Unit = {
      val output = new java.io.ByteArrayOutputStream()
      Console.withOut(output) {
        df.explain()
      }
      val projectExplainOutput = output.toString.split("\n").find(_.contains("Project")).get
      assert(projectExplainOutput.matches(""".*randn?\(-?[0-9]+\).*"""))
    }
    val df1 = sql("SELECT rand()")
    assert(df1.schema.head.name === "rand()")
    checkIfSeedExistsInExplain(df1)
    val df2 = sql("SELECT rand(1L)")
    assert(df2.schema.head.name === "rand(1)")
    checkIfSeedExistsInExplain(df2)
    val df3 = sql("SELECT randn()")
    assert(df3.schema.head.name === "randn()")
    checkIfSeedExistsInExplain(df1)
    val df4 = sql("SELECT randn(1L)")
    assert(df4.schema.head.name === "randn(1)")
    checkIfSeedExistsInExplain(df2)
  }

  test("SPARK-31670: Trim unnecessary Struct field alias in Aggregate/GroupingSets") {
    withTempView("t") {
      sql(
        """
          |CREATE TEMPORARY VIEW t(a, b, c) AS
          |SELECT * FROM VALUES
          |('A', 1, NAMED_STRUCT('row_id', 1, 'json_string', '{"i": 1}')),
          |('A', 2, NAMED_STRUCT('row_id', 2, 'json_string', '{"i": 1}')),
          |('A', 2, NAMED_STRUCT('row_id', 2, 'json_string', '{"i": 2}')),
          |('B', 1, NAMED_STRUCT('row_id', 3, 'json_string', '{"i": 1}')),
          |('C', 3, NAMED_STRUCT('row_id', 4, 'json_string', '{"i": 1}'))
        """.stripMargin)

      checkAnswer(
        sql(
          """
            |SELECT a, c.json_string, SUM(b)
            |FROM t
            |GROUP BY a, c.json_string
            |""".stripMargin),
        Row("A", "{\"i\": 1}", 3) :: Row("A", "{\"i\": 2}", 2) ::
          Row("B", "{\"i\": 1}", 1) :: Row("C", "{\"i\": 1}", 3) :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT a, c.json_string, SUM(b)
            |FROM t
            |GROUP BY a, c.json_string
            |WITH CUBE
            |""".stripMargin),
        Row("A", "{\"i\": 1}", 3) :: Row("A", "{\"i\": 2}", 2) :: Row("A", null, 5) ::
          Row("B", "{\"i\": 1}", 1) :: Row("B", null, 1) ::
          Row("C", "{\"i\": 1}", 3) :: Row("C", null, 3) ::
          Row(null, "{\"i\": 1}", 7) :: Row(null, "{\"i\": 2}", 2) :: Row(null, null, 9) :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT a, get_json_object(c.json_string, '$.i'), SUM(b)
            |FROM t
            |GROUP BY a, get_json_object(c.json_string, '$.i')
            |WITH CUBE
            |""".stripMargin),
        Row("A", "1", 3) :: Row("A", "2", 2) :: Row("A", null, 5) ::
          Row("B", "1", 1) :: Row("B", null, 1) ::
          Row("C", "1", 3) :: Row("C", null, 3) ::
          Row(null, "1", 7) :: Row(null, "2", 2) :: Row(null, null, 9) :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT a, c.json_string AS json_string, SUM(b)
            |FROM t
            |GROUP BY a, c.json_string
            |WITH CUBE
            |""".stripMargin),
        Row("A", null, 5) :: Row("A", "{\"i\": 1}", 3) :: Row("A", "{\"i\": 2}", 2) ::
          Row("B", null, 1) :: Row("B", "{\"i\": 1}", 1) ::
          Row("C", null, 3) :: Row("C", "{\"i\": 1}", 3) ::
          Row(null, null, 9) :: Row(null, "{\"i\": 1}", 7) :: Row(null, "{\"i\": 2}", 2) :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT a, c.json_string as js, SUM(b)
            |FROM t
            |GROUP BY a, c.json_string
            |WITH CUBE
            |""".stripMargin),
        Row("A", null, 5) :: Row("A", "{\"i\": 1}", 3) :: Row("A", "{\"i\": 2}", 2) ::
          Row("B", null, 1) :: Row("B", "{\"i\": 1}", 1) ::
          Row("C", null, 3) :: Row("C", "{\"i\": 1}", 3) ::
          Row(null, null, 9) :: Row(null, "{\"i\": 1}", 7) :: Row(null, "{\"i\": 2}", 2) :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT a, c.json_string as js, SUM(b)
            |FROM t
            |GROUP BY a, c.json_string
            |WITH ROLLUP
            |""".stripMargin),
        Row("A", null, 5) :: Row("A", "{\"i\": 1}", 3) :: Row("A", "{\"i\": 2}", 2) ::
          Row("B", null, 1) :: Row("B", "{\"i\": 1}", 1) ::
          Row("C", null, 3) :: Row("C", "{\"i\": 1}", 3) ::
          Row(null, null, 9) :: Nil)

      checkAnswer(
        sql(
          """
            |SELECT a, c.json_string, SUM(b)
            |FROM t
            |GROUP BY a, c.json_string
            |GROUPING sets((a),(a, c.json_string))
            |""".stripMargin),
        Row("A", null, 5) :: Row("A", "{\"i\": 1}", 3) :: Row("A", "{\"i\": 2}", 2) ::
          Row("B", null, 1) :: Row("B", "{\"i\": 1}", 1) ::
          Row("C", null, 3) :: Row("C", "{\"i\": 1}", 3) :: Nil)
    }
  }

  test("SPARK-31761: test byte, short, integer overflow for (Divide) integral type") {
    checkAnswer(sql("Select -2147483648 DIV -1"), Seq(Row(Integer.MIN_VALUE.toLong * -1)))
    checkAnswer(sql("select CAST(-128 as Byte) DIV CAST (-1 as Byte)"),
      Seq(Row(Byte.MinValue.toLong * -1)))
    checkAnswer(sql("select CAST(-32768 as short) DIV CAST (-1 as short)"),
      Seq(Row(Short.MinValue.toLong * -1)))
  }

  test("normalize special floating numbers in subquery") {
    withTempView("v1", "v2", "v3") {
      Seq(-0.0).toDF("d").createTempView("v1")
      Seq(0.0).toDF("d").createTempView("v2")
      spark.range(2).createTempView("v3")

      // non-correlated subquery
      checkAnswer(sql("SELECT (SELECT v1.d FROM v1 JOIN v2 ON v1.d = v2.d)"), Row(-0.0))
      // correlated subquery
      checkAnswer(
        sql(
          """
            |SELECT id FROM v3 WHERE EXISTS
            |  (SELECT v1.d FROM v1 JOIN v2 ON v1.d = v2.d WHERE id > 0)
            |""".stripMargin), Row(1))
    }
  }

  test("SPARK-31875: remove hints from plan when spark.sql.optimizer.disableHints = true") {
    withSQLConf(SQLConf.DISABLE_HINTS.key -> "true") {
      withTempView("t1", "t2") {
        Seq[Integer](1, 2).toDF("c1").createOrReplaceTempView("t1")
        Seq[Integer](1, 2).toDF("c1").createOrReplaceTempView("t2")
        val repartitionHints = Seq(
          "COALESCE(2)",
          "REPARTITION(c1)",
          "REPARTITION(c1, 2)",
          "REPARTITION_BY_RANGE(c1, 2)",
          "REPARTITION_BY_RANGE(c1)"
        )
        val joinHints = Seq(
          "BROADCASTJOIN (t1)",
          "MAPJOIN(t1)",
          "SHUFFLE_MERGE(t1)",
          "MERGEJOIN(t1)",
          "SHUFFLE_REPLICATE_NL(t1)"
        )

        repartitionHints.foreach { hintName =>
          val sqlText = s"SELECT /*+ $hintName */ * FROM t1"
          val sqlTextWithoutHint = "SELECT * FROM t1"
          val expectedPlan = sql(sqlTextWithoutHint)
          val actualPlan = sql(sqlText)
          comparePlans(actualPlan.queryExecution.analyzed, expectedPlan.queryExecution.analyzed)
        }

        joinHints.foreach { hintName =>
          val sqlText = s"SELECT /*+ $hintName */ * FROM t1 INNER JOIN t2 ON t1.c1 = t2.c1"
          val sqlTextWithoutHint = "SELECT * FROM t1 INNER JOIN t2 ON t1.c1 = t2.c1"
          val expectedPlan = sql(sqlTextWithoutHint)
          val actualPlan = sql(sqlText)
          comparePlans(actualPlan.queryExecution.analyzed, expectedPlan.queryExecution.analyzed)
        }
      }
    }
  }

  test("SPARK-32372: ResolveReferences.dedupRight should only rewrite attributes for ancestor " +
    "plans of the conflict plan") {
    withTempView("person_a", "person_b", "person_c") {
      sql("SELECT name, avg(age) as avg_age FROM person GROUP BY name")
        .createOrReplaceTempView("person_a")
      sql("SELECT p1.name, p2.avg_age FROM person p1 JOIN person_a p2 ON p1.name = p2.name")
        .createOrReplaceTempView("person_b")
      sql("SELECT * FROM person_a UNION SELECT * FROM person_b")
        .createOrReplaceTempView("person_c")
      checkAnswer(
        sql("SELECT p1.name, p2.avg_age FROM person_c p1 JOIN person_c p2 ON p1.name = p2.name"),
        Row("jim", 20.0) :: Row("mike", 30.0) :: Nil)
    }
  }

  test("SPARK-32280: Avoid duplicate rewrite attributes when there're multiple JOINs") {
    withTempView("A", "B", "C") {
      sql("SELECT 1 AS id").createOrReplaceTempView("A")
      sql("SELECT id, 'foo' AS kind FROM A").createOrReplaceTempView("B")
      sql("SELECT l.id as id FROM B AS l LEFT SEMI JOIN B AS r ON l.kind = r.kind")
        .createOrReplaceTempView("C")
      checkAnswer(sql("SELECT 0 FROM ( SELECT * FROM B JOIN C USING (id)) " +
        "JOIN ( SELECT * FROM B JOIN C USING (id)) USING (id)"), Row(0))
    }
  }

  test("SPARK-32788: non-partitioned table scan should not have partition filter") {
    withTable("t") {
      spark.range(1).write.saveAsTable("t")
      checkAnswer(sql("SELECT id FROM t WHERE (SELECT true)"), Row(0L))
    }
  }

  test("SPARK-33306: Timezone is needed when cast Date to String") {
    withTempView("t1", "t2") {
      spark.sql("select to_date(concat('2000-01-0', id)) as d from range(1, 2)")
        .createOrReplaceTempView("t1")
      spark.sql("select concat('2000-01-0', id) as d from range(1, 2)")
        .createOrReplaceTempView("t2")
      val result = Date.valueOf("2000-01-01")

      checkAnswer(sql("select t1.d from t1 join t2 on t1.d = t2.d"), Row(result))
      withSQLConf(SQLConf.LEGACY_CAST_DATETIME_TO_STRING.key -> "true") {
        checkAnswer(sql("select t1.d from t1 join t2 on t1.d = t2.d"), Row(result))
      }
    }
  }

  test("SPARK-33338: GROUP BY using literal map should not fail") {
    withTable("t") {
      withTempDir { dir =>
        sql(s"CREATE TABLE t USING ORC LOCATION '${dir.toURI}' AS SELECT map('k1', 'v1') m, 'k1' k")
        Seq(
          "SELECT map('k1', 'v1')[k] FROM t GROUP BY 1",
          "SELECT map('k1', 'v1')[k] FROM t GROUP BY map('k1', 'v1')[k]",
          "SELECT map('k1', 'v1')[k] a FROM t GROUP BY a").foreach { statement =>
          checkAnswer(sql(statement), Row("v1"))
        }
      }
    }
  }

  test("SPARK-33084: Add jar support Ivy URI in SQL") {
    val sc = spark.sparkContext
    // transitive=false, only download specified jar
    sql("ADD JAR " +
      withAdditionalRemoteRepos("ivy://org.springframework:spring-core:6.1.6?transitive=false"))
    assert(sc.listJars().exists(_.contains("org.springframework_spring-core-6.1.6.jar")))
    assert(!sc.listJars().exists(_.contains("org.springframework_spring-jcl-6.1.6.jar")))

    // default transitive=true, test download ivy URL jar return multiple jars
    sql("ADD JAR " + withAdditionalRemoteRepos("ivy://org.awaitility:awaitility:4.2.1"))
    assert(sc.listJars().exists(_.contains("org.awaitility_awaitility-4.2.1.jar")))
    assert(sc.listJars().exists(_.contains("org.hamcrest_hamcrest-2.1.jar")))

    sql("ADD JAR " + withAdditionalRemoteRepos("ivy://org.junit.jupiter:junit-jupiter:5.10.2" +
      "?exclude=org.junit.jupiter:junit-jupiter-engine&transitive=true"))
    assert(sc.listJars().exists(_.contains("org.junit.jupiter_junit-jupiter-api-5.10.2.jar")))
    assert(sc.listJars().exists(_.contains("org.junit.jupiter_junit-jupiter-params-5.10.2.jar")))
    assert(!sc.listJars().exists(_.contains("org.junit.jupiter_junit-jupiter-engine-5.10.2.jar")))
  }

  test("SPARK-33677: LikeSimplification should be skipped if pattern contains any escapeChar") {
    withTempView("df") {
      Seq("m@ca").toDF("s").createOrReplaceTempView("df")

      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT s LIKE 'm%@ca' ESCAPE '%' FROM df").collect()
        },
        condition = "INVALID_FORMAT.ESC_IN_THE_MIDDLE",
        parameters = Map(
          "format" -> toSQLValue("m%@ca", StringType),
          "char" -> toSQLValue("@", StringType)))

      checkAnswer(sql("SELECT s LIKE 'm@@ca' ESCAPE '@' FROM df"), Row(true))
    }
  }

  test("the escape character is not allowed to end with") {
    withTempView("df") {
      Seq("jialiuping").toDF("a").createOrReplaceTempView("df")

      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT a LIKE 'jialiuping%' ESCAPE '%' FROM df").collect()
        },
        condition = "INVALID_FORMAT.ESC_AT_THE_END",
        parameters = Map("format" -> toSQLValue("jialiuping%", StringType)))
    }
  }

  test("limit partition num to 1 when distributing by foldable expressions") {
    withSQLConf((SQLConf.SHUFFLE_PARTITIONS.key, "5")) {
      Seq(1, "1, 2", null, "version()").foreach { expr =>
        val plan = sql(s"select * from values (1), (2), (3) t(a) distribute by $expr")
          .queryExecution.optimizedPlan
        val res = plan.collectFirst {
          case r: RepartitionByExpression if r.numPartitions == 1 => true
        }
        assert(res.nonEmpty)
      }
    }
  }

  test("Fold RepartitionExpression num partition should check if partition expression is empty") {
    withSQLConf((SQLConf.SHUFFLE_PARTITIONS.key, "5")) {
      val df = spark.range(1).hint("REPARTITION_BY_RANGE")
      val plan = df.queryExecution.optimizedPlan
      val res = plan.collectFirst {
        case r: RepartitionByExpression if r.numPartitions == 5 => true
      }
      assert(res.nonEmpty)
    }
  }

  test("SPARK-34030: Fold RepartitionExpression num partition should at Optimizer") {
    withSQLConf((SQLConf.SHUFFLE_PARTITIONS.key, "2")) {
      Seq(1, "1, 2", null, "version()").foreach { expr =>
        val plan = sql(s"select * from values (1), (2), (3) t(a) distribute by $expr")
          .queryExecution.analyzed
        val res = plan.collectFirst {
          case r: RepartitionByExpression if r.numPartitions == 2 => true
        }
        assert(res.nonEmpty)
      }
    }
  }

  test("SPARK-33591: null as string partition literal value 'null' after setting legacy conf") {
    withSQLConf(SQLConf.LEGACY_PARSE_NULL_PARTITION_SPEC_AS_STRING_LITERAL.key -> "true") {
      val t = "tbl"
      withTable("tbl") {
        sql(s"CREATE TABLE $t (col1 INT, p1 STRING) USING PARQUET PARTITIONED BY (p1)")
        sql(s"INSERT INTO TABLE $t PARTITION (p1 = null) SELECT 0")
        checkAnswer(spark.sql(s"SELECT * FROM $t"), Row(0, "null"))
      }
    }
  }

  test("SPARK-33593: Vector reader got incorrect data with binary partition value") {
    Seq("false", "true").foreach(value => {
      withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> value) {
        withTable("t1") {
          sql(
            """CREATE TABLE t1(name STRING, id BINARY, part BINARY)
              |USING PARQUET PARTITIONED BY (part)""".stripMargin)
          sql("INSERT INTO t1 PARTITION(part = 'Spark SQL') VALUES('a', X'537061726B2053514C')")
          checkAnswer(sql("SELECT name, cast(id as string), cast(part as string) FROM t1"),
            Row("a", "Spark SQL", "Spark SQL"))
        }
      }

      withSQLConf(SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> value) {
        withTable("t2") {
          sql(
            """CREATE TABLE t2(name STRING, id BINARY, part BINARY)
              |USING ORC PARTITIONED BY (part)""".stripMargin)
          sql("INSERT INTO t2 PARTITION(part = 'Spark SQL') VALUES('a', X'537061726B2053514C')")
          checkAnswer(sql("SELECT name, cast(id as string), cast(part as string) FROM t2"),
            Row("a", "Spark SQL", "Spark SQL"))
        }
      }
    })
  }

  test("SPARK-33084: Add jar support Ivy URI in SQL -- jar contains udf class") {
    val sumFuncClass = "org.apache.spark.examples.sql.Spark33084"
    val resourceName = "SPARK-33084/Spark33084.java"
    val sourceUrl = Thread.currentThread().getContextClassLoader
      .getResource(resourceName)
    assert(sourceUrl != null, s"Resource not found: $resourceName")
    val source = Map(sumFuncClass ->
      new String(Files.readAllBytes(Paths.get(sourceUrl.toURI)), StandardCharsets.UTF_8))
    val classpath = ManagementFactory.getRuntimeMXBean.getClassPath
      .split(File.pathSeparator).map(p => new File(p).toURI.toURL).toSeq
    val jarFile = new File(Utils.createTempDir(), "SPARK-33084.jar")
    SparkTestUtils.createJarWithJavaSources(source, jarFile, classpath)
    val functionName = "test_udf"
    withTempDir { dir =>
      System.setProperty("ivy.home", dir.getAbsolutePath)
      val targetCacheJarDir = new File(dir.getAbsolutePath +
        "/local/org.apache.spark/SPARK-33084/1.0/jars/")
      targetCacheJarDir.mkdir()
      // copy jar to local cache
      Utils.copyFileToDirectory(jarFile, targetCacheJarDir)
      withTempView("v1") {
        withUserDefinedFunction(
          s"default.$functionName" -> false,
          functionName -> true) {
          // create temporary function without class
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"CREATE TEMPORARY FUNCTION $functionName AS '$sumFuncClass'")
            },
            condition = "CANNOT_LOAD_FUNCTION_CLASS",
            parameters = Map(
              "className" -> "org.apache.spark.examples.sql.Spark33084",
              "functionName" -> "`test_udf`"
            )
          )
          sql("ADD JAR ivy://org.apache.spark:SPARK-33084:1.0")
          sql(s"CREATE TEMPORARY FUNCTION $functionName AS '$sumFuncClass'")
          // create a view using a function in 'default' database
          sql(s"CREATE TEMPORARY VIEW v1 AS SELECT $functionName(col1) FROM VALUES (1), (2), (3)")
          // view v1 should still using function defined in `default` database
          checkAnswer(sql("SELECT * FROM v1"), Seq(Row(2.0)))
        }
      }
    }
  }

  test("SPARK-33964: Combine distinct unions that have noop project between them") {
    val df = sql("""
      |SELECT a, b FROM (
      |  SELECT a, b FROM testData2
      |  UNION
      |  SELECT a, sum(b) FROM testData2 GROUP BY a
      |  UNION
      |  SELECT null AS a, sum(b) FROM testData2
      |)""".stripMargin)

    val unions = df.queryExecution.sparkPlan.collect {
      case u: UnionExec => u
    }

    assert(unions.size == 1)
  }

  test("SPARK-34421: Resolve temporary objects in temporary views with CTEs") {
    val tempFuncName = "temp_func"
    withUserDefinedFunction(tempFuncName -> true) {
      spark.udf.register(tempFuncName, identity[Int](_))

      val tempViewName = "temp_view"
      withTempView(tempViewName) {
        sql(s"CREATE TEMPORARY VIEW $tempViewName AS SELECT 1")

        val testViewName = "test_view"

        withTempView(testViewName) {
          sql(
            s"""
              |CREATE TEMPORARY VIEW $testViewName AS
              |WITH cte AS (
              |  SELECT $tempFuncName(0)
              |)
              |SELECT * FROM cte
              |""".stripMargin)
          checkAnswer(sql(s"SELECT * FROM $testViewName"), Row(0))
        }

        withTempView(testViewName) {
          sql(
            s"""
              |CREATE TEMPORARY VIEW $testViewName AS
              |WITH cte AS (
              |  SELECT * FROM $tempViewName
              |)
              |SELECT * FROM cte
              |""".stripMargin)
          checkAnswer(sql(s"SELECT * FROM $testViewName"), Row(1))
        }
      }
    }
  }

  test("SPARK-34421: Resolve temporary objects in permanent views with CTEs") {
    val tempFuncName = "temp_func"
    withUserDefinedFunction((tempFuncName, true)) {
      spark.udf.register(tempFuncName, identity[Int](_))

      val tempViewName = "temp_view"
      withTempView(tempViewName) {
        sql(s"CREATE TEMPORARY VIEW $tempViewName AS SELECT 1")

        val testViewName = "test_view"

        val e = intercept[AnalysisException] {
          sql(
            s"""
              |CREATE VIEW $testViewName AS
              |WITH cte AS (
              |  SELECT * FROM $tempViewName
              |)
              |SELECT * FROM cte
              |""".stripMargin)
        }
        checkError(
          exception = e,
          condition = "INVALID_TEMP_OBJ_REFERENCE",
          parameters = Map(
            "obj" -> "VIEW",
            "objName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$testViewName`",
            "tempObj" -> "VIEW",
            "tempObjName" -> s"`$tempViewName`"))

        val e2 = intercept[AnalysisException] {
          sql(
            s"""
              |CREATE VIEW $testViewName AS
              |WITH cte AS (
              |  SELECT $tempFuncName(0)
              |)
              |SELECT * FROM cte
              |""".stripMargin)
        }
        checkError(
          exception = e2,
          condition = "INVALID_TEMP_OBJ_REFERENCE",
          parameters = Map(
            "obj" -> "VIEW",
            "objName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$testViewName`",
            "tempObj" -> "FUNCTION",
            "tempObjName" -> s"`$tempFuncName`"))
      }
    }
  }

  test("SPARK-26138 Pushdown limit through InnerLike when condition is empty") {
    withTable("t1", "t2") {
      spark.range(5).repartition(1).write.saveAsTable("t1")
      spark.range(5).repartition(1).write.saveAsTable("t2")
      val df = spark.sql("SELECT * FROM t1 CROSS JOIN t2 LIMIT 3")
      val pushedLocalLimits = df.queryExecution.optimizedPlan.collect {
        case l @ LocalLimit(_, _: LogicalRelation) => l
      }
      assert(pushedLocalLimits.length === 2)
      checkAnswer(df, Row(0, 0) :: Row(0, 1) :: Row(0, 2) :: Nil)
    }
  }

  test("SPARK-34514: Push down limit through LEFT SEMI and LEFT ANTI join") {
    withTable("left_table", "nonempty_right_table", "empty_right_table") {
      spark.range(5).toDF().repartition(1).write.saveAsTable("left_table")
      spark.range(3).write.saveAsTable("nonempty_right_table")
      spark.range(0).write.saveAsTable("empty_right_table")
      Seq("LEFT SEMI", "LEFT ANTI").foreach { joinType =>
        val joinWithNonEmptyRightDf = spark.sql(
          s"SELECT * FROM left_table $joinType JOIN nonempty_right_table LIMIT 3")
        val joinWithEmptyRightDf = spark.sql(
          s"SELECT * FROM left_table $joinType JOIN empty_right_table LIMIT 3")

        Seq(joinWithNonEmptyRightDf, joinWithEmptyRightDf).foreach { df =>
          val pushedLocalLimits = df.queryExecution.optimizedPlan.collect {
            case l @ LocalLimit(_, _: LogicalRelation) => l
          }
          assert(pushedLocalLimits.length === 1)
        }

        val expectedAnswer = Seq(Row(0), Row(1), Row(2))
        if (joinType == "LEFT SEMI") {
          checkAnswer(joinWithNonEmptyRightDf, expectedAnswer)
          checkAnswer(joinWithEmptyRightDf, Seq.empty)
        } else {
          checkAnswer(joinWithNonEmptyRightDf, Seq.empty)
          checkAnswer(joinWithEmptyRightDf, expectedAnswer)
        }
      }
    }
  }

  test("SPARK-34575 Push down limit through window when partitionSpec is empty") {
    withTable("t1") {
      val numRows = 10
      spark.range(numRows)
        .selectExpr("if (id % 2 = 0, null, id) AS a", s"$numRows - id AS b")
        .write
        .saveAsTable("t1")

      val df1 = spark.sql(
        """
          |SELECT a, b, ROW_NUMBER() OVER(ORDER BY a, b) AS rn
          |FROM t1 LIMIT 3
          |""".stripMargin)
      val pushedLocalLimits1 = df1.queryExecution.optimizedPlan.collect {
        case l @ LocalLimit(_, _: Sort) => l
      }
      assert(pushedLocalLimits1.length === 1)
      checkAnswer(df1, Seq(Row(null, 2, 1), Row(null, 4, 2), Row(null, 6, 3)))

      val df2 = spark.sql(
        """
          |SELECT b, RANK() OVER(ORDER BY a, b) AS rk, DENSE_RANK(b) OVER(ORDER BY a, b) AS s
          |FROM t1 LIMIT 2
          |""".stripMargin)
      val pushedLocalLimits2 = df2.queryExecution.optimizedPlan.collect {
        case l @ LocalLimit(_, _: Sort) => l
      }
      assert(pushedLocalLimits2.length === 1)
      checkAnswer(df2, Seq(Row(2, 1, 1), Row(4, 2, 2)))
    }
  }

  test("SPARK-34796: Avoid code-gen compilation error for LIMIT query") {
    withTable("left_table", "empty_right_table", "output_table") {
      spark.range(5).toDF("k").write.saveAsTable("left_table")
      spark.range(0).toDF("k").write.saveAsTable("empty_right_table")

      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        spark.sql("CREATE TABLE output_table (k INT) USING parquet")
        spark.sql(
          """
            |INSERT INTO TABLE output_table
            |SELECT t1.k FROM left_table t1
            |JOIN empty_right_table t2
            |ON t1.k = t2.k
            |LIMIT 3
          """.stripMargin)
      }
    }
  }

  test("SPARK-33482: Fix FileScan canonicalization") {
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      withTempPath { path =>
        spark.range(5).toDF().write.mode("overwrite").parquet(path.toString)
        withTempView("t") {
          spark.read.parquet(path.toString).createOrReplaceTempView("t")
          val df = sql(
            """
              |SELECT *
              |FROM t AS t1
              |JOIN t AS t2 ON t2.id = t1.id
              |JOIN t AS t3 ON t3.id = t2.id
              |""".stripMargin)
          df.collect()
          val reusedExchanges = collect(df.queryExecution.executedPlan) {
            case r: ReusedExchangeExec => r
          }
          assert(reusedExchanges.size == 1)
        }
      }
    }
  }

  test("SPARK-40247: Fix BitSet equals") {
    withTable("td") {
      testData
        .withColumn("bucket", $"key" % 3)
        .write
        .mode(SaveMode.Overwrite)
        .bucketBy(2, "bucket")
        .format("parquet")
        .saveAsTable("td")
      val df = sql(
        """
          |SELECT t1.key, t2.key, t3.key
          |FROM td AS t1
          |JOIN td AS t2 ON t2.key = t1.key
          |JOIN td AS t3 ON t3.key = t2.key
          |WHERE t1.bucket = 1 AND t2.bucket = 1 AND t3.bucket = 1
          |""".stripMargin)
      df.collect()
      val reusedExchanges = collect(df.queryExecution.executedPlan) {
        case r: ReusedExchangeExec => r
      }
      assert(reusedExchanges.size == 1)
    }
  }

  test("SPARK-40245: Fix FileScan canonicalization when partition or data filter columns are not " +
    "read") {
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      withTempPath { path =>
        spark.range(5)
          .withColumn("p", $"id" % 2)
          .write
          .mode("overwrite")
          .partitionBy("p")
          .parquet(path.toString)
        withTempView("t") {
          spark.read.parquet(path.toString).createOrReplaceTempView("t")
          val df = sql(
            """
              |SELECT t1.id, t2.id, t3.id
              |FROM t AS t1
              |JOIN t AS t2 ON t2.id = t1.id
              |JOIN t AS t3 ON t3.id = t2.id
              |WHERE t1.p = 1 AND t2.p = 1 AND t3.p = 1
              |""".stripMargin)
          df.collect()
          val reusedExchanges = collect(df.queryExecution.executedPlan) {
            case r: ReusedExchangeExec => r
          }
          assert(reusedExchanges.size == 1)
        }
      }
    }
  }

  test("SPARK-35331: Fix resolving original expression in RepartitionByExpression after aliased") {
    Seq("CLUSTER", "DISTRIBUTE").foreach { keyword =>
      Seq("a", "substr(a, 0, 3)").foreach { expr =>
        val clause = keyword + " by " + expr
        withClue(clause) {
          checkAnswer(sql(s"select a b from values('123') t(a) $clause"), Row("123"))
        }
      }
    }
    checkAnswer(sql(s"select /*+ REPARTITION(3, a) */ a b from values('123') t(a)"), Row("123"))
  }

  test("SPARK-35737: Parse day-time interval literals to tightest types") {
    import DayTimeIntervalType._
    val dayToSecDF = spark.sql("SELECT INTERVAL '13 02:02:10' DAY TO SECOND")
    assert(dayToSecDF.schema.head.dataType === DayTimeIntervalType(DAY, SECOND))
    val dayToMinuteDF = spark.sql("SELECT INTERVAL '-2 13:00' DAY TO MINUTE")
    assert(dayToMinuteDF.schema.head.dataType === DayTimeIntervalType(DAY, MINUTE))
    val dayToHourDF = spark.sql("SELECT INTERVAL '0 15' DAY TO HOUR")
    assert(dayToHourDF.schema.head.dataType === DayTimeIntervalType(DAY, HOUR))
    val dayDF = spark.sql("SELECT INTERVAL '23' DAY")
    assert(dayDF.schema.head.dataType === DayTimeIntervalType(DAY))
    val hourToSecDF = spark.sql("SELECT INTERVAL '00:21:02.03' HOUR TO SECOND")
    assert(hourToSecDF.schema.head.dataType === DayTimeIntervalType(HOUR, SECOND))
    val hourToMinuteDF = spark.sql("SELECT INTERVAL '01:02' HOUR TO MINUTE")
    assert(hourToMinuteDF.schema.head.dataType === DayTimeIntervalType(HOUR, MINUTE))
    val hourDF1 = spark.sql("SELECT INTERVAL '17' HOUR")
    assert(hourDF1.schema.head.dataType === DayTimeIntervalType(HOUR))
    val minuteToSecDF = spark.sql("SELECT INTERVAL '10:03.775808000' MINUTE TO SECOND")
    assert(minuteToSecDF.schema.head.dataType === DayTimeIntervalType(MINUTE, SECOND))
    val minuteDF1 = spark.sql("SELECT INTERVAL '03' MINUTE")
    assert(minuteDF1.schema.head.dataType === DayTimeIntervalType(MINUTE))
    val secondDF1 = spark.sql("SELECT INTERVAL '11' SECOND")
    assert(secondDF1.schema.head.dataType === DayTimeIntervalType(SECOND))

    // Seconds greater than 1 minute
    val secondDF2 = spark.sql("SELECT INTERVAL '75' SECONDS")
    assert(secondDF2.schema.head.dataType === DayTimeIntervalType(SECOND))

    // Minutes and seconds greater than 1 hour
    val minuteDF2 = spark.sql("SELECT INTERVAL '68' MINUTES")
    assert(minuteDF2.schema.head.dataType === DayTimeIntervalType(MINUTE))
    val secondDF3 = spark.sql("SELECT INTERVAL '11112' SECONDS")
    assert(secondDF3.schema.head.dataType === DayTimeIntervalType(SECOND))

    // Hours, minutes and seconds greater than 1 day
    val hourDF2 = spark.sql("SELECT INTERVAL '27' HOURS")
    assert(hourDF2.schema.head.dataType === DayTimeIntervalType(HOUR))
    val minuteDF3 = spark.sql("SELECT INTERVAL '2883' MINUTES")
    assert(minuteDF3.schema.head.dataType === DayTimeIntervalType(MINUTE))
    val secondDF4 = spark.sql("SELECT INTERVAL '266582' SECONDS")
    assert(secondDF4.schema.head.dataType === DayTimeIntervalType(SECOND))
  }

  test("SPARK-35773: Parse year-month interval literals to tightest types") {
    import YearMonthIntervalType._
    val yearToMonthDF = spark.sql("SELECT INTERVAL '2021-06' YEAR TO MONTH")
    assert(yearToMonthDF.schema.head.dataType === YearMonthIntervalType(YEAR, MONTH))
    val yearDF = spark.sql("SELECT INTERVAL '2022' YEAR")
    assert(yearDF.schema.head.dataType === YearMonthIntervalType(YEAR))
    val monthDF1 = spark.sql("SELECT INTERVAL '08' MONTH")
    assert(monthDF1.schema.head.dataType === YearMonthIntervalType(MONTH))
    // Months greater than 1 year
    val monthDF2 = spark.sql("SELECT INTERVAL '25' MONTHS")
    assert(monthDF2.schema.head.dataType === YearMonthIntervalType(MONTH))
  }

  test("SPARK-35749: Parse multiple unit fields interval literals as day-time interval types") {
    def evalAsSecond(query: String): Long = {
      spark.sql(query).map(_.getAs[Duration](0)).collect().head.getSeconds
    }

    Seq(
      ("SELECT INTERVAL '7' DAY", 604800),
      ("SELECT INTERVAL '5' HOUR", 18000),
      ("SELECT INTERVAL '2' MINUTE", 120),
      ("SELECT INTERVAL '30' SECOND", 30),
      ("SELECT INTERVAL '10' DAY '20' HOUR '30' MINUTE '40' SECOND", 937840),
      // Units end with 's'
      ("SELECT INTERVAL '2' DAYS '18' HOURS '34' MINUTES '53' SECONDS", 239693),
      // A unit occurs more than one time
      ("SELECT INTERVAL '1' DAY '23' HOURS '3' DAYS '70' MINUTES " +
        "'5' SECONDS '24' HOURS '10' MINUTES '80' SECONDS", 519685)
    ).foreach { case (query, expect) =>
      assert(evalAsSecond(query) === expect)
      // Units are lower case
      assert(evalAsSecond(query.toLowerCase(Locale.ROOT)) === expect)
    }
  }

  test("SPARK-35749: Parse multiple unit fields interval literals as year-month interval types") {
    def evalAsYearAndMonth(query: String): (Int, Int) = {
      val result = spark.sql(query).map(_.getAs[Period](0)).collect().head
      (result.getYears, result.getMonths)
    }

    Seq(
      ("SELECT INTERVAL '10' YEAR", (10, 0)),
      ("SELECT INTERVAL '7' MONTH", (0, 7)),
      ("SELECT INTERVAL '8' YEAR '3' MONTH", (8, 3)),
      // Units end with 's'
      ("SELECT INTERVAL '5' YEARS '10' MONTHS", (5, 10)),
      // A unit is appears more than one time
      ("SELECT INTERVAL '3' YEARS '5' MONTHS '1' YEAR '8' MONTHS", (5, 1))
    ).foreach { case (query, expect) =>
      assert(evalAsYearAndMonth(query) === expect)
      // Units are lower case
      assert(evalAsYearAndMonth(query.toLowerCase(Locale.ROOT)) === expect)
    }
  }

  test("SPARK-35937: Extract date field from timestamp should work in ANSI mode") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      Seq("to_timestamp", "to_timestamp_ntz").foreach { func =>
        checkAnswer(sql(s"select extract(year from $func('2021-01-02 03:04:05'))"), Row(2021))
        checkAnswer(sql(s"select extract(month from $func('2021-01-02 03:04:05'))"), Row(1))
        checkAnswer(sql(s"select extract(day from $func('2021-01-02 03:04:05'))"), Row(2))
      }
    }
  }

  test("SPARK-35545: split SubqueryExpression's children field into outer attributes and " +
    "join conditions") {
    withView("t") {
      Seq((0, 1), (1, 2)).toDF("c1", "c2").createOrReplaceTempView("t")
      checkAnswer(sql(
        s"""with
           |start as (
           |  select c1, c2 from t A where not exists (
           |    select * from t B where A.c1 = B.c1 - 2
           |  )
           |),
           |
           |end as (
           |  select c1, c2 from t A where not exists (
           |    select * from t B where A.c1 < B.c1
           |  )
           |)
           |
           |select * from start S join end E on S.c1 = E.c1
           |""".stripMargin),
        Row(1, 2, 1, 2) :: Nil)
    }
  }

  test("SPARK-36093: RemoveRedundantAliases should not change expression's name") {
    withTable("t1", "t2") {
      withView("t1_v") {
        sql("CREATE TABLE t1(cal_dt DATE) USING PARQUET")
        sql(
          """
            |INSERT INTO t1 VALUES
            |(date'2021-06-27'),
            |(date'2021-06-28'),
            |(date'2021-06-29'),
            |(date'2021-06-30')""".stripMargin)
        sql("CREATE VIEW t1_v AS SELECT * FROM t1")
        sql(
          """
            |CREATE TABLE t2(FLAG INT, CAL_DT DATE)
            |USING PARQUET
            |PARTITIONED BY (CAL_DT)""".stripMargin)
        val insert = sql(
          """
            |INSERT INTO t2 SELECT 2 AS FLAG,CAL_DT FROM t1_v
            |WHERE CAL_DT BETWEEN '2021-06-29' AND '2021-06-30'""".stripMargin)
        insert.queryExecution.executedPlan.collectFirst {
          case CommandResultExec(_, DataWritingCommandExec(
            i: InsertIntoHadoopFsRelationCommand, _), _) => i
        }.get.partitionColumns.map(_.name).foreach(name => assert(name == "CAL_DT"))
        checkAnswer(sql("SELECT FLAG, CAST(CAL_DT as STRING) FROM t2 "),
            Row(2, "2021-06-29") :: Row(2, "2021-06-30") :: Nil)
        checkAnswer(sql("SHOW PARTITIONS t2"),
            Row("CAL_DT=2021-06-29") :: Row("CAL_DT=2021-06-30") :: Nil)
      }
    }
  }

  test("SPARK-36371: Support raw string literal") {
    checkAnswer(sql("""SELECT r'a\tb\nc'"""), Row("""a\tb\nc"""))
    checkAnswer(sql("""SELECT R'a\tb\nc'"""), Row("""a\tb\nc"""))
    checkAnswer(sql("""SELECT r"a\tb\nc""""), Row("""a\tb\nc"""))
    checkAnswer(sql("""SELECT R"a\tb\nc""""), Row("""a\tb\nc"""))
    checkAnswer(sql("""SELECT from_json(r'{"a": "\\"}', 'a string')"""), Row(Row("\\")))
    checkAnswer(sql("""SELECT from_json(R'{"a": "\\"}', 'a string')"""), Row(Row("\\")))
  }

  test("TABLE SAMPLE") {
    withTable("test") {
      sql("CREATE TABLE test(c int) USING PARQUET")
      for (i <- 0 to 20) {
        sql(s"INSERT INTO test VALUES ($i)")
      }
      val df1 = sql("SELECT * FROM test TABLESAMPLE (20 PERCENT) REPEATABLE (12345)")
      val df2 = sql("SELECT * FROM test TABLESAMPLE (20 PERCENT) REPEATABLE (12345)")
      checkAnswer(df1, df2)

      val df3 = sql("SELECT * FROM test TABLESAMPLE (BUCKET 4 OUT OF 10) REPEATABLE (6789)")
      val df4 = sql("SELECT * FROM test TABLESAMPLE (BUCKET 4 OUT OF 10) REPEATABLE (6789)")
      checkAnswer(df3, df4)
    }
  }

  test("SPARK-27442: Spark support read/write parquet file with invalid char in field name") {
    withTempDir { dir =>
      Seq((1, 2, 3, 4, 5, 6, 7, 8, 9, 10), (2, 4, 6, 8, 10, 12, 14, 16, 18, 20))
        .toDF("max(t)", "max(t", "=", "\n", ";", "a b", "{", ".", "a.b", "a")
        .repartition(1)
        .write.mode(SaveMode.Overwrite).parquet(dir.getAbsolutePath)
      val df = spark.read.parquet(dir.getAbsolutePath)
      checkAnswer(df,
        Row(1, 2, 3, 4, 5, 6, 7, 8, 9, 10) ::
          Row(2, 4, 6, 8, 10, 12, 14, 16, 18, 20) :: Nil)
      assert(df.schema.names ===
        Array("max(t)", "max(t", "=", "\n", ";", "a b", "{", ".", "a.b", "a"))
      checkAnswer(df.select("`max(t)`", "`a b`", "`{`", "`.`", "`a.b`"),
        Row(1, 6, 7, 8, 9) :: Row(2, 12, 14, 16, 18) :: Nil)
      checkAnswer(df.where("`a.b` > 10"),
        Row(2, 4, 6, 8, 10, 12, 14, 16, 18, 20) :: Nil)
    }
  }

  test("SPARK-37965: Spark support read/write orc file with invalid char in field name") {
    withTempDir { dir =>
      Seq((1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11), (2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22))
        .toDF("max(t)", "max(t", "=", "\n", ";", "a b", "{", ".", "a.b", "a", ",")
        .repartition(1)
        .write.mode(SaveMode.Overwrite).orc(dir.getAbsolutePath)
      val df = spark.read.orc(dir.getAbsolutePath)
      checkAnswer(df,
        Row(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11) ::
          Row(2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22) :: Nil)
      assert(df.schema.names ===
        Array("max(t)", "max(t", "=", "\n", ";", "a b", "{", ".", "a.b", "a", ","))
      checkAnswer(df.select("`max(t)`", "`a b`", "`{`", "`.`", "`a.b`"),
        Row(1, 6, 7, 8, 9) :: Row(2, 12, 14, 16, 18) :: Nil)
      checkAnswer(df.where("`a.b` > 10"),
        Row(2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22) :: Nil)
    }
  }

  test("SPARK-38173: Quoted column cannot be recognized correctly " +
    "when quotedRegexColumnNames is true") {
    withSQLConf(SQLConf.SUPPORT_QUOTED_REGEX_COLUMN_NAME.key -> "true") {
      checkAnswer(
        sql(
          """
            |SELECT `(C3)?+.+`,T.`C1` * `C2` AS CC
            |FROM (SELECT 3 AS C1,2 AS C2,1 AS C3) T
            |""".stripMargin),
        Row(3, 2, 6) :: Nil)
    }
  }

  test("SPARK-38548: try_sum should return null if overflow happens before merging") {
    val longDf = Seq(Long.MaxValue, Long.MaxValue, 2).toDF("v")
    val yearMonthDf = Seq(Int.MaxValue, Int.MaxValue, 2)
      .map(Period.ofMonths)
      .toDF("v")
    val dayTimeDf = Seq(106751991L, 106751991L, 2L)
      .map(Duration.ofDays)
      .toDF("v")
    Seq(longDf, yearMonthDf, dayTimeDf).foreach { df =>
      checkAnswer(df.repartitionByRange(2, col("v")).selectExpr("try_sum(v)"), Row(null))
    }
  }

  test("SPARK-39166: Query context of binary arithmetic should be serialized to executors" +
    " when WSCG is off") {
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("t") {
        sql("create table t(i int, j int) using parquet")
        sql("insert into t values(2147483647, 10)")
        Seq(
          "select i + j from t",
          "select -i - j from t",
          "select i * j from t",
          "select i / (j - 10) from t").foreach { query =>
          val msg = intercept[SparkArithmeticException] {
            sql(query).collect()
          }.getMessage
          assert(msg.contains(query))
        }
      }
    }
  }

  test("SPARK-39175: Query context of Cast should be serialized to executors" +
    " when WSCG is off") {
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("t") {
        sql("create table t(s string) using parquet")
        sql("insert into t values('a')")
        Seq(
          "select cast(s as int) from t",
          "select cast(s as long) from t",
          "select cast(s as double) from t",
          "select cast(s as decimal(10, 2)) from t",
          "select cast(s as date) from t",
          "select cast(s as timestamp) from t",
          "select cast(s as boolean) from t").foreach { query =>
          val ex = intercept[Exception] {
            sql(query).collect()
          }
          assert(ex.isInstanceOf[SparkNumberFormatException] ||
            ex.isInstanceOf[SparkDateTimeException] ||
            ex.isInstanceOf[SparkRuntimeException])
          assert(ex.getMessage.contains(query))
        }
      }
    }
  }

  test("SPARK-39190,SPARK-39208,SPARK-39210: Query context of decimal overflow error should " +
    "be serialized to executors when WSCG is off") {
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("t") {
        sql("create table t(d decimal(38, 0)) using parquet")
        sql("insert into t values (6e37BD),(6e37BD)")
        Seq(
          "select d / 0.1 from t",
          "select sum(d) from t",
          "select avg(d) from t").foreach { query =>
          val msg = intercept[SparkArithmeticException] {
            sql(query).collect()
          }.getMessage
          assert(msg.contains(query))
        }
      }
    }
  }

  test("SPARK-38589: try_avg should return null if overflow happens before merging") {
    val yearMonthDf = Seq(Int.MaxValue, Int.MaxValue, 2)
      .map(Period.ofMonths)
      .toDF("v")
    val dayTimeDf = Seq(106751991L, 106751991L, 2L)
      .map(Duration.ofDays)
      .toDF("v")
    Seq(yearMonthDf, dayTimeDf).foreach { df =>
      checkAnswer(df.repartitionByRange(2, col("v")).selectExpr("try_avg(v)"), Row(null))
    }
  }

  test("SPARK-39012: SparkSQL cast partition value does not support all data types") {
    withTempDir { dir =>
      val binary1 = Hex.hex(UTF8String.fromString("Spark").getBytes).getBytes
      val binary2 = Hex.hex(UTF8String.fromString("SQL").getBytes).getBytes
      val data = Seq[(Int, Boolean, Array[Byte])](
        (1, false, binary1),
        (2, true, binary2)
      )
      data.toDF("a", "b", "c")
        .write
        .mode("overwrite")
        .partitionBy("b", "c")
        .parquet(dir.getCanonicalPath)
      val res = spark.read
        .schema("a INT, b BOOLEAN, c BINARY")
        .parquet(dir.getCanonicalPath)
      checkAnswer(res,
        Seq(
          Row(1, false, mutable.ArraySeq.make(binary1)),
          Row(2, true, mutable.ArraySeq.make(binary2))
        ))
    }
  }

  test("SPARK-39216: Don't collapse projects in CombineUnions if it hasCorrelatedSubquery") {
    checkAnswer(
      sql(
        """
          |SELECT (SELECT IF(x, 1, 0)) AS a
          |FROM (SELECT true) t(x)
          |UNION
          |SELECT 1 AS a
        """.stripMargin),
      Seq(Row(1)))

    checkAnswer(
      sql(
        """
          |SELECT x + 1
          |FROM   (SELECT id
          |               + (SELECT Max(id)
          |                  FROM   range(2)) AS x
          |        FROM   range(1)) t
          |UNION
          |SELECT 1 AS a
        """.stripMargin),
      Seq(Row(2), Row(1)))
  }

  test("SPARK-42416: Dateset operations should not resolve the analyzed logical plan again") {
    withTable("app") {
      withView("view1") {
        sql(
          """
            |CREATE TABLE app (
            |  uid STRING,
            |  st TIMESTAMP,
            |  ds INT
            |) USING parquet PARTITIONED BY (ds);
            |""".stripMargin)

        sql(
          """
            |create or replace temporary view view1 as WITH new_app AS (
            |  SELECT a.* FROM app a)
            |SELECT
            |    uid,
            |    20230208 AS ds
            |  FROM
            |    new_app
            |  GROUP BY
            |    1,
            |    2
            |""".stripMargin)
        val df = sql("select uid from view1")
        // If the logical plan in `df` is analyzed again, the 'group by 20230208' will be
        // treated as ordinal again and there will be an error about GROUP BY position 20230208
        // being out of range.
        df.show()
      }
    }
  }

  test("SPARK-39548: CreateView will make queries go into inline CTE code path thus" +
    "trigger a mis-clarified `window definition not found` issue") {
    sql(
      """
        |create or replace temporary view test_temp_view as
        |with step_1 as (
        |select * , min(a) over w2 as min_a_over_w2 from
        |(select 1 as a, 2 as b, 3 as c) window w2 as (partition by b order by c)) , step_2 as
        |(
        |select *, max(e) over w1 as max_a_over_w1
        |from (select 1 as e, 2 as f, 3 as g)
        |join step_1 on true
        |window w1 as (partition by f order by g)
        |)
        |select *
        |from step_2
        |""".stripMargin)

    checkAnswer(
      sql("select * from test_temp_view"),
      Row(1, 2, 3, 1, 2, 3, 1, 1))
  }

  test("SPARK-40389: Don't eliminate a cast which can cause overflow") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("dt") {
        sql("create table dt using parquet as select 9000000000BD as d")
        val msg = intercept[SparkArithmeticException] {
          sql("select cast(cast(d as int) as long) from dt").collect()
        }.getMessage
        assert(msg.contains("[CAST_OVERFLOW]"))
      }
    }
  }

  test("SPARK-60943: Don't eliminate a cast from DECIMAL(19, 0) to BIGINT which can overflow") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("dt") {
        sql("create table dt using parquet as select 9999999999999999999BD as d")
        val msg = intercept[SparkArithmeticException] {
          sql("select cast(cast(d as bigint) as double) from dt").collect()
        }.getMessage
        assert(msg.contains("[CAST_OVERFLOW]"))
      }
    }
  }

  test("SPARK-60943: Don't unwrap a comparison on a cast from DECIMAL(19, 0) to BIGINT") {
    withTable("dt") {
      sql("create table dt using parquet as select 9999999999999999999BD as d")
      Seq("true", "false").foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          checkAnswer(sql("select try_cast(d as bigint) is not null from dt"), Row(false))
          val query = sql("select d from dt where cast(d as bigint) > 0")
          if (ansi == "true") {
            intercept[SparkArithmeticException](query.collect())
          } else {
            checkAnswer(query, Seq.empty)
          }
        }
      }
    }
  }

  test("SPARK-40903: Don't reorder Add for canonicalize if it is decimal type") {
    val tableName = "decimalTable"
    withTable(tableName) {
      sql(s"create table $tableName(a decimal(12, 5), b decimal(12, 6)) using orc")
      checkAnswer(sql(s"select sum(coalesce(a + b + 1.75, a)) from $tableName"), Row(null))
    }
  }

  test("SPARK-41144: Unresolved hint should not cause query failure") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1(c1 bigint) USING PARQUET")
      sql("CREATE TABLE t2(c2 bigint) USING PARQUET")
      sql("SELECT /*+ hash(t2) */ * FROM t1 join t2 on c1 = c2")
    }
  }

  test("SPARK-43199: InlineCTE is idempotent") {
    sql(
      """
        |WITH
        |  x(r) AS (SELECT random()),
        |  y(r) AS (SELECT * FROM x),
        |  z(r) AS (SELECT * FROM x)
        |SELECT * FROM z
        |""".stripMargin).collect()
  }

  test("SPARK-44763: Do not promote strings in binary arithmetic with intervals") {
    val df = sql("SELECT concat(DATE'2020-12-31', ' 09:03:00') +" +
      " (INTERVAL '03' HOUR)")
    checkAnswer(df, Row("2020-12-31 12:03:00"))
  }

  test("SPARK-43979: CollectedMetrics should be treated as the same one for self-join") {
    spark.range(1, 5).toDF("age")
      .withColumn("customer_id", lit(1))
      .createOrReplaceTempView("tmp_view")

    val df1 = spark.sql(
      """
         WITH cte_1 AS (
           SELECT customer_id, age FROM tmp_view
         )
        SELECT * from cte_1
      """
    ).observe("my_event", count("*"))
    df1.crossJoin(df1)

    val df2 = spark.sql(
      """
      WITH t1 AS (
      SELECT customer_id, age, row_number() OVER(PARTITION BY customer_id ORDER BY age ASC) rn
      FROM tmp_view)
      SELECT customer_id, age FROM t1 WHERE rn = 1
     """.stripMargin
    ).observe("my_event2", count("*")).as("df2")

    val df3 = spark.range(1, 5).toDF("id").withColumn("zaak_id", lit(1))
      .withColumn("targetid", lit(2)).as("df3")
    val df4 = spark.range(1, 5).toDF("id").withColumn("zaak_id", lit(2)).as("df4")
    val df5 = df4.join(df2, col("df4.id") === col("df2.customer_id"), "inner")
    val df6 = df3.join(df2, col("df3.zaak_id") === col("df2.customer_id"), "outer")
    df5.crossJoin(df6)
  }

  test("SPARK-47939: Describe should work with parameterized queries") {
    checkAnswer(
      spark.sql("describe select ?", Array(1)),
      Array(
        Row("1", "int", null)
      )
    )
    checkAnswer(
      spark.sql("describe select :first", Map("first" -> 1)),
      Array(
        Row("1", "int", null)
      )
    )

    checkAnswer(
      spark.sql("describe select * from values (?, ?) t(x, y)", Array(1, "a")),
      Array(
        Row("x", "int", null),
        Row("y", "string", null)
      )
    )
    checkAnswer(
      spark.sql(
        "describe select * from values (:first, :second) t(x, y)",
        Map("first" -> 1, "second" -> "a")
      ),
      Array(
        Row("x", "int", null),
        Row("y", "string", null)
      )
    )
  }

  test("SPARK-47939: Explain should work with parameterized queries") {
    def checkQueryPlan(df: DataFrame, plan: String): Unit = assert(
      df.collect()
        .map(_.getString(0))
        .map(_.replaceAll("#[0-9]+", "#N"))
        === Array(plan.stripMargin)
    )

    checkQueryPlan(
      spark.sql("explain select ?", Array(1)),
      """== Physical Plan ==
        |*(1) Project [1 AS 1#N]
        |+- *(1) Scan OneRowRelation[]

        |"""
    )
    checkQueryPlan(
      spark.sql("explain select :first", Map("first" -> 1)),
      """== Physical Plan ==
        |*(1) Project [1 AS 1#N]
        |+- *(1) Scan OneRowRelation[]

        |"""
    )

    checkQueryPlan(
      spark.sql("explain explain explain select ?", Array(1)),
      """== Physical Plan ==
        |Execute ExplainCommand
        |   +- ExplainCommand ExplainCommand 'Project [unresolvedalias(1)], SimpleMode, SimpleMode

        |"""
    )
    checkQueryPlan(
      spark.sql("explain explain explain select :first", Map("first" -> 1)),
      // scalastyle:off
      """== Physical Plan ==
        |Execute ExplainCommand
        |   +- ExplainCommand ExplainCommand 'Project [unresolvedalias(1)], SimpleMode, SimpleMode

        |"""
      // scalastyle:on
    )

    checkQueryPlan(
      spark.sql("explain describe select ?", Array(1)),
      """== Physical Plan ==
        |Execute DescribeQueryCommand
        |   +- DescribeQueryCommand select 1

        |"""
    )
    checkQueryPlan(
      spark.sql("explain describe select :first", Map("first" -> 1)),
      """== Physical Plan ==
        |Execute DescribeQueryCommand
        |   +- DescribeQueryCommand select 1

        |"""
    )

    checkQueryPlan(
      spark.sql("explain extended select * from values (?, ?) t(x, y)", Array(1, "a")),
      """== Parsed Logical Plan ==
        |'Project [*]
        |+- SubqueryAlias t
        |   +- LocalRelation [x#N, y#N]

        |== Analyzed Logical Plan ==
        |x: int, y: string
        |Project [x#N, y#N]
        |+- SubqueryAlias t
        |   +- LocalRelation [x#N, y#N]

        |== Optimized Logical Plan ==
        |LocalRelation [x#N, y#N]

        |== Physical Plan ==
        |LocalTableScan [x#N, y#N]
        |"""
    )
    checkQueryPlan(
      spark.sql(
        "explain extended select * from values (:first, :second) t(x, y)",
        Map("first" -> 1, "second" -> "a")
      ),
      """== Parsed Logical Plan ==
        |'Project [*]
        |+- SubqueryAlias t
        |   +- LocalRelation [x#N, y#N]

        |== Analyzed Logical Plan ==
        |x: int, y: string
        |Project [x#N, y#N]
        |+- SubqueryAlias t
        |   +- LocalRelation [x#N, y#N]

        |== Optimized Logical Plan ==
        |LocalRelation [x#N, y#N]

        |== Physical Plan ==
        |LocalTableScan [x#N, y#N]
        |"""
    )
  }

  test("SPARK-36680: Files hint options should be put into resolveDataSource function") {
    val df1 = spark.range(100).toDF()
    withTempPath { f =>
      df1.write.json(f.getCanonicalPath)
      val df2 = sql(
        s"""
           |SELECT id
           |FROM json.`${f.getCanonicalPath}`
           |WITH (`key1` = 1, `key2` = 2)
        """.stripMargin
      )
      checkAnswer(df2, df1)
      val relations = df2.queryExecution.analyzed.collect {
        case LogicalRelationWithTable(fs: HadoopFsRelation, _) => fs
      }
      assert(relations.size == 1)
      assert(relations.head.options == Map("key1" -> "1", "key2" -> "2"))
    }
  }

  test(
    "SPARK-49250: CheckAnalysis for UnresolvedWindowExpression must produce " +
    "MISSING_WINDOW_SPECIFICATION error"
  ) {
    for (sqlText <- Seq(
      "SELECT SUM(col1) OVER(unspecified_window) FROM VALUES (1)",
      "SELECT SUM(col1) OVER(unspecified_window) FROM VALUES (1) GROUP BY col1",
      "SELECT (SUM(col1) OVER(unspecified_window) / 1) FROM VALUES (1)"
    )) {
      checkError(
        exception = intercept[AnalysisException](
          sql(sqlText)
        ),
        condition = "MISSING_WINDOW_SPECIFICATION",
        parameters = Map(
          "windowName" -> "unspecified_window",
          "docroot" -> SPARK_DOC_ROOT
        )
      )
    }
  }

  test("SPARK-49659: Unsupported scalar subqueries in VALUES") {
    withSQLConf(SQLConf.INLINE_TABLE_NON_FOLDABLE_EXPRESSIONS_ENABLED.key -> "false") {
      checkError(
        exception = intercept[AnalysisException](
          sql("SELECT * FROM VALUES ((SELECT 1) + (SELECT 2))")
        ),
        condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SCALAR_SUBQUERY_IN_VALUES",
        parameters = Map(),
        context = ExpectedContext(
          fragment = "VALUES ((SELECT 1) + (SELECT 2))",
          start = 14,
          stop = 45
        )
      )
    }
    checkAnswer(sql("SELECT * FROM VALUES ((SELECT 1) + (SELECT 2))"), Row(3))
  }

  test("SPARK-49743: OptimizeCsvJsonExpr does not change schema when pruning struct") {
    val df = sql("""
        | SELECT
        |    from_json('[{"a": '||id||', "b": '|| (2*id) ||'}]', 'array<struct<a: INT, b: INT>>').a,
        |    from_json('[{"a": '||id||', "b": '|| (2*id) ||'}]', 'array<struct<a: INT, b: INT>>').A
        | FROM
        |    range(3) as t
        |""".stripMargin)
    val expectedAnswer = Seq(
      Row(Array(0), Array(0)), Row(Array(1), Array(1)), Row(Array(2), Array(2)))
    checkAnswer(df, expectedAnswer)
  }

  test("SPARK-51614: Having operator is properly resolved when there's generator in condition") {
    val df = sql(
      """select
        |  explode(packages) as package
        |from
        |  values(array('a')) t(packages)
        |group by all
        |having package in ('a')""".stripMargin
    )

    checkAnswer(df, Row("a"))
  }

  test("SPARK-51901: Disallow generator functions in grouping sets") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("select * group by grouping sets (inline(array(struct('col'))))")
      },
      condition = "UNSUPPORTED_GENERATOR.OUTSIDE_SELECT",
      parameters = Map(
        "plan" -> "'Aggregate [groupingsets(Vector(0), inline(array(struct(col1, col))))]"
      )
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("select * group by grouping sets (explode(array('col')))")
      },
      condition = "UNSUPPORTED_GENERATOR.OUTSIDE_SELECT",
      parameters = Map("plan" -> "'Aggregate [groupingsets(Vector(0), explode(array(col)))]")
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("select * group by grouping sets (posexplode(array('col')))")
      },
      condition = "UNSUPPORTED_GENERATOR.OUTSIDE_SELECT",
      parameters = Map("plan" -> "'Aggregate [groupingsets(Vector(0), posexplode(array(col)))]")
    )
  }

  test("SPARK-52956: Preserve alias metadata when collapsing projects") {
    withTable("t1") {
      sql("CREATE TABLE t1(col1 TIMESTAMP);")
      sql("INSERT INTO t1 VALUES (TIMESTAMP '2025-01-01 00:00:00');")
      val ts = Timestamp.valueOf("2025-01-01 00:00:00")
      val expected = Seq(Row(ts, ts), Row(ts, ts))

      val query = """WITH cte AS (
                    |      SELECT col1, col1 FROM t1
                    |    UNION ALL
                    |      SELECT col1, col1 FROM t1
                    |    )
                    |    SELECT * FROM cte;""".stripMargin

      withSQLConf(
        SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true",
        SQLConf.PRESERVE_ALIAS_METADATA_WHEN_COLLAPSING_PROJECTS.key -> "true"
      ) {
        val basePlan = sql(query)
        val finalPlan =
          basePlan.toDF("col_0", "col_1").select("col_0", "col_1").toDF("col1", "col1")
        finalPlan.queryExecution.assertOptimized()
        assert(
          finalPlan.queryExecution.optimizedPlan.exists {
            case p: Project => p.projectList.exists(_.metadata.contains("__is_duplicate"))
            case _ => false
          }
        )
        checkAnswer(finalPlan, expected)
      }

      withSQLConf(
        SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true",
        SQLConf.PRESERVE_ALIAS_METADATA_WHEN_COLLAPSING_PROJECTS.key -> "false"
      ) {
        // With the flag set to false, __is_duplicate metadata is dropped when collapsing projects
        // under Union, while RemoveRedundantAliases still keeps the Union branches resolved.
        val basePlan = sql(query)
        val finalPlan =
          basePlan.toDF("col_0", "col_1").select("col_0", "col_1").toDF("col1", "col1")
        finalPlan.queryExecution.assertOptimized()
        assert(
          !finalPlan.queryExecution.optimizedPlan.exists {
            case p: Project => p.projectList.exists(_.metadata.contains("__is_duplicate"))
            case _ => false
          }
        )
        checkAnswer(finalPlan, expected)
      }
    }
  }

  test("SPARK-52686: Union should be resolved only if there are no duplicates") {
    // Different implementations of `WidenSetOperationTypes` cause an additional Project with ANSI
    // off.
    val expectedResult = if (conf.ansiEnabled) { 7 } else { 8 }
    withTable("t1", "t2", "t3") {
      sql("CREATE TABLE t1 (col1 STRING, col2 STRING, col3 STRING)")
      sql("CREATE TABLE t2 (col1 STRING, col2 DOUBLE, col3 STRING)")
      sql("CREATE TABLE t3 (col1 STRING, col2 DOUBLE, a STRING, col3 STRING)")

      for (confValue <- Seq(false, true)) {
        withSQLConf(
          SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> confValue.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> confValue.toString,
          SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0"
        ) {
          val analyzedPlan = sql(
            """SELECT
              |    *
              |FROM (
              |    SELECT col1, col2, NULL AS a, col1 FROM t1
              |    UNION
              |    SELECT col1, col2, NULL AS a, col3 FROM t2
              |    UNION
              |    SELECT * FROM t3
              |)""".stripMargin
          ).queryExecution.analyzed

          val projectCount = analyzedPlan.collect {
            case project: Project => project
          }.size

          // When UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED is disabled, we resolve
          // outer Union before deduplicating ExprIds in inner union. Because of this we get an
          // additional unnecessary Project (see SPARK-52686).
          if (confValue) {
            assert(projectCount == expectedResult)
          } else {
            assert(projectCount == expectedResult + 1)
          }
        }
      }
    }
  }

  Seq(true, false).foreach { codegenEnabled =>
    test(s"SPARK-52060: one row relation with codegen enabled - $codegenEnabled") {
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegenEnabled.toString) {
        val df = spark.sql("select 'test' stringCol")
        checkAnswer(df, Row("test"))
        val plan = df.queryExecution.executedPlan
        val oneRowRelationExists = plan.find(_.isInstanceOf[OneRowRelationExec]).isDefined
        assert(oneRowRelationExists)
      }
    }
  }

  test("SPARK-53094: Fix cube-related data quality problem") {
    val df = sql(
      """SELECT product, region, sum(amount) AS s
        |FROM VALUES
        |  ('a', 'east', 100),
        |  ('b', 'east', 200),
        |  ('a', 'west', 150),
        |  ('b', 'west', 250),
        |  ('a', 'east', 120) AS t(product, region, amount)
        |GROUP BY product, region WITH CUBE
        |HAVING count(product) > 2
        |ORDER BY s DESC""".stripMargin)

    checkAnswer(df, Seq(Row(null, null, 820), Row(null, "east", 420), Row("a", null, 370)))
  }

  test("SPARK-53308: Don't remove aliases in RemoveRedundantAliases that would cause duplicates") {
    val df = sql("SELECT col1 FROM values(1) WHERE 1 IN (SELECT col1 UNION SELECT col1);")

    checkAnswer(df, Row(1))
  }

  // Same-name aliases of each `Union` branch in the optimized plan. These are the aliases the
  // rule keeps to keep a branch's output distinct.
  private def unionBranchAliasNames(plan: LogicalPlan): Seq[Seq[String]] = {
    val union = plan.collectFirst { case u: Union => u }.get
    union.children.map { branch =>
      branch.collect { case p: Project => p.projectList }.flatten.collect {
        case Alias(attr: Attribute, name) if attr.name == name => name
      }
    }
  }

  test("SPARK-62383: identical Union branches that re-alias an output keep their exchange") {
    // Both branches re-alias an output, so both are protected and already share the exchange;
    // this guards that behavior, not a fix-specific regression.
    val repartitioned = "SELECT /*+ REPARTITION(4) */ id AS id FROM range(0, 100)"
    val query =
      s"""SELECT id, id AS id2 FROM ($repartitioned)
         |UNION ALL
         |SELECT id, id AS id2 FROM ($repartitioned)
         |""".stripMargin
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      val df = sql(query)
      checkAnswer(df, (0L until 100L).flatMap(i => Seq(Row(i, i), Row(i, i))))
      // Both branches keep the same-name `id AS id` below their REPARTITION.
      assert(unionBranchAliasNames(df.queryExecution.optimizedPlan) ==
        Seq(Seq("id"), Seq("id")), df.queryExecution.optimizedPlan)
      val plan = df.queryExecution.executedPlan
      assert(plan.collect {
        case s: ShuffleExchangeExec => s
      }.size == 1, plan)
      assert(plan.collect {
        case r: ReusedExchangeExec => r
      }.size == 1, plan)
    }
  }

  test("SPARK-62383: an alias-free first Union branch does not change the later branches") {
    val repartitioned = "SELECT /*+ REPARTITION(4) */ id AS id FROM range(0, 100)"
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      // The first branch has no alias, so the two later branches must both be handled as
      // non-first and stay identical. Protecting the first branch that happens to carry an alias
      // splits them and loses the exchange reuse.
      val triple = sql(
        s"""SELECT id FROM range(0, 5)
           |UNION ALL
           |SELECT id FROM ($repartitioned)
           |UNION ALL
           |SELECT id FROM ($repartitioned)
           |""".stripMargin)
      checkAnswer(triple,
        (0L until 100L).flatMap(i => Seq(Row(i), Row(i))) ++ (0L until 5L).map(Row(_)))
      // Both later branches strip their copy of `id AS id`, so they stay identical.
      assert(unionBranchAliasNames(triple.queryExecution.optimizedPlan) ==
        Seq(Seq(), Seq(), Seq()), triple.queryExecution.optimizedPlan)
      val plan = triple.queryExecution.executedPlan
      assert(plan.collect {
        case s: ShuffleExchangeExec => s
      }.size == 1, plan)
      assert(plan.collect {
        case r: ReusedExchangeExec => r
      }.size == 1, plan)
    }
  }

  test("SPARK-62383: RemoveRedundantAliases keeps Union valid with barriers and double aliases") {
    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      checkAnswer(
        sql(
          """SELECT 1L AS x, 2L AS id, 3L AS id
            |UNION ALL
            |(SELECT /*+ REPARTITION(2) */ 0L AS x, id, id AS id FROM range(10, 12))
            |""".stripMargin),
        Seq(Row(1L, 2L, 3L), Row(0L, 10L, 10L), Row(0L, 11L, 11L)))
      checkAnswer(
        sql(
          """SELECT 1L AS x, 2L AS id, 3L AS id
            |UNION ALL
            |(SELECT 0L AS x, id, id AS id FROM range(10, 12) ORDER BY id)
            |""".stripMargin),
        Seq(Row(1L, 2L, 3L), Row(0L, 10L, 10L), Row(0L, 11L, 11L)))
      checkAnswer(
        sql(
          """SELECT 1L AS id, 2L AS id
            |UNION ALL
            |SELECT id AS id, id AS id FROM range(10, 12)
            |""".stripMargin),
        Seq(Row(1L, 2L), Row(10L, 10L), Row(11L, 11L)))
      checkAnswer(
        sql(
          """SELECT *, x + 1L AS x1 FROM (
            |  (SELECT /*+ REPARTITION(2) */ 1L AS x, id, id AS id FROM range(1, 2))
            |  UNION ALL
            |  (SELECT 0L AS x, id, id AS id FROM range(10, 12) ORDER BY id)
            |)
            |""".stripMargin),
        Seq(Row(1L, 1L, 1L, 2L), Row(0L, 10L, 10L, 1L), Row(0L, 11L, 11L, 1L)))
    }
  }

  test("SPARK-62383: a plain Union branch after a re-aliasing first branch keeps the exchange") {
    val repartitioned = "SELECT /*+ REPARTITION(4) */ id AS id FROM range(0, 100)"
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      // The first branch re-aliases an output, so it does not consume the first-branch handling.
      // The second branch gets it and keeps `id AS id` below its REPARTITION, so the two
      // exchanges still match and the second branch reuses the first one.
      Seq(
        s"""SELECT id, id AS id2 FROM ($repartitioned)
           |UNION ALL
           |SELECT id, id + 1 AS id2 FROM ($repartitioned)
           |""".stripMargin ->
          (0L until 100L).flatMap(i => Seq(Row(i, i), Row(i, i + 1))),
        s"""SELECT id, id + 1 AS id2 FROM ($repartitioned)
           |UNION ALL
           |SELECT id, id AS id2 FROM ($repartitioned)
           |""".stripMargin ->
          (0L until 100L).flatMap(i => Seq(Row(i, i + 1), Row(i, i)))
      ).foreach { case (query, expected) =>
        val df = sql(query)
        checkAnswer(df, expected)
        // Both branches keep the same-name `id AS id` below their REPARTITION.
        assert(unionBranchAliasNames(df.queryExecution.optimizedPlan) ==
          Seq(Seq("id"), Seq("id")), df.queryExecution.optimizedPlan)
        val plan = df.queryExecution.executedPlan
        assert(plan.collect {
          case s: ShuffleExchangeExec => s
        }.size == 1, plan)
        assert(plan.collect {
          case r: ReusedExchangeExec => r
        }.size == 1, plan)
      }
    }
  }

  test("SPARK-62383: a protected Union branch keeps its inner aliases") {
    val s = "SELECT /*+ REPARTITION(4) */ id AS id, id % 3 AS v FROM range(0, 100)"
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
      SQLConf.REMOVE_REDUNDANT_SORTS_ENABLED.key -> "true") {
      // The second branch re-aliases `k`, so it is protected. It keeps the inner `id AS id` of
      // its copy of `s` and still matches the first branch's copy, which the first-branch
      // handling keeps.
      val df = sql(
        s"""SELECT id, id + 1 AS id2 FROM ($s)
           |UNION ALL
           |SELECT k, k AS k2 FROM (SELECT id % 10 AS k FROM ($s))
           |""".stripMargin)
      checkAnswer(df, (0L until 100L).flatMap(i => Seq(Row(i, i + 1), Row(i % 10, i % 10))))
      // Both branches keep `id AS id` in their copy of `s`.
      assert(unionBranchAliasNames(df.queryExecution.optimizedPlan) ==
        Seq(Seq("id"), Seq("id")), df.queryExecution.optimizedPlan)
      val plan = df.queryExecution.executedPlan
      assert(plan.collect {
        case s: ShuffleExchangeExec => s
      }.size == 1, plan)
      assert(plan.collect {
        case r: ReusedExchangeExec => r
      }.size == 1, plan)

      // No subtree is shared here. The protected branch keeps its aliases, so no shuffle or sort
      // is introduced.
      val ordered = sql(
        """SELECT c, c AS c2 FROM (
          |  SELECT id AS id, id + 1 AS c FROM (SELECT id FROM range(0, 6)) t5 ORDER BY id
          |) q
          |UNION ALL
          |SELECT id, id FROM range(0, 3)
          |""".stripMargin)
      checkAnswer(ordered,
        (0L until 6L).map(i => Row(i + 1, i + 1)) ++ (0L until 3L).map(i => Row(i, i)))
      // The protected branch keeps `id AS id`.
      assert(unionBranchAliasNames(ordered.queryExecution.optimizedPlan) ==
        Seq(Seq("id"), Seq("id")), ordered.queryExecution.optimizedPlan)
      val orderedPlan = ordered.queryExecution.executedPlan
      assert(orderedPlan.collect {
        case s: ShuffleExchangeExec => s
      }.isEmpty, orderedPlan)
      assert(orderedPlan.collect {
        case s: SortExec => s
      }.isEmpty, orderedPlan)

      // The other shared-subtree shape: both branches are protected.
      val bothProtected = sql(
        s"""SELECT id, id AS id2, v FROM ($s)
           |UNION ALL
           |SELECT v, v AS v2, id + 1 FROM ($s)
           |""".stripMargin)
      checkAnswer(bothProtected,
        (0L until 100L).flatMap(i => Seq(Row(i, i, i % 3), Row(i % 3, i % 3, i + 1))))
      assert(unionBranchAliasNames(bothProtected.queryExecution.optimizedPlan) ==
        Seq(Seq("id"), Seq("id")), bothProtected.queryExecution.optimizedPlan)
      val bothProtectedPlan = bothProtected.queryExecution.executedPlan
      assert(bothProtectedPlan.collect {
        case s: ShuffleExchangeExec => s
      }.size == 1, bothProtectedPlan)
      assert(bothProtectedPlan.collect {
        case r: ReusedExchangeExec => r
      }.size == 1, bothProtectedPlan)
    }
  }

  test("SPARK-62383: a nested Union under a protected branch keeps its exchange") {
    val repartitioned = "SELECT /*+ REPARTITION(4) */ id AS id FROM range(0, 100)"
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      val df = sql(
        s"""SELECT 1L AS id, 2L AS id2
           |UNION ALL
           |SELECT id, id AS id2 FROM (
           |  SELECT id FROM ($repartitioned)
           |  UNION ALL
           |  SELECT id FROM ($repartitioned)
           |) GROUP BY id
           |""".stripMargin)
      checkAnswer(df, Seq(Row(1L, 2L)) ++ (0L until 100L).map(i => Row(i, i)))
      // The outer branch re-aliases `id`, so it and the inner Union are protected; the inner
      // Union's two branches both keep `id AS id` and share one exchange.
      assert(unionBranchAliasNames(df.queryExecution.optimizedPlan) ==
        Seq(Seq(), Seq("id", "id")), df.queryExecution.optimizedPlan)
      val plan = df.queryExecution.executedPlan
      assert(plan.collect {
        case s: ShuffleExchangeExec => s
      }.size == 2, plan)
      assert(plan.collect {
        case r: ReusedExchangeExec => r
      }.size == 1, plan)
    }
  }

  test("SPARK-62383: identical colliding Union branches keep their exchange") {
    withTable("t62383") {
      sql("CREATE TABLE t62383 (id LONG, z LONG) USING parquet")
      sql("INSERT INTO t62383 VALUES (1L, 2L), (3L, 4L)")
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true",
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
        // Both branches repeat `id`, so the later one is redone with its whole output protected
        // and keeps every output alias, exactly like the first branch.
        val branch = "SELECT /*+ REPARTITION(2) */ 0L AS x, id, id AS id, z AS z FROM t62383"
        val df = sql(s"$branch UNION ALL $branch")
        checkAnswer(df, Seq(Row(0L, 1L, 1L, 2L), Row(0L, 3L, 3L, 4L),
          Row(0L, 1L, 1L, 2L), Row(0L, 3L, 3L, 4L)))
        // The later branch keeps both output aliases, exactly like the first branch.
        assert(unionBranchAliasNames(df.queryExecution.optimizedPlan) ==
          Seq(Seq("id", "z"), Seq("id", "z")), df.queryExecution.optimizedPlan)
        val plan = df.queryExecution.executedPlan
        assert(plan.collect {
          case s: ShuffleExchangeExec => s
        }.size == 1, plan)
        assert(plan.collect {
          case r: ReusedExchangeExec => r
        }.size == 1, plan)
      }
    }
  }

  test("SPARK-53734: Prefer table column over LCA when resolving array index") {
    val query = "SELECT 1 AS col1, col2[col1] FROM VALUES(0, ARRAY(1, 2));"
    withSQLConf(SQLConf.PREFER_COLUMN_OVER_LCA_IN_ARRAY_INDEX.key -> "true") {
      checkAnswer(sql(query), Row(1, 1))
    }

    withSQLConf(
      SQLConf.PREFER_COLUMN_OVER_LCA_IN_ARRAY_INDEX.key -> "false",
      // Single-pass analyzer doesn't support this legacy behavior.
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false"
    ) {
      checkAnswer(sql(query), Row(1, 2))
    }
  }

  gridTest("SPARK-55811: Catch NonFatal instead of UnresolvedException when calling " +
    "nodeWithOutputColumnsString")(Seq("TRACE", "DEBUG", "INFO", "WARN", "ERROR")) { level =>
    withSQLConf(SQLConf.PLAN_CHANGE_LOG_LEVEL.key -> level) {
      checkAnswer(sql("SELECT 1L UNION SELECT 1"), Row(1L))
    }
  }

  test("SPARK-56035: Introduce `AggregationValidator` for single-pass `Aggregate` validation") {
    withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0") {
      sql("SELECT col1 + rand() FROM VALUES(1) GROUP BY ALL")
      sql("SELECT col1 + rand() FROM VALUES(1) GROUP BY 1")
      sql("SELECT rand() FROM VALUES(1) GROUP BY ALL")
      sql("SELECT col1 - rand() FROM VALUES(1) GROUP BY ALL")
    }
  }

  test("SPARK-57353: CUBE with ORDER BY - single pass resolver (tentative fallback)") {
    // ORDER BY + grouping analytics throws ExplicitlyUnsupportedResolverFeature in pure
    // single-pass (SPARK-57346). In tentative mode, the HybridAnalyzer falls back to legacy.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true") {
      checkAnswer(
        sql(
          """SELECT a, SUM(b) as s FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
            |GROUP BY CUBE(a) ORDER BY s""".stripMargin),
        Row(1, 30) :: Row(2, 30) :: Row(null, 60) :: Nil)
    }
  }

  test("SPARK-57353: ROLLUP with HAVING - single pass resolver (tentative fallback)") {
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true") {
      checkAnswer(
        sql(
          """SELECT a, SUM(b) FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
            |GROUP BY ROLLUP(a) HAVING SUM(b) > 30""".stripMargin),
        Row(null, 60) :: Nil)
    }
  }

  test("SPARK-57353: GROUPING SETS with ORDER BY - single pass resolver (tentative fallback)") {
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true") {
      checkAnswer(
        sql(
          """SELECT a, b, SUM(b) as s FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
            |GROUP BY a, b GROUPING SETS ((a, b), (a)) ORDER BY s""".stripMargin),
        Row(1, 10, 10) :: Row(1, 20, 20) :: Row(1, null, 30) ::
          Row(2, 30, 30) :: Row(2, null, 30) :: Nil)
    }
  }

  test("SPARK-57353: CUBE with NULL grouping columns - single pass resolver (tentative fallback)") {
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true") {
      checkAnswer(
        sql(
          """SELECT a, SUM(b) as s FROM VALUES (1,10),(null,20),(2,30) AS t(a,b)
            |GROUP BY CUBE(a) ORDER BY s""".stripMargin),
        Row(1, 10) :: Row(null, 20) :: Row(2, 30) :: Row(null, 60) :: Nil)
    }
  }

  test("SPARK-57353: ROLLUP with HAVING filtering all rows - single pass resolver" +
      " (tentative fallback)") {
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true") {
      checkAnswer(
        sql(
          """SELECT a, SUM(b) FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
            |GROUP BY ROLLUP(a) HAVING SUM(b) > 100""".stripMargin),
        Nil)
    }
  }

  test("SPARK-57353: CUBE with multiple aggregates in ORDER BY - single pass resolver" +
      " (tentative fallback)") {
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true") {
      checkAnswer(
        sql(
          """SELECT a, SUM(b) as s, COUNT(b) as c
            |FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
            |GROUP BY CUBE(a) ORDER BY COUNT(b), SUM(b)""".stripMargin),
        Row(2, 30, 1) :: Row(1, 30, 2) :: Row(null, 60, 3) :: Nil)
    }
  }

  test("SPARK-57353: multi-column ROLLUP with HAVING - single pass resolver (tentative fallback" +
      ", SPARK-57346)") {
    // SPARK-57346: multi-column ROLLUP with HAVING previously produced wrong results (1 row
    // instead of 4) in pure single-pass. Now throws ExplicitlyUnsupportedResolverFeature so
    // tentative mode falls back to legacy for correct results.
    val query =
      """SELECT a, b, SUM(b) FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
        |GROUP BY ROLLUP(a, b) HAVING SUM(b) > 25""".stripMargin
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true") {
      val legacyResult = withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
        sql(query).collect().toSeq
      }
      checkAnswer(sql(query), legacyResult)
    }
  }

  test("SPARK-57353: missing-aggregation still detected after GROUPING SETS expansion") {
    // Confirms aggregate-expression validation still fires: column 'b' is not in GROUP BY
    // ROLLUP(a) and is not aggregated, so MISSING_AGGREGATION should be raised.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
      val ex = intercept[AnalysisException] {
        sql(
          """SELECT a, b, SUM(b) FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
            |GROUP BY ROLLUP(a) HAVING SUM(b) > 10""".stripMargin).collect()
      }
      assert(ex.getCondition === "MISSING_AGGREGATION")
    }
  }

  test("SPARK-57353: LCA with GROUPING SETS - single pass resolver") {
    // LCA + grouping analytics throws ExplicitlyUnsupportedResolverFeature in single-pass mode.
    // In tentative mode, the HybridAnalyzer catches it and falls back to legacy for correct
    // results.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true") {
      checkAnswer(
        sql(
          """SELECT a, SUM(b) as total, total + 1
            |FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
            |GROUP BY CUBE(a) ORDER BY total""".stripMargin),
        Row(1, 30, 31) :: Row(2, 30, 31) :: Row(null, 60, 61) :: Nil)
    }
  }

  test("SPARK-57353: legacy analyzer handles CUBE/ROLLUP/GROUPING SETS correctly") {
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      checkAnswer(
        sql(
          """SELECT a, SUM(b) as s FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
            |GROUP BY CUBE(a) ORDER BY s""".stripMargin),
        Row(1, 30) :: Row(2, 30) :: Row(null, 60) :: Nil)
      checkAnswer(
        sql(
          """SELECT a, SUM(b) FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
            |GROUP BY ROLLUP(a) HAVING SUM(b) > 30""".stripMargin),
        Row(null, 60) :: Nil)
    }
  }

  test("SPARK-57353: nested aggregate with GROUPING SETS is rejected") {
    // Confirms aggregate-expression validation (nested agg check) still fires with grouping sets.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
      val ex = intercept[AnalysisException] {
        sql(
          """SELECT a, SUM(COUNT(b)) FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
            |GROUP BY CUBE(a)""".stripMargin).collect()
      }
      assert(ex.getCondition === "NESTED_AGGREGATE_FUNCTION")
    }
  }

  test("SPARK-57353: GROUPING SETS with empty grouping list - all rows") {
    // GROUPING SETS (()) produces a single grand-total row.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
      QueryTest.checkAnswer(
        sql(
          """SELECT SUM(b) as s FROM VALUES (1,10),(1,20),(2,30) AS t(a,b)
            |GROUP BY a GROUPING SETS (())""".stripMargin),
        Row(60) :: Nil,
        checkToRDD = false)
    }
  }

  test("SPARK-59019: BETWEEN succeeds when RewriteWithExpression is in excludedRules") {
    // RewriteWithExpression is non-excludable, so adding it to excludedRules has no effect.
    // Before the fix, this threw INTERNAL_ERROR because With nodes reached codegen.
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
      RewriteWithExpression.ruleName) {
      checkAnswer(
        sql("SELECT x BETWEEN 1 AND 2 AS in_range FROM (VALUES (1)) AS t(x)"),
        Row(true))
      checkAnswer(
        sql("SELECT x BETWEEN 1 AND 2 AS in_range FROM (VALUES (3)) AS t(x)"),
        Row(false))
    }
  }

  test("SPARK-59044: OFFSET 0 succeeds when EliminateOffsets is in excludedRules") {
    // EliminateOffsets normally removes an OFFSET 0 (a no-op) before physical planning. When the
    // rule is excluded the Offset node survives; before the fix this failed the assertion in
    // CollectLimitExec/GlobalLimitExec during physical planning.
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> EliminateOffsets.ruleName) {
      // Collected to the driver -> SpecialLimits -> CollectLimitExec path.
      checkAnswer(sql("SELECT 1 AS x OFFSET 0"), Row(1))
      // Non-terminal OFFSET 0 -> BasicOperators -> GlobalLimitExec path.
      checkAnswer(
        sql("SELECT * FROM (SELECT id FROM range(3) OFFSET 0) ORDER BY id"),
        Seq(Row(0), Row(1), Row(2)))
    }
  }

  // Runs a REPEATABLE sample over ORDER BY twice, and once as a CTE read twice in one query.
  private def repeatableSampleOverOrderBy(): (Set[Long], Set[Long], Long) = {
    var result: (Set[Long], Set[Long], Long) = null
    withTable("t") {
      spark.range(0, 20000, 1, 4).selectExpr("id AS k", "concat('v', id) AS v")
        .write.format("parquet").saveAsTable("t")
      withSQLConf(
          SQLConf.SHUFFLE_PARTITIONS.key -> "4",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
          SQLConf.RANGE_EXCHANGE_SAMPLE_SIZE_PER_PARTITION.key -> "100") {
        val sampled = "(SELECT * FROM (SELECT * FROM t ORDER BY k) " +
          "TABLESAMPLE (10 PERCENT) REPEATABLE (42))"
        def run(): Set[Long] = sql(s"SELECT k FROM $sampled").collect().map(_.getLong(0)).toSet
        val leftover = sql(s"WITH s AS $sampled SELECT count(*) FROM " +
          "(SELECT k FROM s EXCEPT SELECT k FROM s WHERE v IS NOT NULL)").head().getLong(0)
        result = (run(), run(), leftover)
      }
    }
    result
  }

  test("SPARK-61561: TABLESAMPLE REPEATABLE over ORDER BY returns the same rows " +
      "on every execution") {
    val (first, second, leftover) = repeatableSampleOverOrderBy()
    assert(first.size > 1000 && first.size < 3000)
    assert(first === second && leftover === 0L)
  }

  test("SPARK-61561: with the legacy RDD-id seed on, TABLESAMPLE REPEATABLE over ORDER BY " +
      "can return different rows across executions") {
    withSparkContextConf(LEGACY_RANGE_PARTITIONER_RDD_ID_SEED.key -> "true") {
      val (first, second, leftover) = repeatableSampleOverOrderBy()
      assert(first !== second)
      assert(leftover > 0L)
    }
  }

  test("SPARK-62092: a limit pushed into an outer join keeps the top rows of ORDER BY LIMIT") {
    // sorted_t has four files of 250 values each, in descending order, so no file starts with 0
    // to 4. A local limit in place of LIMIT 5 would keep the first rows of each file.
    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTable("sorted_t", "join_r") {
        sql("CREATE TABLE sorted_t USING parquet AS SELECT id AS a FROM range(999, -1, -1, 4)")
        sql("CREATE TABLE join_r USING parquet AS SELECT id AS b FROM range(0, 1000, 1, 4)")
        val top5 = "(SELECT a FROM sorted_t ORDER BY a LIMIT 5)"
        Seq(
          s"SELECT l.a FROM $top5 l LEFT JOIN join_r r ON l.a = r.b LIMIT 3",
          s"SELECT l.a FROM join_r r RIGHT JOIN $top5 l ON l.a = r.b LIMIT 3").foreach { query =>
          val rows = sql(query).collect().map(_.getLong(0))
          assert(rows.length == 3 && rows.forall(_ < 5), rows.mkString(", "))
        }
      }
    }
  }

  test("SPARK-62678: row value ordering comparisons keep fields lazy and read each once") {
    withSQLConf(SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
      // A field stays under the AND or OR operand that guards it.
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        withTable("row_value_t") {
          sql("CREATE TABLE row_value_t USING parquet AS SELECT * FROM VALUES (0), (1) AS t(x)")
          Seq("10 / x", "10 / x + rand()").foreach { field =>
            checkAnswer(
              sql(s"SELECT x = 0 OR ($field, 1) < (100, 2) FROM row_value_t"),
              Seq(Row(true), Row(true)))
            checkAnswer(
              sql(s"SELECT x FROM row_value_t WHERE x <> 0 AND ($field, 1) >= (10, 1)"),
              Seq(Row(1)))
          }
        }
      }

      // A nondeterministic leading field is read once per row, also in a lambda. next_call()
      // returns how many times the task called it before, so one read per row gives each row its
      // id and each element its value, and the comparison holds for all of them; a second read
      // would return a larger value and make it false.
      assert(sql("SELECT (rand(), id) < (0.5D, 3L) FROM range(1)").queryExecution.optimizedPlan
        .flatMap(_.expressions.flatMap(_.collect { case r: Rand => r })).length == 1)
      withUserDefinedFunction("next_call" -> true) {
        val calls = new AtomicLong()
        spark.udf.register("next_call", udf(() => calls.getAndIncrement()).asNondeterministic())
        Seq(
          "SELECT count(*) FROM range(0, 1000, 1, 1) WHERE (next_call(), 0) < (id, 1)",
          "SELECT size(filter(sequence(0L, 999L), x -> (next_call(), 0) < (x, 1))) " +
            "FROM range(0, 1, 1, 1)").foreach { query =>
          val df = sql(query)
          // The plan holds one next_call(), so the comparison reads it through one definition.
          assert(df.queryExecution.optimizedPlan.flatMap(
            _.expressions.flatMap(_.collect { case u: ScalaUDF => u })).length == 1, query)
          checkAnswer(df, Row(1000))
        }
        // Also in the right row, at a leading position after the first, in the last position
        // and in `=` and `<>`, which read every nondeterministic field through the definition too.
        Seq(
          "SELECT count(*) FROM range(0, 1000, 1, 1) WHERE (id, 1) > (next_call(), 0)",
          "SELECT count(*) FROM range(0, 1000, 1, 1) WHERE (0, next_call(), 0) < (0, id, 1)",
          "SELECT count(*) FROM range(0, 1000, 1, 1) WHERE (0, next_call()) <= (0, id)",
          "SELECT count(*) FROM range(0, 1000, 1, 1) WHERE (next_call(), 0) = (id, 0)",
          "SELECT count(*) FROM range(0, 1000, 1, 1) WHERE NOT ((0, next_call()) <> (0, id))"
        ).foreach { query =>
          val df = sql(query)
          assert(df.queryExecution.optimizedPlan.flatMap(
            _.expressions.flatMap(_.collect { case u: ScalaUDF => u })).length == 1, query)
          checkAnswer(df, Row(1000))
        }
      }
      // A nondeterministic last field: (0, v) <= (0, true) holds for any boolean v.
      checkAnswer(
        sql("SELECT count(*) FROM range(1000) WHERE (0, rand() > 0.5) <= (0, true)"),
        Row(1000))
      // The comparison is generated with its operator, so the filter stays in whole-stage codegen.
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
        val plan = sql("SELECT id FROM range(10) WHERE (rand(0), id) < (0.5D, 3L)")
          .queryExecution.executedPlan
        assert(plan.exists(_.isInstanceOf[FilterExec]), plan)
        assert(plan.exists {
          case stage: WholeStageCodegenExec => stage.child.exists(_.isInstanceOf[FilterExec])
          case _ => false
        }, plan)
      }
      // In = only the pair of a nondeterministic field is read through a definition, so the
      // equalities of the other pairs still prune partitions and are pushed to the scan.
      withTable("row_value_parts") {
        sql("CREATE TABLE row_value_parts (a INT, p INT) USING parquet PARTITIONED BY (p)")
        sql("INSERT INTO row_value_parts VALUES (1, 1), (2, 1), (1, 2)")
        val df = sql("SELECT a FROM row_value_parts WHERE (p, a, rand(0) < 2) = (1, 1, true)")
        checkAnswer(df, Row(1))
        val scans = collect(df.queryExecution.executedPlan) { case s: FileSourceScanExec => s }
        assert(scans.nonEmpty && scans.forall { scan =>
          scan.partitionFilters.exists(_.references.exists(_.name == "p")) &&
            scan.dataFilters.exists(_.references.exists(_.name == "a"))
        }, df.queryExecution.executedPlan)
      }
      // It is still compared field by field: the equal first fields leave a NULL field to decide.
      checkAnswer(
        sql("SELECT (rand() * 0, 1) < (0, CAST(NULL AS INT)), (rand() * 0, 1) < (1, NULL)"),
        Row(null, true))
      // Coercion may fold a comparison of its fields, here INT < DECIMAL(21, 0) into true.
      checkAnswer(
        sql("SELECT (rand(), 1) < (1D, 100000000000000000000), " +
          "(rand() * 0, 1) >= (0D, 100000000000000000000)"),
        Row(true, false))

      // Aggregates, window functions and scalar subqueries as leading fields.
      checkAnswer(
        sql("SELECT (max(id), 1) < (2, 1), (rank() OVER (ORDER BY max(id)), 0) >= (1, 0) " +
          "FROM range(3) GROUP BY id % 2"),
        Seq(Row(false, true), Row(true, true)))
      checkAnswer(
        sql("SELECT id FROM range(5) WHERE ((SELECT 1), id) <= (1, 2)"),
        Seq(Row(0), Row(1), Row(2)))
    }
  }

  test("SPARK-62678: row value comparisons of mixed types resolve in both analyzers") {
    Seq("false", "true").foreach { singlePass =>
      // With the tentative mode off, the `false` leg resolves with the fixed-point Analyzer.
      withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
        // The single-pass analyzer cannot analyze the plan that `checkToRDD` deserializes.
        QueryTest.checkAnswer(
          sql("SELECT (1, 2) < (1L, 3L), (1, 2) >= (1L, 3L), " +
            "(1, CAST(NULL AS INT)) <= (1L, 3L), (1, 2.5D) > (1L, 2), " +
            "(CAST(1 AS SMALLINT), 2) = (1L, 2L)"),
          Row(true, false, null, true, true) :: Nil,
          checkToRDD = false)
        QueryTest.checkAnswer(
          sql("SELECT (rand() * 0, 1) < (0L, 2L), (rand() * 0, 1) > (0L, CAST(NULL AS BIGINT))"),
          Row(true, null) :: Nil,
          checkToRDD = false)
        // Coercion folds an INT against a decimal beyond the BIGINT range; a NULL field still
        // leaves the comparison unknown, in a leading and in the final position.
        QueryTest.checkAnswer(
          sql("SELECT (CAST(NULL AS INT), 0) < (100000000000000000000, 0), " +
            "(0, CAST(NULL AS INT)) >= (0, -100000000000000000000), " +
            "(1, CAST(NULL AS INT)) < (100000000000000000000, 0)"),
          Row(null, null, true) :: Nil,
          checkToRDD = false)
        // An integral field and a fractional decimal literal are never equal, as the orderings
        // find, and a nondeterministic leading field keeps the literal visible to coercion.
        QueryTest.checkAnswer(
          sql("SELECT (id, 0) = (1E-30BD, 0), (id, 0) < (1E-30BD, 0), " +
            "(CAST(NULL AS BIGINT), 0) = (1E-30BD, 0), (rand(0) * 0, id) < (0D, 1E-30BD) " +
            "FROM range(1)"),
          Row(false, true, null, true) :: Nil,
          checkToRDD = false)
        // A foldable field beside a nondeterministic leading field still takes the query's start
        // time.
        QueryTest.checkAnswer(
          sql("SELECT (rand(0) * 0, current_timestamp()) > (0D, start_ts), " +
            "(rand(0) * 0, current_timestamp()) <= (0D, start_ts) " +
            "FROM (SELECT current_timestamp() AS start_ts) AS v"),
          Row(false, true) :: Nil,
          checkToRDD = false)
        withSQLConf(
            SQLConf.ANSI_ENABLED.key -> "false",
            SQLConf.LEGACY_CAST_DATETIME_TO_STRING.key -> "true") {
          // `=` would compare these as timestamps and `<` compares them as strings; a leading
          // pair counts as equal only when neither `<` nor `>` holds, so '2024-01-02' is less.
          QueryTest.checkAnswer(
            sql("SELECT ('2024-01-02', 1) < (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0), " +
              "('2024-01-02', 1) >= (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0), " +
              "(IF(rand() < 2, '2024-01-02', ''), 1) < (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0)"),
            Row(true, false, true) :: Nil,
            checkToRDD = false)
          // = and <> coerce the pair as the orderings do, so they agree with them.
          QueryTest.checkAnswer(
            sql("SELECT ('2024-01-02', 0) = (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0), " +
              "('2024-01-02', 0) <> (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0), " +
              "('2024-01-02', 0) < (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0)"),
            Row(false, true, true) :: Nil,
            checkToRDD = false)
          // So is a nanosecond TIMESTAMP_LTZ, which a scalar = compares as a timestamp too.
          withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
            QueryTest.checkAnswer(
              sql("SELECT ('2024-01-02', 0) = (CAST('2024-01-02' AS TIMESTAMP_LTZ(9)), 0), " +
                "('2024-01-02', 0) <> (CAST('2024-01-02' AS TIMESTAMP_LTZ(9)), 0), " +
                "('2024-01-02', 0) < (CAST('2024-01-02' AS TIMESTAMP_LTZ(9)), 0)"),
              Row(false, true, true) :: Nil,
              checkToRDD = false)
          }
        }
        // With ANSI on the legacy setting does not apply, and every comparison of the pair,
        // = included, compares it as timestamps.
        withSQLConf(
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.LEGACY_CAST_DATETIME_TO_STRING.key -> "true") {
          QueryTest.checkAnswer(
            sql("SELECT ('2024-01-02', 0) = (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0), " +
              "('2024-01-02', 0) <> (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0), " +
              "('2024-01-02', 0) < (CAST('2024-01-02' AS TIMESTAMP_LTZ), 0)"),
            Row(true, false, false) :: Nil,
            checkToRDD = false)
        }
        // A nondeterministic DECIMAL(38, 6) field is compared exactly with a DECIMAL(38, 3) field
        // in every position and in =, where their common type would round 1.0005 to 1.001, so
        // exactly one of <, = and > holds.
        val d = "IF(rand(0) < 2, d0, d0)"
        QueryTest.checkAnswer(
          sql(s"SELECT ($d, 0) = (x, 0), ($d, 0) <> (x, 0), ($d, 0) < (x, 0), " +
            s"($d, 0) >= (x, 0), (0, $d) < (0, x), (0, $d) >= (0, x) " +
            "FROM VALUES (CAST(1.0005 AS DECIMAL(38, 6)), CAST(1.001 AS DECIMAL(38, 3))) " +
            "AS v(d0, x)"),
          Row(false, true, true, false, true, false) :: Nil,
          checkToRDD = false)
      }
    }
  }

  test("SPARK-62678: a type mismatch error names the input read through a With") {
    // The ordering reads its nondeterministic leading field, and BETWEEN its input, through a
    // reference of a `With`; the error shows the expression the reference stands for, also when
    // the fixed-point Analyzer resolves it in HAVING, where its columns are resolved through
    // `TempResolvedColumn`.
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
      val having = "SELECT max(id) FROM range(3) GROUP BY id HAVING"
      Seq(
        ("SELECT (rand(), 1) < (DATE'2024-01-01', 2)", "(rand() < DATE '2024-01-01')", "DOUBLE"),
        ("SELECT rand() BETWEEN DATE'2024-01-01' AND DATE'2024-02-01'",
          "(rand() >= DATE '2024-01-01')", "DOUBLE"),
        (s"$having (max(id) + rand(), 1) < (DATE'2024-01-01', 2)",
          "((max(id) + rand()) < DATE '2024-01-01')", "DOUBLE"),
        (s"$having max(id) BETWEEN DATE'2024-01-01' AND DATE'2024-02-01'",
          "(max(id) >= DATE '2024-01-01')", "BIGINT")
      ).foreach { case (query, sqlExpr, leftType) =>
        val e = intercept[AnalysisException](sql(query))
        assert(e.getCondition == "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES", query)
        assert(e.messageParameters == Map(
          "sqlExpr" -> s""""$sqlExpr"""", "left" -> s""""$leftType"""", "right" -> "\"DATE\""),
          query)
      }
    }
  }

  test("SPARK-62678: an error on a pair of a grouped row reports the comparison as written") {
    // A comparison of a row that the aggregate groups by is built again over the grouping, in the
    // SELECT list, HAVING and ORDER BY. An error on one of its pairs still names the field as
    // written and points at the comparison, as it does outside an aggregate.
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
      withTempView("row_value_groups") {
        sql("CREATE TEMPORARY VIEW row_value_groups AS " +
          "SELECT * FROM VALUES (1, 2), (1, CAST(NULL AS INT)) AS t(a, b)")
        def context(query: String, fragment: String): ExpectedContext = {
          val start = query.indexOf(fragment)
          assert(start >= 0, query)
          ExpectedContext(fragment, start, start + fragment.length - 1)
        }
        val lt = "(a, b) < (1, DATE'2024-01-01')"
        val eq = "(a, b) = (1, DATE'2024-01-01')"
        val from = "FROM row_value_groups GROUP BY"
        Seq(
          (s"SELECT $lt, count(*) $from (a, b)", lt, "<"),
          (s"SELECT count(*) $from (a, b) HAVING $lt", lt, "<"),
          (s"SELECT count(*) $from (a, b) ORDER BY $lt", lt, "<"),
          (s"SELECT $eq, count(*) $from (a, b)", eq, "="),
          (s"SELECT count(*) $from (a, b) HAVING $eq", eq, "="),
          (s"SELECT count(*) $from (a, b) ORDER BY $eq", eq, "="),
          (s"SELECT $lt, count(*) $from (a, b) WITH ROLLUP", lt, "<"),
          (s"SELECT count(*) $from (a, b) WITH ROLLUP HAVING $lt", lt, "<"),
          (s"SELECT $eq, count(*) $from (a, b) WITH CUBE", eq, "="),
          (s"SELECT $lt, count(*) $from GROUPING SETS (((a, b)))", lt, "<")
        ).foreach { case (query, comparison, symbol) =>
          checkError(
            exception = intercept[AnalysisException](sql(query)),
            condition = "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
            parameters = Map(
              "sqlExpr" -> s""""(b $symbol DATE '2024-01-01')"""",
              "left" -> "\"INT\"",
              "right" -> "\"DATE\""),
            context = context(query, comparison))
        }
        // A runtime error of a pair, here the cast of 'x' to the type both fields compare as.
        val castFailure = "(a, b) < (1, 'x')"
        val query = s"SELECT $castFailure, count(*) $from (a, b)"
        checkError(
          exception = intercept[SparkNumberFormatException](sql(query).collect()),
          condition = "CAST_INVALID_INPUT",
          parameters = Map(
            "expression" -> "'x'",
            "sourceType" -> "\"STRING\"",
            "targetType" -> "\"BIGINT\"",
            "ansiConfig" -> "\"spark.sql.ansi.enabled\""),
          context = context(query, castFailure))
      }
    }
  }

  /**
   * `query`, after checking that each of its `comparisons` row value comparisons reads its rand()
   * through one definition, so that it takes the read-once path.
   */
  private def rowValuesReadOnce(query: String, comparisons: Int): DataFrame = {
    val df = sql(query)
    val plan = df.queryExecution.optimizedPlan
    assert(plan.flatMap(_.expressions.flatMap(_.collect { case r: Rand => r })).length ==
      comparisons, plan)
    df
  }

  test("SPARK-62678: a CHAR field beside a nondeterministic leading field is padded") {
    // 'a  ' equals 'a', as in a scalar comparison, so the NULL field after it decides.
    withSQLConf(
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
      withTable("row_value_char") {
        sql("CREATE TABLE row_value_char (c CHAR(3), b INT) USING parquet")
        sql("INSERT INTO row_value_char VALUES ('a', NULL)")
        checkAnswer(
          rowValuesReadOnce("SELECT c > 'a', (rand() * 0, c) > (0, 'a'), " +
            "(rand() * 0, c, b) < (0, 'a', 5) FROM row_value_char", comparisons = 2),
          Row(false, false, null))
        // The pair is padded as a comparison of the field alone is, which a struct comparison is
        // not, as the migration guide says.
        val equal = "SELECT (c, 1) = ('a', 1) FROM row_value_char"
        checkAnswer(sql(equal), Row(true))
        withSQLConf(SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "true") {
          checkAnswer(sql(equal), Row(false))
        }
        // Also when an aggregate groups by the row and the field is read from it, and when the
        // grouped row holds the constant, which ROLLUP, CUBE and GROUPING SETS read from it too.
        checkAnswer(
          sql("SELECT (c, 1) = ('a', 1), ('a', 1) = (c, 1) FROM row_value_char GROUP BY (c, 1)"),
          Row(true, true))
        checkAnswer(
          sql("SELECT ('a', 1) = (c, 1), ('a', 1) <> (c, 1), count(*) FROM row_value_char " +
            "GROUP BY ('a', 1), c"),
          Row(true, false, 1))
        checkAnswer(
          sql("SELECT ('a', 1) = (c, 1), count(*) FROM row_value_char " +
            "GROUP BY GROUPING SETS ((('a', 1), c))"),
          Row(true, 1))
        // And when HAVING or ORDER BY reads the field, which they resolve through the grouping.
        checkAnswer(
          sql("SELECT count(*) FROM row_value_char GROUP BY (c, 1) HAVING (c, 1) = ('a', 1)"),
          Row(1))
        sql("INSERT INTO row_value_char VALUES ('a', 1), ('b', 1)")
        checkAnswer(
          sql("SELECT count(*) FROM row_value_char GROUP BY (c, 1) " +
            "ORDER BY (c, 1) = ('a', 1) DESC, count(*) ASC"),
          Seq(Row(2), Row(1)))
      }
    }
  }

  test("SPARK-62678: a special datetime string beside a nondeterministic leading field") {
    // 'today' means the current date, as in a scalar comparison, with ANSI off and on.
    Seq("false", "true").foreach { ansi =>
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
        checkAnswer(
          rowValuesReadOnce("SELECT (rand(0) * 0, current_date()) <= (0D, 'today'), " +
            "(rand(0) * 0, current_date()) > (0D, 'today')", comparisons = 2),
          Row(true, false))
        // Also as a constant field of a row that an aggregate groups by.
        checkAnswer(
          sql("SELECT (id, 'today') = (id, current_date()), count(*) FROM range(2) " +
            "GROUP BY (id, 'today'), id"),
          Seq(Row(true, 1), Row(true, 1)))
      }
    }
  }

  test("SPARK-62678: an ASOF JOIN match condition keeps struct semantics for row values") {
    withSQLConf(
        SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true",
        SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
      // (NULL, NULL) IS NULL is false as a struct, so the left row keeps k = 0 and has no
      // match; the ON clause still tests every field, so (NULL, NULL) IS NULL there is true.
      val query = "SELECT l.id, r.id FROM " +
        "VALUES (1, CAST(NULL AS INT), CAST(NULL AS INT), 0) AS l(id, a, b, k) " +
        "LEFT ASOF JOIN VALUES (10, 1) AS r(id, k) " +
        "MATCH_CONDITION (IF((l.a, l.b) IS NULL, l.k + 2, l.k) >= r.k) "
      checkAnswer(sql(query), Row(1, null))
      checkAnswer(sql(query + "ON (l.a, l.b) IS NULL"), Row(1, null))
      checkAnswer(
        sql("SELECT l.id, r.id FROM " +
          "VALUES (1, CAST(NULL AS INT), CAST(NULL AS INT), 2) AS l(id, a, b, k) " +
          "LEFT ASOF JOIN VALUES (10, 1) AS r(id, k) " +
          "MATCH_CONDITION (l.k >= r.k) ON (l.a, l.b) IS NULL"),
        Row(1, 10))
    }
  }

  test("SPARK-62678: STRUCT values and the Column API keep struct comparisons") {
    import org.apache.spark.sql.functions.{lit, struct}
    val df = Seq[(Int, Integer, Integer)]((1, 1, null), (2, 1, 2), (3, null, 1), (4, 2, 0))
      .toDF("id", "w", "b")
    val s = struct($"w", $"b")
    val nullField = lit(null).cast("int")
    val columns = df.select($"id",
      s === struct(lit(1), lit(2)), s =!= struct(lit(1), lit(2)),
      s < struct(lit(1), lit(3)), s >= struct(lit(1), lit(3)),
      s === struct(lit(1), nullField), s.isNull, s.isNotNull)
    val structColumn = df.select($"id", s.as("s"))
    val expected = Seq(
      Row(1, false, true, true, false, true, false, true),
      Row(2, true, false, true, false, false, false, true),
      Row(3, false, true, true, false, false, false, true),
      Row(4, false, true, false, true, false, false, true))
    Seq("false", "true").foreach { legacy =>
      withSQLConf(SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> legacy) {
        checkAnswer(columns, expected)
        checkAnswer(
          structColumn.selectExpr("id",
            "s = named_struct('w', 1, 'b', 2)", "s <> named_struct('w', 1, 'b', 2)",
            "s < named_struct('w', 1, 'b', 3)", "s >= named_struct('w', 1, 'b', 3)",
            "s = named_struct('w', 1, 'b', CAST(NULL AS INT))", "s IS NULL", "s IS NOT NULL"),
          expected)
      }
    }
  }

  test("SPARK-62678: an aggregate that groups by a row value compares it field by field") {
    // The tentative single-pass resolver leaves these queries to the fixed-point Analyzer.
    Seq("true", "false").foreach { tentative =>
      withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> tentative,
          SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
        withTempView("row_value_groups") {
          sql("CREATE TEMPORARY VIEW row_value_groups AS " +
            "SELECT * FROM VALUES (1, 2), (1, CAST(NULL AS INT)) AS t(a, b)")
          val df = sql("SELECT (a, b) = (1, 2), (a, b) < (1, 3), (a, b) IS NULL, count(*) " +
            "FROM row_value_groups GROUP BY (a, b)")
          checkAnswer(df, Seq(Row(true, true, false, 1), Row(null, null, false, 1)))
          // A column is named after its predicate, as outside an aggregate.
          assert(df.columns.toSeq.init == Seq(
            "((a = 1) AND (b = 2))", "((a, b) < (1, 3))", "((a IS NULL) AND (b IS NULL))"))
          checkAnswer(
            sql("SELECT (a, b) <> (1, 2), count(*) FROM row_value_groups GROUP BY struct(a, b)"),
            Seq(Row(false, 1), Row(null, 1)))
          checkAnswer(
            sql("SELECT count(*) FROM row_value_groups GROUP BY (a, b) HAVING (a, b) <> (1, 2)"),
            Nil)
          checkAnswer(
            sql("SELECT (a, b) FROM row_value_groups GROUP BY (a, b) ORDER BY (a, b) < (1, 3)"),
            Seq(Row(Row(1, null)), Row(Row(1, 2))))
          checkAnswer(
            sql("SELECT (a, b) = (1, 2), (a, b) IS NULL, count(*) " +
              "FROM row_value_groups GROUP BY (a, b) WITH ROLLUP"),
            Seq(Row(true, false, 1), Row(null, false, 1), Row(null, true, 2)))
          checkAnswer(
            sql("SELECT (a, b) IS NULL, count(*) " +
              "FROM row_value_groups GROUP BY GROUPING SETS (((a, b)))"),
            Seq(Row(false, 1), Row(false, 1)))
          // A row of constants that the aggregate groups by is left as it is, also beside a
          // nondeterministic field. Under ROLLUP and CUBE its constant fields are read from the
          // grouping, so that the row is NULL in a super-aggregate row, as the struct is.
          checkAnswer(
            sql("SELECT (rand(0), 1) < (1, 2), count(*) FROM row_value_groups GROUP BY (1, 2)"),
            Row(true, 2))
          checkAnswer(
            sql("SELECT count(*) FROM row_value_groups GROUP BY (1, 2) " +
              "HAVING (rand(0), 1) < (1, 2)"),
            Row(2))
          checkAnswer(
            sql("SELECT (1, a) IS NULL, (1, a) <> (2, 2), count(*) " +
              "FROM row_value_groups GROUP BY CUBE(((1, a)))"),
            Seq(Row(false, true, 2), Row(true, null, 2)))
          checkAnswer(
            sql("SELECT (1, 2) IS NULL, (1, 2) < (0, 5), count(*) " +
              "FROM row_value_groups GROUP BY (1, 2) WITH ROLLUP"),
            Seq(Row(false, false, 2), Row(true, null, 2)))
          // A column of the row on its own, and another row of its columns, are not grouped.
          Seq(
            "SELECT a, count(*) FROM row_value_groups GROUP BY (a, b)",
            "SELECT (a, b) = (b, a), count(*) FROM row_value_groups GROUP BY (a, b)"
          ).foreach { query =>
            val e = intercept[AnalysisException](sql(query))
            assert(e.getCondition == "MISSING_AGGREGATION", query)
          }
        }
      }
    }
  }

  test("SPARK-62678: row value predicates return what their field-wise definitions do") {
    // Every combination of 0, 1 and NULL in two rows of degree 2 and 3, against
    // `a < x OR (a = x AND b < y)` and the like (ISO/IEC 9075-2 8.2 and 8.8), interpreted and
    // generated.
    Seq(2, 3).foreach { degree =>
      val left = (1 to degree).map(i => s"l$i")
      val right = (1 to degree).map(i => s"r$i")
      val columns = (left ++ right).zipWithIndex.map { case (column, i) =>
        s"nullif(CAST(floor(id / ${math.pow(3, i).toLong}) % 3 AS INT), 2) AS $column"
      }
      def ordering(op: String, strict: String, pairs: Seq[(String, String)]): String =
        pairs match {
          case Seq((l, r)) => s"($l $op $r)"
          case (l, r) +: rest => s"($l $strict $r OR ($l = $r AND ${ordering(op, strict, rest)}))"
        }
      val pairs = left.zip(right)
      val equal = pairs.map { case (l, r) => s"$l = $r" }.mkString("(", " AND ", ")")
      val (leftRow, rightRow) = (left.mkString("(", ", ", ")"), right.mkString("(", ", ", ")"))
      val definitions = Seq(
        s"$leftRow = $rightRow" -> equal,
        s"$leftRow <> $rightRow" -> s"NOT $equal",
        s"$leftRow < $rightRow" -> ordering("<", "<", pairs),
        s"$leftRow <= $rightRow" -> ordering("<=", "<", pairs),
        s"$leftRow > $rightRow" -> ordering(">", ">", pairs),
        s"$leftRow >= $rightRow" -> ordering(">=", ">", pairs),
        s"$leftRow IS NULL" -> left.map(c => s"$c IS NULL").mkString("(", " AND ", ")"),
        s"$leftRow IS NOT NULL" -> left.map(c => s"$c IS NOT NULL").mkString("(", " AND ", ")"))
      val agree = definitions.map { case (p, definition) => s"(($p) <=> $definition)" }
      Seq(
        ("true", CodegenObjectFactoryMode.CODEGEN_ONLY),
        ("false", CodegenObjectFactoryMode.NO_CODEGEN)).foreach { case (wholeStage, mode) =>
        withSQLConf(
            SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString) {
          checkAnswer(
            sql(s"SELECT * FROM (SELECT ${columns.mkString(", ")} " +
              s"FROM range(${math.pow(3, 2 * degree).toLong})) " +
              s"WHERE NOT (${agree.mkString(" AND ")})"),
            Nil)
        }
      }
    }
  }

  test("SPARK-62678: row value predicates of many fields analyze with a small stack") {
    withSQLConf(SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT.key -> "false") {
      val columns = (1 to 3000).map(i => s"c$i")
      val row = columns.mkString("(", ", ", ")")
      val query = s"SELECT $row < $row, $row = $row, $row <> $row, $row IS NULL " +
        s"FROM VALUES (${columns.map(_ => "1").mkString(", ")}) AS t(${columns.mkString(", ")})"
      // A thread's default stack, 1 MB, where predicates whose depth grows with their degree
      // overflow during analysis.
      val result = new AtomicReference[Either[Throwable, Seq[Row]]]()
      val thread = new Thread(null, () => {
        val outcome = try {
          Right(sql(query).collect().toSeq)
        } catch {
          case e: Throwable => Left(e)
        }
        result.set(outcome)
      }, "row-value-predicates", 1L << 20)
      thread.start()
      thread.join()
      assert(result.get == Right(Seq(Row(false, true, false, false))), result.get)
    }
  }

  test("SPARK-62964: signed zero array literals in subexpression elimination") {
    withTempView("t") {
      sql("""
        |CREATE OR REPLACE TEMP VIEW t AS
        |SELECT id, IF(id = 0, CAST(NULL AS DOUBLE), CAST(id AS DOUBLE)) AS y
        |FROM range(2)
        |""".stripMargin)
      def arr(zero: String): String =
        s"CAST(coalesce(IF(y IS NULL, NULL, array(y)), array($zero)) AS STRING)"
      Seq("true", "false").foreach { wholeStage =>
        withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
            SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true") {
          checkAnswer(
            sql(s"""
              |SELECT id,
              |       concat(${arr("-0.0D")}, '|', ${arr("0.0D")}) AS a,
              |       concat(${arr("0.0D")}, '|', ${arr("-0.0D")}) AS b
              |FROM t
              |""".stripMargin),
            Row(0L, "[-0.0]|[0.0]", "[0.0]|[-0.0]") :: Row(1L, "[1.0]|[1.0]", "[1.0]|[1.0]") :: Nil)
          checkAnswer(
            sql(s"""
              |SELECT id FROM t
              |WHERE concat(${arr("-0.0D")}, ${arr("0.0D")}) = '[-0.0][0.0]'
              |  AND concat(${arr("0.0D")}, ${arr("-0.0D")}) = '[0.0][-0.0]'
              |""".stripMargin),
            Row(0L) :: Nil)
        }
      }
    }
  }
}

case class Foo(bar: Option[String])
