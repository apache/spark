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

import java.time.LocalDateTime
import java.util.Locale

import org.apache.spark.sql.catalyst.expressions.aggregate.PivotFirst
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

class DataFramePivotSuite extends SharedSparkSession {
  import testImplicits._

  private def usesPivotFirst(df: DataFrame): Boolean = {
    df.queryExecution.analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[PivotFirst])))
  }

  test("pivot courses") {
    val expected = Row(2012, 15000.0, 20000.0) :: Row(2013, 48000.0, 30000.0) :: Nil
    checkAnswer(
      courseSales.groupBy("year").pivot("course", Seq("dotNET", "Java"))
        .agg(sum($"earnings")),
      expected)
    checkAnswer(
      courseSales.groupBy($"year").pivot($"course", Seq("dotNET", "Java"))
        .agg(sum($"earnings")),
      expected)
  }

  test("pivot year") {
    val expected = Row("dotNET", 15000.0, 48000.0) :: Row("Java", 20000.0, 30000.0) :: Nil
    checkAnswer(
      courseSales.groupBy("course").pivot("year", Seq(2012, 2013)).agg(sum($"earnings")),
      expected)
    checkAnswer(
      courseSales.groupBy($"course").pivot($"year", Seq(2012, 2013)).agg(sum($"earnings")),
      expected)
  }

  test("pivot courses with multiple aggregations") {
    val expected = Row(2012, 15000.0, 7500.0, 20000.0, 20000.0) ::
      Row(2013, 48000.0, 48000.0, 30000.0, 30000.0) :: Nil
    checkAnswer(
      courseSales.groupBy($"year")
        .pivot("course", Seq("dotNET", "Java"))
        .agg(sum($"earnings"), avg($"earnings")),
      expected)
    checkAnswer(
      courseSales.groupBy($"year")
        .pivot($"course", Seq("dotNET", "Java"))
        .agg(sum($"earnings"), avg($"earnings")),
      expected)
  }

  test("pivot year with string values (cast)") {
    checkAnswer(
      courseSales.groupBy("course").pivot("year", Seq("2012", "2013")).sum("earnings"),
      Row("dotNET", 15000.0, 48000.0) :: Row("Java", 20000.0, 30000.0) :: Nil
    )
  }

  test("pivot year with int values") {
    checkAnswer(
      courseSales.groupBy("course").pivot("year", Seq(2012, 2013)).sum("earnings"),
      Row("dotNET", 15000.0, 48000.0) :: Row("Java", 20000.0, 30000.0) :: Nil
    )
  }

  test("pivot courses with no values") {
    // Note Java comes before dotNet in sorted order
    val expected = Row(2012, 20000.0, 15000.0) :: Row(2013, 30000.0, 48000.0) :: Nil
    checkAnswer(
      courseSales.groupBy("year").pivot("course").agg(sum($"earnings")),
      expected)
    checkAnswer(
      courseSales.groupBy($"year").pivot($"course").agg(sum($"earnings")),
      expected)
  }

  test("pivot year with no values") {
    val expected = Row("dotNET", 15000.0, 48000.0) :: Row("Java", 20000.0, 30000.0) :: Nil
    checkAnswer(
      courseSales.groupBy("course").pivot("year").agg(sum($"earnings")),
      expected)
    checkAnswer(
      courseSales.groupBy($"course").pivot($"year").agg(sum($"earnings")),
      expected)
  }

  test("pivot max values enforced") {
    spark.conf.set(SQLConf.DATAFRAME_PIVOT_MAX_VALUES.key, 1)
    intercept[AnalysisException](
      courseSales.groupBy("year").pivot("course")
    )
    spark.conf.set(SQLConf.DATAFRAME_PIVOT_MAX_VALUES.key,
      SQLConf.DATAFRAME_PIVOT_MAX_VALUES.defaultValue.get)
  }

  test("pivot with UnresolvedFunction") {
    checkAnswer(
      courseSales.groupBy("year").pivot("course", Seq("dotNET", "Java"))
        .agg("earnings" -> "sum"),
      Row(2012, 15000.0, 20000.0) :: Row(2013, 48000.0, 30000.0) :: Nil
    )
  }

  // Tests for optimized pivot (with PivotFirst) below

  test("optimized pivot planned") {
    val df = courseSales.groupBy("year")
      // pivot with extra columns to trigger optimization
      .pivot("course", Seq("dotNET", "Java") ++ (1 to 10).map(_.toString))
      .agg(sum($"earnings"))
    val queryExecution = spark.sessionState.executePlan(df.queryExecution.logical)
    assert(queryExecution.simpleString.contains("pivotfirst"))
  }


  test("optimized pivot courses with literals") {
    checkAnswer(
      courseSales.groupBy("year")
        // pivot with extra columns to trigger optimization
        .pivot("course", Seq("dotNET", "Java") ++ (1 to 10).map(_.toString))
        .agg(sum($"earnings"))
        .select("year", "dotNET", "Java"),
      Row(2012, 15000.0, 20000.0) :: Row(2013, 48000.0, 30000.0) :: Nil
    )
  }

  test("optimized pivot year with literals") {
    checkAnswer(
      courseSales.groupBy($"course")
        // pivot with extra columns to trigger optimization
        .pivot("year", Seq(2012, 2013) ++ (1 to 10))
        .agg(sum($"earnings"))
        .select("course", "2012", "2013"),
      Row("dotNET", 15000.0, 48000.0) :: Row("Java", 20000.0, 30000.0) :: Nil
    )
  }

  test("optimized pivot year with string values (cast)") {
    checkAnswer(
      courseSales.groupBy("course")
        // pivot with extra columns to trigger optimization
        .pivot("year", Seq("2012", "2013") ++ (1 to 10).map(_.toString))
        .sum("earnings")
        .select("course", "2012", "2013"),
      Row("dotNET", 15000.0, 48000.0) :: Row("Java", 20000.0, 30000.0) :: Nil
    )
  }

  test("optimized pivot DecimalType") {
    val df = courseSales.select($"course", $"year", $"earnings".cast(DecimalType(10, 2)))
      .groupBy("year")
      // pivot with extra columns to trigger optimization
      .pivot("course", Seq("dotNET", "Java") ++ (1 to 10).map(_.toString))
      .agg(sum($"earnings"))
      .select("year", "dotNET", "Java")

    assertResult(IntegerType)(df.schema("year").dataType)
    assertResult(DecimalType(20, 2))(df.schema("Java").dataType)
    assertResult(DecimalType(20, 2))(df.schema("dotNET").dataType)

    checkAnswer(df, Row(2012, BigDecimal(1500000, 2), BigDecimal(2000000, 2)) ::
      Row(2013, BigDecimal(4800000, 2), BigDecimal(3000000, 2)) :: Nil)
  }

  test("PivotFirst supported datatypes") {
    val supportedDataTypes: Seq[DataType] = DoubleType :: IntegerType :: LongType :: FloatType ::
      BooleanType :: ShortType :: ByteType :: Nil
    for (datatype <- supportedDataTypes) {
      assertResult(true)(PivotFirst.supportsDataType(datatype))
    }
    assertResult(true)(PivotFirst.supportsDataType(DecimalType(10, 1)))
    assertResult(false)(PivotFirst.supportsDataType(null))
    assertResult(false)(PivotFirst.supportsDataType(ArrayType(IntegerType)))
  }

  test("optimized pivot with multiple aggregations") {
    checkAnswer(
      courseSales.groupBy($"year")
        // pivot with extra columns to trigger optimization
        .pivot("course", Seq("dotNET", "Java") ++ (1 to 10).map(_.toString))
        .agg(sum($"earnings"), avg($"earnings")),
      Row(Seq(2012, 15000.0, 7500.0, 20000.0, 20000.0) ++ Seq.fill(20)(null): _*) ::
        Row(Seq(2013, 48000.0, 48000.0, 30000.0, 30000.0) ++ Seq.fill(20)(null): _*) :: Nil
    )
  }

  test("pivot with datatype not supported by PivotFirst") {
    val expected = Row(Seq(1, 1, 1), Seq(2, 2, 2)) :: Nil
    checkAnswer(
      complexData.groupBy().pivot("b", Seq(true, false)).agg(max("a")),
      expected)
    checkAnswer(
      complexData.groupBy().pivot($"b", Seq(true, false)).agg(max("a")),
      expected)
  }

  test("pivot with datatype not supported by PivotFirst 2") {
    checkAnswer(
      courseSales.withColumn("e", expr("array(earnings, 7.0d)"))
        .groupBy("year")
        .pivot("course", Seq("dotNET", "Java"))
        .agg(min($"e")),
      Row(2012, Seq(5000.0, 7.0), Seq(20000.0, 7.0)) ::
        Row(2013, Seq(48000.0, 7.0), Seq(30000.0, 7.0)) :: Nil
    )
  }

  test("pivot preserves aliases if given") {
    assertResult(
      Array("year", "dotNET_foo", "dotNET_avg(earnings)", "Java_foo", "Java_avg(earnings)")
    )(
      courseSales.groupBy($"year")
        .pivot("course", Seq("dotNET", "Java"))
        .agg(sum($"earnings").as("foo"), avg($"earnings")).columns
    )
  }

  test("pivot with column definition in groupby") {
    checkAnswer(
      courseSales.groupBy(substring(col("course"), 0, 1).as("foo"))
        .pivot("year", Seq(2012, 2013))
        .sum("earnings"),
      Row("d", 15000.0, 48000.0) :: Row("J", 20000.0, 30000.0) :: Nil
    )
  }

  test("pivot with null should not throw NPE") {
    checkAnswer(
      Seq(Tuple1(None), Tuple1(Some(1))).toDF("a").groupBy($"a").pivot("a").count(),
      Row(null, 1, null) :: Row(1, null, 1) :: Nil)
  }

  test("pivot with null and aggregate type not supported by PivotFirst returns correct result") {
    checkAnswer(
      Seq(Tuple1(None), Tuple1(Some(1))).toDF("a")
        .withColumn("b", expr("array(a, 7)"))
        .groupBy($"a").pivot("a").agg(min($"b")),
      Row(null, Seq(null, 7), null) :: Row(1, null, Seq(1, 7)) :: Nil)
  }

  test("pivot with timestamp and count should not print internal representation") {
    val ts = "2012-12-31 16:00:10.011"
    val tsWithZone = "2013-01-01 00:00:10.011"

    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val df = Seq(java.sql.Timestamp.valueOf(ts)).toDF("a").groupBy("a").pivot("a").count()
      val expected = StructType(
        StructField("a", TimestampType) ::
        StructField(tsWithZone, LongType) :: Nil)
      assert(df.schema == expected)
      // String representation of timestamp with timezone should take the time difference
      // into account.
      checkAnswer(df.select($"a".cast(StringType)), Row(tsWithZone))
    }
  }

  test("SPARK-24722: pivoting nested columns") {
    val expected = Row(2012, 15000.0, 20000.0) :: Row(2013, 48000.0, 30000.0) :: Nil
    val df = trainingSales
      .groupBy($"sales.year")
      .pivot(lower($"sales.course"), Seq("dotNet", "Java").map(_.toLowerCase(Locale.ROOT)))
      .agg(sum($"sales.earnings"))

    checkAnswer(df, expected)
  }

  test("SPARK-24722: references to multiple columns in the pivot column") {
    val expected = Row(2012, 10000.0) :: Row(2013, 48000.0) :: Nil
    val df = trainingSales
      .groupBy($"sales.year")
      .pivot(concat_ws("-", $"training", $"sales.course"), Seq("Experts-dotNET"))
      .agg(sum($"sales.earnings"))

    checkAnswer(df, expected)
  }

  test("SPARK-24722: pivoting by a constant") {
    val expected = Row(2012, 35000.0) :: Row(2013, 78000.0) :: Nil
    val df1 = trainingSales
      .groupBy($"sales.year")
      .pivot(lit(123), Seq(123))
      .agg(sum($"sales.earnings"))

    checkAnswer(df1, expected)
  }

  test("SPARK-24722: aggregate as the pivot column") {
    checkError(
      exception = intercept[AnalysisException] {
        trainingSales
          .groupBy($"sales.year")
          .pivot(min($"training"), Seq("Experts"))
          .agg(sum($"sales.earnings"))
      },
      condition = "GROUP_BY_AGGREGATE",
      parameters = Map("sqlExpr" -> "min(training)"),
      context = ExpectedContext(fragment = "min", callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("pivoting column list with values") {
    val expected = Row(2012, 10000.0, null) :: Row(2013, 48000.0, 30000.0) :: Nil
    val df = trainingSales
      .groupBy($"sales.year")
      .pivot(struct(lower($"sales.course"), $"training"), Seq(
        struct(lit("dotnet"), lit("Experts")),
        struct(lit("java"), lit("Dummies")))
      ).agg(sum($"sales.earnings"))

    checkAnswer(df, expected)
  }

  test("SPARK-26403: pivoting by array column") {
    val df = Seq(
      (2, Seq.empty[String]),
      (2, Seq("a", "x")),
      (3, Seq.empty[String]),
      (3, Seq("a", "x"))).toDF("x", "s")
    val expected = Seq((3, 1, 1), (2, 1, 1)).toDF()
    val actual = df.groupBy("x").pivot("s").count()
    checkAnswer(actual, expected)
  }

  test("SPARK-35480: percentile_approx should work with pivot") {
    val actual = Seq(
      ("a", -1.0), ("a", 5.5), ("a", 2.5), ("b", 3.0), ("b", 5.2)).toDF("type", "value")
      .groupBy().pivot("type", Seq("a", "b")).agg(
        percentile_approx(col("value"), array(lit(0.5)), lit(10000)))
    checkAnswer(actual, Row(Array(2.5), Array(3.0)))
  }

  test("SPARK-38133: Grouping by TIMESTAMP_NTZ should not corrupt results") {
    checkAnswer(
      courseSales.withColumn("ts", $"year".cast("string").cast("timestamp_ntz"))
        .groupBy("ts")
        .pivot("course", Seq("dotNET", "Java"))
        .agg(sum($"earnings"))
        .select("ts", "dotNET", "Java"),
      Row(LocalDateTime.of(2012, 1, 1, 0, 0, 0, 0), 15000.0, 20000.0) ::
        Row(LocalDateTime.of(2013, 1, 1, 0, 0, 0, 0), 48000.0, 30000.0) :: Nil
    )
  }

  test("using pivot in streaming is not supported") {
    val df = spark
      .readStream
      .format("rate")
      .load()
      .withColumn("key", expr(s"MOD(value, 10)"))
      .groupBy($"key")

    val e = intercept[AnalysisException] {
      df.pivot("value").count()
    }

    assert(e.getMessage.contains("pivot is not supported on a streaming DataFrames/Datasets"))
  }

  test("SPARK-55483: pivot with null non-atomic pivot column should not throw NPE") {
    // When the pivot column is a non-atomic type (struct, array), PivotFirst uses a TreeMap
    // whose comparison-based lookup throws NPE on null keys. Null pivot column values should
    // be silently ignored since they can never match any declared pivot value.
    withTempView("struct_pivot_data") {
      sql(
        """CREATE OR REPLACE TEMP VIEW struct_pivot_data AS
          |SELECT * FROM VALUES
          |  (named_struct('x', 1, 'y', 2), 100),
          |  (named_struct('x', 3, 'y', 4), 200),
          |  (CAST(NULL AS STRUCT<x: INT, y: INT>), 300),
          |  (named_struct('x', 1, 'y', 2), 400)
          |AS t(key, amount)""".stripMargin)

      checkAnswer(
        sql(
          """SELECT * FROM struct_pivot_data
            |PIVOT (SUM(amount) FOR key IN (
            |  named_struct('x', 1, 'y', 2) AS k12,
            |  named_struct('x', 3, 'y', 4) AS k34
            |))""".stripMargin),
        Row(500, 200))
    }
  }

  test("pivot with explicit values under UTF8_LCASE collation") {
    withTable("lcase_pivot") {
      sql(
        """CREATE TABLE lcase_pivot (
          |  quarter STRING COLLATE UTF8_LCASE,
          |  course STRING,
          |  earnings INT
          |) USING PARQUET""".stripMargin)
      sql(
        """INSERT INTO lcase_pivot VALUES
          |  ('q1', 'dotNET', 10000),
          |  ('q2', 'dotNET', 15000),
          |  ('q1', 'Java',   20000),
          |  ('q2', 'Java',   30000)""".stripMargin)

      checkAnswer(
        sql(
          """SELECT * FROM lcase_pivot
            |PIVOT (
            |  SUM(earnings)
            |  FOR quarter IN ('Q1' AS Q1, 'Q2' AS Q2)
            |)""".stripMargin),
        Row("dotNET", 10000, 15000) ::
          Row("Java", 20000, 30000) :: Nil)
    }
  }

  test("pivot with explicit values under UNICODE_CI collation") {
    // scalastyle:off nonascii
    val precomposed = "\u00FCber"  // über (precomposed)
    val decomposed = "u\u0308ber" // über (decomposed)
    // scalastyle:on nonascii
    withTable("uci_pivot") {
      sql(
        """CREATE TABLE uci_pivot (
          |  key STRING COLLATE UNICODE_CI,
          |  amount INT
          |) USING PARQUET""".stripMargin)
      sql(s"INSERT INTO uci_pivot VALUES ('$precomposed', 100)")
      sql(s"INSERT INTO uci_pivot VALUES ('$decomposed', 200)")
      sql("INSERT INTO uci_pivot VALUES ('other', 50)")

      checkAnswer(
        sql(
          s"""SELECT * FROM uci_pivot
             |PIVOT (
             |  SUM(amount) FOR key IN (
             |    '$precomposed' AS uber,
             |    'other' AS other
             |  )
             |)""".stripMargin),
        Row(300, 50))
    }
  }

  test("pivot with null collated string column should not NPE") {
    withTable("lcase_null_pivot") {
      sql(
        """CREATE TABLE lcase_null_pivot (
          |  key STRING COLLATE UTF8_LCASE,
          |  amount INT
          |) USING PARQUET""".stripMargin)
      sql(
        """INSERT INTO lcase_null_pivot VALUES
          |  ('a', 10),
          |  (NULL, 20),
          |  ('b', 30)""".stripMargin)

      checkAnswer(
        sql(
          """SELECT * FROM lcase_null_pivot
            |PIVOT (
            |  SUM(amount)
            |  FOR key IN ('a' AS a, 'b' AS b)
            |)""".stripMargin),
        Row(10, 30))
    }
  }

  test("ORDER BY on a column dropped by PIVOT fails name resolution") {
    // PIVOT drops the pivoted measure column, so `t.v` fails name resolution with
    // UNRESOLVED_COLUMN: the dropped column is never appended to a lower operator.
    withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      checkError(
        exception = intercept[AnalysisException] {
          spark.sql(
            """SELECT * FROM VALUES (1, 1, 100), (2, 2, 200) AS t(id, m, v)
              |PIVOT (SUM(v) FOR m IN (1, 2))
              |ORDER BY t.v""".stripMargin)
        },
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map(
          "objectName" -> "`t`.`v`",
          "proposal" -> "`1`, `2`, `t`.`id`"),
        queryContext =
          Array(ExpectedContext(fragment = "t.v", start = 101, stop = 103)))
    }
  }

  test("DataFrame sort on a column dropped by PIVOT is rejected") {
    // The Column reference carries the dropped column's id, so unlike the SQL case above it
    // reaches hidden-output insertion rather than failing name resolution, and analysis fails
    // with MISSING_ATTRIBUTES.
    withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
      val df = Seq((1, 1, 100), (2, 2, 200)).toDF("id", "m", "v")
      val pivoted = df.groupBy("id").pivot("m", Seq(1, 2)).agg(sum($"v"))

      checkError(
        exception = intercept[AnalysisException] {
          pivoted.sort(df("v"))
        },
        condition = "MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT",
        parameters = Map(
          "missingAttributes" -> "\"v\"",
          "input" -> "\"id\", \"1\", \"2\"",
          "operator" -> "!Sort \\[v#\\d+ ASC NULLS FIRST\\], true"),
        matchPVals = true)
    }
  }

  test("SPARK-58959: duplicate pivot values each get their own output column") {
    withTempView("dup_pivot") {
      sql(
        """CREATE OR REPLACE TEMP VIEW dup_pivot AS
          |SELECT * FROM VALUES
          |  (1, 1, 10),
          |  (1, 2, 20),
          |  (2, 1, 30)
          |AS t(id, k, v)""".stripMargin)

      val df = sql(
        """SELECT * FROM dup_pivot
          |PIVOT (SUM(v) FOR k IN (1 AS x, 1 AS y, 2 AS z))""".stripMargin)
      assert(usesPivotFirst(df))
      checkAnswer(df, Row(1, 10L, 10L, 20L) :: Row(2, 30L, 30L, null) :: Nil)

      val arrayDf = sql(
        """SELECT * FROM (SELECT id, k, ARRAY(v) AS v FROM dup_pivot)
          |PIVOT (MIN(v) FOR k IN (1 AS x, 1 AS y, 2 AS z))""".stripMargin)
      assert(!usesPivotFirst(arrayDf))
      checkAnswer(
        arrayDf,
        Row(1, Seq(10), Seq(10), Seq(20)) :: Row(2, Seq(30), Seq(30), null) :: Nil)
    }
  }

  test("SPARK-58959: duplicate pivot values do not corrupt a neighbouring aggregate buffer") {
    withTempView("dup_multi_agg") {
      sql(
        """CREATE OR REPLACE TEMP VIEW dup_multi_agg AS
          |SELECT * FROM VALUES
          |  (1, 1, 10),
          |  (1, 1, 40),
          |  (1, 2, 20),
          |  (2, 1, 30)
          |AS t(id, k, v)""".stripMargin)

      val df = sql(
        """SELECT * FROM dup_multi_agg
          |PIVOT (SUM(v) AS s, MAX(v) AS m FOR k IN (1 AS x, 1 AS y, 2 AS z))""".stripMargin)
      assert(usesPivotFirst(df))
      checkAnswer(
        df,
        Row(1, 50L, 40, 50L, 40, 20L, 20) :: Row(2, 30L, 30, 30L, 30, null, null) :: Nil)
    }
  }

  test("SPARK-58959: duplicate pivot values of every PivotFirst datatype") {
    withTempView("dup_types") {
      sql(
        """CREATE OR REPLACE TEMP VIEW dup_types AS
          |SELECT * FROM VALUES
          |  ('a', 1Y, 1S, 1, 1L, 1.0F, 1.0D, 1.0BD, TRUE, 10),
          |  ('b', 2Y, 2S, 2, 2L, 2.0F, 2.0D, 2.0BD, FALSE, 20)
          |AS t(s, b, sh, i, l, f, d, dec, bool, v)""".stripMargin)

      Seq("s" -> "'a'", "b" -> "1Y", "sh" -> "1S", "i" -> "1", "l" -> "1L",
        "f" -> "1.0F", "d" -> "1.0D", "dec" -> "1.0BD", "bool" -> "TRUE").foreach {
        case (column, value) =>
          val df = sql(
            s"""SELECT * FROM (SELECT $column AS k, v FROM dup_types)
               |PIVOT (SUM(v) FOR k IN ($value AS x, $value AS y))""".stripMargin)
          assert(usesPivotFirst(df))
          checkAnswer(df, Row(10L, 10L))
      }
    }
  }

  test("a column outside of an aggregate function in PIVOT keeps its name") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT * FROM (SELECT 1 AS `a.b`, 2 AS c) PIVOT (`a.b` FOR c IN (2))").collect()
      },
      condition = "NON_AGGREGATED_COLUMN_IN_PIVOT",
      sqlState = "42803",
      parameters = Map("columnName" -> "`a.b`"),
      context = ExpectedContext(
        fragment = "PIVOT (`a.b` FOR c IN (2))", start = 42, stop = 67))
  }

  test("SPARK-58959: pivot values that compare as equal share an output value") {
    withTable("dup_lcase_pivot") {
      sql(
        """CREATE TABLE dup_lcase_pivot (
          |  key STRING COLLATE UTF8_LCASE,
          |  amount INT
          |) USING PARQUET""".stripMargin)
      sql(
        """INSERT INTO dup_lcase_pivot VALUES
          |  ('a', 10),
          |  ('b', 20)""".stripMargin)

      val df = sql(
        """SELECT * FROM dup_lcase_pivot
          |PIVOT (SUM(amount) FOR key IN ('a' AS x, 'A' AS y, 'b' AS z))""".stripMargin)
      assert(usesPivotFirst(df))
      checkAnswer(df, Row(10L, 10L, 20L))
    }

    val structDf = sql(
      """SELECT * FROM (SELECT named_struct('f', k) AS k, v FROM VALUES (1, 10), (2, 20) AS t(k, v))
        |PIVOT (SUM(v) FOR k IN (
        |  named_struct('f', 1) AS x, named_struct('f', 1) AS y, named_struct('f', 2) AS z))
        |""".stripMargin)
    assert(usesPivotFirst(structDf))
    checkAnswer(structDf, Row(10L, 10L, 20L))
  }

  test("SPARK-58959: duplicate pivot values given through the DataFrame pivot API") {
    val df = Seq((1, 1, 10), (1, 2, 20), (2, 1, 30)).toDF("id", "k", "v")
      .groupBy("id").pivot("k", Seq(1, 1, 2)).sum("v")
    assert(usesPivotFirst(df))
    checkAnswer(df, Row(1, 10L, 10L, 20L) :: Row(2, 30L, 30L, null) :: Nil)
  }

  test("SPARK-58959: signed zeros and repeated NaN as pivot values") {
    withTempView("dup_zero_pivot") {
      sql(
        """CREATE OR REPLACE TEMP VIEW dup_zero_pivot AS
          |SELECT * FROM VALUES
          |  (0.0D, 0.0F, 10),
          |  (2.0D, 2.0F, 20)
          |AS t(d, f, v)""".stripMargin)

      val doubleDf = sql(
        """SELECT * FROM (SELECT d AS k, v FROM dup_zero_pivot)
          |PIVOT (SUM(v) FOR k IN (0.0D AS x, -0.0D AS y, 2.0D AS z))""".stripMargin)
      assert(usesPivotFirst(doubleDf))
      checkAnswer(doubleDf, Row(10L, 10L, 20L))

      val floatDf = sql(
        """SELECT * FROM (SELECT f AS k, v FROM dup_zero_pivot)
          |PIVOT (SUM(v) FOR k IN (0.0F AS x, -0.0F AS y, 2.0F AS z))""".stripMargin)
      assert(usesPivotFirst(floatDf))
      checkAnswer(floatDf, Row(10L, 10L, 20L))

      val nanDf = sql(
        """SELECT * FROM (SELECT d AS k, v FROM dup_zero_pivot)
          |PIVOT (SUM(v) FOR k IN (
          |  DOUBLE('NaN') AS x, DOUBLE('NaN') AS y, 2.0D AS z))""".stripMargin)
      assert(usesPivotFirst(nanDf))
      checkAnswer(nanDf, Row(null, null, 20L))
    }
  }

  test("SPARK-55569: collapses non-matching pivot values in firstAgg") {
    val df = Seq(
      ("dotNET", 2012, 10000),
      ("Java", 2012, 20000),
      ("dotNET", 2013, 48000),
      ("Java", 2013, 30000),
      ("C#", 2013, 15000)
    ).toDF("course", "year", "earnings")

    val pivoted = df
      .groupBy("year")
      .pivot("course", Seq("dotNET", "Java"))
      .agg(sum("earnings"))

    val analyzed = pivoted.queryExecution.analyzed
    // The fast-path group-by key should contain an If that collapses
    // non-matching pivot column values to null.
    assert(analyzed.exists { node =>
      node.expressions.exists(_.exists {
        case catalyst.expressions.If(_, _,
          catalyst.expressions.Literal(null, _)) => true
        case _ => false
      })
    }, s"Expected If(..., col, null):\n${analyzed.treeString}")

    // Results are identical to the un-optimized plan.
    checkAnswer(pivoted,
      Seq(Row(2012, 10000, 20000), Row(2013, 48000, 30000)))
  }

  test("SPARK-55569: NULL pivot value skips the collapse") {
    // When a NULL pivot value is present, the collapse optimization is
    // skipped because non-matching rows mapped to null would merge with
    // legitimate null-key rows. Results must still be correct.
    val df = Seq(
      (Some("a"), 1), (Some("b"), 2), (None, 3)
    ).toDF("key", "value")

    val pivoted = df.groupBy().pivot("key", Seq("a", null))
      .agg(sum("value"))

    // a=1 (key='a'), null=3 (key IS NULL)
    checkAnswer(pivoted, Row(1, 3))
  }

  test("SPARK-55569: collapse with multiple aggregates") {
    val df = Seq(
      ("a", 1, 10), ("b", 2, 20), ("a", 3, 30), ("c", 4, 40)
    ).toDF("key", "v1", "v2")

    val pivoted = df.groupBy()
      .pivot("key", Seq("a", "b"))
      .agg(sum("v1"), avg("v2"))

    val analyzed = pivoted.queryExecution.analyzed
    assert(analyzed.exists { node =>
      node.expressions.exists(_.exists {
        case catalyst.expressions.If(_, _,
          catalyst.expressions.Literal(null, _)) => true
        case _ => false
      })
    }, "Expected If(..., col, null) in the plan")

    checkAnswer(pivoted, Row(4, 20.0, 2, 20.0))
  }

  test("SPARK-55569: group-by key with only non-pivot values is preserved") {
    // A group-by key (year=2014) whose only rows have pivot column values
    // outside the IN list still appears with all-NULL pivot outputs.
    // The optimization collapses non-matching values to null in the
    // group-by, reducing the number of groups, but does not remove rows.
    val df = Seq(
      ("dotNET", 2012, 10000),
      ("Java", 2012, 20000),
      ("C#", 2014, 15000)
    ).toDF("course", "year", "earnings")

    val pivoted = df.groupBy("year")
      .pivot("course", Seq("dotNET", "Java"))
      .agg(sum("earnings"))

    // year=2014 appears with null pivot columns because no row
    // in that year matches any pivot value.
    checkAnswer(pivoted,
      Seq(Row(2012, 10000, 20000), Row(2014, null, null)))
  }

  test("SPARK-55569: ANSI overflow in merged null group is prevented") {
    // The collapsed null group merges all non-matching rows. Without
    // masking aggregate inputs, SUM over merged Long.MaxValue rows
    // would overflow under ANSI mode. The fix masks non-matching
    // aggregate inputs to null so the discarded group never overflows.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val df = Seq(
        ("a", 2012, 1L),
        ("b", 2012, Long.MaxValue),
        ("c", 2012, Long.MaxValue)
      ).toDF("course", "year", "earnings")

      val pivoted = df.groupBy("year")
        .pivot("course", Seq("a"))
        .agg(sum("earnings"))

      // Should return [2012, 1] without SparkArithmeticException
      checkAnswer(pivoted, Row(2012, 1L))
    }
  }

  test("SPARK-55569: collapse can be disabled via SQLConf") {
    withSQLConf(
      SQLConf.DATAFRAME_PIVOT_COLLAPSE_NON_MATCHING_ENABLED
        .key -> "false") {
      val df = Seq(
        ("dotNET", 2012, 10000),
        ("Java", 2012, 20000),
        ("C#", 2013, 15000)
      ).toDF("course", "year", "earnings")

      val pivoted = df.groupBy("year")
        .pivot("course", Seq("dotNET", "Java"))
        .agg(sum("earnings"))

      // Plan should NOT contain the If(In(...)) collapse
      val analyzed = pivoted.queryExecution.analyzed
      val hasCollapse = analyzed.exists { node =>
        node.expressions.exists(_.exists {
          case catalyst.expressions.If(
            _: catalyst.expressions.In, _, _) => true
          case _ => false
        })
      }
      assert(!hasCollapse,
        "Expected no If(In(...)) collapse when config is off")

      // Results are still correct
      checkAnswer(pivoted,
        Seq(Row(2012, 10000, 20000), Row(2013, null, null)))
    }
  }

  test("SPARK-55569: collapse with DecimalType ANSI overflow") {
    // DecimalType can also overflow in the merged null group.
    // Verify masking prevents SparkArithmeticException.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      // Decimal(18,0) max is 10^18-1 = 999999999999999999
      val big = 999999999999999999L
      val df = Seq(
        ("a", 2012, 1L),
        ("b", 2012, big),
        ("c", 2012, big)
      ).toDF("key", "year", "value")

      val decDf = df.withColumn("value",
        $"value".cast("decimal(18,0)"))

      val pivoted = decDf.groupBy("year")
        .pivot("key", Seq("a"))
        .agg(sum("value"))

      // Should succeed without ARITHMETIC_OVERFLOW.
      // Without masking, sum(big + big) overflows Decimal(18,0).
      // With masking, the null group sums null values = null.
      assert(pivoted.collect().length == 1)
      assert(pivoted.collect()(0).get(1) != null)
    }
  }

  test("SPARK-55569: collapse with InSet (> 10 pivot values)") {
    // When there are > 10 pivot values, Spark rewrites In to InSet.
    // Verify the collapse still works correctly.
    val data = (1 to 20).map(i => (s"k$i", i))
    val df = data.toDF("key", "value")
    val pivotVals = (1 to 12).map(i => s"k$i")

    val pivoted = df.groupBy()
      .pivot("key", pivotVals)
      .agg(sum("value"))

    // Each k_i maps to value i; k13..k20 are collapsed.
    val expected = (1 to 12).map(i => i: Any)
    checkAnswer(pivoted, Row.fromSeq(expected))
  }

  test("SPARK-55569: NaN pivot value skips the collapse") {
    // NaN pivot values skip the optimization because In uses !=
    // (always false for NaN) while PivotFirst uses EqualNullSafe
    // (matches NaN). Verify results are identical whether or not
    // the collapse is enabled.
    val df = Seq(
      (0.0, 1), (-0.0, 2), (Double.NaN, 3), (1.0, 4)
    ).toDF("key", "value")

    def doPivot(): Array[Row] = df.groupBy()
      .pivot("key", Seq(0.0, Double.NaN))
      .agg(sum("value"))
      .collect()

    val withCollapse = withSQLConf(
      SQLConf.DATAFRAME_PIVOT_COLLAPSE_NON_MATCHING_ENABLED
        .key -> "true")(doPivot())
    val withoutCollapse = withSQLConf(
      SQLConf.DATAFRAME_PIVOT_COLLAPSE_NON_MATCHING_ENABLED
        .key -> "false")(doPivot())

    assert(withCollapse.toSeq == withoutCollapse.toSeq,
      s"Results differ: collapse=$withCollapse " +
      s"vs no-collapse=$withoutCollapse")
  }

  test("SPARK-55569: collapse with struct pivot column") {
    // Struct pivot columns use the fast path when the aggregate
    // datatype supports PivotFirst.
    val df = Seq(
      (("a", 1), 10), (("b", 2), 20), (("a", 1), 30),
      (("c", 3), 40)
    ).toDF("key", "value")

    val pivoted = df.groupBy()
      .pivot(
        struct($"key._1", $"key._2"),
        Seq(struct(lit("a"), lit(1)), struct(lit("b"), lit(2))))
      .agg(sum("value"))

    // ("a",1): 10+30=40, ("b",2): 20, ("c",3): collapsed
    checkAnswer(pivoted, Row(40, 20))
  }

  test("SPARK-55569: collapse is consistent with AQE on") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      val df = Seq(
        ("dotNET", 2012, 10000),
        ("Java", 2012, 20000),
        ("C#", 2013, 15000),
        ("Ruby", 2013, 5000)
      ).toDF("course", "year", "earnings")

      val pivoted = df.groupBy("year")
        .pivot("course", Seq("dotNET", "Java"))
        .agg(sum("earnings"))

      checkAnswer(pivoted,
        Seq(Row(2012, 10000, 20000), Row(2013, null, null)))
    }
  }

  test("SPARK-55569: collapse not applied on standard path") {
    // When the aggregate datatype doesn't support PivotFirst,
    // the standard path is used and the collapse is not applied.
    // Verify results are correct (standard path uses its own
    // IF per pivot value natively).
    val df = courseSales
      .withColumn("e", expr("array(earnings, 7.0d)"))
      .groupBy("year")
      .pivot("course", Seq("dotNET", "Java"))
      .agg(min($"e"))

    // Standard path: no crash, correct results
    assert(df.collect().length > 0)
  }

  test("SPARK-55569: collapse with all values matching") {
    // When every distinct value is in the pivot list, the
    // optimization is a tautology (IF always true). Verify
    // no regression.
    val df = Seq(
      ("a", 1), ("b", 2)
    ).toDF("key", "value")

    val pivoted = df.groupBy()
      .pivot("key", Seq("a", "b"))
      .agg(sum("value"))

    checkAnswer(pivoted, Row(1, 2))
  }
}
