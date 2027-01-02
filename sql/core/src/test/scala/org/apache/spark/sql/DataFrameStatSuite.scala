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

import java.nio.charset.StandardCharsets
import java.util.Random

import scala.collection.mutable

import org.scalatest.matchers.must.Matchers._

import org.apache.spark.SparkIllegalArgumentException
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, BoundReference, CaseWhen, Cast, IsNull, IsValidUTF8}
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.execution.stat.{CollectFrequentItems, StatFunctions}
import org.apache.spark.sql.functions.{col, lit, struct, when}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, BinaryType, DoubleType, StringType, StructField, StructType}

class DataFrameStatSuite extends SharedSparkSession {
  import testImplicits._

  private def toLetter(i: Int): String = (i + 97).toChar.toString

  test("sample with replacement") {
    val n = 100
    val data = sparkContext.parallelize(1 to n, 2).toDF("id")
    checkAnswer(
      data.sample(withReplacement = true, 0.05, seed = 13),
      Seq(5, 10, 52, 73).map(Row(_))
    )
  }

  test("sample without replacement") {
    val n = 100
    val data = sparkContext.parallelize(1 to n, 2).toDF("id")
    checkAnswer(
      data.sample(withReplacement = false, 0.05, seed = 13),
      Seq(37, 8, 90).map(Row(_))
    )
  }

  test("randomSplit") {
    val n = 600
    val data = sparkContext.parallelize(1 to n, 2).toDF("id")
    for (seed <- 1 to 5) {
      val splits = data.randomSplit(Array[Double](1, 2, 3), seed)
      assert(splits.length == 3, "wrong number of splits")

      assert(splits.reduce((a, b) => a.union(b)).sort("id").collect().toList ==
        data.collect().toList, "incomplete or wrong split")

      val s = splits.map(_.count())
      assert(math.abs(s(0) - 100) < 50) // std =  9.13
      assert(math.abs(s(1) - 200) < 50) // std = 11.55
      assert(math.abs(s(2) - 300) < 50) // std = 12.25
    }
  }

  test("randomSplit on reordered partitions") {

    def testNonOverlappingSplits(data: DataFrame): Unit = {
      val splits = data.randomSplit(Array[Double](2, 3), seed = 1)
      assert(splits.length == 2, "wrong number of splits")

      // Verify that the splits span the entire dataset
      assert(splits.flatMap(_.collect()).toSet == data.collect().toSet)

      // Verify that the splits don't overlap
      assert(splits(0).collect().toSeq.intersect(splits(1).collect().toSeq).isEmpty)

      // Verify that the results are deterministic across multiple runs
      val firstRun = splits.toSeq.map(_.collect().toSeq)
      val secondRun = data.randomSplit(Array[Double](2, 3), seed = 1).toSeq.map(_.collect().toSeq)
      assert(firstRun == secondRun)
    }

    // This test ensures that randomSplit does not create overlapping splits even when the
    // underlying dataframe (such as the one below) doesn't guarantee a deterministic ordering of
    // rows in each partition.
    val dataWithInts = sparkContext.parallelize(1 to 600, 2)
      .mapPartitions(scala.util.Random.shuffle(_)).toDF("int")
    val dataWithMaps = sparkContext.parallelize(1 to 600, 2)
      .map(i => (i, Map(i -> i.toString)))
      .mapPartitions(scala.util.Random.shuffle(_)).toDF("int", "map")
    val dataWithArrayOfMaps = sparkContext.parallelize(1 to 600, 2)
      .map(i => (i, Array(Map(i -> i.toString))))
      .mapPartitions(scala.util.Random.shuffle(_)).toDF("int", "arrayOfMaps")

    testNonOverlappingSplits(dataWithInts)
    testNonOverlappingSplits(dataWithMaps)
    testNonOverlappingSplits(dataWithArrayOfMaps)
  }

  test("pearson correlation") {
    val df = Seq.tabulate(10)(i => (i, 2 * i, i * -1.0)).toDF("a", "b", "c")
    val corr1 = df.stat.corr("a", "b", "pearson")
    assert(math.abs(corr1 - 1.0) < 1e-12)
    val corr2 = df.stat.corr("a", "c", "pearson")
    assert(math.abs(corr2 + 1.0) < 1e-12)
    // non-trivial example. To reproduce in python, use:
    // >>> from scipy.stats import pearsonr
    // >>> import numpy as np
    // >>> a = np.array(range(20))
    // >>> b = np.array([x * x - 2 * x + 3.5 for x in range(20)])
    // >>> pearsonr(a, b)
    // (0.95723391394758572, 3.8902121417802199e-11)
    // In R, use:
    // > a <- 0:19
    // > b <- mapply(function(x) x * x - 2 * x + 3.5, a)
    // > cor(a, b)
    // [1] 0.957233913947585835
    val df2 = Seq.tabulate(20)(x => (x, x * x - 2 * x + 3.5)).toDF("a", "b")
    val corr3 = df2.stat.corr("a", "b", "pearson")
    assert(math.abs(corr3 - 0.95723391394758572) < 1e-12)
  }

  test("SPARK-30532 stat functions to understand fully-qualified column name") {
    val df1 = spark.sparkContext.parallelize(0 to 10).toDF("num").as("table1")
    val df2 = spark.sparkContext.parallelize(0 to 10).toDF("num").as("table2")
    val dfx = df2.crossJoin(df1)

    assert(dfx.stat.corr("table1.num", "table2.num") != 0.0)
    assert(dfx.stat.cov("table1.num", "table2.num") != 0.0)
    assert(dfx.stat.approxQuantile("table1.num", Array(0.1), 0.0).length == 1)
    assert(dfx.stat.approxQuantile("table2.num", Array(0.1), 0.0).length == 1)
    assert(dfx.stat.freqItems(Array("table1.num", "table2.num")).collect()(0).length == 2)

    // this should throw "Reference 'num' is ambiguous"
    checkError(
      exception = intercept[AnalysisException] {
        dfx.stat.freqItems(Array("num"))
      },
      condition = "AMBIGUOUS_REFERENCE",
      parameters = Map(
        "name" -> "`num`",
        "referenceNames" -> "[`table1`.`num`, `table2`.`num`]"
      ),
      context =
        ExpectedContext(fragment = "freqItems", callSitePattern = getCurrentClassCallSitePattern)
    )
    checkError(
      exception = intercept[AnalysisException] {
        dfx.stat.approxQuantile("num", Array(0.1), 0.0)
      },
      condition = "AMBIGUOUS_REFERENCE",
      parameters = Map(
        "name" -> "`num`",
        "referenceNames" -> "[`table1`.`num`, `table2`.`num`]"
      ),
      context = ExpectedContext(
        fragment = "approxQuantile", callSitePattern = getCurrentClassCallSitePattern)
    )
    checkError(
      exception = intercept[AnalysisException] {
        dfx.stat.cov("num", "num")
      },
      condition = "AMBIGUOUS_REFERENCE",
      parameters = Map(
        "name" -> "`num`",
        "referenceNames" -> "[`table1`.`num`, `table2`.`num`]"
      )
    )
    checkError(
      exception = intercept[AnalysisException] {
        dfx.stat.corr("num", "num")
      },
      condition = "AMBIGUOUS_REFERENCE",
      parameters = Map(
        "name" -> "`num`",
        "referenceNames" -> "[`table1`.`num`, `table2`.`num`]"
      )
    )
  }

  test("SPARK-40933 test cov & corr with null values and empty dataset") {
    val df1 = spark.range(0, 10)
      .withColumn("value", when(col("id") % 3 === 0, col("id")))
    assert(math.abs(df1.stat.cov("id", "value") - 5.0) < 1e-12)
    assert(math.abs(df1.stat.corr("id", "value") - 0.5120915564991891) < 1e-12)

    // empty dataframe
    val df2 = df1.where(col("id") < 0)
    assert(df2.stat.cov("id", "value") === 0)
    assert(df2.stat.corr("id", "value").isNaN)
  }

  test("covariance") {
    val df = Seq.tabulate(10)(i => (i, 2.0 * i, toLetter(i))).toDF("singles", "doubles", "letters")

    val results = df.stat.cov("singles", "doubles")
    assert(math.abs(results - 55.0 / 3) < 1e-12)
    intercept[IllegalArgumentException] {
      df.stat.cov("singles", "letters") // doesn't accept non-numerical dataTypes
    }
    val decimalData = Seq.tabulate(6)(i => (BigDecimal(i % 3), BigDecimal(i % 2))).toDF("a", "b")
    val decimalRes = decimalData.stat.cov("a", "b")
    assert(math.abs(decimalRes) < 1e-12)
  }

  test("approximate quantile") {
    val n = 1000
    val df = Seq.tabulate(n + 1)(i => (i, 2.0 * i)).toDF("singles", "doubles")

    val q1 = 0.5
    val q2 = 0.8
    val epsilons = List(0.1, 0.05, 0.001)

    for (epsilon <- epsilons) {
      val Array(single1) = df.stat.approxQuantile("singles", Array(q1), epsilon)
      val Array(double2) = df.stat.approxQuantile("doubles", Array(q2), epsilon)
      // Also make sure there is no regression by computing multiple quantiles at once.
      val Array(d1, d2) = df.stat.approxQuantile("doubles", Array(q1, q2), epsilon)
      val Array(s1, s2) = df.stat.approxQuantile("singles", Array(q1, q2), epsilon)

      val errorSingle = 1000 * epsilon
      val errorDouble = 2.0 * errorSingle

      assert(math.abs(single1 - q1 * n) <= errorSingle)
      assert(math.abs(double2 - 2 * q2 * n) <= errorDouble)
      assert(math.abs(s1 - q1 * n) <= errorSingle)
      assert(math.abs(s2 - q2 * n) <= errorSingle)
      assert(math.abs(d1 - 2 * q1 * n) <= errorDouble)
      assert(math.abs(d2 - 2 * q2 * n) <= errorDouble)

      // Multiple columns
      val Array(Array(ms1, ms2), Array(md1, md2)) =
        df.stat.approxQuantile(Array("singles", "doubles"), Array(q1, q2), epsilon)

      assert(math.abs(ms1 - q1 * n) <= errorSingle)
      assert(math.abs(ms2 - q2 * n) <= errorSingle)
      assert(math.abs(md1 - 2 * q1 * n) <= errorDouble)
      assert(math.abs(md2 - 2 * q2 * n) <= errorDouble)
    }

    // quantile should be in the range [0.0, 1.0]
    val e = intercept[IllegalArgumentException] {
      df.stat.approxQuantile(Array("singles", "doubles"), Array(q1, q2, -0.1), epsilons.head)
    }
    assert(e.getMessage.contains("percentile should be in the range [0.0, 1.0]"))

    // relativeError should be non-negative
    val e2 = intercept[IllegalArgumentException] {
      df.stat.approxQuantile(Array("singles", "doubles"), Array(q1, q2), -1.0)
    }
    assert(e2.getMessage.contains("Relative Error must be non-negative"))
  }

  test("approximate quantile 2: test relativeError greater than 1 return the same result as 1") {
    val n = 1000
    val df = Seq.tabulate(n)(i => (i, 2.0 * i)).toDF("singles", "doubles")

    val q1 = 0.5
    val q2 = 0.8
    val epsilons = List(2.0, 5.0, 100.0, Double.PositiveInfinity)

    val Array(single1_1) = df.stat.approxQuantile("singles", Array(q1), 1.0)
    val Array(s1_1, s2_1) = df.stat.approxQuantile("singles", Array(q1, q2), 1.0)
    val Array(Array(ms1_1, ms2_1), Array(md1_1, md2_1)) =
      df.stat.approxQuantile(Array("singles", "doubles"), Array(q1, q2), 1.0)

    for (epsilon <- epsilons) {
      val Array(single1) = df.stat.approxQuantile("singles", Array(q1), epsilon)
      val Array(s1, s2) = df.stat.approxQuantile("singles", Array(q1, q2), epsilon)
      val Array(Array(ms1, ms2), Array(md1, md2)) =
        df.stat.approxQuantile(Array("singles", "doubles"), Array(q1, q2), epsilon)
      assert(single1_1 === single1)
      assert(s1_1 === s1)
      assert(s2_1 === s2)
      assert(ms1_1 === ms1)
      assert(ms2_1 === ms2)
      assert(md1_1 === md1)
      assert(md2_1 === md2)
    }
  }

  test("approximate quantile 3: test on NaN and null values") {
    val q1 = 0.5
    val q2 = 0.8
    val epsilon = 0.1
    val rows = spark.sparkContext.parallelize(Seq(Row(Double.NaN, 1.0, Double.NaN),
      Row(1.0, -1.0, null), Row(-1.0, Double.NaN, null), Row(Double.NaN, Double.NaN, null),
      Row(null, null, Double.NaN), Row(null, 1.0, null), Row(-1.0, null, Double.NaN),
      Row(Double.NaN, null, null)))
    val schema = StructType(Seq(StructField("input1", DoubleType, nullable = true),
      StructField("input2", DoubleType, nullable = true),
      StructField("input3", DoubleType, nullable = true)))
    val dfNaN = spark.createDataFrame(rows, schema)

    val resNaN1 = dfNaN.stat.approxQuantile("input1", Array(q1, q2), epsilon)
    assert(resNaN1.count(_.isNaN) === 0)

    val resNaN2 = dfNaN.stat.approxQuantile("input2", Array(q1, q2), epsilon)
    assert(resNaN2.count(_.isNaN) === 0)

    val resNaN3 = dfNaN.stat.approxQuantile("input3", Array(q1, q2), epsilon)
    assert(resNaN3.isEmpty)

    val resNaNAll = dfNaN.stat.approxQuantile(Array("input1", "input2", "input3"),
      Array(q1, q2), epsilon)
    assert(resNaNAll.flatten.count(_.isNaN) === 0)

    assert(resNaN1(0) === resNaNAll(0)(0))
    assert(resNaN1(1) === resNaNAll(0)(1))
    assert(resNaN2(0) === resNaNAll(1)(0))
    assert(resNaN2(1) === resNaNAll(1)(1))

    // return empty array for columns only containing null or NaN values
    assert(resNaNAll(2).isEmpty)

    // return empty array if the dataset is empty
    val res1 = dfNaN.selectExpr("*").limit(0)
      .stat.approxQuantile("input1", Array(q1, q2), epsilon)
    assert(res1.isEmpty)

    val res2 = dfNaN.selectExpr("*").limit(0)
      .stat.approxQuantile(Array("input1", "input2"), Array(q1, q2), epsilon)
    assert(res2(0).isEmpty)
    assert(res2(1).isEmpty)
  }

  // SPARK-22957: check for 32bit overflow when computing rank.
  // ignored - takes 4 minutes to run.
  ignore("approx quantile 4: test for Int overflow") {
    val res = spark.range(3000000000L).stat.approxQuantile("id", Array(0.8, 0.9), 0.05)
    assert(res(0) > 2200000000.0)
    assert(res(1) > 2200000000.0)
  }

  test("crosstab") {
    withSQLConf(SQLConf.SUPPORT_QUOTED_REGEX_COLUMN_NAME.key -> "false") {
      val rng = new Random()
      val data = Seq.tabulate(25)(i => (rng.nextInt(5), rng.nextInt(10)))
      val df = data.toDF("a", "b")
      val crosstab = df.stat.crosstab("a", "b")
      val columnNames = crosstab.schema.fieldNames
      assert(columnNames(0) === "a_b")
      // reduce by key
      val expected = data.map(t => (t, 1)).groupBy(_._1).transform((_, v) => v.length)
      val rows = crosstab.collect()
      rows.foreach { row =>
        val i = row.getString(0).toInt
        for (col <- 1 until columnNames.length) {
          val j = columnNames(col).toInt
          assert(row.getLong(col) === expected.getOrElse((i, j), 0).toLong)
        }
      }
    }
  }

  test("special crosstab elements (., '', null, ``)") {
    withSQLConf(SQLConf.SUPPORT_QUOTED_REGEX_COLUMN_NAME.key -> "false") {
      val data = Seq(
        ("a", Double.NaN, "ho"),
        (null, 2.0, "ho"),
        ("a.b", Double.NegativeInfinity, ""),
        ("b", Double.PositiveInfinity, "`ha`"),
        ("a", 1.0, null)
      )
      val df = data.toDF("1", "2", "3")
      val ct1 = df.stat.crosstab("1", "2")
      // column fields should be 1 + distinct elements of second column
      assert(ct1.schema.fields.length === 6)
      assert(ct1.collect().length === 4)
      val ct2 = df.stat.crosstab("1", "3")
      assert(ct2.schema.fields.length === 5)
      assert(ct2.schema.fieldNames.contains("ha"))
      assert(ct2.collect().length === 4)
      val ct3 = df.stat.crosstab("3", "2")
      assert(ct3.schema.fields.length === 6)
      assert(ct3.schema.fieldNames.contains("NaN"))
      assert(ct3.schema.fieldNames.contains("Infinity"))
      assert(ct3.schema.fieldNames.contains("-Infinity"))
      assert(ct3.collect().length === 4)
      val ct4 = df.stat.crosstab("3", "1")
      assert(ct4.schema.fields.length === 5)
      assert(ct4.schema.fieldNames.contains("null"))
      assert(ct4.schema.fieldNames.contains("a.b"))
      assert(ct4.collect().length === 4)
      // A VARIANT JSON null casts to NULL but remains separate from a SQL NULL.
      val v = sql("SELECT parse_json(j) AS v, 'a' AS l FROM VALUES ('null'), (NULL), ('1') AS t(j)")
      checkAnswer(v.stat.crosstab("v", "l"), Seq(Row("1", 1L), Row("null", 1L), Row(null, 1L)))
      val pivoted = v.stat.crosstab("l", "v")
      assert(pivoted.columns.toSeq.sorted === Seq("1", "l_v", "null", "null"))
      checkAnswer(pivoted, Row("a", 1L, 1L, 1L))
      val quoted = Seq(("x", "p")).toDF("a.b", "back`tick")
        .stat.crosstab("`a.b`", "`back``tick`")
      assert(quoted.columns.toSeq === Seq("`a.b`_`back``tick`", "p"))
      checkAnswer(quoted, Row("x", 1L))
    }
  }

  test("crosstab with an unknown column fails with an unresolved column error") {
    val df = Seq(("x", "y", "z")).toDF("a", "missin", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df.stat.crosstab("missing", "b").collect()
      },
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = "42703",
      parameters = Map("objectName" -> "`missing`", "proposal" -> "`missin`, `a`, `b`"),
      context = ExpectedContext(
        fragment = "crosstab", callSitePattern = getCurrentClassCallSitePattern))
  }

  test("SPARK-62938: crosstab counts values that are not valid UTF-8") {
    // crosstab casts the BINARY values to STRING values that are not valid UTF-8. Each one is
    // counted under a column named with U+FFFD for each ill-formed subsequence, so X'61FF'
    // shares the column of the valid X'61EFBFBD', and X'E96080' gets the column named by two
    // U+FFFD chars once its backtick is removed. Valid values lose their backticks, and nulls
    // are counted under the column named null.
    val replacement = 0xFFFD.toChar.toString
    val data = Seq(
      Array[Byte](0x61, 0xFF.toByte) -> 2,
      Array[Byte](0x61, 0xEF.toByte, 0xBF.toByte, 0xBD.toByte) -> 3,
      Array[Byte](0xE9.toByte, 0x60, 0x80.toByte) -> 4,
      "b`c".getBytes(StandardCharsets.UTF_8) -> 1,
      "d".getBytes(StandardCharsets.UTF_8) -> 1,
      (null: Array[Byte]) -> 2)
    val df = data.flatMap { case (bytes, n) => Seq.fill(n)(("x", bytes)) }.toDF("k", "v")
    val ct = df.stat.crosstab("k", "v")
    assert(ct.schema.fieldNames.toSeq ===
      Seq("k_v", "a" + replacement, "bc", "d", "null", replacement * 2))
    checkAnswer(ct, Row("x", 5L, 1L, 1L, 2L, 4L))
  }

  test("SPARK-62938: crosstab computes its pivot value without a validity check") {
    // The pivot expression of crosstab, which names a null value "null".
    def pivotExpressions(ct: DataFrame): Seq[CaseWhen] = ct.queryExecution.analyzed.flatMap {
      _.expressions.flatMap(_.collect {
        case c @ CaseWhen(Seq((IsNull(a: AttributeReference), _)), _) if a.name == "v" => c
      })
    }
    val strings = Seq(("x", "a"), ("x", "b`c")).toDF("k", "v").stat.crosstab("k", "v")
    assert(pivotExpressions(strings).nonEmpty)
    assert(!strings.queryExecution.analyzed.exists {
      _.expressions.exists(_.exists(_.isInstanceOf[IsValidUTF8]))
    })
    checkAnswer(strings, Row("x", 1L, 1L))

    val ints = Seq(("x", 1), ("x", 2)).toDF("k", "v").stat.crosstab("k", "v")
    val intPivotExpressions = pivotExpressions(ints)
    assert(intPivotExpressions.nonEmpty)
    intPivotExpressions.foreach { pivotExpression =>
      val casts = pivotExpression.collect {
        case c @ Cast(a: AttributeReference, _, _, _) if a.name == "v" => c
      }
      assert(casts.length === 1, pivotExpression)
    }
    checkAnswer(ints, Row("x", 1L, 1L))
  }

  test("Frequent Items") {
    val rows = Seq.tabulate(1000) { i =>
      if (i % 3 == 0) (1, toLetter(1), -1.0) else (i, toLetter(i), i * -1.0)
    }
    val df = rows.toDF("numbers", "letters", "negDoubles")

    val results = df.stat.freqItems(Array("numbers", "letters"), 0.1)
    val items = results.collect().head
    assert(items.getSeq[Int](0).contains(1))
    assert(items.getSeq[String](1).contains(toLetter(1)))

    val singleColResults = df.stat.freqItems(Array("negDoubles"), 0.1)
    val items2 = singleColResults.collect().head
    assert(items2.getSeq[Double](0).contains(-1.0))
  }

  test("Frequent Items 2") {
    val rows = sparkContext.parallelize(Seq.empty[Int], 4)
    // this is a regression test, where when merging partitions, we omitted values with higher
    // counts than those that existed in the map when the map was full. This test should also fail
    // if anything like SPARK-9614 is observed once again
    val df = rows.mapPartitionsWithIndex { (idx, iter) =>
      if (idx == 3) { // must come from one of the later merges, therefore higher partition index
        Iterator("3", "3", "3", "3", "3")
      } else {
        Iterator("0", "1", "2", "3", "4")
      }
    }.toDF("a")
    val results = df.stat.freqItems(Array("a"), 0.25)
    val items = results.collect().head.getSeq[String](0)
    assert(items.contains("3"))
    assert(items.length === 1)
  }

  test("SPARK-15709: Prevent `UnsupportedOperationException: empty.min` in `freqItems`") {
    val ds = spark.createDataset(Seq(1, 2, 2, 3, 3, 3))

    intercept[IllegalArgumentException] {
      ds.stat.freqItems(Seq("value"), 0)
    }
    intercept[IllegalArgumentException] {
      ds.stat.freqItems(Seq("value"), 2)
    }
  }

  test("SPARK-28818: Respect original column nullability in `freqItems`") {
    val rows = spark.sparkContext.parallelize(
      Seq(Row("1", "a"), Row("2", null), Row("3", "b"))
    )
    val schema = StructType(Seq(
      StructField("non_null", StringType, false),
      StructField("nullable", StringType, true)
    ))
    val df = spark.createDataFrame(rows, schema)

    val result = df.stat.freqItems(df.columns)

    val nonNullableDataType = result.schema("non_null_freqItems").dataType.asInstanceOf[ArrayType]
    val nullableDataType = result.schema("nullable_freqItems").dataType.asInstanceOf[ArrayType]

    assert(nonNullableDataType.containsNull == false)
    assert(nullableDataType.containsNull == true)
    // Original bug was a NullPointerException exception caused by calling collect(), test for this
    val resultRow = result.collect()(0)

    assert(resultRow.get(0).asInstanceOf[scala.collection.Seq[String]].toSet == Set("1", "2", "3"))
    assert(resultRow.get(1).asInstanceOf[scala.collection.Seq[String]].toSet == Set("a", "b", null))
  }

  test("SPARK-59898: freqItems compares BinaryType values by content") {
    // Every row holds the same value, each in its own byte array. Without the fix, the value
    // came back n % 3 times: twice for 11 rows and not at all for 12.
    Seq(11, 12).foreach { n =>
      val df = Seq.fill(n)(Array[Byte](1, 2)).toDF("b")
      val items = df.stat.freqItems(Array("b"), 0.5).collect().head.getSeq[Array[Byte]](0)
      assert(items.map(_.toSeq) === Seq(Seq[Byte](1, 2)))
    }
    // A value in half of the rows, among distinct values spread across partitions, is found.
    val distinct = $"id".cast("string").cast("binary")
    val skewed = spark.range(0, 100, 1, 4)
      .select(when($"id" % 2 === 0, lit(Array[Byte](1, 2))).otherwise(distinct).as("b"))
    val items = skewed.stat.freqItems(Array("b"), 0.4).collect().head.getSeq[Array[Byte]](0)
    assert(items.map(_.toSeq).contains(Seq[Byte](1, 2)))
  }

  test("SPARK-59898: collect_frequent_items keys BinaryType values by content") {
    val agg = new CollectFrequentItems(BoundReference(0, BinaryType, nullable = true), 10)
    def items(buffer: mutable.Map[Any, Long]): Seq[Option[Seq[Byte]]] =
      agg.eval(buffer).asInstanceOf[ArrayData].toObjectArray(BinaryType).toSeq
        .map(v => Option(v.asInstanceOf[Array[Byte]]).map(_.toSeq))
        .sortBy(_.map(_.mkString(",")))
    val buffer = agg.createAggregationBuffer()
    (1 to 3).foreach(_ => agg.update(buffer, InternalRow(Array[Byte](1, 2))))
    (1 to 2).foreach(_ => agg.update(buffer, InternalRow(Array[Byte](3, 4))))
    agg.update(buffer, InternalRow(null))
    // Equal values share a key, and distinct values keep separate keys.
    val expected = Seq(None, Some(Seq[Byte](1, 2)), Some(Seq[Byte](3, 4)))
    assert(items(buffer) === expected)
    // Keys read back from a serialized buffer match keys added by update.
    val roundTripped = agg.deserialize(agg.serialize(buffer))
    assert(items(roundTripped) === expected)
    agg.merge(buffer, roundTripped)
    assert(items(buffer) === expected)
    // A buffer serialized before this fix can hold equal keys, whose counts are added up.
    val legacy = mutable.Map[Any, Long](Array[Byte](1, 2) -> 1L, Array[Byte](1, 2) -> 1L)
    assert(legacy.size === 2)
    assert(agg.deserialize(agg.serialize(legacy)).values.toSeq === Seq(2L))
  }

  test("sampleBy") {
    val df = spark.range(0, 100).select((col("id") % 3).as("key"))
    val sampled = df.stat.sampleBy("key", Map(0 -> 0.1, 1 -> 0.2), 0L)
    checkAnswer(
      sampled.groupBy("key").count().orderBy("key"),
      Seq(Row(0, 1), Row(1, 6)))
  }

  test("sampleBy one column") {
    val df = spark.range(0, 100).select((col("id") % 3).as("key"))
    val sampled = df.stat.sampleBy($"key", Map(0 -> 0.1, 1 -> 0.2), 0L)
    checkAnswer(
      sampled.groupBy("key").count().orderBy("key"),
      Seq(Row(0, 1), Row(1, 6)))
  }

  test("sampleBy multiple columns") {
    val df = spark.range(0, 100)
      .select(lit("Foo").as("name"), (col("id") % 3).as("key"))
    val sampled = df.stat.sampleBy(
      struct($"name", $"key"), Map(Row("Foo", 0) -> 0.1, Row("Foo", 1) -> 0.2), 0L)
    checkAnswer(
      sampled.groupBy("key").count().orderBy("key"),
      Seq(Row(0, 1), Row(1, 6)))
  }

  // This test case only verifies that `DataFrame.countMinSketch()` methods do return
  // `CountMinSketch`es that meet required specs.  Test cases for `CountMinSketch` can be found in
  // `CountMinSketchSuite` in project spark-sketch.
  test("countMinSketch") {
    val df = spark.range(1000)

    val sketch1 = df.stat.countMinSketch("id", depth = 10, width = 20, seed = 42)
    assert(sketch1.totalCount() === 1000)
    assert(sketch1.depth() === 10)
    assert(sketch1.width() === 20)

    val sketch2 = df.stat.countMinSketch($"id", depth = 10, width = 20, seed = 42)
    assert(sketch2.totalCount() === 1000)
    assert(sketch2.depth() === 10)
    assert(sketch2.width() === 20)

    val sketch3 = df.stat.countMinSketch("id", eps = 0.001, confidence = 0.99, seed = 42)
    assert(sketch3.totalCount() === 1000)
    assert(sketch3.relativeError() === 0.001)
    assert(sketch3.confidence() === 0.99 +- 5e-3)

    val sketch4 = df.stat.countMinSketch($"id", eps = 0.001, confidence = 0.99, seed = 42)
    assert(sketch4.totalCount() === 1000)
    assert(sketch4.relativeError() === 0.001 +- 1e04)
    assert(sketch4.confidence() === 0.99 +- 5e-3)

    intercept[AnalysisException] {
      df.select($"id" cast DoubleType as "id")
        .stat
        .countMinSketch($"id", depth = 10, width = 20, seed = 42)
    }
  }

  // This test only verifies some basic requirements, more correctness tests can be found in
  // `BloomFilterSuite` in project spark-sketch.
  test("Bloom filter") {
    val df = spark.range(1000)

    // `expectedFpp` estimates the probability from the share of set bits. For a filter of its
    // expected number of items at 3%, that is 2.9% on average, with a deviation of about 0.1%.
    val filter1 = df.stat.bloomFilter("id", 1000, 0.03)
    assert(filter1.expectedFpp() - 0.03 < 2e-3)
    assert(0.until(1000).forall(filter1.mightContain))

    val filter2 = df.stat.bloomFilter($"id" * 3, 1000, 0.03)
    assert(filter2.expectedFpp() - 0.03 < 2e-3)
    assert(0.until(1000).forall(i => filter2.mightContain(i * 3)))

    val filter3 = df.stat.bloomFilter("id", 1000, 64 * 5)
    assert(filter3.bitSize() == 64 * 5)
    assert(0.until(1000).forall(filter3.mightContain))

    val filter4 = df.stat.bloomFilter($"id" * 3, 1000, 64 * 5)
    assert(filter4.bitSize() == 64 * 5)
    assert(0.until(1000).forall(i => filter4.mightContain(i * 3)))
  }

  test("SPARK-62645: the max numbers of items and bits of runtime bloom filters do not cap " +
      "bloomFilter") {
    withSQLConf(
        SQLConf.RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS.key -> "10",
        SQLConf.RUNTIME_BLOOM_FILTER_MAX_NUM_BITS.key -> "64") {
      val filter = spark.range(1000).stat.bloomFilter("id", 1000, 0.03)
      // The bits that 1000 items need for 3%, rounded up to 64-bit words.
      assert(filter.bitSize() == 7360)
      assert(filter.expectedFpp() < 0.04)
    }
  }

  test("SPARK-62714: bloomFilter with zero items or bits reports a range that excludes zero") {
    val df = spark.range(1000)
    checkError(
      exception = intercept[AnalysisException] {
        df.stat.bloomFilter("id", 0L, 0.03)
      },
      condition = "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE",
      parameters = Map(
        "sqlExpr" -> "\"bloom_filter_agg(id, 0, 0)\"",
        "exprName" -> "estimatedNumItems",
        "valueRange" -> s"(0, ${Long.MaxValue}]",
        "currentValue" -> "0L"),
      context = ExpectedContext(
        fragment = "bloomFilter", callSitePattern = getCurrentClassCallSitePattern))
    checkError(
      exception = intercept[AnalysisException] {
        df.stat.bloomFilter("id", 1000L, 0L)
      },
      condition = "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE",
      parameters = Map(
        "sqlExpr" -> "\"bloom_filter_agg(id, 1000, 0)\"",
        "exprName" -> "numBits",
        "valueRange" -> s"(0, ${Long.MaxValue}]",
        "currentValue" -> "0L"),
      context = ExpectedContext(
        fragment = "bloomFilter", callSitePattern = getCurrentClassCallSitePattern))
  }

  test("SPARK-34165: Add count_distinct to summary") {
    val person3: DataFrame = Seq(
      ("Luis", 1, 99),
      ("Luis", 16, 99),
      ("Luis", 16, 176),
      ("Fernando", 32, 99),
      ("Fernando", 32, 164),
      ("David", 60, 99),
      ("Amy", 24, 99)).toDF("name", "age", "height")
    val summaryDF = person3.summary("count", "count_distinct")

    val summaryResult = Seq(
      Row("count", "7", "7", "7"),
      Row("count_distinct", "4", "5", "3"))

    def getSchemaAsSeq(df: DataFrame): Seq[String] = df.schema.map(_.name)
    assert(getSchemaAsSeq(summaryDF) === Seq("summary", "name", "age", "height"))
    checkAnswer(summaryDF, summaryResult)

    val approxSummaryDF = person3.summary("count", "approx_count_distinct")
    val approxSummaryResult = Seq(
      Row("count", "7", "7", "7"),
      Row("approx_count_distinct", "4", "5", "3"))
    assert(getSchemaAsSeq(summaryDF) === Seq("summary", "name", "age", "height"))
    checkAnswer(approxSummaryDF, approxSummaryResult)
  }

  test("summary advanced") {
    import org.apache.spark.util.ArrayImplicits._
    val person2: DataFrame = Seq(
      ("Bob", 16, 176),
      ("Alice", 32, 164),
      ("David", 60, 192),
      ("Amy", 24, 180)).toDF("name", "age", "height")

    val stats = Array("count", "50.01%", "max", "mean", "min", "25%")
    val orderMatters = person2.summary(stats.toImmutableArraySeq: _*)
    assert(orderMatters.collect().map(_.getString(0)) === stats)

    val onlyPercentiles = person2.summary("0.1%", "99.9%")
    assert(onlyPercentiles.count() === 2)

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        person2.summary("foo")
      },
      condition = "UNRECOGNIZED_STATISTIC",
      parameters = Map("stats" -> "'foo'")
    )

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        person2.summary("foo%")
      },
      condition = "UNRECOGNIZED_STATISTIC",
      parameters = Map("stats" -> "'foo%'")
    )
  }

  test("SPARK-19691 Calculating percentile of decimal column fails with ClassCastException") {
    val df = spark.range(1).selectExpr("CAST(id as DECIMAL) as x").selectExpr("percentile(x, 0.5)")
    checkAnswer(df, Row(BigDecimal(0)) :: Nil)
  }

  test("SPARK-57849: DataFrame approxQuantile should support time type columns") {
    val df = sql(
      "SELECT * FROM VALUES (CAST('06:00:00' AS TIME(9))), (CAST('06:00:00' AS TIME(9))), " +
        "(CAST('08:00:00' AS TIME(9))), (CAST('08:00:00' AS TIME(9))), " +
        "(CAST('08:00:00' AS TIME(9))), (CAST('10:00:00' AS TIME(9)));"
    )

    val res = df.stat.approxQuantile("col1", Array(0.1, 0.5, 0.9), 0.01)
    assert(res.length === 3)
    assert(res.count(_.isNaN) === 0)
    assert(res(1) === 28800.0)
  }

  test("SPARK-57849: DataFrame approxQuantile on TIME preserves sub-second precision") {
    val df = sql(
      "SELECT * FROM VALUES (CAST('00:00:00.000000001' AS TIME(9))), " +
        "(CAST('23:59:59.999999999' AS TIME(9)));"
    )

    val Array(min, max) = df.stat.approxQuantile("col1", Array(0.0, 1.0), 0.0)
    assert(min === 1e-9 +- 1e-12)
    assert(max === 86399.999999999 +- 1e-6)
  }

  test("SPARK-57849: summary() computes typed TIME percentiles") {
    val df = sql(
      "SELECT * FROM VALUES (CAST('06:00:00' AS TIME(9))), (CAST('08:00:00' AS TIME(9))), " +
        "(CAST('10:00:00' AS TIME(9))) AS tab(t);"
    )
    val expectedMedian = df.selectExpr("CAST(t AS STRING)").as[String].collect().sorted.apply(1)

    val summaryDf = df.summary("min", "50%", "max")
    val median = summaryDf.filter($"summary" === "50%").select("t").head().getString(0)
    assert(median === expectedMedian)
  }

  test("SPARK-57849: summary() nulls out mean/stddev for TIME columns") {
    val df = sql("SELECT * FROM VALUES (CAST('06:00:00' AS TIME(9))) AS tab(t);")

    val summaryDf = df.summary("mean", "stddev")
    val values = summaryDf.select("t").collect().map(_.getString(0))
    assert(values === Array(null, null))
  }

  test("SPARK-57849: describe() includes TIME columns") {
    val df = sql(
      "SELECT * FROM VALUES (CAST('06:00:00' AS TIME(9))), (CAST('08:00:00' AS TIME(9))), " +
        "(CAST('10:00:00' AS TIME(9))) AS tab(t);"
    )

    val describeDf = df.describe("t")
    val min = describeDf.filter($"summary" === "min").select("t").head().getString(0)
    val max = describeDf.filter($"summary" === "max").select("t").head().getString(0)
    assert(min === "06:00:00")
    assert(max === "10:00:00")
  }
}


class DataFrameStatPerfSuite extends SharedSparkSession with Logging {

  // Turn on this test if you want to test the performance of approximate quantiles.
  ignore("computing quantiles should not take much longer than describe()") {
    val df = spark.range(5000000L).toDF("col1").cache()
    def seconds(f: => Any): Double = {
      // Do some warmup
      logDebug("warmup...")
      for (i <- 1 to 10) {
        df.count()
        f
      }
      logDebug("execute...")
      // Do it 10 times and report median
      val times = (1 to 10).map { i =>
        val start = System.nanoTime()
        f
        val end = System.nanoTime()
        (end - start) / 1e9
      }
      logDebug("execute done")
      times.sum / times.length.toDouble
    }

    logDebug("*** Normal describe ***")
    val t1 = seconds { df.describe() }
    logDebug(s"T1 = $t1")
    logDebug("*** Just quantiles ***")
    val t2 = seconds {
      StatFunctions.multipleApproxQuantiles(df, Seq("col1"), Seq(0.1, 0.25, 0.5, 0.75, 0.9), 0.01)
    }
    logDebug(s"T1 = $t1, T2 = $t2")
  }

}
