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

import java.sql.{Date, Timestamp}
import java.util.Locale

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression}
import org.apache.spark.sql.catalyst.optimizer.RemoveNoopUnion
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Union}
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, KeyedPartitioning, Partitioning, PartitioningCollection, UnknownPartitioning}
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
import org.apache.spark.sql.execution.{LeafExecNode, SparkPlan, UnionExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.{ExamplePoint, ExamplePointUDT, SharedSparkSession, SQLTestData}
import org.apache.spark.sql.test.SQLTestData.NullStrings
import org.apache.spark.sql.types._
import org.apache.spark.util.ArrayImplicits._

class DataFrameSetOperationsSuite extends SharedSparkSession with AdaptiveSparkPlanHelper {
  import testImplicits._

  test("except") {
    checkAnswer(
      lowerCaseData.except(upperCaseData),
      Row(1, "a") ::
        Row(2, "b") ::
        Row(3, "c") ::
        Row(4, "d") :: Nil)
    checkAnswer(lowerCaseData.except(lowerCaseData), Nil)
    checkAnswer(upperCaseData.except(upperCaseData), Nil)

    // check null equality
    checkAnswer(
      nullInts.except(nullInts.filter("0 = 1")),
      nullInts)
    checkAnswer(
      nullInts.except(nullInts),
      Nil)

    // check if values are de-duplicated
    checkAnswer(
      allNulls.except(allNulls.filter("0 = 1")),
      Row(null) :: Nil)
    checkAnswer(
      allNulls.except(allNulls),
      Nil)

    // check if values are de-duplicated
    val df = Seq(("id1", 1), ("id1", 1), ("id", 1), ("id1", 2)).toDF("id", "value")
    checkAnswer(
      df.except(df.filter("0 = 1")),
      Row("id1", 1) ::
        Row("id", 1) ::
        Row("id1", 2) :: Nil)

    // check if the empty set on the left side works
    checkAnswer(
      allNulls.filter("0 = 1").except(allNulls),
      Nil)
  }

  test("SPARK-23274: except between two projects without references used in filter") {
    val df = Seq((1, 2, 4), (1, 3, 5), (2, 2, 3), (2, 4, 5)).toDF("a", "b", "c")
    val df1 = df.filter($"a" === 1)
    val df2 = df.filter($"a" === 2)
    checkAnswer(df1.select("b").except(df2.select("b")), Row(3) :: Nil)
    checkAnswer(df1.select("b").except(df2.select("c")), Row(2) :: Nil)
  }

  test("except distinct - SQL compliance") {
    val df_left = Seq(1, 2, 2, 3, 3, 4).toDF("id")
    val df_right = Seq(1, 3).toDF("id")

    checkAnswer(
      df_left.except(df_right),
      Row(2) :: Row(4) :: Nil
    )
  }

  test("except - nullability") {
    val nonNullableInts = Seq(Tuple1(11), Tuple1(3)).toDF()
    assert(nonNullableInts.schema.forall(!_.nullable))

    val df1 = nonNullableInts.except(nullInts)
    checkAnswer(df1, Row(11) :: Nil)
    assert(df1.schema.forall(!_.nullable))

    val df2 = nullInts.except(nonNullableInts)
    checkAnswer(df2, Row(1) :: Row(2) :: Row(null) :: Nil)
    assert(df2.schema.forall(_.nullable))

    val df3 = nullInts.except(nullInts)
    checkAnswer(df3, Nil)
    assert(df3.schema.forall(_.nullable))

    val df4 = nonNullableInts.except(nonNullableInts)
    checkAnswer(df4, Nil)
    assert(df4.schema.forall(!_.nullable))
  }

  test("except all") {
    checkAnswer(
      lowerCaseData.exceptAll(upperCaseData),
      Row(1, "a") ::
        Row(2, "b") ::
        Row(3, "c") ::
        Row(4, "d") :: Nil)
    checkAnswer(lowerCaseData.exceptAll(lowerCaseData), Nil)
    checkAnswer(upperCaseData.exceptAll(upperCaseData), Nil)

    // check null equality
    checkAnswer(
      nullInts.exceptAll(nullInts.filter("0 = 1")),
      nullInts)
    checkAnswer(
      nullInts.exceptAll(nullInts),
      Nil)

    // check that duplicate values are preserved
    checkAnswer(
      allNulls.exceptAll(allNulls.filter("0 = 1")),
      Row(null) :: Row(null) :: Row(null) :: Row(null) :: Nil)
    checkAnswer(
      allNulls.exceptAll(allNulls.limit(2)),
      Row(null) :: Row(null) :: Nil)

    // check that duplicates are retained.
    val df = spark.sparkContext.parallelize(
      NullStrings(1, "id1") ::
        NullStrings(1, "id1") ::
        NullStrings(2, "id1") ::
        NullStrings(3, null) :: Nil).toDF("id", "value")

    checkAnswer(
      df.exceptAll(df.filter("0 = 1")),
      Row(1, "id1") ::
        Row(1, "id1") ::
        Row(2, "id1") ::
        Row(3, null) :: Nil)

    // check if the empty set on the left side works
    checkAnswer(
      allNulls.filter("0 = 1").exceptAll(allNulls),
      Nil)

  }

  test("exceptAll - nullability") {
    val nonNullableInts = Seq(Tuple1(11), Tuple1(3)).toDF()
    assert(nonNullableInts.schema.forall(!_.nullable))

    val df1 = nonNullableInts.exceptAll(nullInts)
    checkAnswer(df1, Row(11) :: Nil)
    assert(df1.schema.forall(!_.nullable))

    val df2 = nullInts.exceptAll(nonNullableInts)
    checkAnswer(df2, Row(1) :: Row(2) :: Row(null) :: Nil)
    assert(df2.schema.forall(_.nullable))

    val df3 = nullInts.exceptAll(nullInts)
    checkAnswer(df3, Nil)
    assert(df3.schema.forall(_.nullable))

    val df4 = nonNullableInts.exceptAll(nonNullableInts)
    checkAnswer(df4, Nil)
    assert(df4.schema.forall(!_.nullable))
  }

  test("intersect") {
    checkAnswer(
      lowerCaseData.intersect(lowerCaseData),
      Row(1, "a") ::
        Row(2, "b") ::
        Row(3, "c") ::
        Row(4, "d") :: Nil)
    checkAnswer(lowerCaseData.intersect(upperCaseData), Nil)

    // check null equality
    checkAnswer(
      nullInts.intersect(nullInts),
      Row(1) ::
        Row(2) ::
        Row(3) ::
        Row(null) :: Nil)

    // check if values are de-duplicated
    checkAnswer(
      allNulls.intersect(allNulls),
      Row(null) :: Nil)

    // check if values are de-duplicated
    val df = Seq(("id1", 1), ("id1", 1), ("id", 1), ("id1", 2)).toDF("id", "value")
    checkAnswer(
      df.intersect(df),
      Row("id1", 1) ::
        Row("id", 1) ::
        Row("id1", 2) :: Nil)
  }

  test("intersect - nullability") {
    val nonNullableInts = Seq(Tuple1(1), Tuple1(3)).toDF()
    assert(nonNullableInts.schema.forall(!_.nullable))

    val df1 = nonNullableInts.intersect(nullInts)
    checkAnswer(df1, Row(1) :: Row(3) :: Nil)
    assert(df1.schema.forall(!_.nullable))

    val df2 = nullInts.intersect(nonNullableInts)
    checkAnswer(df2, Row(1) :: Row(3) :: Nil)
    assert(df2.schema.forall(!_.nullable))

    val df3 = nullInts.intersect(nullInts)
    checkAnswer(df3, Row(1) :: Row(2) :: Row(3) :: Row(null) :: Nil)
    assert(df3.schema.forall(_.nullable))

    val df4 = nonNullableInts.intersect(nonNullableInts)
    checkAnswer(df4, Row(1) :: Row(3) :: Nil)
    assert(df4.schema.forall(!_.nullable))
  }

  test("intersectAll") {
    checkAnswer(
      lowerCaseDataWithDuplicates.intersectAll(lowerCaseDataWithDuplicates),
      Row(1, "a") ::
        Row(2, "b") ::
        Row(2, "b") ::
        Row(3, "c") ::
        Row(3, "c") ::
        Row(3, "c") ::
        Row(4, "d") :: Nil)
    checkAnswer(lowerCaseData.intersectAll(upperCaseData), Nil)

    // check null equality
    checkAnswer(
      nullInts.intersectAll(nullInts),
      Row(1) ::
        Row(2) ::
        Row(3) ::
        Row(null) :: Nil)

    // Duplicate nulls are preserved.
    checkAnswer(
      allNulls.intersectAll(allNulls),
      Row(null) :: Row(null) :: Row(null) :: Row(null) :: Nil)

    val df_left = Seq(1, 2, 2, 3, 3, 4).toDF("id")
    val df_right = Seq(1, 2, 2, 3).toDF("id")

    checkAnswer(
      df_left.intersectAll(df_right),
      Row(1) :: Row(2) :: Row(2) :: Row(3) :: Nil)
  }

  test("intersectAll - nullability") {
    val nonNullableInts = Seq(Tuple1(1), Tuple1(3)).toDF()
    assert(nonNullableInts.schema.forall(!_.nullable))

    val df1 = nonNullableInts.intersectAll(nullInts)
    checkAnswer(df1, Row(1) :: Row(3) :: Nil)
    assert(df1.schema.forall(!_.nullable))

    val df2 = nullInts.intersectAll(nonNullableInts)
    checkAnswer(df2, Row(1) :: Row(3) :: Nil)
    assert(df2.schema.forall(!_.nullable))

    val df3 = nullInts.intersectAll(nullInts)
    checkAnswer(df3, Row(1) :: Row(2) :: Row(3) :: Row(null) :: Nil)
    assert(df3.schema.forall(_.nullable))

    val df4 = nonNullableInts.intersectAll(nonNullableInts)
    checkAnswer(df4, Row(1) :: Row(3) :: Nil)
    assert(df4.schema.forall(!_.nullable))
  }

  test("SPARK-10539: Project should not be pushed down through Intersect or Except") {
    val df1 = (1 to 100).map(Tuple1.apply).toDF("i")
    val df2 = (1 to 30).map(Tuple1.apply).toDF("i")
    val intersect = df1.intersect(df2)
    val except = df1.except(df2)
    assert(intersect.count() === 30)
    assert(except.count() === 70)
  }

  test("SPARK-10740: handle nondeterministic expressions correctly for set operations") {
    val df1 = (1 to 20).map(Tuple1.apply).toDF("i")
    val df2 = (1 to 10).map(Tuple1.apply).toDF("i")

    // When generating expected results at here, we need to follow the implementation of
    // Rand expression.
    def expected(df: DataFrame): Seq[Row] =
      df.select($"i", rand(7) * 10).as[(Long, Double)].collect()
        .filter(r => r._1 < r._2).map(r => Row(r._1)).toImmutableArraySeq

    val union = df1.union(df2)
    checkAnswer(
      union.filter($"i" < rand(7) * 10),
      expected(union)
    )
    checkAnswer(
      union.select(rand(7)),
      union.rdd.collectPartitions().zipWithIndex.flatMap {
        case (data, index) =>
          val rng = new org.apache.spark.util.random.XORShiftRandom(7 + index)
          data.map(_ => rng.nextDouble()).map(i => Row(i))
      }.toImmutableArraySeq
    )

    val intersect = df1.intersect(df2)
    checkAnswer(
      intersect.filter($"i" < rand(7) * 10),
      expected(intersect)
    )

    val except = df1.except(df2)
    checkAnswer(
      except.filter($"i" < rand(7) * 10),
      expected(except)
    )
  }

  test("SPARK-17123: Performing set operations that combine non-scala native types") {
    val dates = Seq(
      (new Date(0), BigDecimal.valueOf(1), new Timestamp(2)),
      (new Date(3), BigDecimal.valueOf(4), new Timestamp(5))
    ).toDF("date", "timestamp", "decimal")

    val widenTypedRows = Seq(
      (new Timestamp(2), 10.5D, "2021-01-01 00:00:00")
    ).toDF("date", "timestamp", "decimal")

    dates.union(widenTypedRows).collect()
    dates.except(widenTypedRows).collect()
    dates.intersect(widenTypedRows).collect()
  }

  test("SPARK-50373 - cannot run set operations with variant type") {
    val df = sql("select parse_json(case when id = 0 then 'null' else '1' end)" +
      " as v, id % 5 as id from range(0, 100, 1, 5)")
    checkError(
      exception = intercept[AnalysisException](df.intersect(df)),
      condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE",
      parameters = Map(
        "colName" -> "`v`",
        "dataType" -> "\"VARIANT\"")
    )
    checkError(
      exception = intercept[AnalysisException](df.except(df)),
      condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE",
      parameters = Map(
        "colName" -> "`v`",
        "dataType" -> "\"VARIANT\"")
    )
    checkError(
      exception = intercept[AnalysisException](df.distinct()),
      condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE",
      parameters = Map(
        "colName" -> "`v`",
        "dataType" -> "\"VARIANT\""))
    checkError(
      exception = intercept[AnalysisException](df.dropDuplicates()),
      condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE",
      parameters = Map(
        "colName" -> "`v`",
        "dataType" -> "\"VARIANT\""))
    withTempView("tv") {
      df.createOrReplaceTempView("tv")
      checkError(
        exception = intercept[AnalysisException](sql("SELECT DISTINCT v FROM tv")),
        condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE",
        parameters = Map(
          "colName" -> "`v`",
          "dataType" -> "\"VARIANT\""),
        context = ExpectedContext(
          fragment = "SELECT DISTINCT v FROM tv",
          start = 0,
          stop = 24)
      )
      checkError(
        exception = intercept[AnalysisException](sql("SELECT DISTINCT STRUCT(v) FROM tv")),
        condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE",
        parameters = Map(
          "colName" -> "`struct(v)`",
          "dataType" -> "\"STRUCT<v: VARIANT NOT NULL>\""),
        context = ExpectedContext(
          fragment = "SELECT DISTINCT STRUCT(v) FROM tv",
          start = 0,
          stop = 32)
      )
      checkError(
        exception = intercept[AnalysisException](sql("SELECT DISTINCT ARRAY(v) FROM tv")),
        condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE",
        parameters = Map(
          "colName" -> "`array(v)`",
          "dataType" -> "\"ARRAY<VARIANT>\""),
        context = ExpectedContext(
          fragment = "SELECT DISTINCT ARRAY(v) FROM tv",
          start = 0,
          stop = 31)
      )
      checkError(
        exception = intercept[AnalysisException](sql("SELECT DISTINCT MAP('m', v) FROM tv")),
        condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE",
        parameters = Map(
          "colName" -> "`map(m, v)`",
          "dataType" -> "\"MAP<STRING, VARIANT>\""),
        context = ExpectedContext(
          fragment = "SELECT DISTINCT MAP('m', v) FROM tv",
          start = 0,
          stop = 34)
      )
    }
  }

  test("SPARK-19893: cannot run set operations with map type") {
    val df = spark.range(1).select(map(lit("key"), $"id").as("m"))
    checkError(
      exception = intercept[AnalysisException](df.intersect(df)),
      condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE",
      parameters = Map(
        "colName" -> "`m`",
        "dataType" -> "\"MAP<STRING, BIGINT>\"")
    )
    checkError(
      exception = intercept[AnalysisException](df.except(df)),
      condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE",
      parameters = Map(
        "colName" -> "`m`",
        "dataType" -> "\"MAP<STRING, BIGINT>\"")
    )
    checkError(
      exception = intercept[AnalysisException](df.distinct()),
      condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE",
      parameters = Map(
        "colName" -> "`m`",
        "dataType" -> "\"MAP<STRING, BIGINT>\""))
    withTempView("v") {
      df.createOrReplaceTempView("v")
      checkError(
        exception = intercept[AnalysisException](sql("SELECT DISTINCT m FROM v")),
        condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE",
        parameters = Map(
          "colName" -> "`m`",
          "dataType" -> "\"MAP<STRING, BIGINT>\""),
        context = ExpectedContext(
          fragment = "SELECT DISTINCT m FROM v",
          start = 0,
          stop = 23)
      )
    }
  }

  test("UNION of disjoint DISTINCT and GROUP BY branches skips global deduplication") {
    withTempView("orders") {
      sql("SELECT nullif(id % 2, 0) AS order_id FROM range(4)").createOrReplaceTempView("orders")
      val distinctUS = "SELECT DISTINCT order_id, 'US' AS region FROM orders"
      val distinctEU = "SELECT DISTINCT order_id, 'EU' AS label FROM orders"
      val distinctAP = "SELECT DISTINCT order_id, 'AP' AS region FROM orders"
      val groupUS = "SELECT order_id, 'US' AS region, count(*) AS n FROM orders GROUP BY order_id"
      val groupEU = "SELECT order_id, 'EU' AS label, count(*) AS n FROM orders GROUP BY order_id"

      def shufflesAboveUnion(df: DataFrame): Seq[ShuffleExchangeExec] = {
        collect(df.queryExecution.executedPlan) {
          case s: ShuffleExchangeExec if find(s.child)(_.isInstanceOf[UnionExec]).isDefined => s
        }
      }

      def checkUnion(branches: Seq[String], expected: Seq[Row]): Unit = {
        val query = branches.mkString(" UNION ")
        val result = sql(query)
        val plan = result.queryExecution.optimizedPlan
        assert(plan.isInstanceOf[Union], plan)
        assert(plan.children.size == branches.size, plan)
        assert(plan.children.forall(_.isInstanceOf[Aggregate]), plan)
        val unionAll = sql(branches.mkString(" UNION ALL "))
        assert(plan.sameResult(unionAll.queryExecution.optimizedPlan))
        checkAnswer(result, expected)
        assert(shufflesAboveUnion(result).isEmpty)
        withSQLConf(SQLConf.PROPAGATE_DISTINCT_KEYS_ENABLED.key -> "false") {
          val baseline = sql(query)
          val baselinePlan = baseline.queryExecution.optimizedPlan
          // The global aggregate can reuse the partitioning provided by the union.
          assert(baselinePlan.exists {
            case Aggregate(_, _, _: Union, _) => true
            case _ => false
          }, baselinePlan)
          checkAnswer(baseline, expected)
        }
      }

      val distinctRows = Seq(Row(null, "US"), Row(1L, "US"), Row(null, "EU"), Row(1L, "EU"))
      checkUnion(Seq(distinctUS, distinctEU), distinctRows)
      checkUnion(Seq(distinctUS, distinctEU, distinctAP),
        distinctRows ++ Seq(Row(null, "AP"), Row(1L, "AP")))
      checkUnion(Seq(groupUS, groupEU),
        Seq(Row(null, "US", 2L), Row(1L, "US", 2L), Row(null, "EU", 2L), Row(1L, "EU", 2L)))
    }
  }

  test("UNION keeps global deduplication when branch outputs can repeat") {
    def checkDedup(query: String, expected: Seq[Row]): Unit = {
      val result = sql(query)
      val plan = result.queryExecution.optimizedPlan
      assert(plan.exists {
        case Aggregate(_, _, _: Union, _) => true
        case _ => false
      }, plan)
      checkAnswer(result, expected)
    }

    // Both branches contain order 1, and no output column distinguishes its source.
    checkDedup(
      "SELECT DISTINCT id FROM range(2) UNION SELECT DISTINCT id FROM range(1, 3)",
      Seq(Row(0L), Row(1L), Row(2L)))
    // Two groups in the US branch have the same count once the grouping key is projected away.
    checkDedup(
      """SELECT 'US', count(*) FROM range(4) GROUP BY (id % 2)
        |UNION SELECT 'EU', count(*) FROM range(3) GROUP BY (id % 2)""".stripMargin,
      Seq(Row("US", 2L), Row("EU", 1L), Row("EU", 2L)))
    // The tags coincide after UNION coerces the integer to a string.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      checkDedup(
        """SELECT DISTINCT id, 1 FROM range(2)
          |UNION SELECT DISTINCT id, '1' FROM range(1, 3)""".stripMargin,
        Seq(Row(0L, "1"), Row(1L, "1"), Row(2L, "1")))
    }
    // Byte-distinct spellings compare equal under a case-insensitive collation.
    val collated = sql(
      """SELECT DISTINCT id, 'US' COLLATE UTF8_LCASE AS tag FROM range(2)
        |UNION SELECT DISTINCT id, 'us' COLLATE UTF8_LCASE AS tag FROM range(1, 3)""".stripMargin)
    checkAnswer(collated.selectExpr("id", "lower(tag)"),
      Seq(Row(0L, "us"), Row(1L, "us"), Row(2L, "us")))
    // The second and third branches both produce (1, 'EU').
    checkDedup(
      """SELECT DISTINCT id, 'US' FROM range(1)
        |UNION SELECT DISTINCT id, 'EU' FROM range(2)
        |UNION SELECT DISTINCT id, 'EU' FROM range(1, 3)""".stripMargin,
      Seq(Row(0L, "US"), Row(0L, "EU"), Row(1L, "EU"), Row(2L, "EU")))
  }

  test("UNION preserves floating-point grouping key normalization") {
    for ((value, expected) <- Seq(
        "first(-cast(id AS DOUBLE))" -> "0.0",
        "array(first(-cast(id AS FLOAT)))" -> "[0.0]")) {
      val result = sql(
        s"""SELECT id, 'US' AS region, $value AS v FROM range(1) GROUP BY id
           |UNION SELECT id, 'EU' AS region, $value AS v FROM range(1) GROUP BY id""".stripMargin)
      assert(result.queryExecution.optimizedPlan.isInstanceOf[Aggregate])
      checkAnswer(result.selectExpr("region", "cast(v as string)"),
        Seq(Row("US", expected), Row("EU", expected)))
    }
  }

  test("union all") {
    val unionDF = testData.union(testData).union(testData)
      .union(testData).union(testData)

    // Before optimizer, Union should be combined.
    assert(unionDF.queryExecution.analyzed.collect {
      case u: Union if u.children.size == 5 => u }.size === 1)

    checkAnswer(
      unionDF.agg(avg("key"), max("key"), min("key"), sum("key")),
      Row(50.5, 100, 1, 25250) :: Nil
    )

    // unionAll is an alias of union
    val unionAllDF = testData.unionAll(testData).unionAll(testData)
      .unionAll(testData).unionAll(testData)

    checkAnswer(unionDF, unionAllDF)
  }

  test("SPARK-34283: SQL-style union using Dataset, " +
    "remove unnecessary deduplicate in multiple unions") {
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> RemoveNoopUnion.ruleName) {
      val unionDF = testData.union(testData).distinct().union(testData).distinct()
        .union(testData).distinct().union(testData).distinct()

      // Before optimizer, there are three 'union.deduplicate' operations should be combined.
      assert(unionDF.queryExecution.analyzed.collect {
        case u: Union if u.children.size == 4 => u
      }.size === 1)

      // After optimizer, four 'union.deduplicate' operations should be combined.
      assert(unionDF.queryExecution.optimizedPlan.collect {
        case u: Union if u.children.size == 5 => u
      }.size === 1)

      checkAnswer(
        unionDF.agg(avg("key"), max("key"), min("key"),
          sum("key")), Row(50.5, 100, 1, 5050) :: Nil
      )

      // The result of SQL-style union
      val unionSQLResult = sql(
        """
          | select key, value from testData
          | union
          | select key, value from testData
          | union
          | select key, value from testData
          | union
          | select key, value from testData
          | union
          | select key, value from testData
          |""".stripMargin)
      checkAnswer(unionDF, unionSQLResult)
    }
  }

  test("SPARK-34283: SQL-style union using Dataset, " +
    "keep necessary deduplicate in multiple unions") {
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> RemoveNoopUnion.ruleName) {
      val df1 = Seq((1, 2, 3)).toDF("a", "b", "c")
      var df2 = Seq((6, 2, 5)).toDF("a", "b", "c")
      var df3 = Seq((2, 4, 3)).toDF("c", "a", "b")
      var df4 = Seq((1, 4, 5)).toDF("b", "a", "c")

      val unionDF = df1.unionByName(df2).dropDuplicates(Seq("a"))
        .unionByName(df3).dropDuplicates("c").unionByName(df4)
        .dropDuplicates("b")

      // In this case, there is no 'union.deduplicate' operation will be combined.
      assert(unionDF.queryExecution.analyzed.collect {
        case u: Union if u.children.size == 2 => u
      }.size === 3)

      assert(unionDF.queryExecution.optimizedPlan.collect {
        case u: Union if u.children.size == 2 => u
      }.size === 3)

      checkAnswer(
        unionDF,
        Row(4, 3, 2) :: Row(4, 1, 5) :: Row(1, 2, 3) :: Nil
      )

      val unionDF1 = df1.unionByName(df2).dropDuplicates(Seq("B", "A", "c"))
        .unionByName(df3).dropDuplicates().unionByName(df4)
        .dropDuplicates("A")

      // In this case, there are two 'union.deduplicate' operations will be combined.
      assert(unionDF1.queryExecution.analyzed.collect {
        case u: Union if u.children.size == 2 => u
      }.size === 1)
      assert(unionDF1.queryExecution.analyzed.collect {
        case u: Union if u.children.size == 3 => u
      }.size === 1)

      assert(unionDF1.queryExecution.optimizedPlan.collect {
        case u: Union if u.children.size == 2 => u
      }.size === 1)
      assert(unionDF1.queryExecution.optimizedPlan.collect {
        case u: Union if u.children.size == 3 => u
      }.size === 1)

      checkAnswer(
        unionDF1,
        Row(4, 3, 2) :: Row(6, 2, 5) :: Row(1, 2, 3) :: Nil
      )

      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        df2 = Seq((6, 2, 5)).toDF("a", "B", "C")
        df3 = Seq((2, 1, 3)).toDF("b", "a", "c")
        df4 = Seq((1, 4, 5)).toDF("b", "a", "c")

        val unionDF2 = df1.unionByName(df2, true).distinct()
          .unionByName(df3, true).dropDuplicates(Seq("a")).unionByName(df4, true).distinct()

        checkAnswer(unionDF2,
          Row(4, 1, 5, null, null) :: Row(1, 2, 3, null, null) :: Row(6, null, null, 2, 5) :: Nil)
        assert(unionDF2.schema.fieldNames === Array("a", "b", "c", "B", "C"))
      }
    }
  }

  test("union should union DataFrames with UDTs (SPARK-13410)") {
    val rowRDD1 = sparkContext.parallelize(Seq(Row(1, new ExamplePoint(1.0, 2.0))))
    val schema1 = StructType(Array(StructField("label", IntegerType, false),
      StructField("point", new ExamplePointUDT(), false)))
    val rowRDD2 = sparkContext.parallelize(Seq(Row(2, new ExamplePoint(3.0, 4.0))))
    val schema2 = StructType(Array(StructField("label", IntegerType, false),
      StructField("point", new ExamplePointUDT(), false)))
    val df1 = spark.createDataFrame(rowRDD1, schema1)
    val df2 = spark.createDataFrame(rowRDD2, schema2)

    checkAnswer(
      df1.union(df2).orderBy("label"),
      Seq(Row(1, new ExamplePoint(1.0, 2.0)), Row(2, new ExamplePoint(3.0, 4.0)))
    )
  }

  test("union by name") {
    var df1 = Seq((1, 2, 3)).toDF("a", "b", "c")
    var df2 = Seq((3, 1, 2)).toDF("c", "a", "b")
    val df3 = Seq((2, 3, 1)).toDF("b", "c", "a")
    val unionDf = df1.unionByName(df2.unionByName(df3))
    checkAnswer(unionDf,
      Row(1, 2, 3) :: Row(1, 2, 3) :: Row(1, 2, 3) :: Nil
    )

    // Check if adjacent unions are combined into a single one
    assert(unionDf.queryExecution.optimizedPlan.collect { case u: Union => true }.size == 1)

    // Check failure cases
    df1 = Seq((1, 2)).toDF("a", "c")
    df2 = Seq((3, 4, 5)).toDF("a", "b", "c")
    checkError(
      exception = intercept[AnalysisException] {
        df1.unionByName(df2)
      },
      condition = "NUM_COLUMNS_MISMATCH",
      parameters = Map(
        "operator" -> "UNION",
        "firstNumColumns" -> "2",
        "invalidOrdinalNum" -> "second",
        "invalidNumColumns" -> "3")
    )

    df1 = Seq((1, 2, 3)).toDF("a", "b", "c")
    df2 = Seq((4, 5, 6)).toDF("a", "c", "d")
    val errMsg = intercept[AnalysisException] {
      df1.unionByName(df2)
    }.getMessage
    assert(errMsg.contains("""Cannot resolve column name "b" among (a, c, d)"""))
  }

  test("union by name - type coercion") {
    var df1 = Seq((1, 1.0)).toDF("c0", "c1")
    var df2 = Seq((8L, 3.0)).toDF("c1", "c0")
    checkAnswer(df1.unionByName(df2), Row(1.0, 1.0) :: Row(3.0, 8.0) :: Nil)
    if (!conf.ansiEnabled) {
      df1 = Seq((1, "a")).toDF("c0", "c1")
      df2 = Seq((3, 1L)).toDF("c1", "c0")
      checkAnswer(df1.unionByName(df2), Row(1L, "a") :: Row(1L, "3") :: Nil)

      df1 = Seq((2.0f, 7.4)).toDF("c0", "c1")
      df2 = Seq(("a", 4.0)).toDF("c1", "c0")
      checkAnswer(df1.unionByName(df2), Row(2.0, "7.4") :: Row(4.0, "a") :: Nil)

      df1 = Seq((1, "a", 3.0)).toDF("c0", "c1", "c2")
      df2 = Seq((1.2, 2, "bc")).toDF("c2", "c0", "c1")
      val df3 = Seq(("def", 1.2, 3)).toDF("c1", "c2", "c0")
      checkAnswer(df1.unionByName(df2.unionByName(df3)),
        Row(1, "a", 3.0) :: Row(2, "bc", 1.2) :: Row(3, "def", 1.2) :: Nil
      )
    }
  }

  test("union by name - check case sensitivity") {
    def checkCaseSensitiveTest(): Unit = {
      val df1 = Seq((1, 2, 3)).toDF("ab", "cd", "ef")
      val df2 = Seq((4, 5, 6)).toDF("cd", "ef", "AB")
      checkAnswer(df1.unionByName(df2), Row(1, 2, 3) :: Row(6, 4, 5) :: Nil)
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      val errMsg2 = intercept[AnalysisException] {
        checkCaseSensitiveTest()
      }.getMessage
      assert(errMsg2.contains("""Cannot resolve column name "ab" among (cd, ef, AB)"""))
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkCaseSensitiveTest()
    }
  }

  test("union by name - check name duplication") {
    Seq((true, ("a", "a")), (false, ("aA", "Aa"))).foreach { case (caseSensitive, (c0, c1)) =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
        var df1 = Seq((1, 1)).toDF(c0, c1)
        var df2 = Seq((1, 1)).toDF("c0", "c1")
        checkError(
          exception = intercept[AnalysisException] {
            df1.unionByName(df2)
          },
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> s"`${c0.toLowerCase(Locale.ROOT)}`"))
        df1 = Seq((1, 1)).toDF("c0", "c1")
        df2 = Seq((1, 1)).toDF(c0, c1)
        checkError(
          exception = intercept[AnalysisException] {
            df1.unionByName(df2)
          },
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> s"`${c0.toLowerCase(Locale.ROOT)}`"))
      }
    }
  }

  test("SPARK-25368 Incorrect predicate pushdown returns wrong result") {
    def check(newCol: Column, filter: Column, result: Seq[Row]): Unit = {
      val df1 = spark.createDataFrame(Seq(
        (1, 1)
      )).toDF("a", "b").withColumn("c", newCol)

      val df2 = df1.union(df1).withColumn("d", spark_partition_id()).filter(filter)
      checkAnswer(df2, result)
    }

    check(lit(null).cast("int"), $"c".isNull, Seq(Row(1, 1, null, 0), Row(1, 1, null, 1)))
    check(lit(null).cast("int"), $"c".isNotNull, Seq())
    check(lit(2).cast("int"), $"c".isNull, Seq())
    check(lit(2).cast("int"), $"c".isNotNull, Seq(Row(1, 1, 2, 0), Row(1, 1, 2, 1)))
    check(lit(2).cast("int"), $"c" === 2, Seq(Row(1, 1, 2, 0), Row(1, 1, 2, 1)))
    check(lit(2).cast("int"), $"c" =!= 2, Seq())
  }

  test("SPARK-29358: Make unionByName optionally fill missing columns with nulls") {
    var df1 = Seq(1, 2, 3).toDF("a")
    var df2 = Seq(3, 1, 2).toDF("b")
    val df3 = Seq(2, 3, 1).toDF("c")
    val unionDf = df1.unionByName(df2.unionByName(df3, true), true)
    checkAnswer(unionDf,
      Row(1, null, null) :: Row(2, null, null) :: Row(3, null, null) :: // df1
        Row(null, 3, null) :: Row(null, 1, null) :: Row(null, 2, null) :: // df2
        Row(null, null, 2) :: Row(null, null, 3) :: Row(null, null, 1) :: Nil // df3
    )

    df1 = Seq((1, 2)).toDF("a", "c")
    df2 = Seq((3, 4, 5)).toDF("a", "b", "c")
    checkAnswer(df1.unionByName(df2, true),
      Row(1, 2, null) :: Row(3, 5, 4) :: Nil)
    checkAnswer(df2.unionByName(df1, true),
      Row(3, 4, 5) :: Row(1, null, 2) :: Nil)

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      df2 = Seq((3, 4, 5)).toDF("a", "B", "C")
      val union1 = df1.unionByName(df2, true)
      val union2 = df2.unionByName(df1, true)

      checkAnswer(union1, Row(1, 2, null, null) :: Row(3, null, 4, 5) :: Nil)
      checkAnswer(union2, Row(3, 4, 5, null) :: Row(1, null, null, 2) :: Nil)

      assert(union1.schema.fieldNames === Array("a", "c", "B", "C"))
      assert(union2.schema.fieldNames === Array("a", "B", "C", "c"))
    }
  }

  test("SPARK-32376: Make unionByName null-filling behavior work with struct columns - simple") {
    val df1 = Seq(((1, 2, 3), 0), ((2, 3, 4), 1), ((3, 4, 5), 2)).toDF("a", "idx")
    val df2 = Seq(((3, 4), 0), ((1, 2), 1), ((2, 3), 2)).toDF("a", "idx")
    val df3 = Seq(((100, 101, 102, 103), 0), ((110, 111, 112, 113), 1), ((120, 121, 122, 123), 2))
      .toDF("a", "idx")

    var unionDf = df1.unionByName(df2, true)

    checkAnswer(unionDf,
      Row(Row(1, 2, 3), 0) :: Row(Row(2, 3, 4), 1) :: Row(Row(3, 4, 5), 2) ::
        Row(Row(3, 4, null), 0) :: Row(Row(1, 2, null), 1) :: Row(Row(2, 3, null), 2) :: Nil
    )

    var schema = new StructType()
      .add("a", new StructType()
        .add("_1", IntegerType, true)
        .add("_2", IntegerType, true)
        .add("_3", IntegerType, true), true)
      .add("idx", IntegerType, false)
    assert(unionDf.schema == schema)

    unionDf = df1.unionByName(df2, true).unionByName(df3, true)

    checkAnswer(unionDf,
      Row(Row(1, 2, 3, null), 0) ::
        Row(Row(2, 3, 4, null), 1) ::
        Row(Row(3, 4, 5, null), 2) :: // df1
        Row(Row(3, 4, null, null), 0) ::
        Row(Row(1, 2, null, null), 1) ::
        Row(Row(2, 3, null, null), 2) :: // df2
        Row(Row(100, 101, 102, 103), 0) ::
        Row(Row(110, 111, 112, 113), 1) ::
        Row(Row(120, 121, 122, 123), 2) :: Nil // df3
    )
    schema = new StructType()
      .add("a", new StructType()
        .add("_1", IntegerType, true)
        .add("_2", IntegerType, true)
        .add("_3", IntegerType, true)
        .add("_4", IntegerType, true), true)
      .add("idx", IntegerType, false)
    assert(unionDf.schema == schema)
  }

  test("SPARK-32376: Make unionByName null-filling behavior work with struct columns - nested") {
    val df1 = Seq((0, UnionClass1a(0, 1L, UnionClass2(1, "2")))).toDF("id", "a")
    val df2 = Seq((1, UnionClass1b(1, 2L, UnionClass3(2, 3L)))).toDF("id", "a")

    var unionDf = df1.unionByName(df2, true)
    val schema1 = new StructType()
      .add("id", IntegerType, false)
      .add("a", new StructType()
        .add("a", IntegerType, true)
        .add("b", LongType, true)
        .add("nested", new StructType()
          .add("a", IntegerType, true)
          .add("c", StringType, true)
          .add("b", LongType, true), true), true)
    assert(unionDf.schema == schema1)
    checkAnswer(unionDf,
      Row(0, Row(0, 1, Row(1, "2", null))) ::
        Row(1, Row(1, 2, Row(2, null, 3L))) :: Nil)

    unionDf = df2.unionByName(df1, true)
    val schema2 = new StructType()
      .add("id", IntegerType, false)
      .add("a", new StructType()
        .add("a", IntegerType, true)
        .add("b", LongType, true)
        .add("nested", new StructType()
          .add("a", IntegerType, true)
          .add("b", LongType, true)
          .add("c", StringType, true), true), true)
    assert(unionDf.schema== schema2)
    checkAnswer(unionDf,
      Row(1, Row(1, 2, Row(2, 3L, null))) ::
        Row(0, Row(0, 1, Row(1, null, "2"))) :: Nil)

    val df3 = Seq((2, UnionClass1b(2, 3L, null))).toDF("id", "a")
    unionDf = df1.unionByName(df3, true)
    assert(unionDf.schema == schema1)
    checkAnswer(unionDf,
      Row(0, Row(0, 1, Row(1, "2", null))) ::
        Row(2, Row(2, 3, null)) :: Nil)
  }

  test("SPARK-32376: Make unionByName null-filling behavior work with struct columns" +
      " - case-sensitive cases") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      val df1 = Seq((0, UnionClass1a(0, 1L, UnionClass2(1, "2")))).toDF("id", "a")
      val df2 = Seq((1, UnionClass1c(1, 2L, UnionClass4(2, 3L)))).toDF("id", "a")

      var unionDf = df1.unionByName(df2, true)
      var schema = new StructType()
        .add("id", IntegerType, false)
        .add("a", new StructType()
          .add("a", IntegerType, true)
          .add("b", LongType, true)
          .add("nested", new StructType()
            .add("a", IntegerType, true)
            .add("c", StringType, true)
            .add("A", IntegerType, true)
            .add("b", LongType, true), true), true)
      assert(unionDf.schema == schema)
      checkAnswer(unionDf,
        Row(0, Row(0, 1, Row(1, "2", null, null))) ::
          Row(1, Row(1, 2, Row(null, null, 2, 3L))) :: Nil)

      unionDf = df2.unionByName(df1, true)
      schema = new StructType()
        .add("id", IntegerType, false)
        .add("a", new StructType()
          .add("a", IntegerType, true)
          .add("b", LongType, true)
          .add("nested", new StructType()
            .add("A", IntegerType, true)
            .add("b", LongType, true)
            .add("a", IntegerType, true)
            .add("c", StringType, true), true), true)
      assert(unionDf.schema == schema)
      checkAnswer(unionDf,
        Row(1, Row(1, 2, Row(2, 3L, null, null))) ::
          Row(0, Row(0, 1, Row(null, null, 1, "2"))) :: Nil)

      val df3 = Seq((2, UnionClass1b(2, 3L, UnionClass3(4, 5L)))).toDF("id", "a")
      unionDf = df2.unionByName(df3, true)
      schema = new StructType()
        .add("id", IntegerType, false)
        .add("a", new StructType()
          .add("a", IntegerType, true)
          .add("b", LongType, true)
          .add("nested", new StructType()
            .add("A", IntegerType, true)
            .add("b", LongType, true)
            .add("a", IntegerType, true), true), true)
      assert(unionDf.schema == schema)
      checkAnswer(unionDf,
        Row(1, Row(1, 2, Row(2, 3L, null))) ::
          Row(2, Row(2, 3, Row(null, 5L, 4))) :: Nil)
    }
  }

  test("SPARK-32376: Make unionByName null-filling behavior work with struct columns - edge case") {
    val nestedStructType1 = StructType(Seq(
      StructField("b", StringType)))
    val nestedStructValues1 = Row("b")

    val nestedStructType2 = StructType(Seq(
      StructField("b", StringType),
      StructField("a", StringType)))
    val nestedStructValues2 = Row("b", "a")

    val df1 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues1) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType1))))

    val df2 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues2) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType2))))

    val union = df1.unionByName(df2, allowMissingColumns = true)
    assert(union.schema.toDDL == "topLevelCol STRUCT<b: STRING, a: STRING>")
    checkAnswer(union, Row(Row("b", null)) :: Row(Row("b", "a")) :: Nil)
  }

  test("SPARK-35290: Make unionByName null-filling behavior work with struct columns"
      + " - sorting edge case") {
    val nestedStructType1 = StructType(Seq(
      StructField("b", StructType(Seq(
        StructField("ba", StringType)
      )))
    ))
    val nestedStructValues1 = Row(Row("ba"))

    val nestedStructType2 = StructType(Seq(
      StructField("a", StructType(Seq(
        StructField("aa", StringType)
      ))),
      StructField("b", StructType(Seq(
        StructField("bb", StringType)
      )))
    ))
    val nestedStructValues2 = Row(Row("aa"), Row("bb"))

    val df1 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues1) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType1))))

    val df2 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues2) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType2))))

    var unionDf = df1.unionByName(df2, true)
    assert(unionDf.schema.toDDL == "topLevelCol " +
      "STRUCT<b: STRUCT<ba: STRING, bb: STRING>, a: STRUCT<aa: STRING>>")
    checkAnswer(unionDf,
      Row(Row(Row("ba", null), null)) ::
      Row(Row(Row(null, "bb"), Row("aa"))) :: Nil)

    unionDf = df2.unionByName(df1, true)
    assert(unionDf.schema.toDDL == "topLevelCol STRUCT<a: STRUCT<aa: STRING>, " +
      "b: STRUCT<bb: STRING, ba: STRING>>")
    checkAnswer(unionDf,
      Row(Row(null, Row(null, "ba"))) ::
      Row(Row(Row("aa"), Row("bb", null))) :: Nil)
  }

  test("SPARK-32376: Make unionByName null-filling behavior work with struct columns - deep expr") {
    def nestedDf(depth: Int, numColsAtEachDepth: Int): classic.DataFrame = {
      val initialNestedStructType = StructType(
        (0 to numColsAtEachDepth).map(i =>
          StructField(s"nested${depth}Col$i", IntegerType, nullable = false))
      )
      val initialNestedValues = Row(0 to numColsAtEachDepth: _*)

      var depthCounter = depth - 1
      var structType = initialNestedStructType
      var struct = initialNestedValues
      while (depthCounter != 0) {
        struct = Row((struct +: (1 to numColsAtEachDepth)): _*)
        structType = StructType(
          StructField(s"nested${depthCounter}Col0", structType, nullable = false) +:
            (1 to numColsAtEachDepth).map(i =>
              StructField(s"nested${depthCounter}Col$i", IntegerType, nullable = false))
        )
        depthCounter -= 1
      }

      val df = spark.createDataFrame(
        sparkContext.parallelize(Row(struct) :: Nil),
        StructType(Seq(StructField("nested0Col0", structType))))

      df
    }

    val df1 = nestedDf(depth = 10, numColsAtEachDepth = 1)
    val df2 = nestedDf(depth = 10, numColsAtEachDepth = 20)
    val union = df1.unionByName(df2, allowMissingColumns = true)
    // scalastyle:off
    val row1 = Row(Row(Row(Row(Row(Row(Row(Row(Row(Row(
      Row(0, 1, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
      1, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
      1, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
      1, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
      1, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
      1, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
      1, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
      1, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
      1, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
      1, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null))
    val row2 = Row(Row(Row(Row(Row(Row(Row(Row(Row(Row(
      Row(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20),
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20),
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20),
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20),
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20),
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20),
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20),
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20),
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20),
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20))
    // scalastyle:on
    checkAnswer(union, row1 :: row2 :: Nil)
  }

  test("SPARK-34474: Remove unnecessary Union under Distinct") {
    Seq(RemoveNoopUnion.ruleName, "").map { ruleName =>
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ruleName) {
        val distinctUnionDF1 = testData.union(testData).distinct()
        checkAnswer(distinctUnionDF1, testData.distinct())


        val distinctUnionDF2 = testData.union(testData).dropDuplicates(Seq("key"))
        checkAnswer(distinctUnionDF2, testData.dropDuplicates(Seq("key")))

        val distinctUnionDF3 = sql(
          """
            |select key, value from testData
            |union
            |select key, value from testData
            |""".stripMargin)
        checkAnswer(distinctUnionDF3, testData.distinct())

        val distinctUnionDF4 = sql(
          """
            |select distinct key, expr
            |from
            |(
            |  select key, key + 1 as expr
            |  from testData
            |  union all
            |  select key, key + 2 as expr
            |  from testData
            |)
            |""".stripMargin)
        val expected = sql(
          """
            |select key, expr
            |from
            |(
            |  select key, key + 1 as expr
            |  from testData
            |  union all
            |  select key, key + 2 as expr
            |  from testData
            |) group by key, expr
            |""".stripMargin)
        checkAnswer(distinctUnionDF4, expected)
      }
    }
  }

  test("SPARK-34548: Remove unnecessary children from Union") {
    Seq(RemoveNoopUnion.ruleName, "").map { ruleName =>
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ruleName) {
        val testDataCopy = spark.sparkContext.parallelize(
          (1 to 100).map(i => SQLTestData.TestData(i, i.toString))).toDF()

        val distinctUnionDF1 = testData.union(testData).union(testDataCopy).distinct()
        val expected = testData.union(testDataCopy).distinct()
        checkAnswer(distinctUnionDF1, expected)

        val distinctUnionDF2 = testData.union(testData).union(testDataCopy)
          .dropDuplicates(Seq("key"))
        checkAnswer(distinctUnionDF2, expected)
      }
    }
  }

  test("SPARK-35756: unionByName support struct having same col names but different sequence") {
    // struct having same col names but different sequence
    var df1 = Seq(("d1", Struct1(1, 2))).toDF("a", "b")
    var df2 = Seq(("d2", Struct2(1, 2))).toDF("a", "b")
    var unionDF = df1.unionByName(df2)
    var expected = Row("d1", Row(1, 2)) :: Row("d2", Row(2, 1)) :: Nil
    val schema = StructType(Seq(StructField("a", StringType),
      StructField("b", StructType(Seq(StructField("c1", IntegerType),
        StructField("c2", IntegerType))))))

    assert(unionDF.schema === schema)
    checkAnswer(unionDF, expected)

    // nested struct, inner struct having different col name
    df1 = Seq((0, UnionClass1a(0, 1L, UnionClass2(1, "2")))).toDF("id", "a")
    df2 = Seq((1, UnionClass1b(1, 2L, UnionClass3(2, 3L)))).toDF("id", "a")
    checkError(
      exception = intercept[AnalysisException] {
        df1.unionByName(df2)
      },
      condition = "FIELD_NOT_FOUND",
      parameters = Map("fieldName" -> "`c`", "fields" -> "`a`, `b`"))

    // If right side of the nested struct has extra col.
    df1 = Seq((1, 2, UnionClass1d(1, 2, Struct3(1)))).toDF("a", "b", "c")
    df2 = Seq((1, 2, UnionClass1e(1, 2, Struct4(1, 5)))).toDF("a", "b", "c")
    checkError(
      exception = intercept[AnalysisException] {
        df1.unionByName(df2)
      },
      condition = "INCOMPATIBLE_COLUMN_TYPE",
      parameters = Map(
        "tableOrdinalNumber" -> "second",
        "columnOrdinalNumber" -> "third",
        "dataType2" ->
          "\"STRUCT<c1: INT NOT NULL, c2: INT NOT NULL, c3: STRUCT<c3: INT NOT NULL>>\"",
        "operator" -> "UNION",
        "hint" -> "",
        "dataType1" -> "\"STRUCT<c1: INT, c2: INT, c3: STRUCT<c3: INT, c5: INT>>\"")
    )

    // diff Case sensitive attributes names and diff sequence scenario for unionByName
    df1 = Seq((1, 2, UnionClass1d(1, 2, Struct3(1)))).toDF("a", "b", "c")
    df2 = Seq((1, 2, UnionClass1f(1, 2, Struct3a(1)))).toDF("a", "b", "c")
    expected =
      Row(1, 2, Row(1, 2, Row(1))) :: Row(1, 2, Row(2, 1, Row(1))) :: Nil

    unionDF = df1.unionByName(df2)
    checkAnswer(unionDF, expected)

    df1 = Seq((1, Struct1(1, 2))).toDF("a", "b")
    df2 = Seq((1, Struct2a(1, 2))).toDF("a", "b")
    expected = Row(1, Row(1, 2)) :: Row(1, Row(2, 1)) :: Nil

    unionDF = df1.unionByName(df2)
    checkAnswer(unionDF, expected)
  }

  test("SPARK-36673: Only merge nullability for Unions of struct") {
    val df1 = spark.range(2).withColumn("nested", struct(expr("id * 5 AS INNER")))
    val df2 = spark.range(2).withColumn("nested", struct(expr("id * 5 AS inner")))

    val union1 = df1.union(df2)
    val union2 = df1.unionByName(df2)

    val schema = StructType(Seq(StructField("id", LongType, false),
      StructField("nested", StructType(Seq(StructField("INNER", LongType, false))), false)))

    Seq(union1, union2).foreach { df =>
      assert(df.schema == schema)
      assert(df.queryExecution.optimizedPlan.schema == schema)
      assert(df.queryExecution.executedPlan.schema == schema)

      checkAnswer(df, Row(0, Row(0)) :: Row(1, Row(5)) :: Row(0, Row(0)) :: Row(1, Row(5)) :: Nil)
      checkAnswer(df.select("nested.*"), Row(0) :: Row(5) :: Row(0) :: Row(5) :: Nil)
    }
  }

  test("SPARK-36797: Union should resolve nested columns as top-level columns") {
    // Different nested field names, but same nested field types. Union resolves column by position.
    val df1 = spark.range(2).withColumn("nested",
      struct(expr("id * 5 AS inner1"), struct(expr("id * 10 AS inner2"))))
    val df2 = spark.range(2).withColumn("nested",
      struct(expr("id * 5 AS inner2"), struct(expr("id * 10 AS inner1"))))

    checkAnswer(df1.union(df2),
      Row(0, Row(0, Row(0))) :: Row(0, Row(0, Row(0))) :: Row(1, Row(5, Row(10))) ::
        Row(1, Row(5, Row(10))) :: Nil)

    val df3 = spark.range(2).withColumn("nested array",
      array(struct(expr("id * 5 AS inner1"), struct(expr("id * 10 AS inner2")))))
    val df4 = spark.range(2).withColumn("nested",
      array(struct(expr("id * 5 AS inner2"), struct(expr("id * 10 AS inner1")))))

    checkAnswer(df3.union(df4),
      Row(0, Seq(Row(0, Row(0)))) :: Row(0, Seq(Row(0, Row(0)))) :: Row(1, Seq(Row(5, Row(10)))) ::
        Row(1, Seq(Row(5, Row(10)))) :: Nil)

    val df5 = spark.range(2).withColumn("nested array",
      map(struct(expr("id * 5 AS key1")),
        struct(expr("id * 5 AS inner1"), struct(expr("id * 10 AS inner2")))))
    val df6 = spark.range(2).withColumn("nested",
      map(struct(expr("id * 5 AS key2")),
        struct(expr("id * 5 AS inner2"), struct(expr("id * 10 AS inner1")))))

    checkAnswer(df5.union(df6),
      Row(0, Map(Row(0) -> Row(0, Row(0)))) ::
        Row(0, Map(Row(0) -> Row(0, Row(0)))) ::
        Row(1, Map(Row(5) ->Row(5, Row(10)))) ::
        Row(1, Map(Row(5) ->Row(5, Row(10)))) :: Nil)

    // Different nested field names, and different nested field types.
    val df7 = spark.range(2).withColumn("nested",
      struct(expr("id * 5 AS inner1"), struct(expr("id * 10 AS inner2").cast("string"))))
    val df8 = spark.range(2).withColumn("nested",
      struct(expr("id * 5 AS inner2").cast("string"), struct(expr("id * 10 AS inner1"))))

    val err = intercept[AnalysisException](df7.union(df8).collect())
    assert(err.message
      .contains("UNION can only be performed on tables with compatible column types"))
  }

  test("SPARK-36546: Add unionByName support to arrays of structs") {
    val arrayType1 = ArrayType(
      StructType(Seq(
        StructField("ba", StringType),
        StructField("bb", StringType)
      ))
    )
    val arrayValues1 = Seq(Row("ba", "bb"))

    val arrayType2 = ArrayType(
      StructType(Seq(
        StructField("bb", StringType),
        StructField("ba", StringType)
      ))
    )
    val arrayValues2 = Seq(Row("bb", "ba"))

    val df1 = spark.createDataFrame(
      sparkContext.parallelize(Row(arrayValues1) :: Nil),
      StructType(Seq(StructField("arr", arrayType1))))

    val df2 = spark.createDataFrame(
      sparkContext.parallelize(Row(arrayValues2) :: Nil),
      StructType(Seq(StructField("arr", arrayType2))))

    var unionDf = df1.unionByName(df2)
    assert(unionDf.schema.toDDL == "arr ARRAY<STRUCT<ba: STRING, bb: STRING>>")
    checkAnswer(unionDf,
      Row(Seq(Row("ba", "bb"))) ::
      Row(Seq(Row("ba", "bb"))) :: Nil)

    unionDf = df2.unionByName(df1)
    assert(unionDf.schema.toDDL == "arr ARRAY<STRUCT<bb: STRING, ba: STRING>>")
    checkAnswer(unionDf,
      Row(Seq(Row("bb", "ba"))) ::
      Row(Seq(Row("bb", "ba"))) :: Nil)

    val arrayType3 = ArrayType(
      StructType(Seq(
        StructField("ba", StringType)
      ))
    )
    val arrayValues3 = Seq(Row("ba"))

    val arrayType4 = ArrayType(
      StructType(Seq(
        StructField("bb", StringType)
      ))
    )
    val arrayValues4 = Seq(Row("bb"))

    val df3 = spark.createDataFrame(
      sparkContext.parallelize(Row(arrayValues3) :: Nil),
      StructType(Seq(StructField("arr", arrayType3))))

    val df4 = spark.createDataFrame(
      sparkContext.parallelize(Row(arrayValues4) :: Nil),
      StructType(Seq(StructField("arr", arrayType4))))

    assertThrows[AnalysisException] {
      df3.unionByName(df4)
    }

    unionDf = df3.unionByName(df4, true)
    assert(unionDf.schema.toDDL == "arr ARRAY<STRUCT<ba: STRING, bb: STRING>>")
    checkAnswer(unionDf,
      Row(Seq(Row("ba", null))) ::
      Row(Seq(Row(null, "bb"))) :: Nil)

    assertThrows[AnalysisException] {
      df4.unionByName(df3)
    }

    unionDf = df4.unionByName(df3, true)
    assert(unionDf.schema.toDDL == "arr ARRAY<STRUCT<bb: STRING, ba: STRING>>")
    checkAnswer(unionDf,
      Row(Seq(Row("bb", null))) ::
      Row(Seq(Row(null, "ba"))) :: Nil)
  }

  test("SPARK-36546: Add unionByName support to nested arrays of structs") {
    val nestedStructType1 = StructType(Seq(
      StructField("b", ArrayType(
        StructType(Seq(
          StructField("ba", StringType),
          StructField("bb", StringType)
        ))
      ))
    ))
    val nestedStructValues1 = Row(Seq(Row("ba", "bb")))

    val nestedStructType2 = StructType(Seq(
      StructField("b", ArrayType(
        StructType(Seq(
          StructField("bb", StringType),
          StructField("ba", StringType)
        ))
      ))
    ))
    val nestedStructValues2 = Row(Seq(Row("bb", "ba")))

    val df1 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues1) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType1))))

    val df2 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues2) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType2))))

    var unionDf = df1.unionByName(df2)
    assert(unionDf.schema.toDDL == "topLevelCol " +
      "STRUCT<b: ARRAY<STRUCT<ba: STRING, bb: STRING>>>")
    checkAnswer(unionDf,
      Row(Row(Seq(Row("ba", "bb")))) ::
      Row(Row(Seq(Row("ba", "bb")))) :: Nil)

    unionDf = df2.unionByName(df1)
    assert(unionDf.schema.toDDL == "topLevelCol STRUCT<" +
      "b: ARRAY<STRUCT<bb: STRING, ba: STRING>>>")
    checkAnswer(unionDf,
      Row(Row(Seq(Row("bb", "ba")))) ::
      Row(Row(Seq(Row("bb", "ba")))) :: Nil)

    val nestedStructType3 = StructType(Seq(
      StructField("b", ArrayType(
        StructType(Seq(
          StructField("ba", StringType)
        ))
      ))
    ))
    val nestedStructValues3 = Row(Seq(Row("ba")))

    val nestedStructType4 = StructType(Seq(
      StructField("b", ArrayType(
        StructType(Seq(
          StructField("bb", StringType)
        ))
      ))
    ))
    val nestedStructValues4 = Row(Seq(Row("bb")))

    val df3 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues3) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType3))))

    val df4 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues4) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType4))))

    assertThrows[AnalysisException] {
      df3.unionByName(df4)
    }

    unionDf = df3.unionByName(df4, true)
    assert(unionDf.schema.toDDL == "topLevelCol " +
      "STRUCT<b: ARRAY<STRUCT<ba: STRING, bb: STRING>>>")
    checkAnswer(unionDf,
      Row(Row(Seq(Row("ba", null)))) ::
      Row(Row(Seq(Row(null, "bb")))) :: Nil)

    assertThrows[AnalysisException] {
      df4.unionByName(df3)
    }

    unionDf = df4.unionByName(df3, true)
    assert(unionDf.schema.toDDL == "topLevelCol STRUCT<" +
      "b: ARRAY<STRUCT<bb: STRING, ba: STRING>>>")
    checkAnswer(unionDf,
      Row(Row(Seq(Row("bb", null)))) ::
      Row(Row(Seq(Row(null, "ba")))) :: Nil)
  }

  test("SPARK-36546: Add unionByName support to multiple levels of nested arrays of structs") {
    val nestedStructType1 = StructType(Seq(
      StructField("b", ArrayType(
        ArrayType(
          StructType(Seq(
            StructField("ba", StringType),
            StructField("bb", StringType)
          ))
        )
      ))
    ))
    val nestedStructValues1 = Row(Seq(Seq(Row("ba", "bb"))))

    val nestedStructType2 = StructType(Seq(
      StructField("b", ArrayType(
        ArrayType(
          StructType(Seq(
            StructField("bb", StringType),
            StructField("ba", StringType)
          ))
        )
      ))
    ))
    val nestedStructValues2 = Row(Seq(Seq(Row("bb", "ba"))))

    val df1 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues1) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType1))))

    val df2 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues2) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType2))))

    var unionDf = df1.unionByName(df2)
    assert(unionDf.schema.toDDL == "topLevelCol " +
      "STRUCT<b: ARRAY<ARRAY<STRUCT<ba: STRING, bb: STRING>>>>")
    checkAnswer(unionDf,
      Row(Row(Seq(Seq(Row("ba", "bb"))))) ::
      Row(Row(Seq(Seq(Row("ba", "bb"))))) :: Nil)

    unionDf = df2.unionByName(df1)
    assert(unionDf.schema.toDDL == "topLevelCol STRUCT<" +
      "b: ARRAY<ARRAY<STRUCT<bb: STRING, ba: STRING>>>>")
    checkAnswer(unionDf,
      Row(Row(Seq(Seq(Row("bb", "ba"))))) ::
      Row(Row(Seq(Seq(Row("bb", "ba"))))) :: Nil)

    val nestedStructType3 = StructType(Seq(
      StructField("b", ArrayType(
        ArrayType(
          StructType(Seq(
            StructField("ba", StringType)
          ))
        )
      ))
    ))
    val nestedStructValues3 = Row(Seq(Seq(Row("ba"))))

    val nestedStructType4 = StructType(Seq(
      StructField("b", ArrayType(
        ArrayType(
          StructType(Seq(
            StructField("bb", StringType)
          ))
        )
      ))
    ))
    val nestedStructValues4 = Row(Seq(Seq(Row("bb"))))

    val df3 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues3) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType3))))

    val df4 = spark.createDataFrame(
      sparkContext.parallelize(Row(nestedStructValues4) :: Nil),
      StructType(Seq(StructField("topLevelCol", nestedStructType4))))

    assertThrows[AnalysisException] {
      df3.unionByName(df4)
    }

    unionDf = df3.unionByName(df4, true)
    assert(unionDf.schema.toDDL == "topLevelCol " +
      "STRUCT<b: ARRAY<ARRAY<STRUCT<ba: STRING, bb: STRING>>>>")
    checkAnswer(unionDf,
      Row(Row(Seq(Seq(Row("ba", null))))) ::
      Row(Row(Seq(Seq(Row(null, "bb"))))) :: Nil)

    assertThrows[AnalysisException] {
      df4.unionByName(df3)
    }

    unionDf = df4.unionByName(df3, true)
    assert(unionDf.schema.toDDL == "topLevelCol STRUCT<" +
      "b: ARRAY<ARRAY<STRUCT<bb: STRING, ba: STRING>>>>")
    checkAnswer(unionDf,
      Row(Row(Seq(Seq(Row("bb", null))))) ::
      Row(Row(Seq(Seq(Row(null, "ba"))))) :: Nil)
  }

  test("SPARK-37371: UnionExec should support columnar if all children support columnar") {
    def checkIfColumnar(
        plan: SparkPlan,
        targetPlan: (SparkPlan) => Boolean,
        isColumnar: Boolean,
        targetPlanNum: Int): Unit = {
      val target = collect(plan) {
        case p if targetPlan(p) => p
      }
      assert(target.nonEmpty)
      assert(target.size == targetPlanNum)
      assert(target.forall(_.supportsColumnar == isColumnar))
    }

    Seq(true, false).foreach { supported =>
      withSQLConf(SQLConf.CACHE_VECTORIZED_READER_ENABLED.key -> supported.toString) {
        val df1 = Seq(1, 2, 3).toDF("i").cache()
        val df2 = Seq(4, 5, 6).toDF("j").cache()

        val union = df1.union(df2)
        union.collect()
        checkIfColumnar(union.queryExecution.executedPlan,
          _.isInstanceOf[InMemoryTableScanExec], supported, 2)
        checkIfColumnar(union.queryExecution.executedPlan, _.isInstanceOf[UnionExec], supported, 1)
        checkAnswer(union, Row(1) :: Row(2) :: Row(3) :: Row(4) :: Row(5) :: Row(6) :: Nil)

        val nonColumnarUnion = df1.union(Seq(7, 8, 9).toDF("k"))
        checkIfColumnar(nonColumnarUnion.queryExecution.executedPlan,
          _.isInstanceOf[UnionExec], false, 1)
        checkAnswer(nonColumnarUnion,
          Row(1) :: Row(2) :: Row(3) :: Row(7) :: Row(8) :: Row(9) :: Nil)
      }
    }
  }

  test("SPARK-52921: union partitioning - reused shuffle") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df1 = Seq((1, 2, 4), (1, 3, 5), (2, 2, 3), (2, 4, 5)).toDF("a", "b", "c")
      val df2 = Seq((1, 2, 4), (1, 3, 5), (2, 2, 3), (2, 4, 5)).toDF("a", "b", "c")

      val union = df1.repartition($"a").union(df2.repartition($"a"))
      val unionExec = union.queryExecution.executedPlan.collect {
        case u: UnionExec => u
      }
      assert(unionExec.size == 1)

      val shuffle = df1.repartition($"a").queryExecution.executedPlan.collect {
        case s: ShuffleExchangeExec => s
      }
      assert(shuffle.size == 1)

      val reuseShuffle = union.queryExecution.executedPlan.collect {
        case r: ReusedExchangeExec => r
      }
      assert(reuseShuffle.size == 1)

      val childPartitioning = shuffle.head.outputPartitioning
      val partitioning = unionExec.head.outputPartitioning
      assert(partitioning == childPartitioning)
    }
  }

  test("SPARK-52921: union partitioning - semantic equality") {
    val df1 = Seq((1, 2, 4), (1, 3, 5), (2, 2, 3), (2, 4, 5)).toDF("a", "b", "c")
    val df2 = Seq((4, 1, 5), (2, 4, 6), (1, 4, 2), (3, 5, 1)).toDF("d", "e", "f")

    val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
      df1.repartition($"a").union(df2.repartition($"d")).collect()
    }

    Seq(true, false).foreach { enabled =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {

        val union = df1.repartition($"a").union(df2.repartition($"d"))
        val unionExec = union.queryExecution.executedPlan.collect {
          case u: UnionExec => u
        }
        assert(unionExec.size == 1)

        val shuffle = df1.repartition($"a").queryExecution.executedPlan.collect {
          case s: ShuffleExchangeExec => s
        }
        assert(shuffle.size == 1)

        val childPartitioning = shuffle.head.outputPartitioning
        val partitioning = unionExec.head.outputPartitioning
        if (enabled) {
          assert(partitioning == childPartitioning)
        }

        checkAnswer(union, correctResult)

        // Avoid unnecessary shuffle if union output partitioning is enabled
        val shuffledUnion = union.repartition($"a")
        val shuffleNumBefore = union.queryExecution.executedPlan.collect {
          case s: ShuffleExchangeExec => s
        }
        val shuffleNumAfter = shuffledUnion.queryExecution.executedPlan.collect {
          case s: ShuffleExchangeExec => s
        }

        if (enabled) {
          assert(shuffleNumBefore.size == shuffleNumAfter.size)
        } else {
          assert(shuffleNumBefore.size + 1 == shuffleNumAfter.size)
        }
        checkAnswer(union, shuffledUnion)
      }
    }
  }

  test("SPARK-58819: union outputPartitioning compares children in the union's attribute space") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      withTempView("t1", "t2") {
        // `DISTRIBUTE BY id` resolves its key with the `t1` qualifier inside the subquery, but
        // the outer `Project` exposes `id` with the subquery qualifier, so child 0's partitioning
        // differs from its output in qualifier, not nullability. The branches overlap on `id = 1`,
        // so a shared key's grouping depends on the union's co-location claim being honored
        // (guarded by `checkAnswer(grouped, ...)` below).
        Seq((Option(1), 10), (Option(2), 20)).toDF("id", "v").createOrReplaceTempView("t1")
        Seq((Option(1), 30), (Option(3), 40)).toDF("id", "v").createOrReplaceTempView("t2")

        val sqlText =
          """
            |SELECT id, v FROM (SELECT id, v FROM t1 DISTRIBUTE BY id) WHERE id IS NOT NULL
            |UNION ALL
            |SELECT id, sum(v) AS v FROM t2 GROUP BY id
            |""".stripMargin
        val union = spark.sql(sqlText)
        val unionExec = union.queryExecution.executedPlan.collect { case u: UnionExec => u }
        assert(unionExec.size == 1)

        // Pin the discriminator to qualifier: child 0's partitioning references the same column
        // (`id`) as its output, differing only in qualifier (`[t1]` vs the subquery qualifier),
        // never nullability. The explicit nullability check rules out the nullability cause the
        // DataFrame test below exercises; a future refactor leaking a nullability difference
        // fails loudly instead of silently changing what the test covers.
        val child0 = unionExec.head.children.head
        val outputId = child0.output.head.asInstanceOf[AttributeReference]
        val partitioningId =
          child0.outputPartitioning.asInstanceOf[HashPartitioning].expressions.head
            .asInstanceOf[AttributeReference]
        assert(outputId.exprId == partitioningId.exprId,
          s"expected the same column: $outputId vs $partitioningId")
        assert(outputId.nullable == partitioningId.nullable,
          s"nullability must match, qualifier is the sole difference: " +
            s"$outputId vs $partitioningId")
        assert(outputId.qualifier != partitioningId.qualifier,
          s"expected a qualifier difference: $outputId vs $partitioningId")

        // Child 0's `HashPartitioning` references `id` with the `t1` qualifier while its output
        // `id` carries the subquery qualifier; remapping both to the union's output attributes
        // still propagates the hash partitioning despite the qualifier difference. The propagated
        // partitioning must be expressed in the union's own output attribute (the subquery
        // qualifier), not child 0's `[t1]` attribute, since `toUnionOutput` was removed.
        assert(unionExec.head.outputPartitioning.isInstanceOf[HashPartitioning],
          s"expected a HashPartitioning pass-through but got ${unionExec.head.outputPartitioning}")
        val hashPartitioning =
          unionExec.head.outputPartitioning.asInstanceOf[HashPartitioning]
        assert(hashPartitioning.expressions == Seq(unionExec.head.output.head))

        // The two branches contribute one shuffle each (DISTRIBUTE BY and GROUP BY). The propagated
        // HashPartitioning lets the downstream group-by reuse them instead of adding a third.
        val unionShuffles = union.queryExecution.executedPlan.collect {
          case s: ShuffleExchangeExec => s
        }.size
        val grouped = union.groupBy($"id").count()
        val groupedShuffles = grouped.queryExecution.executedPlan.collect {
          case s: ShuffleExchangeExec => s
        }.size
        assert(unionShuffles == 2, s"union should have 2 shuffles but got $unionShuffles")
        assert(groupedShuffles == 2,
          s"group-by should reuse the union's partitioning (expect 2 shuffles) but got " +
            s"$groupedShuffles\n${grouped.queryExecution.executedPlan}")

        // `UNION_OUTPUT_PARTITIONING=false` drops the pass-through so the group-by adds its own
        // shuffle; that freshly-planned path is the oracle for both the raw union rows and the
        // grouped result.
        val (correctResult, correctGrouped) =
          withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
            val baseline = spark.sql(sqlText)
            (baseline.collect(), baseline.groupBy($"id").count().collect())
          }
        checkAnswer(union, correctResult)
        checkAnswer(grouped, correctGrouped)
      }
    }
  }

  test("SPARK-58819: union outputPartitioning ignores partition key nullability") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      // `.sample(1.0)` keeps `FilterExec` above the shuffle without disabling any rule:
      // `PushPredicateThroughNonJoin.canPushThrough` has no `Sample` case, so `IsNotNull` stays
      // above the `Sample`, which passes its child's output and partitioning through verbatim.
      // The filter's output nullability is thus narrowed while its passed-through partitioning
      // keeps the nullable key. `fraction = 1.0` passes every row, keeping counts deterministic.
      val df1 = Seq((Option(1), 10L), (Option(2), 20L)).toDF("id", "v")
        .repartition($"id").sample(withReplacement = false, fraction = 1.0, seed = 42)
        .filter($"id".isNotNull)
      val df2 = Seq((Option(1), 30L), (Option(3), 40L)).toDF("id", "v")
        .groupBy($"id").agg(sum($"v").as("v"))

      val union = df1.union(df2)
      val unionExec = union.queryExecution.executedPlan.collect { case u: UnionExec => u }
      assert(unionExec.size == 1)

      // Pin the discriminator to nullability: child 0 is a `FilterExec` whose partitioning
      // (passed through verbatim) references the same column as its `output`, differing only in
      // nullability. The explicit qualifier check rules out the qualifier cause the SQL-variant
      // test above exercises; a future refactor leaking a qualifier difference fails loudly
      // instead of silently changing what the test covers.
      val child0 = unionExec.head.children.head
      val outputId = child0.output.head.asInstanceOf[AttributeReference]
      val partitioningId =
        child0.outputPartitioning.asInstanceOf[HashPartitioning].expressions.head
          .asInstanceOf[AttributeReference]
      assert(outputId.exprId == partitioningId.exprId,
        s"expected the same column: $outputId vs $partitioningId")
      assert(outputId.qualifier == partitioningId.qualifier,
        s"qualifier must match (nullability is the sole difference): $outputId vs $partitioningId")
      assert(outputId.nullable != partitioningId.nullable,
        s"expected a nullability difference: $outputId vs $partitioningId")
      assert(outputId.withNullability(partitioningId.nullable) == partitioningId,
        s"only nullability should differ: $outputId vs $partitioningId")

      // child1 (groupBy) is the well-behaved branch: its output and partitioning reference the
      // same nullable group key, so the nullability mismatch is confined to child0's Filter.
      val child1 = unionExec.head.children(1)
      val child1OutputId = child1.output.head.asInstanceOf[AttributeReference]
      val child1PartitioningId =
        child1.outputPartitioning.asInstanceOf[HashPartitioning].expressions.head
          .asInstanceOf[AttributeReference]
      assert(child1OutputId.nullable, s"group key should be nullable: $child1OutputId")
      assert(child1OutputId.exprId == child1PartitioningId.exprId,
        s"child1 output and partitioning should reference the same column")
      assert(child1OutputId.nullable == child1PartitioningId.nullable,
        s"child1 has no nullability mismatch: $child1OutputId vs $child1PartitioningId")

      // The union propagates the co-located HashPartitioning in its own output attribute space
      // with the merged nullability (true, from child1's nullable group key). This also pins that
      // the partitioning attribute is the union's output attribute, not a leaked child attribute.
      assert(unionExec.head.outputPartitioning.isInstanceOf[HashPartitioning],
        s"expected HashPartitioning pass-through but got ${unionExec.head.outputPartitioning}")
      val unionPartitioning = unionExec.head.outputPartitioning.asInstanceOf[HashPartitioning]
      assert(unionPartitioning.expressions == Seq(unionExec.head.output.head))

      // Without the fix the union reports UnknownPartitioning and the downstream group-by adds a
      // third shuffle; with it, the pass-through lets the group-by reuse the two existing ones.
      val grouped = union.groupBy($"id").count()
      val groupedShuffles = grouped.queryExecution.executedPlan.collect {
        case s: ShuffleExchangeExec => s
      }.size
      assert(groupedShuffles == 2,
        s"group-by should reuse the union's partitioning (expect 2 shuffles) but got " +
          s"$groupedShuffles\n${grouped.queryExecution.executedPlan}")

      // The two branches overlap on `id = 1`, so the correct count proves the co-location claim
      // is actually honored (a false claim would split id = 1 into duplicate groups).
      checkAnswer(grouped, Row(1, 2L) :: Row(2, 1L) :: Row(3, 1L) :: Nil)
    }
  }

  test("SPARK-61356: union outputPartitioning when a child output repeats an ExprId") {
    // `SELECT p, p, w` leaves two output positions with one ExprId. The analyzer normally replaces
    // a repeated output column with a fresh ExprId (`DeduplicateUnionChildOutput`); these confs
    // keep it so the physical union sees it.
    withSQLConf(
        SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "false",
        SQLConf.ENFORCE_TYPE_COERCION_BEFORE_UNION_DEDUPLICATION.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        "spark.sql.catalog.testcat" -> classOf[InMemoryCatalog].getName) {
      def repeated: DataFrame = spark.range(10).selectExpr("id p", "id w").select($"p", $"p", $"w")

      // A later child repeats the ExprId. `r` is a union, so for `p2`'s rows its second position
      // holds `r` while its first holds `q`, and its shuffle hashes the first one. Reading that
      // partitioning as one on `c`, the second position, would let the aggregate skip its exchange
      // and split a group over partitions.
      val p1 = repeated
      val p2 = spark.range(10, 110).selectExpr("id q", "id % 10 r", "id w2")
      val r = p1.union(p2).repartition(p1.col("p"))
      val x = spark.range(10).selectExpr("id x", "id c", "id u").repartition($"c")
      // All three columns are referenced, so `ColumnPruning` adds no `Project` below the union.
      val laterChild = x.union(r).groupBy($"c").agg(sum($"x"), sum($"u"))

      // The first child repeats the ExprId, so this union's own output does. Its second child is
      // hashed by `r`, the second position, while `p` is read from the first one.
      val c0 = repeated
      val c1 = spark.range(100).selectExpr("id % 10 q", "id r", "id w2").repartition($"r")
      val firstChild = c0.repartition(c0.col("p")).union(c1).groupBy(c0.col("p")).agg(sum($"w"))

      // Keyed legs are merged rather than passed through. The first leg repeats its key column,
      // and the later leg is keyed by `r`, the second position.
      sql("CREATE TABLE testcat.ns.k1 (id bigint, data string) PARTITIONED BY (id)")
      sql("INSERT INTO testcat.ns.k1 VALUES (1, 'a1'), (2, 'a2')")
      sql("CREATE TABLE testcat.ns.k2 (q bigint, r bigint, w string) PARTITIONED BY (r)")
      sql("INSERT INTO testcat.ns.k2 VALUES (1, 5, 'b'), (1, 6, 'c'), (2, 5, 'd')")
      val k1 = spark.table("testcat.ns.k1")
      val keyed = k1.select($"id", $"id", $"data").union(spark.table("testcat.ns.k2"))
        .groupBy(k1.col("id")).agg(count($"data"))

      Seq(
        laterChild -> (0 until 10).map(k => Row(k, 12 * k + 550, 12 * k + 550)),
        firstChild -> (0 until 10).map(k => Row(k, 11 * k + 450)),
        keyed -> Seq(Row(1, 3), Row(2, 2))
      ).foreach { case (df, expected) =>
        val unionExec = df.queryExecution.executedPlan.collect { case u: UnionExec => u }.head
        val partitionings = unionExec.children.map(_.outputPartitioning)
        // The analyzer can drop this shape, so assert it survived rather than letting the test
        // go vacuous: children partitioned the same way, one of them repeating an ExprId.
        assert((partitionings.forall(_.isInstanceOf[HashPartitioning]) ||
          partitionings.forall(_.isInstanceOf[KeyedPartitioning])) &&
          unionExec.children.exists(c => c.output.map(_.exprId).distinct.size < c.output.size),
          s"expected hash- or key-partitioned children, one repeating an ExprId:\n$unionExec")
        assert(unionExec.outputPartitioning.isInstanceOf[UnknownPartitioning],
          s"expected no pass-through but got ${unionExec.outputPartitioning}")
        checkAnswer(df, expected)
      }
    }
  }

  test("SPARK-52921: union partitioning - range partitioning") {
    val df1 = Seq((1, 2, 4), (1, 3, 5), (2, 2, 3), (2, 4, 5)).toDF("a", "b", "c")
    val df2 = Seq((4, 1, 5), (2, 4, 6), (1, 4, 2), (3, 5, 1)).toDF("d", "e", "f")

    val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
      df1.repartitionByRange($"a").union(df2.repartitionByRange($"d")).collect()
    }

    Seq(true, false).foreach { enabled =>
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {

        val union = df1.repartitionByRange($"a").union(df2.repartitionByRange($"d"))
        val unionExec = union.queryExecution.executedPlan.collect {
          case u: UnionExec => u
        }
        assert(unionExec.size == 1)

        // For range partitioning, even children have the same partitioning,
        // the union output partitioning is still UnknownPartitioning.
        val partitioning = unionExec.head.outputPartitioning
        assert(partitioning.isInstanceOf[UnknownPartitioning])

        checkAnswer(union, correctResult)
      }
    }
  }

  test("SPARK-59141: columnar union interleaves the partitions it reports as co-located") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.AUTO_BUCKETED_SCAN_ENABLED.key -> "false") {
      withTable("t1", "t2") {
        spark.range(0, 20, 1, 1).selectExpr("id % 5 AS k")
          .write.bucketBy(4, "k").saveAsTable("t1")
        spark.range(20, 40, 1, 1).selectExpr("id % 5 AS k")
          .write.bucketBy(4, "k").saveAsTable("t2")

        val df = sql(
          "SELECT k, count(*) c FROM (SELECT k FROM t1 UNION ALL SELECT k FROM t2) GROUP BY k")
        val plan = df.queryExecution.executedPlan
        // `FileSourceScanExec` overrides `supportsColumnar` but not `supportsRowBased`, whose
        // default is its negation, so a bucketed batch-readable scan is columnar-only and so is
        // this union. It therefore runs `doExecuteColumnar` under a `ColumnarToRowExec` while
        // reporting the bucketed `HashPartitioning` that lets the aggregate drop its exchange.
        val unionExec = plan.collect { case u: UnionExec => u }
        assert(unionExec.size == 1)
        assert(unionExec.head.supportsColumnar && !unionExec.head.supportsRowBased,
          "this shape must take the columnar path, or the test exercises nothing")
        assert(unionExec.head.outputPartitioning.isInstanceOf[HashPartitioning],
          "this shape must report a co-locatable partitioning, or the test exercises nothing")
        assert(plan.collect { case s: ShuffleExchangeExec => s }.isEmpty,
          "the aggregate's exchange must have been dropped, or the test exercises nothing")

        // Interleaving puts a key's bucket from each table in one partition, so its eight rows
        // land together; concatenating would split them and the exchange-free aggregate would
        // report the key twice with four.
        checkAnswer(df, (0L until 5L).map(k => Row(k, 8L)))
      }
    }
  }

  test("SPARK-57881: union partitioning - keyed partitioning") {
    withSQLConf("spark.sql.catalog.testcat" -> classOf[InMemoryCatalog].getName) {
      sql("CREATE TABLE testcat.ns.t1 (id bigint, data string) PARTITIONED BY (id)")
      sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a1'), (2, 'a2')")
      sql("CREATE TABLE testcat.ns.t2 (id bigint, data string) PARTITIONED BY (id)")
      sql("INSERT INTO testcat.ns.t2 VALUES (2, 'b2'), (3, 'b3')")

      def unionDF: DataFrame = sql(
        """SELECT id, data FROM testcat.ns.t1
          |UNION ALL
          |SELECT id, data FROM testcat.ns.t2
          |""".stripMargin)

      val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
        unionDF.collect()
      }

      Seq(true, false).foreach { enabled =>
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {
          val union = unionDF
          val unionExec = union.queryExecution.executedPlan.collect { case u: UnionExec => u }
          assert(unionExec.size == 1)

          val partitioning = unionExec.head.outputPartitioning
          if (enabled) {
            // The two children report compatible KeyedPartitionings (both identity(id)); the
            // union merges their partition keys into a single KeyedPartitioning.
            assert(partitioning.isInstanceOf[KeyedPartitioning],
              "union of compatible KeyedPartitionings should report a merged KeyedPartitioning")
          } else {
            assert(partitioning.isInstanceOf[UnknownPartitioning])
          }

          checkAnswer(union, correctResult)
        }
      }
    }
  }

  test("SPARK-58317: union partitioning - PartitioningCollection child intersects to single") {
    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false") {
      withTempView("t1", "t2", "t3", "t4") {
        Seq((1, 2, 4), (1, 3, 5), (2, 2, 3)).toDF("c1", "c2", "c3").createOrReplaceTempView("t1")
        Seq((1, 9), (2, 9)).toDF("c1", "x").createOrReplaceTempView("t2")
        Seq((1, 2, 4), (2, 4, 5), (3, 6, 7)).toDF("c1", "c2", "c3").createOrReplaceTempView("t3")
        Seq((1, 9), (3, 9)).toDF("c1", "y").createOrReplaceTempView("t4")

        // The first branch is an inner shuffled-hash join and selects both join keys (t1.c1 and
        // t2.c1), so its output partitioning is a PartitioningCollection(Hash(c1), Hash(c1#..))
        // that a downstream ProjectExec cannot narrow to a single member. The second branch is a
        // left join, whose output partitioning is a single HashPartitioning(c1). Referencing `k`
        // in the group-by keeps the first branch's collection alive (otherwise ColumnPruning drops
        // it and the join narrows to a single Hash(c1)); aliasing t4.c1 (the build side of the
        // left join) keeps the second branch a single Hash(c1). The union intersects the two to a
        // single HashPartitioning(c1) and lets the group-by skip a shuffle.
        def unionDF: DataFrame = sql(
          """SELECT c1, c2, c3, k, count(*) FROM (
            |  SELECT /*+ SHUFFLE_HASH(t2) */ t1.c1, t1.c2, t1.c3, t2.c1 AS k
            |  FROM t1 JOIN t2 ON t1.c1 = t2.c1
            |  UNION ALL
            |  SELECT /*+ SHUFFLE_HASH(t4) */ t3.c1, t3.c2, t3.c3, t4.c1 AS k
            |  FROM t3 LEFT JOIN t4 ON t3.c1 = t4.c1
            |) GROUP BY c1, c2, c3, k
            |""".stripMargin)

        val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
          unionDF.collect()
        }

        val shuffleNums = Seq(true, false).map { enabled =>
          withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {
            val union = unionDF
            val unionExec = union.queryExecution.executedPlan.collect { case u: UnionExec => u }
            assert(unionExec.size == 1)

            val partitioning = unionExec.head.outputPartitioning
            if (enabled) {
              assert(partitioning.isInstanceOf[HashPartitioning],
                s"expected a HashPartitioning pass-through but got $partitioning")
            } else {
              assert(partitioning.isInstanceOf[UnknownPartitioning])
            }

            checkAnswer(union, correctResult)
            union.queryExecution.executedPlan.collect {
              case s: ShuffleExchangeExec => s
            }.size
          }
        }
        // Enabling the pass-through removes the shuffle before the aggregate.
        assert(shuffleNums.head + 1 == shuffleNums.last)
      }
    }
  }

  test("SPARK-58317: union partitioning - all PartitioningCollection children pass through") {
    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false") {
      withTempView("t1", "t2", "t3", "t4") {
        Seq((1, 2), (2, 3)).toDF("c1", "c2").createOrReplaceTempView("t1")
        Seq((1, 9), (2, 9)).toDF("c1", "x").createOrReplaceTempView("t2")
        Seq((1, 2), (3, 4)).toDF("c1", "c2").createOrReplaceTempView("t3")
        Seq((1, 9), (3, 9)).toDF("c1", "y").createOrReplaceTempView("t4")

        // Both branches are inner shuffled-hash joins on a single key and select both sides' join
        // key (t1.c1 and t2.c1 AS k), so a downstream ProjectExec cannot narrow either child's
        // PartitioningCollection(Hash(c1), Hash(k)) to a single member. The union should intersect
        // to a PartitioningCollection carrying both members.
        def unionDF: DataFrame = sql(
          """SELECT /*+ SHUFFLE_HASH(t2) */ t1.c1, t2.c1 AS k
            |FROM t1 JOIN t2 ON t1.c1 = t2.c1
            |UNION ALL
            |SELECT /*+ SHUFFLE_HASH(t4) */ t3.c1, t4.c1 AS k
            |FROM t3 JOIN t4 ON t3.c1 = t4.c1
            |""".stripMargin)

        val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
          unionDF.collect()
        }

        Seq(true, false).foreach { enabled =>
          withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {
            val union = unionDF
            val unionExec = union.queryExecution.executedPlan.collect { case u: UnionExec => u }
            assert(unionExec.size == 1)

            val partitioning = unionExec.head.outputPartitioning
            if (enabled) {
              assert(partitioning.isInstanceOf[PartitioningCollection],
                s"expected a PartitioningCollection pass-through but got $partitioning")
              val members = partitioning.asInstanceOf[PartitioningCollection].partitionings
              assert(members.forall(_.isInstanceOf[HashPartitioning]))
              assert(members.size == 2)
            } else {
              assert(partitioning.isInstanceOf[UnknownPartitioning])
            }

            checkAnswer(union, correctResult)
          }
        }
      }
    }
  }

  test("SPARK-58317: union partitioning - empty intersection falls back") {
    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false") {
      withTempView("t1", "t2") {
        Seq((1, 2, 4), (2, 3, 5)).toDF("c1", "c2", "c3").createOrReplaceTempView("t1")
        Seq((1, 9), (2, 9)).toDF("c1", "x").createOrReplaceTempView("t2")

        // First branch reports PartitioningCollection(Hash(c1), Hash(c1#..)); the second branch
        // is repartitioned on a disjoint column, so the intersection is empty.
        def unionDF: DataFrame = sql(
          """SELECT /*+ SHUFFLE_HASH(t2) */ t1.c1, t1.c2, t1.c3, t2.c1 AS k
            |FROM t1 JOIN t2 ON t1.c1 = t2.c1
            |UNION ALL
            |SELECT c1, c2, c3, c2 AS k FROM t1 DISTRIBUTE BY c2
            |""".stripMargin)

        val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
          unionDF.collect()
        }

        Seq(true, false).foreach { enabled =>
          withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {
            val union = unionDF
            val unionExec = union.queryExecution.executedPlan.collect { case u: UnionExec => u }
            assert(unionExec.size == 1)
            assert(unionExec.head.outputPartitioning.isInstanceOf[UnknownPartitioning])
            checkAnswer(union, correctResult)
          }
        }
      }
    }
  }

  test("SPARK-58317: union partitioning - PartitioningCollection pass-through under AQE") {
    // AQE is enabled by default in production; the collection pass-through must produce correct
    // results there too, where the union output flows through the coalesce-compatibility path.
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false") {
      withTempView("t1", "t2", "t3", "t4") {
        Seq((1, 2), (2, 3), (1, 4)).toDF("c1", "c2").createOrReplaceTempView("t1")
        Seq((1, 9), (2, 9)).toDF("c1", "x").createOrReplaceTempView("t2")
        Seq((1, 2), (3, 4)).toDF("c1", "c2").createOrReplaceTempView("t3")
        Seq((1, 9), (3, 9)).toDF("c1", "y").createOrReplaceTempView("t4")

        // Referencing `k` in the group-by keeps each branch's PartitioningCollection alive under
        // AQE (otherwise ColumnPruning drops it and the join narrows to a single Hash(c1)).
        def unionDF: DataFrame = sql(
          """SELECT c1, k, count(*) FROM (
            |  SELECT /*+ SHUFFLE_HASH(t2) */ t1.c1, t2.c1 AS k
            |  FROM t1 JOIN t2 ON t1.c1 = t2.c1
            |  UNION ALL
            |  SELECT /*+ SHUFFLE_HASH(t4) */ t3.c1, t4.c1 AS k
            |  FROM t3 JOIN t4 ON t3.c1 = t4.c1
            |) GROUP BY c1, k
            |""".stripMargin)

        val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
          unionDF.collect()
        }

        Seq(true, false).foreach { enabled =>
          withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {
            checkAnswer(unionDF, correctResult)
          }
        }
      }
    }
  }

  test("SPARK-53550: union partitioning should compare canonicalized attributes") {
    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      withTempView("person_base", "person_a", "person_b", "person_c") {
        // scalastyle:off line.size.limit
        sql(
          """create or replace temp view person_base(id, name, age) as values
            |(0, "mike", 30),
            |(1, "jim", 20);
            |""".stripMargin)
        sql(
          """create or replace temp view person_a as
            |SELECT name, avg(age) as avg_age FROM person_base GROUP BY name;""".stripMargin)
        sql(
          """create or replace temp view person_b as
            |SELECT p1.name, p2.avg_age FROM person_base p1 JOIN person_a p2 ON p1.name = p2.name;""".stripMargin)
        sql(
          """create or replace temp view person_c as
            |SELECT * FROM person_a UNION SELECT * FROM person_b;""".stripMargin)
        val df = sql("SELECT p1.name, p2.avg_age FROM person_c p1 JOIN person_c p2 ON p1.name = p2.name")
        // scalastyle:on line.size.limit
        checkAnswer(df, Row("jim", 20) :: Row("mike", 30) :: Nil)
      }
    }
  }

  test("SPARK-61211: union partitioning - an attribute the child does not output") {
    import UnionPartitioningFixture._

    withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
      val Seq(k, v, w) = Seq("k", "v", "w").map(attr)
      // The second child reports the first child's `k` but outputs only `v` (and `w`).
      val reported = Seq(
        union(Seq(k) -> hash(k), Seq(v) -> hash(k)),
        union(Seq(k) -> keyed(k), Seq(v) -> keyed(k)),
        // The lone keyed survivor stays in a collection, so the union does not merge it.
        union(
          Seq(k) -> keyed(k),
          Seq(v) -> PartitioningCollection(Seq(HashPartitioning(Seq(k), 2), keyed(v)))))
      assert(reported.forall(_.isInstanceOf[UnknownPartitioning]), reported.mkString("\n"))
      // Only the member on `k` is dropped; the one on `w` still describes the child.
      assert(union(
        Seq(k, w) -> PartitioningCollection(Seq(hash(k), hash(w))),
        Seq(v, w) -> PartitioningCollection(Seq(hash(k), hash(w)))) == hash(w))
    }
  }

  test("SPARK-61211: union of a grouped Dataset's keys and mapGroups") {
    // `MapGroupsExec` and `SerializeFromObjectExec` pass the grouping key's partitioning through
    // while outputting only the mapped value, so the second child reports `hash(key)` over rows
    // whose value is `key + 1`.
    Seq(true, false).foreach { aqe =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
          // Coalescing the few rows into one partition would hide the wrong partitioning.
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "5",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
        val kv = spark.range(100).as[Long].groupByKey(_ % 10)
        val u = kv.keys.toDF().union(kv.mapGroups((k, _) => k + 1).toDF())
        val df = u.withColumn("rn",
          row_number().over(Window.partitionBy(u.columns(0)).orderBy(u.columns(0))))
        // The values 0 to 10, each once.
        assert(df.collect().count(_.getInt(1) == 1) == 11, s"aqe=$aqe")
      }
    }
  }

  test("SPARK-61211: union of column-pruned cached scans") {
    // A column-pruned `InMemoryTableScanExec` reports the cached plan's partitioning, so the scan
    // of `_2` reports `hash(_1)` over a column it does not output.
    val kv = spark.range(1000).as[Long].groupByKey(x => (x % 10, x % 7))
    val cached = kv.keys.toDF().repartition($"_1").cache()
    try {
      cached.count()
      Seq(true, false).foreach { aqe =>
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
            SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
          val df = cached.select("_1").union(cached.select("_2")).groupBy("_1").count()
          checkAnswer(df,
            (0L until 7L).map(Row(_, 17L)) ++ (7L until 10L).map(Row(_, 7L)))
        }
      }
    } finally {
      cached.unpersist()
    }
  }

  test("SPARK-61211: union keeps the partitioning a column-pruned cached join still reports") {
    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
      val joined = spark.range(1000).selectExpr("id k", "id v")
        .join(spark.range(1000).selectExpr("id k2"), $"k" === $"k2").cache()
      try {
        joined.count()
        Seq(true, false).foreach { aqe =>
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
            // Each scan reports the cached plan's keys, one of which (`k2`) it does not output.
            // The member on `k` still describes it, so the aggregate needs no exchange.
            val df = joined.select("k", "v")
              .union(joined.where($"v" > 0).select("k", "v"))
              .groupBy("k").count()
            checkAnswer(df, Row(0L, 1L) +: (1L until 1000L).map(Row(_, 2L)))
            val plan = df.queryExecution.executedPlan
            assert(collect(plan) { case s: ShuffleExchangeExec => s }.isEmpty, plan)
          }
        }
      } finally {
        joined.unpersist()
      }
    }
  }

  test("SPARK-51262: exceptAll after dropDuplicates with subset should not throw") {
    // Data where dropDuplicates(subset) produces deterministic results - to avoid test flakiness.
    val df1 = spark.createDataFrame(Seq(
      (1, "a", 100),
      (2, "b", 200),
      (3, "c", 300)
    )).toDF("id", "name", "value")

    val df2 = spark.createDataFrame(Seq(
      (1, "a", 100)
    )).toDF("id", "name", "value")

    // dropDuplicates with subset - each (id, name) is already unique so output is deterministic
    val deduped = df1.dropDuplicates("id", "name")

    // exceptAll should work without INTERNAL_ERROR_ATTRIBUTE_NOT_FOUND
    val result = deduped.exceptAll(df2)
    assert(result.columns === Array("id", "name", "value"))
    val rows = result.collect().sortBy(_.getInt(0))
    assert(rows.length === 2)
    assert(rows(0) === Row(2, "b", 200))
    assert(rows(1) === Row(3, "c", 300))

    // Also verify except (non-all) works and returns correct values
    val result2 = deduped.except(df2)
    val rows2 = result2.collect().sortBy(_.getInt(0))
    assert(rows2.length === 2)
    assert(rows2(0) === Row(2, "b", 200))
    assert(rows2(1) === Row(3, "c", 300))

    // intersectAll should also work and return the matching row
    val result3 = deduped.intersectAll(df2)
    val rows3 = result3.collect()
    assert(rows3.length === 1)
    assert(rows3.head === Row(1, "a", 100))
  }
}

case class UnionClass1a(a: Int, b: Long, nested: UnionClass2)
case class UnionClass1b(a: Int, b: Long, nested: UnionClass3)
case class UnionClass1c(a: Int, b: Long, nested: UnionClass4)
case class UnionClass1d(c1: Int, c2: Int, c3: Struct3)
case class UnionClass1e(c2: Int, c1: Int, c3: Struct4)
case class UnionClass1f(c2: Int, c1: Int, c3: Struct3a)

case class UnionClass2(a: Int, c: String)
case class UnionClass3(a: Int, b: Long)
case class UnionClass4(A: Int, b: Long)
case class Struct1(c1: Int, c2: Int)
case class Struct2(c2: Int, c1: Int)
case class Struct2a(C2: Int, c1: Int)
case class Struct3(c3: Int)
case class Struct3a(C3: Int)
case class Struct4(c3: Int, c5: Int)

private object UnionPartitioningFixture {
  def attr(name: String): AttributeReference = AttributeReference(name, LongType)()
  def hash(e: Expression): HashPartitioning = HashPartitioning(Seq(e), 5)
  def keyed(e: Expression): KeyedPartitioning =
    KeyedPartitioning(Seq(e), Seq(InternalRow(0L), InternalRow(1L)))
  def union(children: (Seq[Attribute], Partitioning)*): Partitioning =
    UnionExec(children.map { case (o, p) => UnionChildStub(o, p) }).outputPartitioning
}

private case class UnionChildStub(
    override val output: Seq[Attribute],
    override val outputPartitioning: Partitioning) extends LeafExecNode {
  override protected def doExecute(): RDD[InternalRow] =
    throw SparkUnsupportedOperationException()
}
