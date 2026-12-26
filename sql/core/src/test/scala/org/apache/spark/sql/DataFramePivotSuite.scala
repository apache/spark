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

import org.apache.spark.sql.catalyst.expressions.{Attribute, EqualNullSafe, Expression, If, InSet,
  Or}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, PivotFirst}
import org.apache.spark.sql.catalyst.plans.logical.Expand
import org.apache.spark.sql.expressions.Aggregator
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

class DataFramePivotSuite extends SharedSparkSession {
  import testImplicits._

  private def usesPivotFirst(df: DataFrame): Boolean = {
    df.queryExecution.analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[PivotFirst])))
  }

  private def pivotAggregates(df: DataFrame): Seq[AggregateExpression] =
    df.queryExecution.analyzed.flatMap(_.expressions.flatMap(_.collect {
      case aggregate: AggregateExpression => aggregate
    }))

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

  test("SPARK-62803: any_value respecting NULLs sees only the rows of its pivot value") {
    // One partition, so that any_value returns its value for the first row (1, "a").
    withSQLConf(
        SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1",
        SQLConf.LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES.key -> "false") {
      def pivoted(aggregate: String): DataFrame =
        Seq((1, "a"), (2, "b")).toDF("k", "v").groupBy().pivot("k", Seq(1, 2))
          .agg(expr(aggregate))
      checkAnswer(pivoted("any_value(v)"), Row("a", "b"))
      checkAnswer(pivoted("any_value(v, true)"), Row("a", "b"))
      withSQLConf(SQLConf.LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES.key -> "true") {
        // Pivot value 2 gets the NULL of the first row, whose pivot value is 1.
        checkAnswer(pivoted("any_value(v)"), Row("a", null))
        checkAnswer(pivoted("any_value(v, true)"), Row("a", "b"))
      }
    }
  }

  test("SPARK-62803: an aggregate with a constant argument works in a PIVOT that wraps inputs") {
    val pivoted = Seq((1, 1.0), (1, 2.0), (2, 3.0)).toDF("k", "v").groupBy()
      .pivot("k", Seq(1, 2)).agg(expr("histogram_numeric(v, 2)"))
    // histogram_numeric returns an array, so that PIVOT does not take the PivotFirst path.
    assert(!usesPivotFirst(pivoted))
    checkAnswer(pivoted, Row(Seq(Row(1.0, 1.0), Row(2.0, 1.0)), Seq(Row(3.0, 1.0))))
    assert(pivotAggregates(pivoted).map(_.filter.isDefined) == Seq(true, true))
  }

  test("SPARK-62803: a user-defined aggregate sees only the rows of its pivot value") {
    val countInputs = udaf(CountInputsAggregator, Encoders.STRING)
    def pivoted(): DataFrame = Seq((1, "a"), (1, "b"), (2, "c")).toDF("k", "v").groupBy()
      .pivot("k", Seq(1, 2)).agg(countInputs($"v"))
    // The aggregate returns a string, so that PIVOT does not take the PivotFirst path.
    assert(!usesPivotFirst(pivoted()))
    withSQLConf(SQLConf.LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES.key -> "false") {
      checkAnswer(pivoted(), Row("2", "1"))
      assert(pivotAggregates(pivoted()).map(_.filter.isDefined) == Seq(true, true))
    }
    withSQLConf(SQLConf.LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES.key -> "true") {
      // Each pivot value also counts the NULL input of each row of the other one.
      checkAnswer(pivoted(), Row("3", "3"))
      assert(pivotAggregates(pivoted()).map(_.filter.isDefined) == Seq(false, false))
    }
  }

  test("SPARK-62803: aggregates that PIVOT does not restrict by FILTER keep the IF") {
    val pivoted = Seq((1, 1.0), (2, 2.0)).toDF("k", "v").groupBy().pivot("k", Seq(1, 2)).agg(
      expr("collect_list(v)"), expr("approx_percentile(v, 0.5)"), expr("first(v)"),
      expr("last(v)"), expr("count(*)"), expr("count(1)"), expr("sum(v)"))
    // collect_list returns an array, so that PIVOT does not take the PivotFirst path.
    assert(!usesPivotFirst(pivoted))
    val aggregates = pivotAggregates(pivoted)
    assert(aggregates.size == 14)
    aggregates.foreach { aggregate =>
      assert(aggregate.filter.isEmpty, aggregate)
      assert(aggregate.aggregateFunction.exists(_.isInstanceOf[If]), aggregate)
    }
    checkAnswer(pivoted, Row(Seq(1.0), 1.0, 1.0, 1.0, 1L, 1L, 1.0, Seq(2.0), 2.0, 2.0, 2.0, 1L,
      1L, 2.0))
  }

  test("SPARK-62803: PIVOT evaluates an argument that can fail only on rows of the listed " +
      "pivot values") {
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES.key -> "false",
        SQLConf.LISTAGG_ALLOW_DISTINCT_CAST_WITH_ORDER.key -> "true") {
      // The row of k = 3, which is not a pivot value, divides by zero.
      val df = Seq((1, 4, 2, "x"), (2, 9, 3, "y"), (3, 1, 0, "z")).toDF("k", "a", "b", "s")
      def pivoted(aggregates: String*): DataFrame =
        df.groupBy().pivot("k", Seq(1, 2)).agg(expr(aggregates.head), aggregates.tail.map(expr): _*)
      checkAnswer(pivoted("collect_list(DISTINCT a DIV b) RESPECT NULLS"), Row(Seq(2L), Seq(3L)))
      checkAnswer(pivoted("count(DISTINCT a)", "collect_list(a DIV b) RESPECT NULLS"),
        Row(1L, Seq(2L), 1L, Seq(3L)))
      checkAnswer(pivoted("any_value(a DIV b)", "max(s)"), Row(2L, "x", 3L, "y"))
      checkAnswer(pivoted("array_agg(DISTINCT a DIV b ORDER BY a DIV b)"), Row(Seq(2L), Seq(3L)))
      checkAnswer(pivoted("listagg(DISTINCT a DIV b, ',') WITHIN GROUP (ORDER BY a DIV b)"),
        Row("2", "3"))
      // An argument that cannot fail is not wrapped.
      pivotAggregates(pivoted("collect_list(a) RESPECT NULLS")).foreach { aggregate =>
        assert(aggregate.filter.isDefined, aggregate)
        assert(!aggregate.aggregateFunction.exists(_.isInstanceOf[If]), aggregate)
      }
      def guards(df: DataFrame): Seq[Expression] =
        pivotAggregates(df).flatMap(_.aggregateFunction.collect { case i: If => i.predicate })
      // The DISTINCT copies share the guard of the listed pivot values, so one distinct group.
      val distinct = pivoted("collect_list(DISTINCT a DIV b) RESPECT NULLS")
      assert(guards(distinct).map(_.getClass) == Seq(classOf[InSet], classOf[InSet]))
      assert(distinct.queryExecution.optimizedPlan.collect {
        case e: Expand => e.projections.size
      } == Seq(1))
      // One InSet, whatever the number of pivot values.
      val manyValues = 1 +: 2 +: (4 to 100)
      val many = df.groupBy().pivot("k", manyValues)
        .agg(expr("collect_list(DISTINCT a DIV b) RESPECT NULLS"))
      assert(guards(many).forall {
        case InSet(_, values) => values.size == manyValues.size
        case _ => false
      })
      checkAnswer(many, Row(Seq(2L) +: Seq(3L) +: Seq.fill(manyValues.size - 2)(Seq.empty): _*))
      // A DISTINCT copy also guards an argument that cannot fail, whatever the optimizer guards.
      val safe = "collect_list(DISTINCT a) RESPECT NULLS"
      Seq("true", "false").foreach { enabled =>
        withSQLConf(SQLConf.REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED.key -> enabled) {
          assert(guards(pivoted(safe)).map(_.getClass) == Seq(classOf[InSet], classOf[InSet]))
          assert(pivoted(safe).queryExecution.optimizedPlan.collect {
            case e: Expand => e.projections.size
          } == Seq(1))
          checkAnswer(pivoted(safe), Row(Seq(4), Seq(9)))
        }
      }
      // A non-distinct copy, and a single pivot value, keep the copy's own pivot value.
      assert(guards(pivoted("collect_list(a DIV b) RESPECT NULLS")).map(_.getClass) ==
        Seq(classOf[EqualNullSafe], classOf[EqualNullSafe]))
      val single = df.groupBy().pivot("k", Seq(1))
        .agg(expr("collect_list(DISTINCT a DIV b) RESPECT NULLS"))
      assert(guards(single).map(_.getClass) == Seq(classOf[EqualNullSafe]))
      checkAnswer(single, Row(Seq(2L)))
      // The shared guard keeps the rows of a NULL pivot value.
      val withNull = Seq[(Integer, Int, Int)]((1, 4, 2), (null, 9, 3), (3, 1, 0))
        .toDF("k", "a", "b")
      val withNullPivoted = withNull.groupBy().pivot("k", Seq(1, null))
        .agg(expr("collect_list(DISTINCT a DIV b) RESPECT NULLS"))
      assert(guards(withNullPivoted).map(_.getClass) == Seq(classOf[Or], classOf[Or]))
      checkAnswer(withNullPivoted, Row(Seq(2L), Seq(3L)))
    }
  }

  test("SPARK-62803: PIVOT guards a cast of an ORDER BY key that holds an alias") {
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.LISTAGG_ALLOW_DISTINCT_CAST_WITH_ORDER.key -> "true") {
      // The row of k = 3, which is not a pivot value, fails the cast to INT.
      val df = Seq((1, """{"a": 2}"""), (2, """{"a": 3}"""), (3, """{"a": "x"}"""))
        .toDF("k", "j").select($"k", parse_json($"j").as("v"))
      // Each v:a is an alias with its own expression ID.
      val listagg = expr(
        "listagg(DISTINCT CAST((v:a)::int AS STRING)) WITHIN GROUP (ORDER BY (v:a)::int)")
      checkAnswer(df.groupBy().pivot("k", Seq(1, 2)).agg(listagg), Row("2", "3"))
    }
  }

  test("SPARK-62803: a non-deterministic pivot column keeps the IF") {
    // The FILTERs would evaluate the pivot column once per pivot value.
    val countInputs = udaf(CountInputsAggregator, Encoders.STRING)
    val random = udf(() => scala.util.Random.nextDouble()).asNondeterministic()
    val df = Seq((1, "a", 1), (2, "b", 2)).toDF("g", "v", "ts")
    def pivoted(aggregate: Column): DataFrame =
      df.groupBy("g").pivot(when(random() > 0.5, "x").otherwise("y"), Seq("x", "y")).agg(aggregate)
    val isX = "(CASE WHEN (UDF() > 0.5) THEN x ELSE y END <=> x)"
    val v = s"(IF($isX, v, NULL))"
    val ts = s"(IF($isX, ts, NULL))"
    val delimiter = s"(IF($isX, ,, NULL))"
    withSQLConf(SQLConf.LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES.key -> "false") {
      checkError(
        exception = intercept[AnalysisException](pivoted(countInputs($"v"))),
        condition = "AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION",
        parameters = Map("sqlExpr" -> ("\"countinputsaggregator$(" + v + ")\"")),
        context = ExpectedContext(
          fragment = "apply",
          callSitePattern = getCurrentClassCallSitePattern))
      // The IF goes inside the ORDER BY keys, which stay sort orders.
      checkError(
        exception = intercept[AnalysisException](pivoted(expr("array_agg(v ORDER BY ts)"))),
        condition = "AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION",
        parameters = Map(
          "sqlExpr" -> s"\"collect_list($v) WITHIN GROUP (ORDER BY $ts ASC NULLS FIRST)\""),
        context = ExpectedContext(fragment = "array_agg(v ORDER BY ts)", start = 0, stop = 23))
      val listagg = "listagg(v, ',') WITHIN GROUP (ORDER BY ts)"
      checkError(
        exception = intercept[AnalysisException](pivoted(expr(listagg))),
        condition = "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT",
        parameters = Map(
          "inputName" -> "`delimiter`",
          "inputType" -> "\"STRING\"",
          "inputExpr" -> ("\"" + delimiter + "\""),
          "sqlExpr" -> s"\"listagg($v, $delimiter, $ts ASC NULLS FIRST)\""),
        context = ExpectedContext(fragment = listagg, start = 0, stop = 41))
    }
  }

  test("SPARK-62803: PIVOT guards the DISTINCT key where the optimizer cannot") {
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES.key -> "false",
        SQLConf.REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED.key -> "true") {
      // The row of k = 3, which is not a pivot value, overflows b + 1.
      val df = Seq((1, 10, 1), (1, 10, 1), (2, 20, 2), (3, 30, Int.MaxValue)).toDF("k", "a", "b")
      def guardsA(pivoted: DataFrame): Boolean = pivoted.queryExecution.optimizedPlan.exists {
        case e: Expand => e.projections.flatten.exists {
          case If(_: InSet, a: Attribute, _) => a.name == "a"
          case _ => false
        }
        case _ => false
      }
      withUserDefinedFunction("count_pairs" -> true) {
        spark.udf.register("count_pairs", udaf(CountPairsAggregator))
        // The optimizer does not guard a key beside one that can fail, b + 1.
        val mixed = df.groupBy().pivot("k", Seq(1, 2)).agg(expr("count_pairs(DISTINCT a, b + 1)"))
        assert(guardsA(mixed))
        checkAnswer(mixed, Row("1", "1"))
      }
      withTempView("t") {
        df.createOrReplaceTempView("t")
        // Nor a key whose FILTER holds a subquery.
        val subquery = sql("SELECT * FROM (SELECT k, a FROM t) PIVOT (collect_list(DISTINCT a) " +
          "FILTER (WHERE a >= (SELECT min(a) FROM t)) RESPECT NULLS FOR k IN (1, 2))")
        assert(guardsA(subquery))
        checkAnswer(subquery, Row(Seq(10), Seq(20)))
      }
    }
  }

  test("SPARK-62803: the DISTINCT PIVOT guard keeps the rows of a CHAR pivot column") {
    withTable("t") {
      sql("CREATE TABLE t (k CHAR(3), v STRING) USING parquet")
      sql("INSERT INTO t VALUES ('a', 'x'), ('b', 'y'), ('ab', 'z')")
      def pivoted(aggregate: String, values: String = "'a', 'b'"): DataFrame =
        sql(s"SELECT * FROM t PIVOT ($aggregate FOR k IN ($values))")
      val keepNulls = SQLConf.LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES.key -> "false"
      Seq(
        Seq(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true"),
        Seq(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false"),
        Seq(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true")).foreach { charConfs =>
        withSQLConf(charConfs :+ keepNulls: _*) {
          checkAnswer(pivoted("listagg(DISTINCT v, ',')"), Row("x", "y"))
          checkAnswer(pivoted("array_agg(DISTINCT v ORDER BY v)"), Row(Seq("x"), Seq("y")))
          checkAnswer(pivoted("listagg(DISTINCT v, ',')", "'a', NULL"), Row("x", null))
          // A listed value longer than CHAR(3) pads the column in the guard too.
          checkAnswer(pivoted("listagg(DISTINCT v, ',')", "'ab  ', 'b'"), Row("z", "y"))
          checkAnswer(pivoted("collect_list(DISTINCT v) RESPECT NULLS", "'ab  ', 'b'"),
            Row(Seq("z"), Seq("y")))
          // The copies' padded guards stay equal, so one distinct group.
          val collected = pivoted("collect_list(DISTINCT v) RESPECT NULLS")
          checkAnswer(collected, Row(Seq("x"), Seq("y")))
          assert(collected.queryExecution.optimizedPlan.collect {
            case e: Expand => e.projections.size
          } == Seq(1), charConfs)
        }
      }
    }
  }

  test("SPARK-62803: a declarative aggregate with a constant argument keeps the IF") {
    // A FILTER would make the DISTINCT aggregate of a single pivot value plan an Expand.
    val df = Seq((1, 10, "x"), (1, 10, "y"), (1, 20, "z")).toDF("k", "a", "b")
    // regr_count becomes count only in the optimizer.
    Seq("count(DISTINCT a, 1)", "regr_count(DISTINCT a, 1)").foreach { aggregate =>
      val pivoted = df.groupBy().pivot("k", Seq(1))
        .agg(expr(aggregate), expr("sort_array(collect_list(b))"))
      assert(!usesPivotFirst(pivoted))
      assert(pivotAggregates(pivoted).map(_.filter.isDefined) == Seq(false, false), aggregate)
      assert(pivoted.queryExecution.optimizedPlan.collectFirst { case e: Expand => e }.isEmpty,
        aggregate)
      checkAnswer(pivoted, Row(2L, Seq("x", "y", "z")))
    }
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
    // be silently ignored since they match none of the declared pivot values here.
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

  test("SPARK-62938: a null listed twice among the pivot values counts the null rows twice") {
    val df = Seq(("x", "a,b"), ("y", null), ("y", null)).toDF("k", "s")
    // An atomic pivot column, whose values PivotFirst indexes with a HashMap, and an array one,
    // which it indexes with a TreeMap. Both null pivot values share the slot of the first one.
    Seq($"s", split($"s", ",")).foreach { pivotColumn =>
      val pivoted = df.groupBy("k").pivot(pivotColumn, Seq(null, null)).count()
      assert(usesPivotFirst(pivoted))
      checkAnswer(pivoted, Row("x", null, null) :: Row("y", 2L, 2L) :: Nil)
    }
  }

  test("SPARK-58959: signed zeros and repeated NaN as pivot values") {
    withTempView("dup_zero_pivot") {
      sql(
        """CREATE OR REPLACE TEMP VIEW dup_zero_pivot AS
          |SELECT * FROM VALUES
          |  (0.0D, 0.0F, 10),
          |  (2.0D, 2.0F, 20),
          |  (DOUBLE('NaN'), FLOAT('NaN'), 30)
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
      checkAnswer(nanDf, Row(30L, 30L, 20L))

      val floatNanDf = sql(
        """SELECT * FROM (SELECT f AS k, v FROM dup_zero_pivot)
          |PIVOT (SUM(v) FOR k IN (
          |  FLOAT('NaN') AS x, FLOAT('NaN') AS y, 2.0F AS z))""".stripMargin)
      assert(usesPivotFirst(floatNanDf))
      checkAnswer(floatNanDf, Row(30L, 30L, 20L))
    }
  }

  test("SPARK-39031: pivot on a floating point column matches NaN") {
    val df = Seq(Some(Double.NaN), Some(Double.NaN), Some(1.0d), None, Some(1.0d)).toDF("value")
    val doublePivot = df.groupBy("value").pivot("value").count()
    assert(usesPivotFirst(doublePivot))
    checkAnswer(
      doublePivot,
      Row(null, 1L, null, null) :: Row(1.0d, null, 2L, null) ::
        Row(Double.NaN, null, null, 2L) :: Nil)

    val floatDf = Seq(Some(Float.NaN), Some(1.0f), None, Some(Float.NaN)).toDF("value")
    val floatPivot = floatDf.groupBy("value").pivot("value").count()
    assert(usesPivotFirst(floatPivot))
    checkAnswer(
      floatPivot,
      Row(null, 1L, null, null) :: Row(1.0f, null, 1L, null) ::
        Row(Float.NaN, null, null, 2L) :: Nil)
  }

  test("SPARK-39031: pivot matches NaN when the pivot values are given explicitly") {
    val df = Seq(Double.NaN, 1.0d, Double.NaN).toDF("value")
    val apiPivot = df.groupBy(lit(1).as("id")).pivot("value", Seq(Double.NaN, 1.0d)).count()
    assert(usesPivotFirst(apiPivot))
    checkAnswer(apiPivot, Row(1, 2L, 1L) :: Nil)

    val standardPivot = df.groupBy(lit(1).as("id")).pivot("value", Seq(Double.NaN, 1.0d))
      .agg(max($"value".cast(StringType)))
    assert(!usesPivotFirst(standardPivot))
    checkAnswer(standardPivot, Row(1, "NaN", "1.0") :: Nil)

    withTempView("nan_pivot_data") {
      df.createOrReplaceTempView("nan_pivot_data")
      val sqlPivot = sql(
        """SELECT * FROM (SELECT 1 AS id, value FROM nan_pivot_data)
          |PIVOT (COUNT(1) FOR value IN (double('NaN') AS nan, 1.0D AS one))""".stripMargin)
      assert(usesPivotFirst(sqlPivot))
      checkAnswer(sqlPivot, Row(1, 2L, 1L) :: Nil)
    }
  }

  test("SPARK-62938: pivot without values counts a string that is not valid UTF-8") {
    val replacementChar = 0xFFFD.toChar.toString
    val df = Seq(("x", Array[Byte](0x61, 0xFF.toByte))).toDF("k", "b")
    // Nothing matches, so regexp_replace returns the bytes 61 FF, which are not valid UTF-8.
    val replaced = regexp_replace($"b".cast("string"), "-", "")
    assert(df.select(is_valid_utf8(replaced)).head() === Row(false))
    val pivoted = df.groupBy("k").pivot(replaced).count()
    assert(pivoted.schema.fieldNames.toSeq === Seq("k", "a" + replacementChar))
    checkAnswer(pivoted, Row("x", 1L))
  }

  test("SPARK-62938: pivot without values counts an array of strings that are not valid UTF-8") {
    val replacementChar = 0xFFFD.toChar.toString
    val df = Seq(("x", Array[Byte](0x61, 0xFF.toByte))).toDF("k", "b")
    // regexp_extract_all returns an array whose element holds the bytes 61 FF.
    val extracted = regexp_extract_all($"b".cast("string"), lit("(.+)"), lit(1))
    assert(df.select(is_valid_utf8(extracted(0))).head() === Row(false))
    val pivoted = df.groupBy("k").pivot(extracted).count()
    assert(pivoted.schema.fieldNames.toSeq === Seq("k", s"[a$replacementChar]"))
    checkAnswer(pivoted, Row("x", 1L))
  }

  test("SPARK-62938: pivot without values keeps strings that decode to the same text apart") {
    val replacementChar = 0xFFFD.toChar.toString
    val df = Seq(
      ("x", Array[Byte](0x61, 0xFF.toByte)),
      ("x", Array[Byte](0x61, 0xFF.toByte)),
      ("x", Array[Byte](0x61, 0xFE.toByte))).toDF("k", "b")
      .select($"k", $"b".cast("string").as("s"))
    assert(df.select(is_valid_utf8($"s")).distinct().collect() === Array(Row(false)))
    val pivoted = df.groupBy("k").pivot("s").count()
    // Both values decode to the same text, which names both columns. The columns follow the
    // order of the values' bytes: 61 FE, then 61 FF.
    assert(pivoted.schema.fieldNames.toSeq === Seq("k") ++ Seq.fill(2)("a" + replacementChar))
    checkAnswer(pivoted, Row("x", 1L, 2L))
  }

  test("SPARK-62938: pivot without values over an array whose elements cannot be null") {
    val df = Seq(("x", "a,b"), ("x", "a,b"), ("y", "c")).toDF("k", "s")
    val pieces = split($"s", ",")
    assert(df.select(pieces).schema.head.dataType === ArrayType(StringType, containsNull = false))
    val pivoted = df.groupBy("k").pivot(pieces).count()
    assert(pivoted.schema.fieldNames.toSeq === Seq("k", "[a, b]", "[c]"))
    checkAnswer(pivoted, Row("x", 2L, null) :: Row("y", null, 1L) :: Nil)
  }

  test("SPARK-62938: plans show the array values that pivot without values collects") {
    val df = Seq(("x", "a,b"), ("y", "c")).toDF("k", "s")
    val pivoted = df.groupBy("k").pivot(split($"s", ",")).count()
    val plan = pivoted.queryExecution.analyzed.toString
    assert(plan.contains("[a,b]") && plan.contains("[c]"), plan)
    assert(!plan.contains("UnsafeArrayData"), plan)
    checkAnswer(pivoted, Row("x", 1L, null) :: Row("y", null, 1L) :: Nil)
  }

  test("SPARK-62938: pivot without values over arrays with a null row") {
    val df = Seq(("x", "a,b"), ("y", null)).toDF("k", "s")
    // Both arrays are null for the null string, so null is one of the collected pivot values.
    Seq(split($"s", ","), regexp_extract_all($"s", lit("([a-z])"), lit(1))).foreach { pieces =>
      val pivoted = df.groupBy("k").pivot(pieces).count()
      assert(usesPivotFirst(pivoted))
      assert(pivoted.schema.fieldNames.length === 3)
      assert(pivoted.schema.fieldNames(1) === "null")
      checkAnswer(pivoted, Row("x", null, 1L) :: Row("y", 1L, null) :: Nil)
    }
  }
}

/** Counts its input pairs and returns the count as a string. */
private object CountPairsAggregator extends Aggregator[(Int, Int), Long, String] {
  override def zero: Long = 0L
  override def reduce(count: Long, input: (Int, Int)): Long = count + 1
  override def merge(count1: Long, count2: Long): Long = count1 + count2
  override def finish(count: Long): String = count.toString
  override def bufferEncoder: Encoder[Long] = Encoders.scalaLong
  override def outputEncoder: Encoder[String] = Encoders.STRING
}

/** Counts every input, NULLs included, and returns the count as a string. */
private object CountInputsAggregator extends Aggregator[String, Long, String] {
  override def zero: Long = 0L
  override def reduce(count: Long, input: String): Long = count + 1
  override def merge(count1: Long, count2: Long): Long = count1 + count2
  override def finish(count: Long): String = count.toString
  override def bufferEncoder: Encoder[Long] = Encoders.scalaLong
  override def outputEncoder: Encoder[String] = Encoders.STRING
}
