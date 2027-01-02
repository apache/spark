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

import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.catalyst.expressions.{Alias, Ascending, AttributeReference, EqualTo, NamedExpression, PythonUDF, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.{Expand, Generate, Join, ScriptInputOutputSchema, ScriptTransformation, Union, Window => WindowPlan}
import org.apache.spark.sql.classic.{Dataset => DatasetImpl}
import org.apache.spark.sql.execution.analysis.DetectAmbiguousSelfJoin.LogicalPlanWithDatasetId
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{array, col, count, explode, size, sum, year}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.test.SQLTestData.TestData
import org.apache.spark.sql.types.{IntegerType, LongType, StructField, StructType}

class DataFrameSelfJoinSuite extends SharedSparkSession {
  import testImplicits._

  test("join - join using self join") {
    val df = Seq(1, 2, 3).map(i => (i, i.toString)).toDF("int", "str")

    // self join
    checkAnswer(
      df.join(df, "int"),
      Row(1, "1", "1") :: Row(2, "2", "2") :: Row(3, "3", "3") :: Nil)
  }

  test("join - self join") {
    val df1 = testData.select(testData("key")).as("df1")
    val df2 = testData.select(testData("key")).as("df2")

    checkAnswer(
      df1.join(df2, $"df1.key" === $"df2.key"),
      sql("SELECT a.key, b.key FROM testData a JOIN testData b ON a.key = b.key")
        .collect().toSeq)
  }

  test("join - self join auto resolve ambiguity with case insensitivity") {
    val df = Seq((1, "1"), (2, "2")).toDF("key", "value")
    checkAnswer(
      df.join(df, df("key") === df("Key")),
      Row(1, "1", 1, "1") :: Row(2, "2", 2, "2") :: Nil)

    checkAnswer(
      df.join(df.filter($"value" === "2"), df("key") === df("Key")),
      Row(2, "2", 2, "2") :: Nil)
  }

  test("join - using aliases after self join") {
    val df = Seq(1, 2, 3).map(i => (i, i.toString)).toDF("int", "str")
    checkAnswer(
      df.as("x").join(df.as("y"), $"x.str" === $"y.str").groupBy("x.str").count(),
      Row("1", 1) :: Row("2", 1) :: Row("3", 1) :: Nil)

    checkAnswer(
      df.as("x").join(df.as("y"), $"x.str" === $"y.str").groupBy("y.str").count(),
      Row("1", 1) :: Row("2", 1) :: Row("3", 1) :: Nil)
  }

  test("[SPARK-6231] join - self join auto resolve ambiguity") {
    val df = Seq((1, "1"), (2, "2")).toDF("key", "value")
    checkAnswer(
      df.join(df, df("key") === df("key")),
      Row(1, "1", 1, "1") :: Row(2, "2", 2, "2") :: Nil)

    checkAnswer(
      df.join(df.filter($"value" === "2"), df("key") === df("key")),
      Row(2, "2", 2, "2") :: Nil)

    checkAnswer(
      df.join(df, df("key") === df("key") && df("value") === 1),
      Row(1, "1", 1, "1") :: Nil)

    val left = df.groupBy("key").agg(count("*"))
    val right = df.groupBy("key").agg(sum("key"))
    checkAnswer(
      left.join(right, left("key") === right("key")),
      Row(1, 1, 1, 1) :: Row(2, 1, 2, 2) :: Nil)
  }

  private def assertAmbiguousSelfJoin(df: => DataFrame): Unit = {
    val e = intercept[AnalysisException](df)
    assert(e.message.contains("ambiguous"))
  }

  test("SPARK-28344: fail ambiguous self join - column ref in join condition") {
    val df1 = spark.range(3)
    val df2 = df1.filter($"id" > 0)

    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "false",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      // `df1("id") > df2("id")` is always false.
      checkAnswer(df1.join(df2, df1("id") > df2("id")), Nil)

      // Alias the dataframe and use qualified column names can fix ambiguous self-join.
      val aliasedDf1 = df1.alias("left")
      val aliasedDf2 = df2.as("right")
      checkAnswer(
        aliasedDf1.join(aliasedDf2, $"left.id" > $"right.id"),
        Seq(Row(2, 1)))
    }

    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      assertAmbiguousSelfJoin(df1.join(df2, df1("id") > df2("id")))
    }
  }

  test("SPARK-28344: fail ambiguous self join - Dataset.colRegex as column ref") {
    val df1 = spark.range(3)
    val df2 = df1.filter($"id" > 0)

    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      assertAmbiguousSelfJoin(df1.join(df2, df1.colRegex("id") > df2.colRegex("id")))
    }
  }

  test("SPARK-28344: fail ambiguous self join - Dataset.col with nested field") {
    val df1 = spark.read.json(Seq("""{"a": {"b": 1, "c": 1}}""").toDS())
    val df2 = df1.filter($"a.b" > 0)

    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      assertAmbiguousSelfJoin(df1.join(df2, df1("a.b") > df2("a.c")))
    }
  }

  test("SPARK-28344: fail ambiguous self join - column ref in Project") {
    val df1 = spark.range(3)
    val df2 = df1.filter($"id" > 0)

    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "false",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      // `df2("id")` actually points to the column of `df1`.
      checkAnswer(df1.join(df2).select(df2("id")), Seq(0, 0, 1, 1, 2, 2).map(Row(_)))

      // Alias the dataframe and use qualified column names can fix ambiguous self-join.
      val aliasedDf1 = df1.alias("left")
      val aliasedDf2 = df2.as("right")
      checkAnswer(
        aliasedDf1.join(aliasedDf2).select($"right.id"),
        Seq(1, 1, 1, 2, 2, 2).map(Row(_)))
    }

    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      assertAmbiguousSelfJoin(df1.join(df2).select(df2("id")))
    }
  }

  test("SPARK-28344: fail ambiguous self join - join three tables") {
    val df1 = spark.range(3)
    val df2 = df1.filter($"id" > 0)
    val df3 = df1.filter($"id" <= 2)
    val df4 = spark.range(1)

    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "false",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      // `df2("id") < df3("id")` is always false
      checkAnswer(df1.join(df2).join(df3, df2("id") < df3("id")), Nil)
      // `df2("id")` actually points to the column of `df1`.
      checkAnswer(
        df1.join(df4).join(df2).select(df2("id")),
        Seq(0, 0, 1, 1, 2, 2).map(Row(_)))
      // `df4("id")` is not ambiguous.
      checkAnswer(
        df1.join(df4).join(df2).select(df4("id")),
        Seq(0, 0, 0, 0, 0, 0).map(Row(_)))

      // Alias the dataframe and use qualified column names can fix ambiguous self-join.
      val aliasedDf1 = df1.alias("x")
      val aliasedDf2 = df2.as("y")
      val aliasedDf3 = df3.as("z")
      checkAnswer(
        aliasedDf1.join(aliasedDf2).join(aliasedDf3, $"y.id" < $"z.id"),
        Seq(Row(0, 1, 2), Row(1, 1, 2), Row(2, 1, 2)))
      checkAnswer(
        aliasedDf1.join(df4).join(aliasedDf2).select($"y.id"),
        Seq(1, 1, 1, 2, 2, 2).map(Row(_)))
    }

    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      assertAmbiguousSelfJoin(df1.join(df2).join(df3, df2("id") < df3("id")))
      assertAmbiguousSelfJoin(df1.join(df4).join(df2).select(df2("id")))
    }
  }

  test("SPARK-28344: don't fail if there is no ambiguous self join") {
    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true") {
      val df = Seq(1, 1, 2, 2).toDF("a")
      val w = Window.partitionBy(df("a"))
      checkAnswer(
        df.select(df("a").alias("x"), sum(df("a")).over(w)),
        Seq((1, 2), (1, 2), (2, 4), (2, 4)).map(Row.fromTuple))

      val joined = df.join(spark.range(1)).select($"a")
      checkAnswer(
        joined.select(joined("a").alias("x"), sum(joined("a")).over(w)),
        Seq((1, 2), (1, 2), (2, 4), (2, 4)).map(Row.fromTuple))
    }
  }

  test("SPARK-33071/SPARK-33536: Avoid changing dataset_id of LogicalPlan in join() " +
    "to not break DetectAmbiguousSelfJoin") {
    val emp1 = Seq[TestData](
      TestData(1, "sales"),
      TestData(2, "personnel"),
      TestData(3, "develop"),
      TestData(4, "IT")).toDS()
    val emp2 = Seq[TestData](
      TestData(1, "sales"),
      TestData(2, "personnel"),
      TestData(3, "develop")).toDS()
    val emp3 = emp1.join(emp2, emp1("key") === emp2("key")).select(emp1("*"))
    assertAmbiguousSelfJoin(emp1.join(emp3, emp1.col("key") === emp3.col("key"),
      "left_outer").select(emp1.col("*"), emp3.col("key").as("e2")))
  }

  test("df.show() should also not change dataset_id of LogicalPlan") {
    val df = Seq[TestData](
      TestData(1, "sales"),
      TestData(2, "personnel"),
      TestData(3, "develop"),
      TestData(4, "IT")).toDF()
    val ds_id1 = df.logicalPlan.getTagValue(DatasetImpl.DATASET_ID_TAG)
    df.show(0)
    val ds_id2 = df.logicalPlan.getTagValue(DatasetImpl.DATASET_ID_TAG)
    assert(ds_id1 === ds_id2)
  }

  test("SPARK-34200: ambiguous column reference should consider attribute availability") {
    withTable("t") {
      sql("CREATE TABLE t USING json AS SELECT 1 a, 2 b")
      val df1 = spark.table("t")
      val df2 = df1.select("a")
      checkAnswer(df1.join(df2, df1("b") === 2), Row(1, 2, 1))
    }
  }

  test("SPARK-35454: __dataset_id and __col_position should be correctly set") {
    val ds = Seq[TestData](
      TestData(1, "sales"),
      TestData(2, "personnel"),
      TestData(3, "develop"),
      TestData(4, "IT")).toDS()
    var dsIdSetOpt = ds.logicalPlan.getTagValue(DatasetImpl.DATASET_ID_TAG)
    assert(dsIdSetOpt.get.size === 1)
    var col1DsId = -1L
    val col1 = ds.col("key")
    col1.expr.foreach {
      case a: AttributeReference =>
        col1DsId = a.metadata.getLong(DatasetImpl.DATASET_ID_KEY)
        assert(dsIdSetOpt.get.contains(col1DsId))
        assert(a.metadata.getLong(DatasetImpl.COL_POS_KEY) === 0)
    }

    val df = ds.toDF()
    dsIdSetOpt = df.logicalPlan.getTagValue(DatasetImpl.DATASET_ID_TAG)
    assert(dsIdSetOpt.get.size === 2)
    var col2DsId = -1L
    val col2 = df.col("key")
    col2.expr.foreach {
      case a: AttributeReference =>
        col2DsId = a.metadata.getLong(DatasetImpl.DATASET_ID_KEY)
        assert(dsIdSetOpt.get.contains(a.metadata.getLong(DatasetImpl.DATASET_ID_KEY)))
        assert(a.metadata.getLong(DatasetImpl.COL_POS_KEY) === 0)
    }
    assert(col1DsId !== col2DsId)
  }

  test("SPARK-35454: fail ambiguous self join - toDF") {
    val df1 = spark.range(3).toDF()
    val df2 = df1.filter($"id" > 0).toDF()

    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      assertAmbiguousSelfJoin(df1.join(df2, df1.col("id") > df2.col("id")))
    }
  }

  test("SPARK-35454: fail ambiguous self join - join four tables") {
    val df1 = spark.range(3).select($"id".as("a"), $"id".as("b"))
    val df2 = df1.filter($"a" > 0).select("b")
    val df3 = df1.filter($"a" <= 2).select("b")
    val df4 = df1.filter($"b" <= 2)
    val df5 = spark.range(1)

    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "false",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      // `df2("b") < df4("b")` is always false
      checkAnswer(df1.join(df2).join(df3).join(df4, df2("b") < df4("b")), Nil)
      // `df2("b")` actually points to the column of `df1`.
      checkAnswer(
        df1.join(df2).join(df5).join(df4).select(df2("b")),
        Seq(0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2).map(Row(_)))
      // `df5("id")` is not ambiguous.
      checkAnswer(
        df1.join(df5).join(df3).select(df5("id")),
        Seq(0, 0, 0, 0, 0, 0, 0, 0, 0).map(Row(_)))

      // Alias the dataframe and use qualified column names can fix ambiguous self-join.
      val aliasedDf1 = df1.alias("w")
      val aliasedDf2 = df2.as("x")
      val aliasedDf3 = df3.as("y")
      val aliasedDf4 = df3.as("z")
      checkAnswer(
        aliasedDf1.join(aliasedDf2).join(aliasedDf3).join(aliasedDf4, $"x.b" < $"y.b"),
        Seq(Row(0, 0, 1, 2, 0), Row(0, 0, 1, 2, 1), Row(0, 0, 1, 2, 2),
          Row(1, 1, 1, 2, 0), Row(1, 1, 1, 2, 1), Row(1, 1, 1, 2, 2),
          Row(2, 2, 1, 2, 0), Row(2, 2, 1, 2, 1), Row(2, 2, 1, 2, 2)))
      checkAnswer(
        aliasedDf1.join(df5).join(aliasedDf3).select($"y.b"),
        Seq(0, 0, 0, 1, 1, 1, 2, 2, 2).map(Row(_)))
    }

    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      assertAmbiguousSelfJoin(df1.join(df2).join(df3).join(df4, df2("b") < df4("b")))
      assertAmbiguousSelfJoin(df1.join(df2).join(df5).join(df4).select(df2("b")))
    }
  }

  test("SPARK-36874: DeduplicateRelations should copy dataset_id tag " +
    "to avoid ambiguous self join") {
    // Test for Project
    val df1 = Seq((1, 2, "A1"), (2, 1, "A2")).toDF("key1", "key2", "value")
    val df2 = df1.filter($"value" === "A2")
    assertAmbiguousSelfJoin(df1.join(df2, df1("key1") === df2("key2")))
    assertAmbiguousSelfJoin(df2.join(df1, df1("key1") === df2("key2")))

    // Test for SerializeFromObject
    val df3 = spark.sparkContext.parallelize(1 to 10).map(x => (x, x)).toDF()
    val df4 = df3.filter($"_1" <=> 0)
    assertAmbiguousSelfJoin(df3.join(df4, df3("_1") === df4("_2")))
    assertAmbiguousSelfJoin(df4.join(df3, df3("_1") === df4("_2")))

    // Test For Aggregate
    val df5 = df1.groupBy($"key1").agg(count($"value") as "count")
    val df6 = df5.filter($"key1" > 0)
    assertAmbiguousSelfJoin(df5.join(df6, df5("key1") === df6("count")))
    assertAmbiguousSelfJoin(df6.join(df5, df5("key1") === df6("count")))

    // Test for MapInPandas
    val mapInPandasUDF = PythonUDF("mapInPandasUDF", null,
      StructType(Seq(StructField("x", LongType), StructField("y", LongType))),
      Seq.empty,
      PythonEvalType.SQL_MAP_PANDAS_ITER_UDF,
      true)
    val df7 = df1.mapInPandas(Column(mapInPandasUDF))
    val df8 = df7.filter($"x" > 0)
    assertAmbiguousSelfJoin(df7.join(df8, df7("x") === df8("y")))
    assertAmbiguousSelfJoin(df8.join(df7, df7("x") === df8("y")))

    // Test for FlatMapGroupsInPandas
    val flatMapGroupsInPandasUDF = PythonUDF("flagMapGroupsInPandasUDF", null,
      StructType(Seq(StructField("x", LongType), StructField("y", LongType))),
      Seq.empty,
      PythonEvalType.SQL_GROUPED_MAP_PANDAS_UDF,
      true)
    val df9 = df1.groupBy($"key1").flatMapGroupsInPandas(Column(flatMapGroupsInPandasUDF))
    val df10 = df9.filter($"x" > 0)
    assertAmbiguousSelfJoin(df9.join(df10, df9("x") === df10("y")))
    assertAmbiguousSelfJoin(df10.join(df9, df9("x") === df10("y")))

    // Test for FlatMapCoGroupsInPandas
    val flatMapCoGroupsInPandasUDF = PythonUDF("flagMapCoGroupsInPandasUDF", null,
      StructType(Seq(StructField("x", LongType), StructField("y", LongType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    val df11 = df1.groupBy($"key1").flatMapCoGroupsInPandas(
      df1.groupBy($"key2"), Column(flatMapCoGroupsInPandasUDF))
    val df12 = df11.filter($"x" > 0)
    assertAmbiguousSelfJoin(df11.join(df12, df11("x") === df12("y")))
    assertAmbiguousSelfJoin(df12.join(df11, df11("x") === df12("y")))

    // Test for AttachDistributedSequence
    val df13 = df1.select(Column.internalFn("distributed_sequence_id").alias("seq"), col("*"))
    val df14 = df13.filter($"value" === "A2")
    assertAmbiguousSelfJoin(df13.join(df14, df13("key1") === df14("key2")))
    assertAmbiguousSelfJoin(df14.join(df13, df13("key1") === df14("key2")))

    // Test for Generate
    // Ensure that the root of the plan is Generate
    val df15 = Seq((1, Seq(1, 2, 3))).toDF("a", "intList").select($"a", explode($"intList"))
      .queryExecution.optimizedPlan.find(_.isInstanceOf[Generate]).get.toDF()
    val df16 = df15.filter($"a" > 0)
    assertAmbiguousSelfJoin(df15.join(df16, df15("a") === df16("col")))
    assertAmbiguousSelfJoin(df16.join(df15, df15("a") === df16("col")))

    // Test for Expand
    // Ensure that the root of the plan is Expand
    val df17 =
      Expand(
        Seq(Seq($"key1".expr, $"key2".expr)),
        Seq(
          AttributeReference("x", IntegerType)(),
          AttributeReference("y", IntegerType)()),
        df1.queryExecution.logical).toDF()
    val df18 = df17.filter($"x" > 0)
    assertAmbiguousSelfJoin(df17.join(df18, df17("x") === df18("y")))
    assertAmbiguousSelfJoin(df18.join(df17, df17("x") === df18("y")))

    // Test for Window
    val dfWithTS = spark.sql("SELECT timestamp'2021-10-15 01:52:00' time, 1 a, 2 b")
    // Ensure that the root of the plan is Window
    val df19 = WindowPlan(
      Seq(Alias(dfWithTS("time").expr, "ts")()),
      Seq(dfWithTS("a").expr),
      Seq(SortOrder(dfWithTS("a").expr, Ascending)),
      dfWithTS.queryExecution.logical).toDF()
    val df20 = df19.filter($"a" > 0)
    assertAmbiguousSelfJoin(df19.join(df20, df19("a") === df20("b")))
    assertAmbiguousSelfJoin(df20.join(df19, df19("a") === df20("b")))

    // Test for ScriptTransformation
    val ioSchema =
      ScriptInputOutputSchema(
        Seq(("TOK_TABLEROWFORMATFIELD", ","),
          ("TOK_TABLEROWFORMATCOLLITEMS", "#"),
          ("TOK_TABLEROWFORMATMAPKEYS", "@"),
          ("TOK_TABLEROWFORMATNULL", "null"),
          ("TOK_TABLEROWFORMATLINES", "\n")),
        Seq(("TOK_TABLEROWFORMATFIELD", ","),
          ("TOK_TABLEROWFORMATCOLLITEMS", "#"),
          ("TOK_TABLEROWFORMATMAPKEYS", "@"),
          ("TOK_TABLEROWFORMATNULL", "null"),
          ("TOK_TABLEROWFORMATLINES", "\n")), None, None,
        List.empty, List.empty, None, None, false)
    // Ensure that the root of the plan is ScriptTransformation
    val df21 = ScriptTransformation(
      "cat",
      Seq(
        AttributeReference("x", IntegerType)(),
        AttributeReference("y", IntegerType)()),
      df1.queryExecution.logical,
      ioSchema).toDF()
    val df22 = df21.filter($"x" > 0)
    assertAmbiguousSelfJoin(df21.join(df22, df21("x") === df22("y")))
    assertAmbiguousSelfJoin(df22.join(df21, df21("x") === df22("y")))
  }

  test("SPARK-35937: GetDateFieldOperations should skip unresolved nodes") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val df = Seq("1644821603").map(i => (i.toInt, i)).toDF("tsInt", "tsStr")
      val df1 = df.select(df("tsStr").cast("timestamp")).as("df1")
      val df2 = df.select(df("tsStr").cast("timestamp")).as("df2")
      df1.join(df2, $"df1.tsStr" === $"df2.tsStr", "left_outer")
      val df3 = df1.join(df2, $"df1.tsStr" === $"df2.tsStr", "left_outer")
        .select($"df1.tsStr".as("timeStr")).as("df3")
      // Before the fix, it throws "UnresolvedException: Invalid call to
      // dataType on unresolved object".
      val ex = intercept[AnalysisException](
        df3.join(df1, year($"df1.timeStr") === year($"df3.tsStr"))
      )
      checkError(ex,
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map("objectName" -> "`df1`.`timeStr`",
          "proposal" -> "`df3`.`timeStr`, `df1`.`tsStr`"),
        context = ExpectedContext(fragment = "$", getCurrentClassCallSitePattern))
    }
  }

  test("SPARK-20897: cached self-join should not fail") {
    // force to plan sort merge join
    withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "0") {
      val df = Seq(1 -> "a").toDF("i", "j")
      val df1 = df.as("t1")
      val df2 = df.as("t2")
      assert(df1.join(df2, $"t1.i" === $"t2.i").cache().count() == 1)
    }
  }

  test("SPARK-53098: `DeduplicateRelations` shouldn't remap expressions if old `ExprId` still " +
  "exists in output") {
    val (df1, df3) = withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
      SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0") {
      val df1 = Seq[TestData](TestData(1, "sales")).toDS()
      val df2 = Seq[TestData](TestData(1, "sales")).toDS()
      val df3 = df1.join(df2, df1("key") === df2("key")).select(df1("*"))
      (df1, df3)
    }
    for (conf <- Seq(true, false)) {
      withSQLConf(
        // Disable auto-resolution of ambiguity because we want to test behavior before
        // `resolveSelfJoinCondition` fully kicks in (while we still have ambiguous join condition)
        SQLConf.DATAFRAME_SELF_JOIN_AUTO_RESOLVE_AMBIGUITY.key -> "false",
        SQLConf.DONT_DEDUPLICATE_EXPRESSION_IF_EXPR_ID_IN_OUTPUT.key -> conf.toString,
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
        // Single-pass analyzer always maps self-join condition to the left branch, regardless of
        // conf so we return single-pass result only if deduplication conf is true.
        SQLConf.ANALYZER_DUAL_RUN_RETURN_SINGLE_PASS_RESULT.key -> conf.toString
      ) {
        val analyzedPlan =
          df1.join(df3, df1.col("key") === df3.col("key"), "left_outer").queryExecution.analyzed
          .asInstanceOf[Join]
        val joinCondition = analyzedPlan.condition.get.asInstanceOf[EqualTo]
        val leftBranchExprId = joinCondition.left.asInstanceOf[NamedExpression]
        val rightBranchExprId = joinCondition.right.asInstanceOf[NamedExpression]
        assert(leftBranchExprId === rightBranchExprId)
        assert(analyzedPlan.left.outputSet.contains(leftBranchExprId) == conf)
        assert(analyzedPlan.right.outputSet.contains(leftBranchExprId) != conf)
      }
    }
  }

  test("SPARK-53143: self join edge-case when Join is not returned by the analyzer") {
    withTable("table_1", "table_2") {
      // Edge case with multiple joins. Example: two joins, where the latter one is self join.
      // The first one is the "using" join - in this case, analyzer's
      //   `ResolveNaturalAndUsingJoin` will add `Project` as the top node.
      // The second join is a self join, but with specified join condition (i.e. `joinExprs`) -
      //   if the join condition uses columns that are not part of the project list (of the first
      //   join), `AddMetadataColumns` rule will be hit to add metadata for those columns. As a
      //   consequence, `Project` will be added to the top of joined plan to return the
      //   original/expected list of projected columns.
      // Whereas similar (i.e. `Project` node on top) can happen in multiple other cases,
      //   from `Dataset` perspective the issue is specific to self joins only, since
      //   `resolveSelfJoinCondition` assumed that the analyzed plan will be always of `Join` type.
      sql("CREATE TABLE IF NOT EXISTS table_1 (id INT);")
      sql("INSERT INTO table_1 VALUES (1), (2);")
      sql("CREATE TABLE IF NOT EXISTS table_2 (id INT, col_1 STRING);")
      sql("INSERT INTO table_2 VALUES (1, 'str'), (2, 'test');")
      val df = spark.table("table_2").where("col_1 = 'test'").select("id")
      assert(
        spark.table("table_1").alias("t")
          .join(df.alias("df1"), usingColumns = Seq("id"))
          .join(df.alias("df2"), joinExprs = $"df1.id" === $"df2.id", joinType = "left")
          .count() == 1)
    }
  }

  test("SPARK-63222: fail ambiguous self join - Dataset.union flattens a union") {
    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      val u = Seq(1).toDF("k").union(Seq(2).toDF("k"))
      val three = Seq(3).toDF("k")
      val r = u.filter($"k" > 0)
      // The Union of `u` is removed from the plan of `l`, but `u("k")` is still ambiguous, as it
      // is in `df.join(df.filter(...), df("k") > 1)`.
      Seq(u.union(three), u.unionByName(three)).foreach { l =>
        assertAmbiguousSelfJoin(l.join(r, u("k") < r("k")))
        assertAmbiguousSelfJoin(u.join(l, u("k") > 1))
        // `u` and `l` have different Dataset ids, so this is not a direct self join.
        assertAmbiguousSelfJoin(u.join(l, u("k") === 1))
        assertAmbiguousSelfJoin(u.join(l, u("k") === l("k")).select(u("k")))
      }
      // `y.union(...)` flattens the Union below the `Deduplicate` of `y`, which removes `x`. The
      // root of `x` is a `Deduplicate` for `Dataset.distinct` and a `Distinct` for SQL `UNION`.
      Seq(u.distinct(), sql("SELECT 1 AS k UNION SELECT 2 AS k")).foreach { x =>
        val y = x.union(three).distinct()
        assertAmbiguousSelfJoin(x.join(y.union(Seq(4).toDF("k")), x("k") > 1))
      }
      // The last `union` also removes the Union of `u` below the `Deduplicate`.
      val four = Seq(4).toDF("k")
      assertAmbiguousSelfJoin(u.join(u.distinct().union(three).distinct().union(four), u("k") > 1))

      // `v.union(...)` moves the Dataset id of `v` to the `Deduplicate` of `u.distinct()`, and the
      // last `union` removes that node too.
      val v = u.distinct().union(three)
      assertAmbiguousSelfJoin(
        v.join(v.union(four).distinct().union(Seq(5).toDF("k")), v("k") > 1))
    }
  }

  test("SPARK-63222: fail ambiguous self join - missing attributes added to the Dataset's plan") {
    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      // Each join condition has one Dataset column, so the join is ambiguous only if the rebuilt
      // node on the other side keeps the Dataset id.
      // The root of `g` is a Generate that doesn't output `list`.
      val g = Seq((1, Seq(1, 2, 3))).toDF("a", "list").select($"a", explode($"list"))
        .queryExecution.optimizedPlan.find(_.isInstanceOf[Generate]).get.toDF()
      assert(g.columns === Array("a", "col"))
      val filteredGenerate = g.filter(size($"list") > 0)
      assertAmbiguousSelfJoin(g.join(filteredGenerate, g("a") > 0))
      assertAmbiguousSelfJoin(g.join(filteredGenerate, g("col") > 1))

      // The root of `agg` is an Aggregate that doesn't output the grouping column `k`.
      withTempView("t") {
        Seq((1, 2), (1, 3)).toDF("k", "v").createOrReplaceTempView("t")
        val agg = sql("SELECT sum(v) AS s FROM t GROUP BY k")
        assertAmbiguousSelfJoin(agg.join(agg.select($"s").filter($"k" > 0), agg("s") > 1))
        assertAmbiguousSelfJoin(agg.join(agg.select($"s").sort($"k"), agg("s") > 1))
        assertAmbiguousSelfJoin(agg.join(agg.select($"s").repartition($"k"), agg("s") > 1))
      }
    }
  }

  test("SPARK-63222: a rebuilt Generate keeps its column positions when a hidden key is added") {
    withSQLConf(SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true") {
      val left = Seq((1, 10)).toDF("k", "a").as("l")
      val right = Seq(1).toDF("k").as("r")
      val generate = left.join(right, "k").select($"k", $"a", explode(array($"a")).as("v"))
        .queryExecution.analyzed.find(_.isInstanceOf[Generate]).get.toDF()
      assert(generate.columns === Array("k", "a", "v"))
      // The filter adds `a` to the Project and rebuilds the Generate, then `r.k` is added below it.
      val df = generate.select("v").filter($"a" > 0)
      checkAnswer(df.select(generate("v"), $"r.k"), Row(10, 1))
    }
  }

  test("SPARK-63222: no ambiguous self join - Dataset.union flattens its second operand") {
    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      val u = Seq(1).toDF("k").union(Seq(2).toDF("k"))
      // The output of `l` is the column of `Seq(3)`, so `u("k")` refers only to the left side.
      val l = Seq(3).toDF("k").union(u)
      checkAnswer(u.join(l, u("k") === l("k")), Seq(Row(1, 1), Row(2, 2)))
    }
  }

  test("SPARK-63222: widening a flattened union does not make a Dataset column ambiguous") {
    withSQLConf(SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true") {
      val u = Seq((1, 1)).toDF("k", "v").union(Seq((2, 2)).toDF("k", "v"))
      val three = Seq((3, 3)).toDF("k", "v")
      val four = Seq((4L, 4)).toDF("k", "v")
      Seq(
        u.union(three).union(four),
        u.unionByName(three.select("v", "k")).unionByName(four.select("v", "k"))).foreach { w =>
        checkAnswer(u.join(w, u("k") === w("k")), Seq(Row(1, 1, 1L, 1), Row(2, 2, 2L, 2)))
        checkAnswer(w.join(u, u("k") === w("k")), Seq(Row(1L, 1, 1, 1), Row(2L, 2, 2, 2)))
        assertAmbiguousSelfJoin(u.join(w, u("v") > 1))
      }
    }
  }

  test("SPARK-63222: flattening a union does not reanalyze its first child") {
    withSQLConf(SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true") {
      val u = withSQLConf(SQLConf.LEGACY_ALLOW_HASH_ON_MAPTYPE.key -> "true") {
        spark.range(1).selectExpr("hash(map(id, id)) AS k").union(Seq(1).toDF("k"))
      }
      val flattened = withSQLConf(SQLConf.LEGACY_ALLOW_HASH_ON_MAPTYPE.key -> "false") {
        u.union(Seq(2).toDF("k"))
      }
      withSQLConf(SQLConf.LEGACY_ALLOW_HASH_ON_MAPTYPE.key -> "true") {
        assert(flattened.count() == 3)
      }
    }
  }

  test("SPARK-63222: flatten a union containing a lazily analyzed Dataset") {
    withSQLConf(SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true") {
      val lazyDf = spark.range(1).select(($"id".outer() + 1).as("x"))
      val five = Seq(5L).toDF("x")
      val six = Seq(6L).toDF("x")
      val lazyFirst = lazyDf.union(five).union(six)
      checkAnswer(lazyFirst, Seq(Row(1L), Row(5L), Row(6L)))
      assert(!lazyFirst.queryExecution.analyzed.exists {
        case LogicalPlanWithDatasetId(_, ids) => ids.isEmpty
        case _ => false
      })
      checkAnswer(five.union(lazyDf).union(six), Seq(Row(1L), Row(5L), Row(6L)))

      // A lazy plan has no Dataset id, so the unions above have no id to keep. `u` has one.
      val u = five.union(six)
      Seq(u.union(lazyDf), u.unionByName(lazyDf)).foreach { flattened =>
        val unions = flattened.queryExecution.analyzed.collect { case union: Union => union }
        assert(unions.map(_.children.length) == Seq(3))
        val ids = LogicalPlanWithDatasetId.unapply(unions.head.children.head).map(_._2)
        assert(ids.exists(_.contains(u.asInstanceOf[DatasetImpl[_]].id)))
        checkAnswer(flattened, Seq(Row(1L), Row(5L), Row(6L)))
      }
    }
  }

  test("SPARK-63222: reusing a flattened union's first child does not make a join ambiguous") {
    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      val a = Seq(1).toDF("k")
      val u = a.union(Seq(2).toDF("k"))
      val l = a.union(u)
      checkAnswer(u.join(l, u("k") > 1), Seq(Row(2, 1), Row(2, 1), Row(2, 2)))
    }
  }

  test("SPARK-63222: fail ambiguous self join - Dataset converted after a union is flattened") {
    withSQLConf(
      SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true",
      SQLConf.CROSS_JOINS_ENABLED.key -> "true") {
      val a = spark.range(3)
      val u = a.union(spark.range(3, 4))
      val flattened = u.union(spark.range(4, 5))
      // These Datasets share the analyzed plan of `a` or `u`, so they add their IDs to its tag.
      Seq[Dataset[_]](a.toDF(), a.as[Long], u.toDF(), u.as[Long]).foreach { df =>
        assertAmbiguousSelfJoin(df.join(flattened, df("id") > 1))
        assertAmbiguousSelfJoin(flattened.join(df, df("id") > 1))
      }
    }
  }

  test("SPARK-63222: a flattened union still reuses its first child's cache") {
    withSQLConf(SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "true") {
      val one = Seq(1).toDF("k").cache()
      try {
        val flattened = one.union(Seq(2).toDF("k")).union(Seq(3).toDF("k"))
        assert(flattened.queryExecution.withCachedData.exists(_.isInstanceOf[InMemoryRelation]))
        checkAnswer(flattened, Seq(Row(1), Row(2), Row(3)))
      } finally {
        one.unpersist()
      }
    }
  }
}
