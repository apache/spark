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
import org.apache.spark.sql.catalyst.plans.logical.{Expand, Generate, Join, ScriptInputOutputSchema, ScriptTransformation, Window => WindowPlan}
import org.apache.spark.sql.classic.{Dataset => DatasetImpl}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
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

  private def withOrdersAndTotals(f: (DataFrame, DataFrame) => Unit): Unit = {
    val orders = Seq((1, 10), (2, 20), (3, 5)).toDF("id", "amount")
    // The third order has no total, so the "id" columns differ in the result of an outer join.
    f(orders, orders.where($"amount" > 9).groupBy("id").agg(sum("amount").as("total")))
  }

  test("SPARK-63331: drop the column of the Dataset it was taken from after a self-join") {
    withOrdersAndTotals { (orders, totals) =>
      val withoutRight = Seq(Row(1, 10, 10), Row(2, 20, 20), Row(3, 5, null))
      val withoutLeft = Seq(Row(10, 1, 10), Row(20, 2, 20), Row(5, null, null))
      val joined = orders.join(totals, orders("id") === totals("id"), "left")
      checkAnswer(joined.drop(totals("id")), withoutRight)
      checkAnswer(joined.drop(orders("id")), withoutLeft)
      checkAnswer(joined.drop(orders("id"), totals("id")),
        Seq(Row(10, 10), Row(20, 20), Row(5, null)))
      // Other operators above the join, or between the join and the Dataset.
      checkAnswer(joined.filter($"amount" > 0).drop(totals("id")), withoutRight)
      checkAnswer(
        orders.join(totals.filter($"total" > 0), orders("id") === totals("id"), "left")
          .drop(totals("id")),
        withoutRight)
      // Both sides contain `orders`, but only the right side is `orders`.
      checkAnswer(
        totals.join(orders, totals("id") === orders("id"), "right").drop(orders("id")),
        Seq(Row(1, 10, 10), Row(2, 20, 20), Row(null, null, 5)))
    }
  }

  test("SPARK-63331: drop a column that was dropped before is a no-op after a self-join") {
    withOrdersAndTotals { (orders, totals) =>
      val dropped = orders.join(totals, orders("id") === totals("id"), "left").drop(totals("id"))
      assert(dropped.drop(totals("id")).columns === Array("id", "amount", "total"))

      // The other copies of the column stay, even if only one of them is left.
      def dropTwice(df: DataFrame): Array[String] =
        df.drop(orders("id")).drop(orders("id")).columns
      val big = orders.where($"amount" > 9)
      val joined = big.join(totals, big("id") === totals("id"))
      assert(dropTwice(joined) === Array("amount", "id", "total"))
      assert(dropTwice(joined.crossJoin(totals)) === Array("amount", "id", "total", "id", "total"))
      assert(dropTwice(orders.crossJoin(orders)) === Array("amount", "id", "amount"))
      assert(joined.drop(big("id")).drop(orders("id")).columns === Array("amount", "id", "total"))
    }
  }

  test("SPARK-63331: drop a column after joins with other Datasets and a self-join") {
    withOrdersAndTotals { (orders, totals) =>
      val names = Seq((1, "a"), (2, "b"), (3, "c")).toDF("order", "name")
      val joined = orders.join(names, $"id" === $"order").filter($"name" =!= "")
        .join(totals, orders("id") === totals("id"), "left")
      checkAnswer(joined.drop(orders("id")).select("amount", "id"),
        Seq(Row(10, 1), Row(20, 2), Row(5, null)))
      checkAnswer(joined.drop(totals("id")).select("amount", "id"),
        Seq(Row(10, 1), Row(20, 2), Row(5, 3)))
    }
  }

  test("SPARK-63331: drop a column of a Dataset that is joined more than once") {
    withOrdersAndTotals { (orders, totals) =>
      // Both sides are the same Dataset, and the reference keeps its meaning: the left side.
      assert(orders.crossJoin(orders).drop(orders("id")).columns ===
        Array("amount", "id", "amount"))
      // Neither copy of `totals` has the expression ID of the reference.
      val twice = orders.join(totals, orders("id") === totals("id"), "left").crossJoin(totals)
      assertAmbiguousSelfJoin(twice.drop(totals("id")))
      // One copy was dropped before, which does not tell that the reference means the other one.
      val rest = orders.join(totals, orders("id") === totals("id"), "left").drop(totals("id"))
        .crossJoin(totals.filter($"total" > 0))
      assertAmbiguousSelfJoin(rest.drop(totals("id")))
    }
  }

  test("SPARK-63331: drop a column after a self-join that outputs only the left side") {
    withOrdersAndTotals { (orders, totals) =>
      val big = orders.where($"amount" > 9)
      Seq("left_semi", "left_anti").foreach { joinType =>
        // `big` outputs the column of `orders`, and the join does not output the right side.
        val derived = big.join(orders, big("id") === orders("id"), joinType)
        assert(derived.drop(orders("id")).columns === Array("amount"))
        val joined = orders.join(totals, orders("id") === totals("id"), joinType)
        assert(joined.drop(orders("id")).columns === Array("amount"))
        assert(joined.drop(totals("id")).columns === Array("id", "amount"))
        // Only `big` outputs the column of `orders`.
        val hidden = Seq(1).toDF("x").join(orders, $"x" > 0, joinType).crossJoin(big)
        assert(hidden.drop(orders("id")).columns === Array("x", "amount"))
      }
    }
  }

  test("SPARK-63331: drop a column after a self-join with USING columns") {
    withOrdersAndTotals { (orders, totals) =>
      val joined = orders.join(totals, Seq("id"), "left")
      assert(joined.drop(orders("id")).columns === Array("amount", "total"))
      // The join outputs only the key of the left side.
      assert(joined.drop(totals("id")).columns === Array("id", "amount", "total"))
    }
  }

  test("SPARK-63331: drop a column after other operators with two inputs") {
    withOrdersAndTotals { (orders, totals) =>
      assert(orders.union(orders).drop(orders("id")).columns === Array("amount"))
      val big = orders.where($"amount" > 9)
      assert(big.union(orders).drop(orders("id")).columns === Array("amount"))
      assert(orders.union(big).drop(big("id")).columns === Array("amount"))
      assert(big.except(orders).drop(orders("id")).columns === Array("amount"))
      assert(orders.as("l").crossJoin(orders.as("r")).drop(orders("id")).columns ===
        Array("amount", "id", "amount"))
      assert(orders.join(totals.withColumnRenamed("id", "key"), $"id" === $"key", "left")
        .drop(totals("id")).columns === Array("id", "amount", "key", "total"))
    }
  }

  test("SPARK-63331: drop a column after other kinds of self-joins") {
    withOrdersAndTotals { (orders, totals) =>
      val joins = Seq[(DataFrame, DataFrame) => DataFrame](
        (left, right) => left.lateralJoin(right),
        (left, right) => left.nearestByJoin(right, left("id"), 1, "exact", "distance"),
        (left, right) => left.asInstanceOf[classic.DataFrame].joinAsOf(
          right.asInstanceOf[classic.DataFrame], left("id"), right("id"), null: Column, "left",
          tolerance = null, allowExactMatches = true, direction = "backward"))
      joins.foreach { join =>
        val joined = join(orders, totals)
        assert(joined.drop(totals("id")).columns === Array("id", "amount", "total"))
        assert(joined.drop(orders("id")).columns === Array("amount", "id", "total"))
        // Both sides contain `orders`, but only the right side is `orders`.
        assert(join(totals, orders).drop(orders("id")).columns === Array("id", "total", "amount"))
      }
    }
  }

  test("SPARK-63331: drop a column of a Dataset that refers to an outer query") {
    val outer = Seq(7).toDF("x")
    val df = Seq((1, 10)).toDF("id", "amount")
    // The plan of `inner` is not analyzed before the lateral join.
    val inner = df.select($"id", $"amount", $"amount" + $"x".outer())
    checkAnswer(outer.lateralJoin(inner.drop(df("id"))), Row(7, 10, 17))
  }

  test("SPARK-63331: drop a metadata column of a Dataset") {
    withTempPath { path =>
      spark.range(1).write.parquet(path.getCanonicalPath)
      val df = spark.read.parquet(path.getCanonicalPath)
      val withMetadata = df.select($"id", $"_metadata")
      assert(withMetadata.drop(df("_metadata")).columns === Array("id"))
    }
  }

  test("SPARK-63331: drop uses the expression ID if the ambiguity check is disabled") {
    withSQLConf(SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "false") {
      withOrdersAndTotals { (orders, totals) =>
        val joined = orders.join(totals, orders("id") === totals("id"), "left")
        checkAnswer(
          joined.drop(totals("id")),
          Seq(Row(10, 1, 10), Row(20, 2, 20), Row(5, null, null)))
      }
    }
  }

  private def withOrdersJoinedWithBig(f: (DataFrame, DataFrame, DataFrame) => Unit): Unit = {
    val orders = Seq((1, 10), (2, 20), (3, 5)).toDF("id", "amount")
    val big = orders.filter($"amount" > 9)
    f(orders, big, orders.join(big, orders("id") === big("id"), "left"))
  }

  test("SPARK-63544: fail ambiguous self join - column ref in window function") {
    withOrdersJoinedWithBig { (_, big, joined) =>
      val window = Window.partitionBy(lit(1))
      assertAmbiguousSelfJoin(joined.select(sum(big("amount")).over(window)))
      assertAmbiguousSelfJoin(joined.select(sum(big("amount") + 1).over(window) + 1))
      assertAmbiguousSelfJoin(joined.withColumn("r", rank().over(window.orderBy(big("amount")))))
      assertAmbiguousSelfJoin(joined.select(count("*").over(Window.partitionBy(big("id")))))
      // Two window specifications, which the analyzer puts into two nodes.
      assertAmbiguousSelfJoin(joined.select(
        count("*").over(window), count("*").over(Window.partitionBy(big("id")))))
    }
  }

  test("SPARK-63544: fail ambiguous self join - column ref that neither side outputs as is") {
    withOrdersJoinedWithBig { (orders, _, _) =>
      // The right side gets a new `id`, and the left side has none.
      val joined = orders.select($"amount").join(orders)
      assertAmbiguousSelfJoin(joined.select(orders("id")))
      assertAmbiguousSelfJoin(joined.select(sum(orders("id")).over(Window.partitionBy(lit(1)))))
      assertAmbiguousSelfJoin(joined.select(explode(array(orders("id")))))
    }
  }

  test("SPARK-63544: fail ambiguous self join - column ref in generator") {
    withOrdersJoinedWithBig { (_, big, joined) =>
      assertAmbiguousSelfJoin(joined.select(explode(array(big("id")))))
      assertAmbiguousSelfJoin(joined.select(explode_outer(array(big("id"))).as("x")))
      assertAmbiguousSelfJoin(joined.select(posexplode(array(coalesce(big("id"), lit(0))))))
    }
  }

  test("SPARK-63544: fail ambiguous self join - column ref in pivot") {
    withOrdersJoinedWithBig { (_, big, joined) =>
      val grouped = joined.groupBy(lit(1).as("g"))
      assertAmbiguousSelfJoin(joined.groupBy(big("id")).pivot(lit(1), Seq(1)).count())
      assertAmbiguousSelfJoin(grouped.pivot(big("amount"), Seq(10)).count())
      assertAmbiguousSelfJoin(grouped.pivot(lit(1), Seq(1)).agg(sum(big("amount"))))
    }
  }

  test("SPARK-63544: fail ambiguous self join - column ref of the left side") {
    withOrdersJoinedWithBig { (orders, _, joined) =>
      // `big` is made from `orders`, so `orders("id")` can be a column of either side.
      assertAmbiguousSelfJoin(joined.select(orders("id")))
      assertAmbiguousSelfJoin(joined.select(count("*").over(Window.partitionBy(orders("id")))))
      assertAmbiguousSelfJoin(joined.select(explode(array(orders("id")))))
      assertAmbiguousSelfJoin(joined.groupBy(orders("id")).pivot(lit(1), Seq(1)).count())
    }
  }

  test("SPARK-63544: don't fail if the column of a window function, generator or pivot is not " +
    "ambiguous") {
    withOrdersJoinedWithBig { (orders, big, _) =>
      // Not a self-join, but the analyzer copies the metadata of the column to new attributes.
      val names = Seq((1, "a"), (2, "b"), (3, "a")).toDF("key", "name")
      val joined = orders.join(names, orders("id") === names("key"))
      checkAnswer(
        joined.select(names("name"),
          sum(orders("amount")).over(Window.partitionBy(names("name")).orderBy(orders("id")))),
        Row("a", 10) :: Row("a", 15) :: Row("b", 20) :: Nil)
      checkAnswer(
        joined.select(explode(array(orders("id"), names("key")))),
        Seq(1, 1, 2, 2, 3, 3).map(Row(_)))
      checkAnswer(
        joined.groupBy(names("name")).pivot(orders("id"), Seq(1, 3)).agg(sum(orders("amount"))),
        Row("a", 10, 5) :: Row("b", null, null) :: Nil)

      // The join is below a Dataset with a window function, and has no ambiguous column.
      val ranked = joined.select(orders("id"), rank().over(Window.orderBy(orders("id"))).as("r"))
      checkAnswer(
        ranked.select(ranked("id"), sum(ranked("r")).over(Window.partitionBy(ranked("id")))),
        Row(1, 1) :: Row(2, 2) :: Row(3, 3) :: Nil)

      // The self-join is over, as only one side is left.
      val semi = orders.join(big, orders("id") === big("id"), "left_semi")
      checkAnswer(
        semi.select(sum(orders("amount")).over(Window.partitionBy(orders("id")))),
        Row(10) :: Row(20) :: Nil)

      // Aliases name the side.
      val aliased = orders.as("o").join(big.as("b"), $"o.id" === $"b.id", "left")
      checkAnswer(
        aliased.select(sum($"b.amount").over(Window.partitionBy(lit(1)))),
        Seq.fill(3)(Row(30)))
      checkAnswer(
        aliased.select(explode_outer(array($"b.id"))),
        Row(1) :: Row(2) :: Row(null) :: Nil)
    }
  }

  test("SPARK-63544: don't fail if the other copy of the column was dropped") {
    withOrdersJoinedWithBig { (orders, big, joined) =>
      val left = joined.drop(big("id"))
      checkAnswer(
        left.select(orders("id"), count("*").over(Window.partitionBy(orders("id")))),
        Row(1, 1) :: Row(2, 1) :: Row(3, 1) :: Nil)
      checkAnswer(left.select(explode(array(orders("id")))), Row(1) :: Row(2) :: Row(3) :: Nil)
      checkAnswer(
        left.groupBy(orders("id")).pivot(lit(1), Seq(1)).count(),
        Row(1, 1) :: Row(2, 1) :: Row(3, 1) :: Nil)
      // Both copies of the other column are left.
      assertAmbiguousSelfJoin(left.select(explode(array(big("amount")))))
    }
  }

  test("SPARK-63544: report a column that does not exist as before") {
    withOrdersJoinedWithBig { (orders, _, _) =>
      val joined = orders.join(Seq(1, 2).toDF("key"), orders("id") === $"key")
      Seq(
        () => joined.select(orders("id"), $"missing" + 1),
        () => joined.select(sum(orders("id")).over(Window.partitionBy($"missing"))),
        () => joined.select(orders("id"), explode($"missing")),
        () => joined.groupBy(orders("id")).pivot($"missing", Seq(1)).count()
      ).foreach { query =>
        val e = intercept[AnalysisException](query())
        assert(e.getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION", e.getMessage)
      }
    }
  }

  test("SPARK-63544: don't fail if a window function, generator or pivot has a metadata column") {
    withTempPath { dir =>
      Seq((1, 10), (2, 20)).toDF("id", "amount").coalesce(1).write.parquet(dir.getPath)
      val files = spark.read.parquet(dir.getPath)
      val joined = files.join(Seq(1, 2).toDF("key"), files("id") === $"key")
      // A metadata column is not in the output of `files`, so its column position is -1.
      val name = files("_metadata.file_name")
      checkAnswer(
        joined.select(count("*").over(Window.partitionBy(name))),
        Row(2) :: Row(2) :: Nil)
      assert(joined.select(explode(array(name))).distinct().count() == 1)
      assert(joined.groupBy(name).pivot(lit(1), Seq(1)).count().count() == 1)
    }
  }

  test("SPARK-63501: don't fail rollup and cube after a join that is not a self-join") {
    val orders = Seq((1, 10), (2, 20), (3, 5)).toDF("id", "amount")
    val names = Seq((1, "a"), (2, "b"), (3, "a")).toDF("key", "name")
    val joined = orders.join(names, orders("id") === names("key"))
    val expected = Row("a", 15) :: Row("b", 20) :: Row(null, 35) :: Nil
    checkAnswer(joined.rollup(names("name")).agg(sum(orders("amount"))), expected)
    checkAnswer(joined.cube(names("name")).agg(sum(orders("amount"))), expected)
    checkAnswer(joined.rollup("name").agg(sum("amount")), expected)
  }

  test("SPARK-63544: keep the column of the left side if the ambiguity check is disabled") {
    withSQLConf(SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED.key -> "false") {
      withOrdersJoinedWithBig { (_, big, joined) =>
        checkAnswer(
          joined.select(sum(big("amount")).over(Window.partitionBy(lit(1)))),
          Seq.fill(3)(Row(35)))
      }
    }
  }
}
