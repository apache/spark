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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, Generator, Unnest}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.plans.logical.Generate
import org.apache.spark.sql.catalyst.trees.LeafLike
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, IntegerType, StructType}

class GeneratorFunctionSuite extends SharedSparkSession {
  import testImplicits._

  test("stack") {
    val df = spark.range(1)

    // Empty DataFrame suppress the result generation
    checkAnswer(spark.emptyDataFrame.selectExpr("stack(1, 1, 2, 3)"), Nil)

    // Rows & columns
    checkAnswer(df.selectExpr("stack(1, 1, 2, 3)"), Row(1, 2, 3) :: Nil)
    checkAnswer(df.selectExpr("stack(2, 1, 2, 3)"), Row(1, 2) :: Row(3, null) :: Nil)
    checkAnswer(df.selectExpr("stack(3, 1, 2, 3)"), Row(1) :: Row(2) :: Row(3) :: Nil)
    checkAnswer(df.selectExpr("stack(4, 1, 2, 3)"), Row(1) :: Row(2) :: Row(3) :: Row(null) :: Nil)

    // Various column types
    checkAnswer(df.selectExpr("stack(3, 1, 1.1, 'a', 2, 2.2, 'b', 3, 3.3, 'c')"),
      Row(1, 1.1, "a") :: Row(2, 2.2, "b") :: Row(3, 3.3, "c") :: Nil)

    // Null values
    checkAnswer(df.selectExpr("stack(3, 1, 1.1, null, 2, null, 'b', null, 3.3, 'c')"),
      Row(1, 1.1, null) :: Row(2, null, "b") :: Row(null, 3.3, "c") :: Nil)

    // Repeat generation at every input row
    checkAnswer(spark.range(2).selectExpr("stack(2, 1, 2, 3)"),
      Row(1, 2) :: Row(3, null) :: Row(1, 2) :: Row(3, null) :: Nil)

    // The first argument must be a positive constant integer.
    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("stack(1.1, 1, 2, 3)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"stack(1.1, 1, 2, 3)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"1.1\"",
        "inputType" -> "\"DECIMAL(2,1)\"",
        "requiredType" -> "\"INT\""),
      context = ExpectedContext(
        fragment = "stack(1.1, 1, 2, 3)",
        start = 0,
        stop = 18
      )
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("stack(-1, 1, 2, 3)")
      },
      condition = "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE",
      parameters = Map(
        "sqlExpr" -> "\"stack(-1, 1, 2, 3)\"",
        "exprName" -> "`n`",
        "valueRange" -> "(0, 2147483647]",
        "currentValue" -> "-1"),
      context = ExpectedContext(
        fragment = "stack(-1, 1, 2, 3)",
        start = 0,
        stop = 17
      )
    )

    // The data for the same column should have the same type.
    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("stack(2, 1, '2.2')")
      },
      condition = "DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"stack(2, 1, 2.2)\"",
        "columnIndex" -> "0",
        "leftParamIndex" -> "1",
        "leftType" -> "\"INT\"",
        "rightParamIndex" -> "2",
        "rightType" -> "\"STRING\""),
      context = ExpectedContext(
        fragment = "stack(2, 1, '2.2')",
        start = 0,
        stop = 17
      )
    )

    // stack on column data
    val df2 = Seq((2, 1, 2, 3)).toDF("n", "a", "b", "c")
    checkAnswer(df2.selectExpr("stack(2, a, b, c)"), Row(1, 2) :: Row(3, null) :: Nil)

    checkError(
      exception = intercept[AnalysisException] {
        df2.selectExpr("stack(n, a, b, c)")
      },
      condition = "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT",
      parameters = Map(
        "sqlExpr" -> "\"stack(n, a, b, c)\"",
        "inputName" -> "`n`",
        "inputType" -> "\"INT\"",
        "inputExpr" -> "\"n\""),
      context = ExpectedContext(
        fragment = "stack(n, a, b, c)",
        start = 0,
        stop = 16
      )
    )

    val df3 = Seq((2, 1, 2.0)).toDF("n", "a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df3.selectExpr("stack(2, a, b)")
      },
      condition = "DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"stack(2, a, b)\"",
        "columnIndex" -> "0",
        "leftParamIndex" -> "1",
        "leftType" -> "\"INT\"",
        "rightParamIndex" -> "2",
        "rightType" -> "\"DOUBLE\""),
      context = ExpectedContext(
        fragment = "stack(2, a, b)",
        start = 0,
        stop = 13
      )
    )
  }

  test("single explode") {
    val df = Seq((1, Seq(1, 2, 3))).toDF("a", "intList")
    checkAnswer(
      df.select(explode($"intList")),
      Row(1) :: Row(2) :: Row(3) :: Nil)
  }

  test("single explode_outer") {
    val df = Seq((1, Seq(1, 2, 3)), (2, Seq())).toDF("a", "intList")
    checkAnswer(
      df.select(explode_outer($"intList")),
      Row(1) :: Row(2) :: Row(3) :: Row(null) :: Nil)
  }

  test("single posexplode") {
    val df = Seq((1, Seq(1, 2, 3))).toDF("a", "intList")
    checkAnswer(
      df.select(posexplode($"intList")),
      Row(0, 1) :: Row(1, 2) :: Row(2, 3) :: Nil)
  }

  test("single posexplode_outer") {
    val df = Seq((1, Seq(1, 2, 3)), (2, Seq())).toDF("a", "intList")
    checkAnswer(
      df.select(posexplode_outer($"intList")),
      Row(0, 1) :: Row(1, 2) :: Row(2, 3) :: Row(null, null) :: Nil)
  }

  test("explode and other columns") {
    val df = Seq((1, Seq(1, 2, 3))).toDF("a", "intList")

    checkAnswer(
      df.select($"a", explode($"intList")),
      Row(1, 1) ::
      Row(1, 2) ::
      Row(1, 3) :: Nil)

    checkAnswer(
      df.select($"*", explode($"intList")),
      Row(1, Seq(1, 2, 3), 1) ::
      Row(1, Seq(1, 2, 3), 2) ::
      Row(1, Seq(1, 2, 3), 3) :: Nil)
  }

  test("explode_outer and other columns") {
    val df = Seq((1, Seq(1, 2, 3)), (2, Seq())).toDF("a", "intList")

    checkAnswer(
      df.select($"a", explode_outer($"intList")),
      Row(1, 1) ::
        Row(1, 2) ::
        Row(1, 3) ::
        Row(2, null) ::
        Nil)

    checkAnswer(
      df.select($"*", explode_outer($"intList")),
      Row(1, Seq(1, 2, 3), 1) ::
        Row(1, Seq(1, 2, 3), 2) ::
        Row(1, Seq(1, 2, 3), 3) ::
        Row(2, Seq(), null) ::
        Nil)
  }

  test("aliased explode") {
    val df = Seq((1, Seq(1, 2, 3))).toDF("a", "intList")

    checkAnswer(
      df.select(explode($"intList").as("int")).select($"int"),
      Row(1) :: Row(2) :: Row(3) :: Nil)

    checkAnswer(
      df.select(explode($"intList").as("int")).select(sum($"int")),
      Row(6) :: Nil)
  }

  test("aliased explode_outer") {
    val df = Seq((1, Seq(1, 2, 3)), (2, Seq())).toDF("a", "intList")

    checkAnswer(
      df.select(explode_outer($"intList").as("int")).select($"int"),
      Row(1) :: Row(2) :: Row(3) :: Row(null) :: Nil)

    checkAnswer(
      df.select(explode($"intList").as("int")).select(sum($"int")),
      Row(6) :: Nil)
  }

  test("explode on map") {
    val df = Seq((1, Map("a" -> "b"))).toDF("a", "map")

    checkAnswer(
      df.select(explode($"map")),
      Row("a", "b"))
  }

  test("explode_outer on map") {
    val df = Seq((1, Map("a" -> "b")), (2, Map[String, String]()),
      (3, Map("c" -> "d"))).toDF("a", "map")

    checkAnswer(
      df.select(explode_outer($"map")),
      Row("a", "b") :: Row(null, null) :: Row("c", "d") :: Nil)
  }

  test("explode on map with aliases") {
    val df = Seq((1, Map("a" -> "b"))).toDF("a", "map")

    checkAnswer(
      df.select(explode($"map").as("key1" :: "value1" :: Nil)).select("key1", "value1"),
      Row("a", "b"))
  }

  test("explode_outer on map with aliases") {
    val df = Seq((3, None), (1, Some(Map("a" -> "b")))).toDF("a", "map")

    checkAnswer(
      df.select(explode_outer($"map").as("key1" :: "value1" :: Nil)).select("key1", "value1"),
      Row("a", "b") :: Row(null, null) :: Nil)
  }

  test("self join explode") {
    val df = Seq((1, Seq(1, 2, 3))).toDF("a", "intList")
    val exploded = df.select(explode($"intList").as("i"))

    checkAnswer(
      exploded.join(exploded, exploded("i") === exploded("i")).agg(count("*")),
      Row(3) :: Nil)
  }

  test("inline raises exception on array of null type") {
    checkError(
      exception = intercept[AnalysisException] {
        spark.range(2).select(inline(array()))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"inline(array())\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"array()\"",
        "inputType" -> "\"ARRAY<VOID>\"",
        "requiredType" -> "\"ARRAY<STRUCT>\""),
      context = ExpectedContext(
        fragment = "inline",
        callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("inline with empty table") {
    checkAnswer(
      spark.range(0).select(inline(array(struct(lit(10), lit(100))))),
      Nil)
  }

  test("inline on literal") {
    checkAnswer(
      spark.range(2).select(inline(array(struct(lit(10), lit(100)), struct(lit(20), lit(200)),
        struct(lit(30), lit(300))))),
      Row(10, 100) :: Row(20, 200) :: Row(30, 300) ::
        Row(10, 100) :: Row(20, 200) :: Row(30, 300) :: Nil)
  }

  test("inline on column") {
    val df = Seq((1, 2)).toDF("a", "b")

    checkAnswer(
      df.select(inline(array(struct(Symbol("a")), struct(Symbol("a"))))),
      Row(1) :: Row(1) :: Nil)

    checkAnswer(
      df.select(inline(array(struct(Symbol("a"), Symbol("b")), struct(Symbol("a"), Symbol("b"))))),
      Row(1, 2) :: Row(1, 2) :: Nil)

    // Spark think [struct<a:int>, struct<b:int>] is heterogeneous due to name difference.
    checkError(
      exception = intercept[AnalysisException] {
        df.select(inline(array(struct(Symbol("a")), struct(Symbol("b")))))
      },
      condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array(struct(a), struct(b))\"",
        "functionName" -> "`array`",
        "dataType" -> "(\"STRUCT<a: INT NOT NULL>\" or \"STRUCT<b: INT NOT NULL>\")"),
      context = ExpectedContext(
        fragment = "array",
        callSitePattern = getCurrentClassCallSitePattern))

    checkAnswer(
      df.select(inline(array(struct(Symbol("a")), struct(Symbol("b").alias("a"))))),
      Row(1) :: Row(2) :: Nil)

    // Spark think [struct<a:int>, struct<col1:int>] is heterogeneous due to name difference.
    checkError(
      exception = intercept[AnalysisException] {
        df.select(inline(array(struct(Symbol("a")), struct(lit(2)))))
      },
      condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array(struct(a), struct(2))\"",
        "functionName" -> "`array`",
        "dataType" -> "(\"STRUCT<a: INT NOT NULL>\" or \"STRUCT<col1: INT NOT NULL>\")"),
      context = ExpectedContext(
        fragment = "array",
        callSitePattern = getCurrentClassCallSitePattern))

    checkAnswer(
      df.select(inline(array(struct(Symbol("a")), struct(lit(2).alias("a"))))),
      Row(1) :: Row(2) :: Nil)

    checkAnswer(
      df.select(struct(Symbol("a"))).select(inline(array("*"))),
      Row(1) :: Nil)

    checkAnswer(
      df.select(array(struct(Symbol("a")),
        struct(Symbol("b").alias("a")))).selectExpr("inline(*)"),
      Row(1) :: Row(2) :: Nil)
  }

  test("inline_outer") {
    val df = Seq((1, "2"), (3, "4"), (5, "6")).toDF("col1", "col2")
    val df2 = df.select(
      when($"col1" === 1, null).otherwise(array(struct($"col1", $"col2"))).as("col1"))
    checkAnswer(
      df2.select(inline(Symbol("col1"))),
      Row(3, "4") :: Row(5, "6") :: Nil
    )
    checkAnswer(
      df2.select(inline_outer(Symbol("col1"))),
      Row(null, null) :: Row(3, "4") :: Row(5, "6") :: Nil
    )
  }

  test("SPARK-14986: Outer lateral view with empty generate expression") {
    checkAnswer(
      sql("select nil from values 1 lateral view outer explode(array()) n as nil"),
      Row(null) :: Nil
    )
  }

  test("outer explode()") {
    checkAnswer(
      sql("select * from values 1, 2 lateral view outer explode(array()) a as b"),
      Row(1, null) :: Row(2, null) :: Nil)
  }

  test("outer generator()") {
    spark.sessionState.functionRegistry
      .createOrReplaceTempFunction("empty_gen", _ => EmptyGenerator(), "scala_udf")
    checkAnswer(
      sql("select * from values 1, 2 lateral view outer empty_gen() a as b"),
      Row(1, null) :: Row(2, null) :: Nil)
  }

  test("generator in aggregate expression") {
    withTempView("t1") {
      Seq((1, 1), (1, 2), (2, 3)).toDF("c1", "c2").createTempView("t1")
      checkAnswer(
        sql("select explode(array(min(c2), max(c2))) from t1"),
        Row(1) :: Row(3) :: Nil
      )
      checkAnswer(
        sql("select posexplode(array(min(c2), max(c2))) from t1 group by c1"),
        Row(0, 1) :: Row(1, 2) :: Row(0, 3) :: Row(1, 3) :: Nil
      )
      // test generator "stack" which require foldable argument
      checkAnswer(
        sql("select stack(2, min(c1), max(c1), min(c2), max(c2)) from t1"),
        Row(1, 2) :: Row(1, 3) :: Nil
      )

      checkError(
        exception = intercept[AnalysisException] {
          sql("select 1 + explode(array(min(c2), max(c2))) from t1 group by c1")
        },
        condition = "UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS",
        parameters = Map(
          "expression" -> "\"(1 + explode(array(min(c2), max(c2))))\""))


      checkError(
        exception = intercept[AnalysisException] {
          sql(
            """select
              |  explode(array(min(c2), max(c2))),
              |  posexplode(array(min(c2), max(c2)))
              |from t1 group by c1""".stripMargin)
        },
        condition = "UNSUPPORTED_GENERATOR.MULTI_GENERATOR",
        parameters = Map(
          "num" -> "2",
          "generators" -> ("\"explode(array(min(c2), max(c2)))\", " +
            "\"posexplode(array(min(c2), max(c2)))\"")))
    }
  }

  test("SPARK-30998: Unsupported nested inner generators") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT array(array(1, 2), array(3)) v").select(explode(explode($"v"))).collect()
      },
      condition = "UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS",
      parameters = Map("expression" -> "\"explode(explode(v))\""))
  }

  test("SPARK-30997: generators in aggregate expressions for dataframe") {
    val df = Seq(1, 2, 3).toDF("v")
    checkAnswer(df.select(explode(array(min($"v"), max($"v")))), Row(1) :: Row(3) :: Nil)
  }

  test("SPARK-38528: generator in stream of aggregate expressions") {
    val df = Seq(1, 2, 3).toDF("v")
    checkAnswer(
      df.select(LazyList(explode(array(min($"v"), max($"v"))), sum($"v")): _*),
      Row(1, 6) :: Row(3, 6) :: Nil)
  }

  test("SPARK-37947: lateral view <func>_outer()") {
    checkAnswer(
      sql("select * from values 1, 2 lateral view explode_outer(array()) a as b"),
      Row(1, null) :: Row(2, null) :: Nil)

    checkAnswer(
      sql("select * from values 1, 2 lateral view outer explode_outer(array()) a as b"),
      Row(1, null) :: Row(2, null) :: Nil)

    withTempView("t1") {
      sql(
        """select * from values
          |array(struct(0, 1), struct(3, 4)),
          |array(struct(6, 7)),
          |array(),
          |null
          |as tbl(arr)
         """.stripMargin).createOrReplaceTempView("t1")
      checkAnswer(
        sql("select f1, f2 from t1 lateral view inline_outer(arr) as f1, f2"),
        Row(0, 1) :: Row(3, 4) :: Row(6, 7) :: Row(null, null) :: Row(null, null) :: Nil)
    }
  }

  def testNullStruct(): Unit = {
    val df = sql(
      """select * from values
        |(
        |  1,
        |  array(
        |    named_struct('c1', 0, 'c2', 1),
        |    null,
        |    named_struct('c1', 2, 'c2', 3),
        |    null
        |  )
        |)
        |as tbl(a, b)
         """.stripMargin)

    checkAnswer(
      df.select(inline(Symbol("b"))),
      Row(0, 1) :: Row(null, null) :: Row(2, 3) :: Row(null, null) :: Nil)

    checkAnswer(
      df.select(Symbol("a"), inline(Symbol("b"))),
      Row(1, 0, 1) :: Row(1, null, null) :: Row(1, 2, 3) :: Row(1, null, null) :: Nil)
  }

  test("SPARK-39061: inline should handle null struct") {
    testNullStruct()
  }

  test("SPARK-39496: inline eval path should handle null struct") {
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      testNullStruct()
    }
  }

  test("SPARK-40963: generator output has correct nullability") {
    // This test does not check nullability directly. Before SPARK-40963,
    // the below query got wrong results due to incorrect nullability.
    val df = sql(
      """select c1, explode(c4) as c5 from (
        |  select c1, array(c3) as c4 from (
        |    select c1, explode_outer(c2) as c3
        |    from values
        |    (1, array(1, 2)),
        |    (2, array(2, 3)),
        |    (3, null)
        |    as data(c1, c2)
        |  )
        |)
        |""".stripMargin)
    checkAnswer(df,
      Row(1, 1) :: Row(1, 2) :: Row(2, 2) :: Row(2, 3) :: Row(3, null) :: Nil)
  }

  test("SPARK-62095: generator output from a column made nullable by an outer join") {
    val left = Seq(1, 2).toDF("a")
    val right = Seq(2).toDF("b")
    val joined = left.join(right, left("a") === right("b"), "left_outer")
    // `right("b")` is resolved as non-nullable, and becomes nullable after resolution
    checkAnswer(
      joined.select(left("a"), explode(array(right("b")))),
      Row(1, null) :: Row(2, 2) :: Nil)
    checkAnswer(
      joined.select(left("a"), explode(array(struct(right("b").as("x")))).as("e"))
        .select($"a", $"e.x"),
      Row(1, null) :: Row(2, 2) :: Nil)
  }

  test("SPARK-45171: Handle evaluated nondeterministic expression") {
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      val df = sql("select explode(array(rand(0)))")
      checkAnswer(df, Row(0.7604953758285915d))
    }
  }

  test("SPARK-47241: two generator functions in SELECT") {
    def testTwoGenerators(needImplicitCast: Boolean): Unit = {
      val df = sql(
        s"""
          |SELECT
          |explode(array('a', 'b')) as c1,
          |explode(array(0L, ${if (needImplicitCast) "0L + 1" else "1L"})) as c2
          |""".stripMargin)
      checkAnswer(df, Seq(Row("a", 0L), Row("a", 1L), Row("b", 0L), Row("b", 1L)))
    }
    testTwoGenerators(needImplicitCast = true)
    testTwoGenerators(needImplicitCast = false)
  }

  test("SPARK-47241: generator function after wildcard in SELECT") {
    val df = sql(
      s"""
         |SELECT *, explode(array('a', 'b')) as c1
         |FROM
         |(
         |  SELECT id FROM range(1) GROUP BY 1
         |)
         |""".stripMargin)
    checkAnswer(df, Seq(Row(0, "a"), Row(0, "b")))
  }

  test("generator with alias in multiple projects") {
    val df = sql("SELECT explode(array(5, 6, 7, 8, 9)) AS a")
    val alias = ($"a" + 1).as("a")
    checkAnswer(
      df.select(alias).select(alias).select(alias),
      Seq(Row(8), Row(9), Row(10), Row(11), Row(12))
    )
  }

  test("generator in self-join with aliased columns") {
    val df1 = sql("SELECT explode(array(1, 2, 3)) AS col")
    val df2 = df1.select($"col".as("col2"))
    checkAnswer(
      df1.join(df2, df1("col") === df2("col2")),
      Seq(Row(1, 1), Row(2, 2), Row(3, 3))
    )
  }

  test("generator in self-union") {
    val df1 = sql("SELECT explode(array(1, 2, 3)) AS col")
    checkAnswer(
      df1.union(df1),
      Seq(Row(1), Row(2), Row(3), Row(1), Row(2), Row(3))
    )
  }

  test("explode with nested aliases using DataFrame API") {
    checkAnswer(
      spark.range(1).select(explode(array(lit(1), lit(2), lit(3))).as("first").as("second")),
      Seq(Row(1), Row(2), Row(3))
    )
  }

  test("posexplode with multi-alias using DataFrame API") {
    checkAnswer(
      spark.range(1).select(posexplode(array(lit(10), lit(20))).as(Seq("idx", "val"))),
      Seq(Row(0, 10), Row(1, 20))
    )
  }

  test("posexplode with chained aliases using DataFrame API should fail") {
    val exception = intercept[AnalysisException] {
      spark
        .range(1)
        .select(
          posexplode(array(lit(1), lit(2), lit(3)))
            .as("lolkek")
            .as(Seq("pos", "val"))
            .as(Seq("pos", "val", "kek"))
            .as(Seq("pos2", "val2"))
            .as("lolkek")
        )
        .collect()
    }
    assert(exception.getCondition == "UDTF_ALIAS_NUMBER_MISMATCH")
  }

  test("posexplode with chained aliases ending with valid multi-alias using DataFrame API") {
    checkAnswer(
      spark
        .range(1)
        .select(
          posexplode(array(lit(1), lit(2), lit(3)))
            .as("lolkek")
            .as(Seq("pos", "val"))
            .as(Seq("pos", "val", "kek"))
            .as(Seq("pos2", "val2"))
        ),
      Seq(Row(0, 1), Row(1, 2), Row(2, 3))
    )
  }

  test("explode with chained aliases and LCA reference using DataFrame API should fail") {
    val exception = intercept[AnalysisException] {
      spark
        .range(1)
        .select(
          explode(array(lit(1), lit(2), lit(3)))
            .as("first")
            .as("second"),
          $"first"
        )
        .collect()
    }
    assert(exception.getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION")
  }

  test("explode with chained aliases and final alias reference using DataFrame API") {
    checkAnswer(
      spark
        .range(1)
        .select(
          explode(array(lit(1), lit(2), lit(3)))
            .as("first")
            .as("second"),
          $"second"
        ),
      Seq(Row(1, 1), Row(2, 2), Row(3, 3))
    )
  }

  test("explode_outer with chained aliases using DataFrame API") {
    checkAnswer(
      spark
        .range(1)
        .select(
          explode_outer(array(lit(1), lit(2), lit(3)))
            .as("first")
            .as("second")
        ),
      Seq(Row(1), Row(2), Row(3))
    )
  }

  test("explode_outer with chained aliases and final alias reference using DataFrame API") {
    checkAnswer(
      spark
        .range(1)
        .select(
          explode_outer(array(lit(1), lit(2), lit(3)))
            .as("first")
            .as("second"),
          $"second"
        ),
      Seq(Row(1, 1), Row(2, 2), Row(3, 3))
    )
  }

  test("posexplode_outer with chained aliases using DataFrame API should fail") {
    val exception = intercept[AnalysisException] {
      spark
        .range(1)
        .select(
          posexplode_outer(array(lit(1), lit(2), lit(3)))
            .as("lolkek")
            .as(Seq("pos", "val"))
            .as(Seq("pos", "val", "kek"))
            .as(Seq("pos2", "val2"))
            .as("lolkek")
        )
        .collect()
    }
    assert(exception.getCondition == "UDTF_ALIAS_NUMBER_MISMATCH")
  }

  test("posexplode_outer with chained aliases ending with valid multi-alias using DataFrame API") {
    checkAnswer(
      spark
        .range(1)
        .select(
          posexplode_outer(array(lit(1), lit(2), lit(3)))
            .as("lolkek")
            .as(Seq("pos", "val"))
            .as(Seq("pos", "val", "kek"))
            .as(Seq("pos2", "val2"))
        ),
      Seq(Row(0, 1), Row(1, 2), Row(2, 3))
    )
  }

  test("posexplode_outer with multi-alias using DataFrame API") {
    checkAnswer(
      spark
        .range(1)
        .select(
          posexplode_outer(array(lit(10), lit(20)))
            .as(Seq("idx", "val"))
        ),
      Seq(Row(0, 10), Row(1, 20))
    )
  }

  test("posexplode_outer with chained multi-alias and final reference using DataFrame API") {
    checkAnswer(
      spark
        .range(1)
        .select(
          posexplode_outer(array(lit(10), lit(20)))
            .as(Seq("pos1", "val1"))
            .as(Seq("pos2", "val2")),
          $"pos2",
          $"val2"
        ),
      Seq(Row(0, 10, 0, 10), Row(1, 20, 1, 20))
    )
  }

  test("SPARK-48091: explode with transform should preserve struct field aliases") {
    val df = spark.createDataFrame(Seq((1, Array(1, 2, 3), Array(4, 5, 6))))
      .toDF("id", "my_array", "my_array2")

    // Without explode - aliases should work (baseline)
    val good = df.select(
      transform(col("my_array2"), x => struct(x.as("data"))).as("my_struct")
    )
    assert(good.schema("my_struct").dataType.asInstanceOf[ArrayType]
      .elementType.asInstanceOf[StructType].fieldNames.toSeq === Seq("data"))

    // With explode in same select - aliases should still be preserved
    val result = df.select(
      explode(col("my_array")).as("exploded"),
      transform(col("my_array2"), x => struct(x.as("data"))).as("my_struct")
    )
    assert(result.schema("my_struct").dataType.asInstanceOf[ArrayType]
      .elementType.asInstanceOf[StructType].fieldNames.toSeq === Seq("data"))

    // Multiple aliases inside struct
    val result2 = df.select(
      explode(col("my_array")).as("exploded"),
      transform(col("my_array2"),
        x => struct(x.as("value"), col("id").as("key"))
      ).as("my_struct")
    )
    val fields2 = result2.schema("my_struct").dataType.asInstanceOf[ArrayType]
      .elementType.asInstanceOf[StructType].fieldNames.toSeq
    assert(fields2 === Seq("value", "key"))
  }

  test("SPARK-56426: LATERAL VIEW column alias with dot in name should resolve correctly") {
    // Single-alias: explode with a dotted alias
    checkAnswer(
      sql(
        """
          |SELECT id, `skill.inst`
          |FROM VALUES (1, array('a', 'b')) AS t(id, skills)
          |LATERAL VIEW explode(skills) skills_table AS `skill.inst`
        """.stripMargin),
      Row(1, "a") :: Row(1, "b") :: Nil)

    // Multi-alias: inline with multiple dotted aliases
    checkAnswer(
      sql(
        """
          |SELECT `a.b`, `c.d`
          |FROM (SELECT 1) t
          |LATERAL VIEW inline(array(named_struct('f1', 10, 'f2', 'hello'))) gen AS `a.b`, `c.d`
        """.stripMargin),
      Row(10, "hello") :: Nil)
  }

  test("SPARK-62411: nested fields are pruned through UNNEST as through explode") {
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      withTempView("docs") {
        spark.range(3)
          .selectExpr("id",
            "named_struct('ts', concat('t', id), 'extra', 'x', 'items', sequence(0, id)) AS doc")
          .createOrReplaceTempView("docs")
        val expected = Seq(
          Row(0L, "t0", 0L), Row(1L, "t1", 0L), Row(1L, "t1", 1L),
          Row(2L, "t2", 0L), Row(2L, "t2", 1L), Row(2L, "t2", 2L))
        Seq(
          "SELECT id, doc.ts, item FROM docs, LATERAL UNNEST(doc.items) AS u(item)",
          "SELECT id, doc.ts, item FROM docs LATERAL VIEW explode(doc.items) e AS item"
        ).foreach { query =>
          val df = sql(query)
          checkAnswer(df, expected)
          // Only `doc.ts` is needed above the Generate, so `doc` is not copied into its rows.
          val generates = df.queryExecution.optimizedPlan.collect { case g: Generate => g }
          assert(generates.size == 1, query)
          assert(generates.head.requiredChildOutput.forall(!_.dataType.isInstanceOf[StructType]),
            s"$query: ${generates.head.requiredChildOutput}")
        }
      }
    }
  }

  test("SPARK-62411: nested field aliasing keeps the unrequired child output of Generate") {
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      withTempView("docs") {
        spark.range(2)
          .selectExpr(
            "named_struct('a', id, 'b', id + 10, 'c', 'x', 'items', sequence(0, id)) AS doc",
            "array(100L) AS arr")
          .createOrReplaceTempView("docs")
        // `arr` is only read by the generator, and its position shifts when `doc` is aliased.
        checkAnswer(
          sql("SELECT doc.a, doc.b, x, y FROM docs, LATERAL UNNEST(doc.items, arr) AS u(x, y)"),
          Row(0L, 10L, 0L, 100L) :: Row(1L, 11L, 0L, 100L) :: Row(1L, 11L, 1L, null) :: Nil)
        checkAnswer(
          sql("SELECT doc.a, doc.b, x FROM docs " +
            "LATERAL VIEW explode(concat(doc.items, arr)) e AS x"),
          Row(0L, 10L, 0L) :: Row(0L, 10L, 100L) ::
            Row(1L, 11L, 0L) :: Row(1L, 11L, 1L) :: Row(1L, 11L, 100L) :: Nil)
      }
    }
  }

  test("SPARK-62411: UNNEST does not run a failing extraction on rows it drops") {
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true") {
      withTempView("docs") {
        // `doc.a[1]` is out of bounds on the rows whose `items` is empty or null.
        spark.range(3)
          .selectExpr("named_struct(" +
            "'a', IF(id = 2, array(named_struct('x', 1, 'y', 2), named_struct('x', 3, 'y', 4)), " +
            "array(named_struct('x', 1, 'y', 2))), " +
            "'b', 'z', " +
            "'items', CASE id WHEN 0 THEN array() WHEN 1 THEN NULL ELSE array(7) END) AS doc")
          .createOrReplaceTempView("docs")
        checkAnswer(
          sql("SELECT doc.a[1].x, item FROM docs, LATERAL UNNEST(doc.items) AS u(item)"),
          Row(3, 7) :: Nil)
      }
    }
  }

  test("SPARK-62411: UNNEST prunes a struct read through element_at or an index of a column") {
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true") {
      withTempView("docs") {
        // Both reads are out of bounds only on the rows whose `items` is empty or null.
        spark.range(3)
          .selectExpr("CAST(id AS INT) AS i", "named_struct(" +
            "'a', IF(id = 2, array(named_struct('x', 1, 'y', 2), named_struct('x', 3, 'y', 4)), " +
            "array(named_struct('x', 1, 'y', 2))), " +
            "'b', 'z', " +
            "'items', CASE id WHEN 0 THEN array() WHEN 1 THEN NULL ELSE array(7) END) AS doc")
          .createOrReplaceTempView("docs")
        Seq("doc.a[i - 1].x", "element_at(doc.a, 2).x").foreach { read =>
          val df = sql(s"SELECT $read, item FROM docs, LATERAL UNNEST(doc.items) AS u(item)")
          checkAnswer(df, Row(3, 7) :: Nil)
          // Only `doc.a` is extracted below the UNNEST; the read stays above it.
          val generate = df.queryExecution.optimizedPlan.collectFirst { case g: Generate => g }.get
          assert(!generate.child.output.exists(_.name == "doc"), s"$read: $generate")
        }
      }
    }
  }

  test("SPARK-62411: UNNEST does not run a failing extraction below a join") {
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      withTempView("a", "b") {
        // `doc.a[1]` is out of bounds on the row of `a` that the join drops.
        spark.range(1, 3)
          .selectExpr("id AS k", "named_struct('ts', concat('t', id), 'a', IF(id = 1, " +
            "array(named_struct('items', array(0), 'z', 0), " +
            "named_struct('items', array(7, 8), 'z', 0)), " +
            "array(named_struct('items', array(0), 'z', 0)))) AS doc")
          .createOrReplaceTempView("a")
        spark.range(1, 2).selectExpr("id AS k").createOrReplaceTempView("b")
        val from = "FROM a JOIN b ON a.k = b.k, LATERAL UNNEST(a.doc.a[1].items) AS u(item)"
        checkAnswer(sql(s"SELECT a.k, a.doc.ts, item $from"),
          Row(1L, "t1", 7) :: Row(1L, "t1", 8) :: Nil)
        checkAnswer(sql(s"SELECT a.k, item $from"), Row(1L, 7) :: Row(1L, 8) :: Nil)
      }
    }
  }

  test("SPARK-62411: UNNEST does not run a failing extraction of the plan below it") {
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      withTempView("a", "b") {
        // `doc.a[1]` is out of bounds on the row of `a` with no match in `b`.
        spark.range(1, 3)
          .selectExpr("id AS k", "named_struct('ts', concat('t', id), 'extra', 'x', " +
            "'a', IF(id = 1, array(named_struct('x', 0), named_struct('x', 5)), " +
            "array(named_struct('x', 0))), 'items', array(id * 10, id * 10 + 1)) AS doc")
          .createOrReplaceTempView("a")
        spark.range(1, 2).selectExpr("id AS k", "id AS x").createOrReplaceTempView("b")
        // The failure needs an UNNEST above a sort-merge join, which evaluates its inputs eagerly.
        def unnestOverJoin(df: DataFrame): Generate = {
          assert(df.queryExecution.sparkPlan.exists(_.isInstanceOf[SortMergeJoinExec]),
            df.queryExecution.sparkPlan)
          df.queryExecution.optimizedPlan
            .collectFirst { case g: Generate if g.generator.isInstanceOf[Unnest] => g }
            .getOrElse(fail(s"No UNNEST in ${df.queryExecution.optimizedPlan}"))
        }
        val matched = Row(1L, "t1", 10L) :: Row(1L, "t1", 11L) :: Nil
        Seq(
          "SELECT a.k, a.doc.ts, item FROM a JOIN b ON a.k = b.k AND a.doc.a[1].x > b.x, " +
            "LATERAL UNNEST(a.doc.items) AS u(item)" -> matched,
          "SELECT a.k, a.doc.ts, item FROM a LEFT JOIN b ON a.k = b.k AND a.doc.a[1].x > 0, " +
            "LATERAL UNNEST(a.doc.items) AS u(item)" ->
            (matched ++ (Row(2L, "t2", 20L) :: Row(2L, "t2", 21L) :: Nil)),
          "SELECT t.k, t.d.ts, item FROM (SELECT a.k, a.doc AS d FROM a JOIN b " +
            "ON a.k = b.k AND a.doc.a[1].x > b.x) t, LATERAL UNNEST(t.d.items) AS u(item)" ->
            matched,
          "SELECT t.v, item FROM (SELECT a.doc, a.doc.a[1].x AS v FROM a JOIN b ON a.k = b.k) t, " +
            "LATERAL UNNEST(t.doc.items) AS u(item)" -> (Row(5, 10L) :: Row(5, 11L) :: Nil),
          // The read and the struct are linked by an alias defined below the read.
          "SELECT t.v, item FROM (SELECT s.doc, s.d.a[1].x AS v FROM (SELECT a.doc, a.doc AS d " +
            "FROM a JOIN b ON a.k = b.k) s) t, LATERAL UNNEST(t.doc.items) AS u(item)" ->
            (Row(5, 10L) :: Row(5, 11L) :: Nil),
          "SELECT t.v, item FROM (SELECT s.d, s.doc.a[1].x AS v FROM (SELECT a.doc, a.doc AS d " +
            "FROM a JOIN b ON a.k = b.k) s) t, LATERAL UNNEST(t.d.items) AS u(item)" ->
            (Row(5, 10L) :: Row(5, 11L) :: Nil),
          "SELECT t.k, t.doc.ts, item FROM (SELECT k, doc FROM a WHERE k = 1 UNION ALL " +
            "SELECT a.k, a.doc FROM a JOIN b ON a.k = b.k AND a.doc.a[1].x > b.x) t, " +
            "LATERAL UNNEST(t.doc.items) AS u(item)" -> (matched ++ matched)
        ).foreach { case (query, expected) =>
          val df = sql(query)
          unnestOverJoin(df)
          checkAnswer(df, expected)
        }
        // A struct that the plan below reads only through field reads is still pruned.
        val pruned = sql("SELECT a.k, a.doc.ts, item FROM a JOIN b ON a.k = b.k, " +
          "LATERAL UNNEST(a.doc.items) AS u(item)")
        val generate = unnestOverJoin(pruned)
        checkAnswer(pruned, matched)
        assert(generate.requiredChildOutput.forall(!_.dataType.isInstanceOf[StructType]),
          generate.requiredChildOutput)
      }
    }
  }

  test("SPARK-62411: UNNEST does not run a failing index that defines a column below it") {
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      withTempView("a", "b") {
        // `doc.a[1]` is out of bounds on the row of `a` that the join drops.
        spark.range(1, 3)
          .selectExpr("id AS k", "named_struct('ts', concat('t', id), 'a', IF(id = 1, " +
            "array(named_struct('items', array(0), 'z', 0), " +
            "named_struct('items', array(7, 8), 'z', 5)), " +
            "array(named_struct('items', array(0), 'z', 0))), 'more', array(id * 10)) AS doc")
          .createOrReplaceTempView("a")
        spark.range(1, 2).selectExpr("id AS k").createOrReplaceTempView("b")
        // The failure needs an UNNEST above a sort-merge join, which evaluates its inputs eagerly.
        def unnestInput(df: DataFrame): Seq[Attribute] = {
          assert(df.queryExecution.sparkPlan.exists(_.isInstanceOf[SortMergeJoinExec]),
            df.queryExecution.sparkPlan)
          df.queryExecution.optimizedPlan
            .collectFirst { case g: Generate if g.generator.isInstanceOf[Unnest] => g.child }
            .getOrElse(fail(s"No UNNEST in ${df.queryExecution.optimizedPlan}"))
            .output
        }
        val join = "FROM a JOIN b ON a.k = b.k"
        Seq(
          s"SELECT t.k, item FROM (SELECT a.k, a.doc.a[1] AS f $join) t, " +
            "LATERAL UNNEST(t.f.items) AS u(item)" -> (Row(1L, 7) :: Row(1L, 8) :: Nil),
          s"SELECT t.f.z, item FROM (SELECT a.doc.more AS m, a.doc.a[1] AS f $join) t, " +
            "LATERAL UNNEST(t.m) AS u(item)" -> (Row(5, 10L) :: Nil),
          // The index is in a subquery, which later rules turn into a join below the UNNEST.
          s"SELECT o.k, item FROM b AS o, LATERAL (SELECT a.doc.a[1] AS f $join) s, " +
            "LATERAL UNNEST(s.f.items) AS u(item)" -> (Row(1L, 7) :: Row(1L, 8) :: Nil),
          s"SELECT o.k, item FROM b AS o, LATERAL (SELECT a.doc.a[1] AS f $join " +
            "WHERE a.k = o.k) s, LATERAL UNNEST(s.f.items) AS u(item)" ->
            (Row(1L, 7) :: Row(1L, 8) :: Nil),
          s"SELECT t.k, item FROM (SELECT o.k, (SELECT a.doc.a[1] $join WHERE a.k = o.k) AS f " +
            "FROM b AS o) t, LATERAL UNNEST(t.f.items) AS u(item)" ->
            (Row(1L, 7) :: Row(1L, 8) :: Nil),
          // element_at and field reads below the UNNEST still let it prune.
          s"SELECT t.k, item FROM (SELECT a.k, element_at(a.doc.a, 2) AS f $join) t, " +
            "LATERAL UNNEST(t.f.items) AS u(item)" -> (Row(1L, 7) :: Row(1L, 8) :: Nil),
          "SELECT t.k, item FROM (SELECT s.k, s.f AS h FROM (SELECT a.k, " +
            s"element_at(a.doc.a, 2) AS f $join) s) t, LATERAL UNNEST(t.h.items) AS u(item)" ->
            (Row(1L, 7) :: Row(1L, 8) :: Nil),
          s"SELECT a.k, item $join AND a.doc.ts = 't1', LATERAL UNNEST(a.doc.more) AS u(item)" ->
            (Row(1L, 10L) :: Nil)
        ).zip(Seq.fill(5)(false) ++ Seq.fill(3)(true)).foreach { case ((query, expected), pruned) =>
          val df = sql(query)
          val input = unnestInput(df)
          checkAnswer(df, expected)
          assert(input.forall(!_.dataType.isInstanceOf[StructType]) == pruned, s"$query: $input")
        }
      }
    }
  }

  test("SPARK-62411: UNNEST does not run a failing expression that defines a struct below it") {
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      withTempView("a", "b") {
        // `element_at(doc.a, 2)` is out of bounds on the row of `a` that the join or filter drops.
        spark.range(1, 3)
          .selectExpr("id AS k", "named_struct('a', IF(id = 1, " +
            "array(named_struct('s', named_struct('items', array(0), 'z', 0)), " +
            "named_struct('s', named_struct('items', array(7, 8), 'z', 5))), " +
            "array(named_struct('s', named_struct('items', array(0), 'z', 0)))), " +
            "'more', array(id * 10)) AS doc")
          .createOrReplaceTempView("a")
        spark.range(1, 2).selectExpr("id AS k").createOrReplaceTempView("b")
        val join = "FROM a JOIN b ON a.k = b.k"
        val window = "FROM (SELECT doc, sum(k) OVER (ORDER BY k) AS s FROM a) w WHERE w.s = 1"
        Seq(
          // Later rules merge the definition of `f` into a read of two field levels.
          s"SELECT t.k, item FROM (SELECT a.k, element_at(a.doc.a, 2) AS f $join) t, " +
            "LATERAL UNNEST(t.f.s.items) AS u(item)" -> (Row(1L, 7) :: Row(1L, 8) :: Nil),
          s"SELECT t.k, item FROM (SELECT a.k, element_at(a.doc.a, 2).s AS f $join) t, " +
            "LATERAL UNNEST(t.f.items) AS u(item)" -> (Row(1L, 7) :: Row(1L, 8) :: Nil),
          s"SELECT t.f.s.z, item FROM (SELECT a.doc.more AS m, element_at(a.doc.a, 2) AS f " +
            s"$join) t, LATERAL UNNEST(t.m) AS u(item)" -> (Row(5, 10L) :: Nil),
          s"SELECT item FROM (SELECT element_at(w.doc.a, 2) AS f $window) t, " +
            "LATERAL UNNEST(t.f.s.items) AS u(item)" -> (Row(7) :: Row(8) :: Nil),
          // The field read over the struct sits in a separate Project.
          "SELECT t.k, item FROM (SELECT s.k, s.f.s AS h FROM (SELECT a.k, " +
            s"element_at(a.doc.a, 2) AS f $join) s) t, LATERAL UNNEST(t.h.items) AS u(item)" ->
            (Row(1L, 7) :: Row(1L, 8) :: Nil),
          "SELECT t.m, v, item FROM (SELECT x.g.s AS f, x.more AS m FROM (SELECT a.doc.more " +
            s"AS more, element_at(a.doc.a, 2) AS g $join) x) t, " +
            "LATERAL (SELECT t.f.z AS v, item FROM UNNEST(t.m) AS u(item))" ->
            (Row(Seq(10L), 5, 10L) :: Nil),
          // The struct is defined in a subquery that later rules turn into a join.
          s"SELECT o.k, item FROM b AS o, LATERAL (SELECT element_at(a.doc.a, 2) AS f $join) s, " +
            "LATERAL UNNEST(s.f.s.items) AS u(item)" -> (Row(1L, 7) :: Row(1L, 8) :: Nil),
          // Two field reads over element_at in or after the UNNEST keep `doc` whole.
          s"SELECT element_at(a.doc.a, 2).s.z, item $join, LATERAL UNNEST(a.doc.more) AS u(item)" ->
            (Row(5, 10L) :: Nil),
          s"SELECT a.k, item $join, LATERAL UNNEST(element_at(a.doc.a, 2).s.items) AS u(item)" ->
            (Row(1L, 7) :: Row(1L, 8) :: Nil),
          // With no operator below that drops rows, the UNNEST still prunes.
          "SELECT t.k, item FROM (SELECT k, element_at(doc.a, 1) AS f FROM a) t, " +
            "LATERAL UNNEST(t.f.s.items) AS u(item)" -> (Row(1L, 0) :: Row(2L, 0) :: Nil)
        ).zip(Seq.fill(9)(false) :+ true).foreach { case ((query, expected), pruned) =>
          val df = sql(query)
          val input = df.queryExecution.optimizedPlan
            .collectFirst { case g: Generate if g.generator.isInstanceOf[Unnest] => g.child }
            .getOrElse(fail(s"No UNNEST in ${df.queryExecution.optimizedPlan}"))
            .output
          checkAnswer(df, expected)
          assert(input.forall(!_.dataType.isInstanceOf[StructType]) == pruned, s"$query: $input")
        }
      }
    }
  }

  test("SPARK-62411: UNNEST runs a nondeterministic extraction once per generated row") {
    val evaluations = spark.sparkContext.longAccumulator("evaluations")
    spark.udf.register("counted", udf { (i: Int) => evaluations.add(1); i }.asNondeterministic())
    withUserDefinedFunction("counted" -> true) {
      withSQLConf(
          SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
          SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
        withTempView("docs") {
          // Three input rows, two of which UNNEST drops, and four generated rows.
          spark.range(3)
            .selectExpr("named_struct('a', array(named_struct('x', id, 'y', 0L)), 'b', 'z', " +
              "'items', CASE id WHEN 0 THEN array() WHEN 1 THEN NULL ELSE array(7, 8, 9, 10) " +
              "END) AS doc")
            .createOrReplaceTempView("docs")
          val rows = sql("SELECT doc.a[counted(0)].x, item FROM docs, " +
            "LATERAL UNNEST(doc.items) AS u(item)").collect()
          assert(rows.map(r => (r.getLong(0), r.getInt(1))).sorted.toSeq ==
            Seq((2L, 7), (2L, 8), (2L, 9), (2L, 10)))
          assert(evaluations.value == 4)
        }
      }
    }
  }

  test("SPARK-62411: UNNEST does not prune the fields read from its output") {
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      withTempView("docs") {
        spark.range(2)
          .selectExpr("named_struct('ts', concat('t', id), 'extra', 'x', " +
            "'items', array(named_struct('x', id, 'y', 10L))) AS doc")
          .createOrReplaceTempView("docs")
        val df = sql("SELECT doc.ts, item.x FROM docs, LATERAL UNNEST(doc.items) AS u(item)")
        checkAnswer(df, Row("t0", 0L) :: Row("t1", 1L) :: Nil)
        val generate = df.queryExecution.optimizedPlan.collectFirst { case g: Generate => g }.get
        // `doc` is pruned, while UNNEST still yields whole elements for `item.x` to read.
        assert(generate.requiredChildOutput.forall(!_.dataType.isInstanceOf[StructType]),
          generate.requiredChildOutput)
        assert(generate.generatorOutput.head.dataType.asInstanceOf[StructType].fieldNames.toSeq ==
          Seq("x", "y"), generate.generatorOutput)
      }
    }
  }

  test("SPARK-62411: UNNEST checks the accessors beneath map_values") {
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true") {
      withTempView("docs") {
        // `doc.ms[1]` is out of bounds on the rows whose `items` is empty or null.
        spark.range(3)
          .selectExpr("named_struct(" +
            "'m', map('k', named_struct('x', id, 'y', 0L)), " +
            "'ms', IF(id = 2, array(map('k', named_struct('x', 1L, 'y', 0L)), " +
            "map('k', named_struct('x', 3L, 'y', 0L))), " +
            "array(map('k', named_struct('x', 1L, 'y', 0L)))), " +
            "'items', CASE id WHEN 0 THEN array() WHEN 1 THEN NULL ELSE array(7) END) AS doc")
          .createOrReplaceTempView("docs")
        def prunesDoc(df: DataFrame): Boolean = df.queryExecution.optimizedPlan
          .collectFirst { case g: Generate => g }.get
          .requiredChildOutput.forall(!_.dataType.isInstanceOf[StructType])
        val safe = sql("SELECT map_values(doc.m).x, item FROM docs, " +
          "LATERAL UNNEST(doc.items) AS u(item)")
        checkAnswer(safe, Row(Seq(2L), 7) :: Nil)
        assert(prunesDoc(safe))
        val unsafe = sql("SELECT map_values(doc.ms[1]).x, item FROM docs, " +
          "LATERAL UNNEST(doc.items) AS u(item)")
        checkAnswer(unsafe, Row(Seq(3L), 7) :: Nil)
        assert(!prunesDoc(unsafe))
      }
    }
  }

  test("SPARK-62411: UNNEST checks the accessors beneath map_keys") {
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true") {
      withTempView("docs") {
        // `doc.mks[1]` is out of bounds on the rows whose `items` is empty or null.
        spark.range(3)
          .selectExpr("named_struct(" +
            "'mk', map(named_struct('x', id, 'y', 0L), 'v'), " +
            "'mks', IF(id = 2, array(map(named_struct('x', 1L, 'y', 0L), 'v'), " +
            "map(named_struct('x', 3L, 'y', 0L), 'v')), " +
            "array(map(named_struct('x', 1L, 'y', 0L), 'v'))), " +
            "'items', CASE id WHEN 0 THEN array() WHEN 1 THEN NULL ELSE array(7) END) AS doc")
          .createOrReplaceTempView("docs")
        def prunesDoc(df: DataFrame): Boolean = df.queryExecution.optimizedPlan
          .collectFirst { case g: Generate => g }.get
          .requiredChildOutput.forall(!_.dataType.isInstanceOf[StructType])
        val safe = sql("SELECT map_keys(doc.mk).x, item FROM docs, " +
          "LATERAL UNNEST(doc.items) AS u(item)")
        checkAnswer(safe, Row(Seq(2L), 7) :: Nil)
        assert(prunesDoc(safe))
        val unsafe = sql("SELECT map_keys(doc.mks[1]).x, item FROM docs, " +
          "LATERAL UNNEST(doc.items) AS u(item)")
        checkAnswer(unsafe, Row(Seq(3L), 7) :: Nil)
        assert(!prunesDoc(unsafe))
      }
    }
  }
}

case class EmptyGenerator() extends Generator with LeafLike[Expression] {
  override def elementSchema: StructType = new StructType().add("id", IntegerType)
  override def eval(input: InternalRow): IterableOnce[InternalRow] = Seq.empty
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val iteratorClass = classOf[Iterator[_]].getName
    ev.copy(code =
      code"$iteratorClass<InternalRow> ${ev.value} = $iteratorClass$$.MODULE$$.empty();")
  }
}
