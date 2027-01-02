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
import org.apache.spark.sql.catalyst.expressions.{Expression, Generator}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.trees.LeafLike
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, IntegerType, SqlObjectType, StructType}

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

  testWithWholeStageCodegenOnAndOff("SPARK-62166: generators over arrays of OBJECT") { _ =>
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val input = sql(
        """
          |SELECT id, array(object(
          |  'a', CAST(id AS INT),
          |  'nested', object('b', CAST(id + 10 AS INT)))) AS objects
          |FROM range(1)
          |UNION ALL
          |SELECT id, CAST(array() AS
          |  ARRAY<OBJECT<a INT NOT NULL, nested OBJECT<b INT NOT NULL> NOT NULL>>)
          |FROM range(1, 2)
          |UNION ALL
          |SELECT id, CAST(NULL AS
          |  ARRAY<OBJECT<a INT NOT NULL, nested OBJECT<b INT NOT NULL> NOT NULL>>)
          |FROM range(2, 3)
          |UNION ALL
          |SELECT id, array(CAST(NULL AS
          |  OBJECT<a INT NOT NULL, nested OBJECT<b INT NOT NULL> NOT NULL>))
          |FROM range(3, 4)
          |""".stripMargin)
      val elementType = input.schema("objects").dataType.asInstanceOf[ArrayType].elementType
        .asInstanceOf[SqlObjectType]

      val exploded = input.select($"id", explode($"objects").as("obj"))
      assert(exploded.schema("obj").dataType == elementType)
      checkAnswer(
        exploded,
        Row(0L, Row(0, Row(10))) :: Row(3L, null) :: Nil)

      assert(input.select(inline($"objects")).schema == StructType(elementType.fields).asNullable)
      val inlined = input.select(
        $"id", inline($"objects").as("value" :: "details" :: Nil))
      assert(inlined.schema("value").nullable)
      assert(inlined.schema("details").nullable)
      checkAnswer(
        inlined,
        Row(0L, 0, Row(10)) :: Row(3L, null, null) :: Nil)

      withTempView("object_generator_input") {
        input.createOrReplaceTempView("object_generator_input")
        checkAnswer(
          sql(
            """
              |SELECT id, a, nested
              |FROM object_generator_input
              |LATERAL VIEW inline_outer(objects) t AS a, nested
              |""".stripMargin),
          Row(0L, 0, Row(10)) ::
            Row(1L, null, null) ::
            Row(2L, null, null) ::
            Row(3L, null, null) :: Nil)
      }

      val populated = spark.range(1).selectExpr(
        "array(object('a', cast(id as int), " +
          "'nested', object('b', cast(id + 10 as int)))) AS objects")
      val populatedElementType = populated.schema("objects").dataType.asInstanceOf[ArrayType]
        .elementType.asInstanceOf[SqlObjectType]
      val populatedInlined = populated.select(inline($"objects"))
      assert(populatedInlined.schema == StructType(populatedElementType.fields))
      checkAnswer(populatedInlined, Row(0, Row(10)))

      // Empty OBJECT<> elements still produce one row per array element.
      checkAnswer(
        sql("SELECT count(*) FROM (SELECT inline(array(object(), CAST(NULL AS OBJECT<>))))"),
        Row(2L))
    }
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

  test("SPARK-63532: a generator with a stateful child has its own state in each computation") {
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      // A zip of an RDD with itself computes its partition twice in one task and reads the two in
      // turn, so each computation needs its own copy of `rand`.
      val df = spark.range(0, 4, 1, 1).select(explode(array(rand(0))))
      val rows = df.rdd
      val pairs = rows.zip(rows).collect()
      assert(pairs.length == 4)
      pairs.foreach { case (left, right) => assert(left == right) }
      assert(pairs.map(_._1).toSeq == df.collect().toSeq)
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

  test("generator output alias in the same SELECT list has higher priority than outer reference") {
    withTempView("users", "struct_users", "sessions") {
      Seq(("ann", "vip", 1), ("bob", "new", 2)).toDF("user_name", "tag", "ms")
        .createOrReplaceTempView("users")
      sql(
        """
          |CREATE TEMPORARY VIEW struct_users AS SELECT * FROM VALUES
          |  ('ann', named_struct('f', 'vip')), ('bob', named_struct('f', 'new'))
          |  AS t(user_name, tag)
          |""".stripMargin)
      Seq(
        ("ann", Seq("mobile", "promo"), Map("home" -> 120), "mobile,promo"),
        ("bob", Seq("repeat"), Map("shop" -> 60), "repeat")
      ).toDF("user_name", "tags", "page_ms", "csv").createOrReplaceTempView("sessions")

      val singleAlias =
        """
          |SELECT u.user_name, x.tag, x.tag_uc
          |FROM users u, LATERAL (
          |  SELECT explode(s.tags) AS tag, upper(tag) AS tag_uc
          |  FROM sessions s WHERE s.user_name = u.user_name) x
          |""".stripMargin
      val multiAlias =
        """
          |SELECT u.user_name, x.page, x.ms, x.ms10
          |FROM users u, LATERAL (
          |  SELECT explode(s.page_ms) AS (page, ms), ms * 10 AS ms10
          |  FROM sessions s WHERE s.user_name = u.user_name) x
          |""".stripMargin
      checkAnswer(
        sql(singleAlias),
        Row("ann", "mobile", "MOBILE") :: Row("ann", "promo", "PROMO") ::
          Row("bob", "repeat", "REPEAT") :: Nil)
      checkAnswer(
        sql(multiAlias),
        Row("ann", "home", 120, 1200) :: Row("bob", "shop", 60, 600) :: Nil)

      // The generator may have function calls in its arguments.
      checkAnswer(
        sql(
          """
            |SELECT u.user_name, x.tag, x.tag_uc
            |FROM users u, LATERAL (
            |  SELECT explode(split(s.csv, ',')) AS tag, upper(tag) AS tag_uc
            |  FROM sessions s WHERE s.user_name = u.user_name) x
            |""".stripMargin),
        Row("ann", "mobile", "MOBILE") :: Row("ann", "promo", "PROMO") ::
          Row("bob", "repeat", "REPEAT") :: Nil)

      // A struct field of the generator output: like lateral column alias, only the first name
      // part is used to look up the generator output.
      checkAnswer(
        sql(
          """
            |SELECT u.user_name, x.f
            |FROM struct_users u, LATERAL (
            |  SELECT explode(array(named_struct('f', 'x'), named_struct('f', 'y'))) AS tag,
            |    upper(tag.f) AS f) x
            |""".stripMargin),
        Row("ann", "X") :: Row("ann", "Y") :: Row("bob", "X") :: Row("bob", "Y") :: Nil)

      // Lateral column alias baselines without a generator: a forward reference to a lateral
      // column alias resolves to the outer column.
      checkAnswer(
        sql(
          """
            |SELECT u.user_name, x.tag_uc
            |FROM users u, LATERAL (
            |  SELECT upper(tag) AS tag_uc, lower(s.user_name) AS tag
            |  FROM sessions s WHERE s.user_name = u.user_name) x
            |""".stripMargin),
        Row("ann", "VIP") :: Row("bob", "NEW") :: Nil)
      // The same for a forward reference that a later alias depends on through lateral column
      // alias.
      checkAnswer(
        sql(
          """
            |SELECT u.user_name, x.a, x.tag
            |FROM users u, LATERAL (
            |  SELECT upper(tag) AS a, lower(a) AS tag
            |  FROM sessions s WHERE s.user_name = u.user_name) x
            |""".stripMargin),
        Row("ann", "VIP", "vip") :: Row("bob", "NEW", "new") :: Nil)
      // Like lateral column alias, only the generators before the reference are considered. A
      // forward reference to the output of a later generator still resolves to the outer column.
      checkAnswer(
        sql(
          """
            |SELECT u.user_name, x.a, x.pos, x.tag
            |FROM users u, LATERAL (
            |  SELECT upper(tag) AS a, posexplode(s.tags) AS (pos, tag)
            |  FROM sessions s WHERE s.user_name = u.user_name) x
            |""".stripMargin),
        Row("ann", "VIP", 0, "mobile") :: Row("ann", "VIP", 1, "promo") ::
          Row("bob", "NEW", 0, "repeat") :: Nil)

      // The output of a generator does not precede its own arguments, so they can still
      // reference an outer column of the same name.
      checkAnswer(
        sql("SELECT u.user_name, x.tag " +
          "FROM users u, LATERAL (SELECT explode(array(tag)) AS tag) x"),
        Row("ann", "vip") :: Row("bob", "new") :: Nil)
      checkAnswer(
        sql("SELECT u.user_name, x.pos, x.tag " +
          "FROM users u, LATERAL (SELECT posexplode(array(tag)) AS (pos, tag)) x"),
        Row("ann", 0, "vip") :: Row("bob", 0, "new") :: Nil)

      // Without implicit lateral column alias resolution, a single alias is protected too.
      withSQLConf(SQLConf.LATERAL_COLUMN_ALIAS_IMPLICIT_ENABLED.key -> "false") {
        checkAnswer(
          sql(singleAlias),
          Row("ann", "mobile", "MOBILE") :: Row("ann", "promo", "PROMO") ::
            Row("bob", "repeat", "REPEAT") :: Nil)
      }

      withSQLConf(
        SQLConf.PREFER_GENERATOR_ALIAS_OVER_OUTER_REFERENCE_AND_VARIABLE.key -> "false") {
        checkAnswer(
          sql(singleAlias),
          Row("ann", "mobile", "VIP") :: Row("ann", "promo", "VIP") ::
            Row("bob", "repeat", "NEW") :: Nil)
        checkAnswer(
          sql(multiAlias),
          Row("ann", "home", 120, 10) :: Row("bob", "shop", 60, 20) :: Nil)
      }
    }
  }

  test("generator output alias in the same SELECT list has higher priority than SQL variable") {
    val singleAlias = "SELECT explode(array('a', 'b')) AS tag, upper(tag)"
    val aggregate = "SELECT explode(array('a', 'b')) AS tag, upper(tag), count(*) FROM range(1)"
    // In a SELECT list with aggregation, the generator output can not be referenced.
    checkError(
      exception = intercept[AnalysisException](sql(aggregate).collect()),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = None,
      parameters = Map("objectName" -> "`tag`", "proposal" -> "`id`"),
      context = ExpectedContext(fragment = "tag", start = 46, stop = 48))
    withSessionVariable("tag") {
      sql("DECLARE VARIABLE tag STRING DEFAULT 'var'")
      checkAnswer(sql(singleAlias), Row("a", "A") :: Row("b", "B") :: Nil)
      checkAnswer(
        sql("SELECT explode(split('a,b', ',')) AS tag, upper(tag)"),
        Row("a", "A") :: Row("b", "B") :: Nil)
      // A lateral column alias baseline without a generator: a forward reference to a lateral
      // column alias resolves to the SQL variable.
      checkAnswer(sql("SELECT upper(tag) AS a, lower(a) AS tag"), Row("VAR", "var") :: Nil)
      // A forward reference to the output of a later generator still resolves to the SQL
      // variable.
      checkAnswer(
        sql("SELECT upper(tag) AS a, posexplode(array('x', 'y')) AS (pos, tag)"),
        Row("VAR", 0, "x") :: Row("VAR", 1, "y") :: Nil)
      // So does an argument of the generator.
      checkAnswer(sql("SELECT posexplode(array(tag)) AS (pos, tag)"), Row(0, "var") :: Nil)
      // Without implicit lateral column alias resolution, a single alias is protected too.
      withSQLConf(SQLConf.LATERAL_COLUMN_ALIAS_IMPLICIT_ENABLED.key -> "false") {
        checkAnswer(sql(singleAlias), Row("a", "A") :: Row("b", "B") :: Nil)
      }
      checkAnswer(
        sql(
          """
            |SELECT posexplode(array('a', 'b', 'a')) AS (pos, tag),
            |  count(*) OVER (PARTITION BY tag) AS cnt
            |""".stripMargin),
        Row(0, "a", 2L) :: Row(1, "b", 1L) :: Row(2, "a", 2L) :: Nil)
      // So a SELECT list with aggregation still reads the SQL variable.
      checkAnswer(sql(aggregate), Row("a", "VAR", 1L) :: Row("b", "VAR", 1L) :: Nil)

      withSQLConf(
        SQLConf.PREFER_GENERATOR_ALIAS_OVER_OUTER_REFERENCE_AND_VARIABLE.key -> "false") {
        checkAnswer(sql(singleAlias), Row("a", "VAR") :: Row("b", "VAR") :: Nil)
        checkAnswer(sql(aggregate), Row("a", "VAR", 1L) :: Row("b", "VAR", 1L) :: Nil)
      }
    }
  }

  test("generator outputs of several generators in the same SELECT list have higher priority " +
      "than SQL variables") {
    val twoGenerators = "SELECT explode(array(1, 2)) AS a, explode(array(10, 20)) AS b, a + b"
    // The output names of a generator without an alias are not known until it is resolved, and
    // a later generator with an alias does not end the wait for them.
    val unaliasedThenAliased = "SELECT explode(array('a')), explode(array('x')) AS b, upper(col)"
    val letterCase = "SELECT explode(array('a')) AS Tag, upper(tag)"
    withSessionVariable("a", "col", "tag") {
      sql("DECLARE VARIABLE a INT DEFAULT 100")
      sql("DECLARE VARIABLE col STRING DEFAULT 'var'")
      sql("DECLARE VARIABLE tag STRING DEFAULT 'var'")
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        checkAnswer(
          sql(twoGenerators),
          Row(1, 10, 11) :: Row(1, 20, 21) :: Row(2, 10, 12) :: Row(2, 20, 22) :: Nil)
        checkAnswer(sql(unaliasedThenAliased), Row("a", "x", "A") :: Nil)
        checkAnswer(sql(letterCase), Row("a", "A") :: Nil)

        withSQLConf(
          SQLConf.PREFER_GENERATOR_ALIAS_OVER_OUTER_REFERENCE_AND_VARIABLE.key -> "false") {
          checkAnswer(
            sql(twoGenerators),
            Row(1, 10, 110) :: Row(1, 20, 120) :: Row(2, 10, 110) :: Row(2, 20, 120) :: Nil)
          checkAnswer(sql(unaliasedThenAliased), Row("a", "x", "VAR") :: Nil)
          checkAnswer(sql(letterCase), Row("a", "VAR") :: Nil)
        }
      }
    }
  }

  test("generator output without an alias in the same SELECT list has higher priority than " +
      "outer reference and SQL variable") {
    // Without an alias, the generator output is named after the field names of its element
    // schema, such as `col` for exploding an array, and `key` and `value` for exploding a map.
    val lateral =
      """
        |SELECT u.user_name, x.key, x.value, x.key_uc
        |FROM users u, LATERAL (
        |  SELECT explode(s.page_ms), upper(key) AS key_uc
        |  FROM sessions s WHERE s.user_name = u.user_name) x
        |""".stripMargin
    val variable = "SELECT explode(array('a', 'b')), upper(col)"
    val aggregate = "SELECT explode(array('a', 'b')), upper(col), count(*) FROM range(1)"
    // In a SELECT list with aggregation, the generator output can not be referenced.
    checkError(
      exception = intercept[AnalysisException](sql(aggregate).collect()),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = None,
      parameters = Map("objectName" -> "`col`", "proposal" -> "`id`"),
      context = ExpectedContext(fragment = "col", start = 39, stop = 41))
    withTempView("users", "sessions") {
      Seq(("ann", "k1"), ("bob", "k2")).toDF("user_name", "key").createOrReplaceTempView("users")
      Seq(("ann", Map("home" -> 120)), ("bob", Map("shop" -> 60)))
        .toDF("user_name", "page_ms").createOrReplaceTempView("sessions")
      withSessionVariable("col") {
        sql("DECLARE VARIABLE col STRING DEFAULT 'var'")

        checkAnswer(
          sql(lateral),
          Row("ann", "home", 120, "HOME") :: Row("bob", "shop", 60, "SHOP") :: Nil)
        checkAnswer(sql(variable), Row("a", "A") :: Row("b", "B") :: Nil)
        // So a SELECT list with aggregation still reads the SQL variable.
        checkAnswer(sql(aggregate), Row("a", "VAR", 1L) :: Row("b", "VAR", 1L) :: Nil)

        // A function call that is not a generator does not change the resolution of the columns
        // after it.
        checkAnswer(
          sql(
            """
              |SELECT u.user_name, x.key_uc
              |FROM users u, LATERAL (
              |  SELECT upper(s.user_name), upper(key) AS key_uc
              |  FROM sessions s WHERE s.user_name = u.user_name) x
              |""".stripMargin),
          Row("ann", "K1") :: Row("bob", "K2") :: Nil)
        checkAnswer(sql("SELECT upper('a'), upper(col)"), Row("A", "VAR") :: Nil)

        withSQLConf(
          SQLConf.PREFER_GENERATOR_ALIAS_OVER_OUTER_REFERENCE_AND_VARIABLE.key -> "false") {
          checkAnswer(
            sql(lateral),
            Row("ann", "home", 120, "K1") :: Row("bob", "shop", 60, "K2") :: Nil)
          checkAnswer(sql(variable), Row("a", "VAR") :: Row("b", "VAR") :: Nil)
          checkAnswer(sql(aggregate), Row("a", "VAR", 1L) :: Row("b", "VAR", 1L) :: Nil)
        }
      }
    }
  }
  test("generator in a SELECT list with aggregation does not affect other SQL variables") {
    // In a SELECT list with aggregation, a column after a generator that does not reference its
    // output must still be resolved, as `ExtractGenerator` waits for all the other items.
    val queries = Seq(
      "SELECT explode(array(1, 2)) AS t, v, count(*) FROM range(1)" ->
        Seq(Row(1, 10, 1L), Row(2, 10, 1L)),
      "SELECT explode(array(1, 2)), v, count(*) FROM range(1)" ->
        Seq(Row(1, 10, 1L), Row(2, 10, 1L)),
      "SELECT explode_outer(array(1, 2)) AS t, v, count(*) FROM range(1)" ->
        Seq(Row(1, 10, 1L), Row(2, 10, 1L)),
      "SELECT explode_outer(array(1, 2)), v, count(*) FROM range(1)" ->
        Seq(Row(1, 10, 1L), Row(2, 10, 1L)),
      "SELECT posexplode_outer(array(1, 2)), v, count(*) FROM range(1)" ->
        Seq(Row(0, 1, 10, 1L), Row(1, 2, 10, 1L)),
      "SELECT inline_outer(array(struct(1 AS a))), v, count(*) FROM range(1)" ->
        Seq(Row(1, 10, 1L)),
      "SELECT 1 AS x |> SELECT explode(array(1, 2)), v, count(*)" ->
        Seq(Row(1, 10, 1L), Row(2, 10, 1L)))
    withSessionVariable("v", "col") {
      sql("DECLARE VARIABLE v INT DEFAULT 10")
      Seq("true", "false").foreach { enabled =>
        withSQLConf(
          SQLConf.PREFER_GENERATOR_ALIAS_OVER_OUTER_REFERENCE_AND_VARIABLE.key -> enabled) {
          queries.foreach { case (query, expected) =>
            checkAnswer(sql(query), expected)
            if (query.contains("FROM range(1)")) {
              checkAnswer(sql(s"$query GROUP BY id"), expected)
            }
          }
        }
      }

      // A column with the output name of an outer generator without an alias reads the SQL
      // variable in a SELECT list with aggregation, which can not reference the generator
      // output, and the generator output in a SELECT list without aggregation.
      sql("DECLARE VARIABLE col STRING DEFAULT 'var'")
      checkAnswer(
        sql("SELECT explode_outer(array('a', 'b')), upper(col), count(*) FROM range(1)"),
        Row("a", "VAR", 1L) :: Row("b", "VAR", 1L) :: Nil)
      checkAnswer(
        sql("SELECT explode_outer(array('a', 'b')), upper(col)"),
        Row("a", "A") :: Row("b", "B") :: Nil)
    }
  }

  test("generator output in the pipe operators SELECT and EXTEND has higher priority than " +
      "outer reference and SQL variable") {
    val pipeSelect = "SELECT 1 AS x |> SELECT explode(array('a', 'b')), upper(col)"
    val pipeExtend = "SELECT array('a', 'b') AS arr |> EXTEND explode(arr), upper(col)"
    val pipeSelectAlias = "SELECT array('a', 'b') AS arr |> SELECT explode(arr) AS col, upper(col)"
    val lateral =
      """
        |SELECT u.user_name, x.col, x.col_uc
        |FROM users u, LATERAL (
        |  SELECT s.tags FROM sessions s WHERE s.user_name = u.user_name
        |  |> SELECT explode(tags), upper(col) AS col_uc) x
        |""".stripMargin
    withTempView("users", "sessions") {
      Seq(("ann", "vip"), ("bob", "new")).toDF("user_name", "col").createOrReplaceTempView("users")
      Seq(("ann", Seq("mobile", "promo")), ("bob", Seq("repeat")))
        .toDF("user_name", "tags").createOrReplaceTempView("sessions")
      withSessionVariable("col") {
        sql("DECLARE VARIABLE col STRING DEFAULT 'var'")
        checkAnswer(sql(pipeSelect), Row("a", "A") :: Row("b", "B") :: Nil)
        checkAnswer(
          sql(pipeExtend),
          Row(Seq("a", "b"), "a", "A") :: Row(Seq("a", "b"), "b", "B") :: Nil)
        checkAnswer(
          sql(lateral),
          Row("ann", "mobile", "MOBILE") :: Row("ann", "promo", "PROMO") ::
            Row("bob", "repeat", "REPEAT") :: Nil)
        // Without implicit lateral column alias resolution, a single alias is protected too.
        withSQLConf(SQLConf.LATERAL_COLUMN_ALIAS_IMPLICIT_ENABLED.key -> "false") {
          checkAnswer(sql(pipeSelectAlias), Row("a", "A") :: Row("b", "B") :: Nil)
        }

        withSQLConf(
          SQLConf.PREFER_GENERATOR_ALIAS_OVER_OUTER_REFERENCE_AND_VARIABLE.key -> "false") {
          checkAnswer(sql(pipeSelect), Row("a", "VAR") :: Row("b", "VAR") :: Nil)
          checkAnswer(
            sql(pipeExtend),
            Row(Seq("a", "b"), "a", "VAR") :: Row(Seq("a", "b"), "b", "VAR") :: Nil)
          checkAnswer(
            sql(lateral),
            Row("ann", "mobile", "VIP") :: Row("ann", "promo", "VIP") ::
              Row("bob", "repeat", "NEW") :: Nil)
        }
      }
    }
  }

  test("generator output in a SQL function body has higher priority than a function parameter") {
    Seq("true" -> Seq(Row("a", "a"), Row("b", "b")),
        "false" -> Seq(Row("a", "a b"), Row("b", "a b"))).foreach { case (enabled, expected) =>
      withSQLConf(
        SQLConf.PREFER_GENERATOR_ALIAS_OVER_OUTER_REFERENCE_AND_VARIABLE.key -> enabled) {
        withUserDefinedFunction("words" -> true) {
          sql(
            """
              |CREATE TEMPORARY FUNCTION words(col STRING)
              |RETURNS TABLE (word STRING, src STRING)
              |RETURN SELECT explode(split(col, ' ')), col
              |""".stripMargin)
          checkAnswer(sql("SELECT * FROM words('a b')"), expected)
        }
      }
    }

    // In a SELECT list with aggregation, the generator output can not be referenced, so such a
    // function body still reads the parameter.
    Seq("true", "false").foreach { enabled =>
      withSQLConf(
        SQLConf.PREFER_GENERATOR_ALIAS_OVER_OUTER_REFERENCE_AND_VARIABLE.key -> enabled) {
        withUserDefinedFunction("words_agg" -> true) {
          sql(
            """
              |CREATE TEMPORARY FUNCTION words_agg(col STRING)
              |RETURNS TABLE (word STRING, src STRING, n BIGINT)
              |RETURN SELECT explode(split(col, ' ')), col, count(*)
              |""".stripMargin)
          checkAnswer(
            sql("SELECT * FROM words_agg('a b')"),
            Row("a", "a b", 1L) :: Row("b", "a b", 1L) :: Nil)
        }
      }
    }
  }

  test("SPARK-62702: generator over a constant array column keeps the other child columns") {
    // Plan change validation fails the query if column pruning drops `k` from the Generate.
    withSQLConf(SQLConf.PLAN_CHANGE_VALIDATION.key -> "true") {
      val input = "(SELECT array(1, 2) AS arr, id AS k FROM range(2)) t"
      Seq(
        s"SELECT item, k FROM $input, LATERAL UNNEST(t.arr) AS u(item)",
        s"SELECT item, k FROM $input, LATERAL explode(t.arr) AS u(item)",
        s"SELECT item, k FROM $input LATERAL VIEW explode(t.arr) u AS item"
      ).foreach { query =>
        checkAnswer(sql(query), Row(1, 0L) :: Row(2, 0L) :: Row(1, 1L) :: Row(2, 1L) :: Nil)
      }
      checkAnswer(
        sql(
          """
            |SELECT a, b, k
            |FROM (SELECT array(named_struct('a', 1, 'b', 'x')) AS arr, id AS k FROM range(2)) t
            |LATERAL VIEW inline(t.arr) u AS a, b
          """.stripMargin),
        Row(1, "x", 0L) :: Row(1, "x", 1L) :: Nil)
    }
  }

  test("SPARK-62702: nested column aliasing keeps the other child columns of a generator") {
    // Plan change validation fails the query if the Generate drops a column its parent reads.
    withSQLConf(
        SQLConf.PLAN_CHANGE_VALIDATION.key -> "true",
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      withTempPath { path =>
        withTempView("t") {
          sql("SELECT named_struct('x', id, 'y', id + 1, 'z', id + 2) AS s, " +
            "array(id, 10) AS arr, id AS k, id * 2 AS u FROM range(2)")
            .write.parquet(path.getCanonicalPath)
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
          // The parent reads two fields of a struct column ahead of the generator's argument.
          checkAnswer(
            sql("SELECT s.x, s.y, item FROM t LATERAL VIEW explode(arr) g AS item"),
            Row(0L, 1L, 0L) :: Row(0L, 1L, 10L) :: Row(1L, 2L, 1L) :: Row(1L, 2L, 10L) :: Nil)
          // Only the generator reads them.
          checkAnswer(
            sql("SELECT item, k FROM t LATERAL VIEW explode(array(s.x, s.y, u)) g AS item"),
            Row(0L, 0L) :: Row(1L, 0L) :: Row(0L, 0L) :: Row(1L, 1L) :: Row(2L, 1L) ::
              Row(2L, 1L) :: Nil)
          // The generator reads a constant column after them.
          checkAnswer(
            sql("SELECT s.x, s.y, k, item FROM (SELECT s, array(1, 2) AS arr, k FROM t) " +
              "LATERAL VIEW explode(arr) g AS item"),
            Row(0L, 1L, 0L, 1) :: Row(0L, 1L, 0L, 2) :: Row(1L, 2L, 1L, 1) ::
              Row(1L, 2L, 1L, 2) :: Nil)
        }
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
