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

package org.apache.spark.ml

import org.apache.spark.ml.functions._
import org.apache.spark.ml.linalg.{Matrices, MatrixUDT, Vector, Vectors, VectorUDT}
import org.apache.spark.ml.util.MLTest
import org.apache.spark.mllib.linalg.{Matrices => OldMatrices, MatrixUDT => OldMatrixUDT,
  Vector => OldVector, Vectors => OldVectors, VectorUDT => OldVectorUDT}
import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.{ScalaUDF, With}
import org.apache.spark.sql.catalyst.expressions.ml.{ArrayToVector, VectorPosExplode, VectorScaleShift, VectorToArray}
import org.apache.spark.sql.functions.{col, from_json, lit, posexplode, rand, struct, transform, typedLit, udf, unwrap_udt, when, wrap_udt}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, BooleanType, DoubleType, FloatType, IntegerType, StringType, StructField, StructType, UserDefinedType}

class FunctionsSuite extends MLTest {

  import testImplicits._

  private def checkWrapUDTConversion(
      df: DataFrame,
      targetUDT: UserDefinedType[_],
      expected: Any): Unit = {
    val converted = df.select(wrap_udt(unwrap_udt(col("value")), targetUDT).as("value"))
    assert(converted.schema("value").dataType === targetUDT)
    assert(converted.first().get(0) === expected)
  }

  private def checkWrapUDTTypeMismatch(df: DataFrame, targetUDT: UserDefinedType[_]): Unit = {
    val e = intercept[AnalysisException] {
      df.select(wrap_udt(unwrap_udt(col("value")), targetUDT).as("value")).collect()
    }
    assert(e.getCondition === "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
  }

  private def checkNullableWrapUDTConversion(
      value: Any,
      sourceUDT: UserDefinedType[_],
      targetUDT: UserDefinedType[_],
      expected: Any): Unit = {
    val schema = StructType(Seq(StructField("value", sourceUDT, nullable = true)))
    val df = spark.createDataFrame(
      spark.sparkContext.parallelize(Seq(Row(value), Row(null))),
      schema)
    val converted = df.select(wrap_udt(unwrap_udt(col("value")), targetUDT).as("value"))

    assert(converted.schema("value").dataType === targetUDT)
    assert(converted.schema("value").nullable)
    assert(converted.collect().map(_.get(0)).toSeq === Seq(expected, null))
  }

  private def normalizeNaN(rows: Seq[(Int, Int, Double)]): Seq[(Int, Int, String)] = {
    rows.map {
      case (id, index, value) if value.isNaN => (id, index, "NaN")
      case (id, index, value) => (id, index, value.toString)
    }
  }

  test("test vector_to_array") {
    val df = Seq(
      (Vectors.dense(1.0, 2.0, 3.0), OldVectors.dense(10.0, 20.0, 30.0)),
      (Vectors.sparse(3, Seq((0, 2.0), (2, 3.0))), OldVectors.sparse(3, Seq((0, 20.0), (2, 30.0))))
    ).toDF("vec", "oldVec")

    val result = df.select(vector_to_array($"vec"), vector_to_array($"oldVec"))
                   .as[(Seq[Double], Seq[Double])].collect().toSeq

    val expected = Seq(
      (Seq(1.0, 2.0, 3.0), Seq(10.0, 20.0, 30.0)),
      (Seq(2.0, 0.0, 3.0), Seq(20.0, 0.0, 30.0))
    )
    assert(result === expected)

    val df2 = Seq(
      (Vectors.dense(1.0, 2.0, 3.0),
       OldVectors.dense(10.0, 20.0, 30.0), 1),
      (null, null, 0)
    ).toDF("vec", "oldVec", "label")

    for (dtype <- Seq("float64", "float32")) {
      checkAnswer(df2.where($"label" === 0).select(
        vector_to_array($"vec", dtype), vector_to_array($"oldVec", dtype)), Row(null, null))
      val error = intercept[AnalysisException] {
        df2.select(vector_to_array($"label", dtype))
      }
      assert(error.getCondition === "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
      assert(error.getMessage.contains("vector_to_array"))
      assert(!error.getMessage.contains("unwrap_udt"))
    }

    val df3 = Seq(
      (Vectors.dense(1.0, 2.0, 3.0), OldVectors.dense(10.0, 20.0, 30.0)),
      (Vectors.sparse(3, Seq((0, 2.0), (2, 3.0))), OldVectors.sparse(3, Seq((0, 20.0), (2, 30.0))))
    ).toDF("vec", "oldVec")
    val dfArrayFloat = df3.select(
      vector_to_array($"vec", dtype = "float32"), vector_to_array($"oldVec", dtype = "float32"))

    // Check values are correct
    val result3 = dfArrayFloat.as[(Seq[Float], Seq[Float])].collect().toSeq

    val expected3 = Seq(
      (Seq(1.0, 2.0, 3.0), Seq(10.0, 20.0, 30.0)),
      (Seq(2.0, 0.0, 3.0), Seq(20.0, 0.0, 30.0))
    )
    assert(result3 === expected3)

    // Check data types are correct
    assert(dfArrayFloat.schema.fields.forall(
      _.dataType == ArrayType(FloatType, containsNull = false)))

    val thrown2 = intercept[AnalysisException] {
      df3.select(
        vector_to_array($"vec", dtype = "float16"), vector_to_array($"oldVec", dtype = "float16"))
    }
    assert(thrown2.getMessage.contains(
      "Unsupported dtype: \"float16\". Valid values: float64, float32."))
  }

  test("vector_to_array uses Catalyst expressions for both vector UDTs") {
    val df = Seq(
      (Vectors.dense(Array.emptyDoubleArray), OldVectors.dense(Array.emptyDoubleArray)),
      (Vectors.sparse(3, Array.emptyIntArray, Array.emptyDoubleArray),
        OldVectors.sparse(3, Array.emptyIntArray, Array.emptyDoubleArray)),
      (Vectors.dense(-0.0, Double.NaN, Double.PositiveInfinity),
        OldVectors.dense(-0.0, Double.NaN, Double.PositiveInfinity)),
      (Vectors.sparse(3, Array(1), Array(-2.5)), OldVectors.sparse(3, Array(1), Array(-2.5))),
      (null.asInstanceOf[Vector], null.asInstanceOf[OldVector])
    ).toDF("vec", "oldVec").repartition(2)

    for (dtype <- Seq("float64", "float32")) {
      val result = df.select(vector_to_array($"vec", dtype), vector_to_array($"oldVec", dtype))
      assert(result.queryExecution.analyzed.exists(_.expressions.exists(
        _.exists(_.isInstanceOf[VectorToArray]))))
      assert(result.queryExecution.optimizedPlan.exists(_.expressions.exists(
        _.exists(_.isInstanceOf[VectorToArray]))))
      assert(!result.queryExecution.optimizedPlan.exists(_.expressions.exists(
        _.exists(_.isInstanceOf[ScalaUDF]))))
      val elementType = if (dtype == "float32") FloatType else DoubleType
      assert(result.schema.fields.forall(
        _.dataType == ArrayType(elementType, containsNull = false)))
      val arrays = Seq(Seq.empty[Double], Seq(0.0, 0.0, 0.0),
        Seq(-0.0, Double.NaN, Double.PositiveInfinity), Seq(0.0, -2.5, 0.0))
      val expected = arrays.map { values =>
        val converted = if (dtype == "float32") values.map(_.toFloat) else values
        Row(converted, converted)
      } :+ Row(null, null)
      checkAnswer(result, expected)
    }
  }

  test("vector_to_array binds nondeterministic inputs once") {
    val df = Seq.fill(100)((Vectors.dense(1.0, 2.0, 3.0),
      Vectors.sparse(3, Array(1), Array(7.0)))).toDF("dense", "sparse")
    for (codegen <- Seq(true, false); dtype <- Seq("float64", "float32");
        inline <- Seq(true, false)) {
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
          SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> inline.toString) {
        val result = df.select(
          vector_to_array(when(rand(123) < 0.5, $"dense").otherwise($"sparse"), dtype))
        assert(result.collect().forall(row => !row.isNullAt(0) && row.getSeq[Any](0).size == 3))
      }
    }
  }

  test("vector_to_array evaluates nondeterministic lambda inputs once per element") {
    val calls = spark.sparkContext.longAccumulator("vector_to_array lambda input calls")
    val alternating = udf { i: Int =>
      calls.add(1)
      if (calls.value % 2 == 1) {
        Vectors.dense(i.toDouble, 2.0, 3.0)
      } else {
        Vectors.sparse(3, Array(1), Array(7.0))
      }
    }.asNondeterministic()
    val df = spark.range(1).select(typedLit(Seq(1, 2, 3, 4)).as("xs"))
    for (codegen <- Seq(true, false); inline <- Seq(true, false);
        dtype <- Seq("float64", "float32"); useLambdaVariable <- Seq(true, false)) {
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
          SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> inline.toString) {
        calls.reset()
        val result = df.select(transform($"xs", x =>
          vector_to_array(alternating(if (useLambdaVariable) x else lit(1)), dtype)))
        val expected = Seq(Seq(1.0, 2.0, 3.0), Seq(0.0, 7.0, 0.0),
          Seq(if (useLambdaVariable) 3.0 else 1.0, 2.0, 3.0), Seq(0.0, 7.0, 0.0))
        val converted = if (dtype == "float32") expected.map(_.map(_.toFloat)) else expected
        assert(result.collect().toSeq === Seq(Row(converted)))
        assert(calls.value === 4L)
      }
    }
  }

  test("vector_to_array evaluates deterministic lambda inputs once per element") {
    val calls = spark.sparkContext.longAccumulator("vector_to_array deterministic lambda calls")
    val vector = udf { i: Int =>
      calls.add(1)
      Vectors.sparse(3, Array(1), Array(i.toDouble))
    }
    val df = spark.range(1).select(typedLit(Seq(1, 2, 3, 4)).as("xs"))
    for (codegen <- Seq(true, false); inline <- Seq(true, false);
        dtype <- Seq("float64", "float32")) {
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
          SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> inline.toString) {
        calls.reset()
        val result = df.select(transform($"xs", x => vector_to_array(vector(x), dtype)))
        val expected = (1 to 4).map(i => Seq(0.0, i.toDouble, 0.0))
        val converted = if (dtype == "float32") expected.map(_.map(_.toFloat)) else expected
        assert(result.collect().toSeq === Seq(Row(converted)))
        assert(calls.value === 4L)
      }
    }
  }

  test("vector_to_array evaluates a generator input once per row") {
    val calls = spark.sparkContext.longAccumulator("vector_to_array input calls")
    val vector = udf { i: Long =>
      calls.add(1)
      Vectors.sparse(3, Array(1), Array(i.toDouble))
    }
    for (dtype <- Seq("float64", "float32")) {
      calls.reset()
      val result = spark.range(10).select(posexplode(vector_to_array(vector($"id"), dtype)))
      assert(result.collect().length === 30)
      assert(calls.value === 10L)
    }
  }

  test("vector_to_array keeps column inputs inline and renders the public call") {
    val schema = StructType(Seq(
      StructField("vec", new VectorUDT), StructField("oldVec", new OldVectorUDT)))
    val rows = spark.sparkContext.parallelize(Seq(Row(Vectors.dense(1.0), OldVectors.dense(2.0))))
    val df = spark.createDataFrame(rows, schema)
    val nested = df.select(struct($"vec", $"oldVec").as("nested"))
    for (dtype <- Seq("float64", "float32"); name <- Seq("vec", "oldVec")) {
      val result = df.select(vector_to_array(col(name), dtype))
      assert(result.columns.toSeq === Seq(s"vector_to_array($name, '$dtype')"))
      val nestedResult = nested.select(vector_to_array(col(s"nested.$name"), dtype))
      assert(nestedResult.columns.toSeq === Seq(s"vector_to_array(nested.$name, '$dtype')"))
      for (query <- Seq(result, nestedResult)) {
        assert(!query.queryExecution.optimizedPlan.exists(_.expressions.exists(
          _.exists(_.isInstanceOf[With]))))
        assert(query.queryExecution.optimizedPlan.collect {
          case p: org.apache.spark.sql.catalyst.plans.logical.Project => p
        }.length === 1)
      }
    }
  }

  test("vector_to_array is not duplicated by a filter on its projected alias") {
    val schema = StructType(Seq(StructField("vec", new VectorUDT)))
    val rows = spark.sparkContext.parallelize(Seq(Row(Vectors.sparse(3, Array(1), Array(2.0)))))
    val df = spark.createDataFrame(rows, schema)
    val result = df.select(vector_to_array($"vec").as("arr")).filter($"arr"(1) > 0)
    val conversions = result.queryExecution.optimizedPlan.flatMap(_.expressions.flatMap(
      _.collect { case e: VectorToArray => e }))
    assert(conversions.length === 1)
    checkAnswer(result, Row(Seq(0.0, 2.0, 0.0)))
  }

  test("vector_to_array validates sparse vectors read from JSON") {
    val schema = StructType(Seq(StructField("v", new VectorUDT)))
    val invalid = Seq(
      """{"v":{"type":2,"size":3,"indices":[1],"values":[2.0]}}""",
      """{"v":{"type":0,"size":3,"indices":[1,1],"values":[1.0,2.0]}}""",
      """{"v":{"type":0,"size":3,"indices":[1],"values":[1.0,2.0]}}""")
    for (json <- invalid; dtype <- Seq("float64", "float32")) {
      val parsed = spark.range(1).select(from_json(lit(json), schema).getField("v").as("v"))
      val vector = wrap_udt($"v", new VectorUDT)
      val error = intercept[Exception] {
        parsed.select(vector_to_array(vector, dtype)).collect()
      }
      assert(Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null)
        .exists(_.isInstanceOf[IllegalArgumentException]))
    }
    val legacy = new org.apache.spark.mllib.linalg.SparseVector(
      4, Array(3, 0), Array(-2.5, 1.1))
    val df = Seq(Tuple1(legacy)).toDF("vec")
    checkAnswer(df.select(vector_to_array($"vec")), Row(Seq(1.1, 0.0, 0.0, -2.5)))
  }

  test("test array_to_vector") {
    val df1 = Seq(Tuple1(Array(0.5, 1.5))).toDF("c1")
    val resultVec = df1.select(array_to_vector(col("c1"))).collect()(0)(0).asInstanceOf[Vector]
    assert(resultVec === Vectors.dense(Array(0.5, 1.5)))

    val df2 = Seq(Tuple1(Array(1.5f, 2.5f))).toDF("c1")
    val resultVec2 = df2.select(array_to_vector(col("c1"))).collect()(0)(0).asInstanceOf[Vector]
    assert(resultVec2 === Vectors.dense(Array(1.5, 2.5)))

    val df3 = Seq(Tuple1(Array(1, 2))).toDF("c1")
    val resultVec3 = df3.select(array_to_vector(col("c1"))).collect()(0)(0).asInstanceOf[Vector]
    assert(resultVec3 === Vectors.dense(Array(1.0, 2.0)))
  }

  test("array_to_vector uses Catalyst expressions and retains the vector schema") {
    val schema = StructType(Seq(StructField("arr", ArrayType(DoubleType), nullable = true)))
    val special = Seq(-0.0, Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity)
    val rows = spark.sparkContext.parallelize(Seq(Row(Seq.empty[Double]), Row(special)))
    val df = spark.createDataFrame(rows, schema)
    val nested = df.select(struct($"arr").as("nested"))
    for (codegen <- Seq(true, false)) {
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        for ((input, name) <- Seq(df -> "arr", nested -> "nested.arr")) {
          val result = input.select(array_to_vector(col(name)))
          assert(result.schema.head.dataType === new VectorUDT)
          assert(result.schema.head.nullable)
          assert(result.queryExecution.analyzed.exists(_.expressions.exists(
            _.exists(_.isInstanceOf[ArrayToVector]))))
          assert(!result.queryExecution.optimizedPlan.exists(_.expressions.exists(
            _.exists(e => e.isInstanceOf[ScalaUDF] || e.isInstanceOf[ArrayToVector]))))
          val vectors = result.collect().map(_.getAs[Vector](0))
          assert(vectors.map(_.size).sorted.toSeq === Seq(0, 4))
          val values = vectors.find(_.size == 4).get.toArray
          assert(java.lang.Double.doubleToRawLongBits(values(0)) ===
            java.lang.Double.doubleToRawLongBits(-0.0))
          assert(values(1).isNaN)
          assert(values(2) === Double.PositiveInfinity)
          assert(values(3) === Double.NegativeInfinity)
        }
      }
    }
  }

  test("array_to_vector propagates null arrays and rejects null elements and nonnumeric inputs") {
    for (codegen <- Seq(true, false)) {
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        val schema = StructType(Seq(StructField("arr", ArrayType(DoubleType), nullable = true)))
        val nullArray = spark.createDataFrame(
          spark.sparkContext.parallelize(Seq(Row(null))), schema)
        checkAnswer(nullArray.select(array_to_vector($"arr")), Row(null))
        val df = spark.createDataFrame(
          spark.sparkContext.parallelize(Seq(Row(Seq(1.0, null)))), schema)
        val error = intercept[Exception] {
          df.select(array_to_vector($"arr")).collect()
        }
        assert(Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null)
          .exists(_.isInstanceOf[IllegalArgumentException]))
      }
    }
    for (dataType <- Seq(IntegerType, ArrayType(StringType), ArrayType(BooleanType))) {
      val schema = StructType(Seq(StructField("arr", dataType)))
      val df = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)
      val error = intercept[AnalysisException] {
        df.select(array_to_vector($"arr"))
      }
      assert(error.getCondition === "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
      assert(error.getMessage.contains("array_to_vector"))
    }
  }

  test("array_to_vector evaluates lambda inputs once per element") {
    val calls = spark.sparkContext.longAccumulator("array_to_vector lambda calls")
    val alternating = udf { i: Int =>
      calls.add(1)
      Seq(i.toDouble, if (calls.value % 2 == 1) 1.0 else 2.0)
    }.asNondeterministic()
    val df = spark.range(1).select(typedLit(Seq(1, 2, 3, 4)).as("xs"))
    for (codegen <- Seq(true, false); inline <- Seq(true, false);
        useLambdaVariable <- Seq(true, false)) {
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
          SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> inline.toString) {
        calls.reset()
        val result = df.select(transform($"xs", x =>
          array_to_vector(alternating(if (useLambdaVariable) x else lit(1)))))
        val expected = (1 to 4).map { i =>
          Vectors.dense(if (useLambdaVariable) i.toDouble else 1.0,
            if (i % 2 == 1) 1.0 else 2.0)
        }
        assert(result.collect().toSeq === Seq(Row(expected)))
        assert(calls.value === 4L)
      }
    }
  }

  test("array_to_vector evaluates generator inputs once per row") {
    val calls = spark.sparkContext.longAccumulator("array_to_vector generator calls")
    val array = udf { i: Long =>
      calls.add(1)
      Seq(i.toDouble, 2.0)
    }
    val result = spark.range(10).select(
      posexplode(vector_to_array(array_to_vector(array($"id")))))
    assert(result.collect().length === 20)
    assert(calls.value === 10L)
  }

  test("test vector_posexplode with vector UDT") {
    val df = Seq(
      (0, Vectors.dense(1.0, 0.0, 3.0), OldVectors.dense(10.0, 0.0, 30.0)),
      (1, Vectors.sparse(4, Seq((1, 2.0), (2, 0.0), (3, 4.0))),
        OldVectors.sparse(4, Seq((0, 20.0), (1, 0.0), (2, 30.0)))),
      (2, null.asInstanceOf[Vector], null.asInstanceOf[OldVector]),
      (3, Vectors.sparse(10, Array.emptyIntArray, Array.emptyDoubleArray),
        OldVectors.sparse(10, Array.emptyIntArray, Array.emptyDoubleArray)),
      (4, Vectors.dense(Array.emptyDoubleArray),
        OldVectors.dense(Array.emptyDoubleArray))
    ).toDF("id", "vec", "oldVec")

    val result = df.select($"id", vector_posexplode($"vec"))
      .as[(Int, Int, Double)]
      .collect()
      .toSeq
    assert(normalizeNaN(result) === Seq(
      (0, -4, "NaN"),
      (0, 0, "1.0"),
      (0, 2, "3.0"),
      (1, -5, "NaN"),
      (1, 1, "2.0"),
      (1, 3, "4.0"),
      (3, -11, "NaN"),
      (4, -1, "NaN")))

    val oldResult = df.select($"id", vector_posexplode($"oldVec"))
      .as[(Int, Int, Double)]
      .collect()
      .toSeq
    assert(normalizeNaN(oldResult) === Seq(
      (0, -4, "NaN"),
      (0, 0, "10.0"),
      (0, 2, "30.0"),
      (1, -5, "NaN"),
      (1, 0, "20.0"),
      (1, 2, "30.0"),
      (3, -11, "NaN"),
      (4, -1, "NaN")))

    val denseResult = df
      .where($"id" === 1)
      .select($"id", vector_posexplode($"vec", mode = "dense"))
      .as[(Int, Int, Double)]
      .collect()
      .toSeq
    assert(normalizeNaN(denseResult) === Seq(
      (1, -5, "NaN"),
      (1, 0, "0.0"),
      (1, 1, "2.0"),
      (1, 2, "0.0"),
      (1, 3, "4.0")))

    val sparseResult = df.select($"id", vector_posexplode($"vec", mode = "sparse"))
      .as[(Int, Int, Double)]
      .collect()
      .toSeq
    assert(normalizeNaN(sparseResult) === Seq(
      (0, -4, "NaN"),
      (0, 0, "1.0"),
      (0, 2, "3.0"),
      (1, -5, "NaN"),
      (1, 1, "2.0"),
      (1, 3, "4.0"),
      (3, -11, "NaN"),
      (4, -1, "NaN")))

    val schema = df.select(vector_posexplode($"vec")).schema
    assert(schema.simpleString === "struct<index:int,value:double>")

    val generators = df.select(vector_posexplode($"vec")).queryExecution.analyzed
      .flatMap(_.expressions.flatMap(_.collect { case v: VectorPosExplode => v }))
    assert(generators.map(_.prettyName).distinct === Seq("ml_vector_posexplode"))
  }

  test("test vector_dot_product") {
    val df = Seq(
      (Vectors.dense(1.0, 2.0, 3.0), Vectors.dense(4.0, 5.0, 6.0)),
      (Vectors.dense(1.0, 2.0, 3.0), Vectors.sparse(3, Seq((0, 4.0), (2, 6.0)))),
      (Vectors.sparse(3, Seq((0, 1.0), (2, 3.0))), Vectors.dense(4.0, 5.0, 6.0)),
      (Vectors.sparse(3, Seq((0, 1.0), (2, 3.0))),
        Vectors.sparse(3, Seq((0, 4.0), (2, 6.0)))),
      (Vectors.dense(Array.emptyDoubleArray), Vectors.sparse(0, Seq.empty)),
      (null.asInstanceOf[Vector], Vectors.dense(1.0)))
      .toDF("left", "right")

    val result = df.select(vector_dot_product($"left", $"right")).collect().map(_.get(0)).toSeq
    assert(result === Seq(32.0, 22.0, 22.0, 22.0, 0.0, null))
    assert(df.select(vector_dot_product($"left", $"right")).schema.head.dataType.typeName ===
      "double")

    val constantResult = df.limit(4)
      .select(vector_dot_product($"left", Vectors.dense(4.0, 5.0, 6.0)))
      .as[Double]
      .collect()
    assert(constantResult === Array(32.0, 32.0, 22.0, 22.0))
    val sparseConstantResult = df.limit(4)
      .select(vector_dot_product($"left", Vectors.sparse(3, Seq((0, 4.0), (2, 6.0)))))
      .as[Double]
      .collect()
    assert(sparseConstantResult === Array.fill(4)(22.0))

    val error = intercept[IllegalArgumentException] {
      Seq((Vectors.dense(1.0), Vectors.dense(1.0, 2.0)))
        .toDF("left", "right")
        .select(vector_dot_product($"left", $"right"))
        .collect()
    }
    assert(error.getMessage.contains("vectors with non-matching sizes"))
  }

  test("test vector_scale_shift") {
    val df = Seq(
      (Vectors.dense(1.0, 2.0), Array(2.0, 3.0), Array(4.0, 5.0)),
      (Vectors.sparse(2, Seq((0, 1.0))), Array(2.0, 3.0), null),
      (Vectors.dense(1.0, 2.0), null, Array(4.0, 5.0)),
      (Vectors.sparse(2, Seq((0, 1.0))), Array(2.0, 3.0), Array(0.0, 0.0)),
      (Vectors.sparse(2, Seq((0, 1.0))), null, null),
      (null, Array(2.0, 3.0), Array(4.0, 5.0)))
      .toDF("vector", "scale", "shift")

    assert(df.schema("scale").dataType === ArrayType(DoubleType, containsNull = false))
    assert(df.schema("shift").dataType === ArrayType(DoubleType, containsNull = false))
    val transformed = df.select(vector_scale_shift($"vector", $"scale", $"shift"))
    assert(transformed.schema.head.dataType === new VectorUDT)
    assert(transformed.collect().map(_.get(0)).toSeq === Seq(
      Vectors.dense(6.0, 11.0),
      Vectors.sparse(2, Seq((0, 2.0))),
      Vectors.dense(5.0, 7.0),
      Vectors.dense(2.0, 0.0),
      Vectors.sparse(2, Seq((0, 1.0))),
      null))

    val expressions = transformed.queryExecution.analyzed
      .flatMap(_.expressions.flatMap(_.collect { case v: VectorScaleShift => v }))
    assert(expressions.map(_.prettyName).distinct === Seq("ml_vector_scale_shift"))

    val constantResult = df.limit(1)
      .select(vector_scale_shift(
        $"vector",
        Array(2.0, 3.0),
        Array(4.0, 5.0)))
      .first()
      .getAs[Vector](0)
    assert(constantResult === Vectors.dense(6.0, 11.0))

    val cachedScaleResult = df.limit(1)
      .select(vector_scale_shift($"vector", typedLit(Array(2.0, 3.0)), $"shift"))
      .first()
      .getAs[Vector](0)
    assert(cachedScaleResult === Vectors.dense(6.0, 11.0))

    val cachedScaleWithNullShiftResult = df
      .where($"scale".isNotNull && $"shift".isNull)
      .select(vector_scale_shift($"vector", typedLit(Array(2.0, 3.0)), $"shift"))
      .first()
      .getAs[Vector](0)
    assert(cachedScaleWithNullShiftResult === Vectors.sparse(2, Seq((0, 2.0))))

    val cachedShiftResult = df.limit(1)
      .select(vector_scale_shift($"vector", $"scale", typedLit(Array(4.0, 5.0))))
      .first()
      .getAs[Vector](0)
    assert(cachedShiftResult === Vectors.dense(6.0, 11.0))

    val nullScaleWithCachedShiftResult = df
      .where($"scale".isNull && $"shift".isNotNull)
      .select(vector_scale_shift($"vector", $"scale", typedLit(Array(4.0, 5.0))))
      .first()
      .getAs[Vector](0)
    assert(nullScaleWithCachedShiftResult === Vectors.dense(5.0, 7.0))

    val scaleOnlyConstantResult = df.limit(1)
      .select(vector_scale_shift(
        $"vector",
        Array(2.0, 3.0),
        null.asInstanceOf[Array[Double]]))
      .first()
      .getAs[Vector](0)
    assert(scaleOnlyConstantResult === Vectors.dense(2.0, 6.0))

    val shiftOnlyConstantResult = df.limit(1)
      .select(vector_scale_shift(
        $"vector",
        null.asInstanceOf[Array[Double]],
        Array(4.0, 5.0)))
      .first()
      .getAs[Vector](0)
    assert(shiftOnlyConstantResult === Vectors.dense(5.0, 7.0))

    val nullConstantsResult = df.limit(1)
      .select(vector_scale_shift(
        $"vector",
        null.asInstanceOf[Array[Double]],
        null.asInstanceOf[Array[Double]]))
      .first()
      .getAs[Vector](0)
    assert(nullConstantsResult === Vectors.dense(1.0, 2.0))

    val emptyConstantsResult = Seq(Tuple1(Vectors.dense(Array.emptyDoubleArray)))
      .toDF("vector")
      .select(vector_scale_shift($"vector", Array.emptyDoubleArray, Array.emptyDoubleArray))
      .first()
      .getAs[Vector](0)
    assert(emptyConstantsResult === Vectors.dense(Array.emptyDoubleArray))

    val specialValues = Seq(Double.NaN, Double.NegativeInfinity, Double.PositiveInfinity)
    val specialValueRows = specialValues.flatMap { value =>
      Seq(
        (Vectors.dense(value), Array(1.0), Array(0.0)),
        (Vectors.dense(1.0), Array(value), Array(0.0)),
        (Vectors.dense(1.0), Array(1.0), Array(value)))
    }
    val specialValueResults = specialValueRows
      .toDF("vector", "scale", "shift")
      .select(vector_scale_shift($"vector", $"scale", $"shift"))
      .collect()
      .map(_.getAs[Vector](0)(0))
    specialValueResults.zip(specialValues.flatMap(value => Seq.fill(3)(value)))
      .foreach { case (actual, expected) =>
        assert(java.lang.Double.compare(actual, expected) === 0)
      }

    Seq(
      (Array(1.0, 2.0), Array(0.0)),
      (Array(1.0), Array(0.0, 0.0))).foreach { case (scale, shift) =>
      val error = intercept[IllegalArgumentException] {
        Seq((Vectors.dense(1.0), scale, shift))
          .toDF("vector", "scale", "shift")
          .select(vector_scale_shift($"vector", $"scale", $"shift"))
          .collect()
      }
      assert(error.getMessage.contains("inputs with non-matching sizes"))
    }
  }

  test("test get_vector") {
    val df = Seq(
      (Vectors.dense(1.0, 2.0, 3.0), 0),
      (Vectors.dense(1.0, 2.0, 3.0), 1),
      (Vectors.dense(1.0, 2.0, 3.0), 2),
      (Vectors.sparse(3, Seq((0, -1.0))), 0),
      (Vectors.sparse(3, Seq((0, -1.0))), 1),
      (Vectors.sparse(3, Seq((0, -1.0))), 2)
    ).toDF("vec", "idx")

    val result = df.select(vector_get(col("vec"), col("idx"))).as[Double].collect()
    assert(result === Array(1.0, 2.0, 3.0, -1.0, 0.0, 0.0))
  }

  test("test array_argmax") {
    val df = Seq(
      Tuple1.apply(Array(1.0, 2.0, 3.0)),
      Tuple1.apply(Array(1.0, 3.0, 2.0)),
      Tuple1.apply(Array(3.0, 2.0, 1.0)),
      Tuple1.apply(Array(1.0, 3.0, 3.0)),
      Tuple1.apply(Array(3.0, 3.0, 3.0)),
      Tuple1.apply(Array.emptyDoubleArray)
    ).toDF("arr")

    val result = df.select(array_argmax(col("arr"))).as[Int].collect()
    assert(result === Array(2, 1, 0, 1, 0, -1))
  }

  test("wrap and unwrap vector and matrix UDT columns") {
    val oldVector = OldVectors.sparse(3, Array(1), Array(2.0))
    val oldVectorDF = Seq(Tuple1(oldVector)).toDF("value")
    checkWrapUDTConversion(
      oldVectorDF,
      new OldVectorUDT,
      oldVector)
    checkWrapUDTConversion(
      oldVectorDF,
      new VectorUDT,
      oldVector.asML)
    checkWrapUDTTypeMismatch(
      oldVectorDF,
      new OldMatrixUDT)
    checkWrapUDTTypeMismatch(
      oldVectorDF,
      new MatrixUDT)

    val mlVector = Vectors.dense(1.0, 2.0)
    val mlVectorDF = Seq(Tuple1(mlVector)).toDF("value")
    checkWrapUDTConversion(
      mlVectorDF,
      new VectorUDT,
      mlVector)
    checkWrapUDTConversion(
      mlVectorDF,
      new OldVectorUDT,
      OldVectors.fromML(mlVector))
    checkWrapUDTTypeMismatch(
      mlVectorDF,
      new OldMatrixUDT)
    checkWrapUDTTypeMismatch(
      mlVectorDF,
      new MatrixUDT)

    val oldMatrix = OldMatrices.dense(2, 2, Array(1.0, 2.0, 3.0, 4.0))
    val oldMatrixDF = Seq(Tuple1(oldMatrix)).toDF("value")
    checkWrapUDTConversion(
      oldMatrixDF,
      new OldMatrixUDT,
      oldMatrix)
    checkWrapUDTConversion(
      oldMatrixDF,
      new MatrixUDT,
      oldMatrix.asML)
    checkWrapUDTTypeMismatch(
      oldMatrixDF,
      new OldVectorUDT)
    checkWrapUDTTypeMismatch(
      oldMatrixDF,
      new VectorUDT)

    val mlMatrix = Matrices.dense(2, 2, Array(1.0, 2.0, 3.0, 4.0))
    val mlMatrixDF = Seq(Tuple1(mlMatrix)).toDF("value")
    checkWrapUDTConversion(
      mlMatrixDF,
      new MatrixUDT,
      mlMatrix)
    checkWrapUDTConversion(
      mlMatrixDF,
      new OldMatrixUDT,
      OldMatrices.fromML(mlMatrix))
    checkWrapUDTTypeMismatch(
      mlMatrixDF,
      new OldVectorUDT)
    checkWrapUDTTypeMismatch(
      mlMatrixDF,
      new VectorUDT)
  }

  test("wrap and unwrap nullable vector UDT columns") {
    val oldVector = OldVectors.sparse(3, Array(1), Array(2.0))
    checkNullableWrapUDTConversion(
      oldVector,
      new OldVectorUDT,
      new VectorUDT,
      oldVector.asML)

    val mlVector = Vectors.dense(1.0, 2.0)
    checkNullableWrapUDTConversion(
      mlVector,
      new VectorUDT,
      new OldVectorUDT,
      OldVectors.fromML(mlVector))
  }
}
