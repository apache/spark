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

import java.time.Year
import java.util.Arrays

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.catalyst.expressions.{Cast, CodegenObjectFactoryMode, ExpressionEvalHelper, Literal, SpecificInternalRow}
import org.apache.spark.sql.catalyst.expressions.aggregate.CollectList
import org.apache.spark.sql.execution.datasources.parquet.ParquetTest
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

private[sql] case class MyLabeledPoint(label: Double, features: TestUDT.MyDenseVector) {
  def getLabel: Double = label
  def getFeatures: TestUDT.MyDenseVector = features
}

private[sql] case class FooWithDate(year: Year, s: String, i: Int)

private[sql] class YearUDT extends UserDefinedType[Year] {
  override def sqlType: DataType = IntegerType

  override def serialize(obj: Year): Int = {
    obj.getValue
  }

  def deserialize(datum: Any): Year = datum match {
    case value: Int => Year.of(value)
  }

  override def userClass: Class[Year] = classOf[Year]

  private[spark] override def asNullable: YearUDT = this
}

class UserDefinedTypeSuite extends SharedSparkSession with ParquetTest
    with ExpressionEvalHelper {
  import testImplicits._

  private lazy val pointsRDD = Seq(
    MyLabeledPoint(1.0, new TestUDT.MyDenseVector(Array(0.1, 1.0))),
    MyLabeledPoint(0.0, new TestUDT.MyDenseVector(Array(0.2, 2.0)))).toDF()

  private lazy val pointsRDD2 = Seq(
    MyLabeledPoint(1.0, new TestUDT.MyDenseVector(Array(0.1, 1.0))),
    MyLabeledPoint(0.0, new TestUDT.MyDenseVector(Array(0.3, 3.0)))).toDF()


  test("SPARK-32090: equal") {
    val udt1 = new ExampleBaseTypeUDT
    val udt2 = new ExampleSubTypeUDT
    val udt3 = new ExampleSubTypeUDT
    assert(udt1 !== udt2)
    assert(udt2 !== udt1)
    assert(udt2 === udt3)
    assert(udt3 === udt2)
  }

  test("SPARK-32090: acceptsType") {
    val udt1 = new ExampleBaseTypeUDT
    val udt2 = new ExampleSubTypeUDT
    assert(udt1.acceptsType(udt2))
    assert(!udt2.acceptsType(udt1))
  }

  test("register user type: MyDenseVector for MyLabeledPoint") {
    val labels: RDD[Double] = pointsRDD.select($"label").rdd.map { case Row(v: Double) => v }
    val labelsArrays: Array[Double] = labels.collect()
    assert(labelsArrays.length === 2)
    assert(labelsArrays.contains(1.0))
    assert(labelsArrays.contains(0.0))

    val features: RDD[TestUDT.MyDenseVector] =
      pointsRDD.select($"features").rdd.map { case Row(v: TestUDT.MyDenseVector) => v }
    val featuresArrays: Array[TestUDT.MyDenseVector] = features.collect()
    assert(featuresArrays.length === 2)
    assert(featuresArrays.contains(new TestUDT.MyDenseVector(Array(0.1, 1.0))))
    assert(featuresArrays.contains(new TestUDT.MyDenseVector(Array(0.2, 2.0))))
  }

  test("UDTs and UDFs") {
    withTempView("points") {
      spark.udf.register("testType",
        (d: TestUDT.MyDenseVector) => d.isInstanceOf[TestUDT.MyDenseVector])
      pointsRDD.createOrReplaceTempView("points")
      checkAnswer(
        sql("SELECT testType(features) from points"),
        Seq(Row(true), Row(true)))
    }
  }

  testStandardAndLegacyModes("UDTs with Parquet") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      pointsRDD.write.parquet(path)
      checkAnswer(
        spark.read.parquet(path),
        Seq(
          Row(1.0, new TestUDT.MyDenseVector(Array(0.1, 1.0))),
          Row(0.0, new TestUDT.MyDenseVector(Array(0.2, 2.0)))))
    }
  }

  testStandardAndLegacyModes("Repartition UDTs with Parquet") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      pointsRDD.repartition(1).write.parquet(path)
      checkAnswer(
        spark.read.parquet(path),
        Seq(
          Row(1.0, new TestUDT.MyDenseVector(Array(0.1, 1.0))),
          Row(0.0, new TestUDT.MyDenseVector(Array(0.2, 2.0)))))
    }
  }

  // Tests to make sure that all operators correctly convert types on the way out.
  test("Local UDTs") {
    val vec = new TestUDT.MyDenseVector(Array(0.1, 1.0))
    val df = Seq((1, vec)).toDF("int", "vec")
    assert(vec === df.collect()(0).getAs[TestUDT.MyDenseVector](1))
    assert(vec === df.take(1)(0).getAs[TestUDT.MyDenseVector](1))
    checkAnswer(df.limit(1).groupBy($"int").agg(first($"vec")), Row(1, vec))
    checkAnswer(df.orderBy($"int").limit(1).groupBy($"int")
      .agg(first($"vec")), Row(1, vec))
  }

  test("UDTs with JSON") {
    val data = Seq(
      "{\"id\":1,\"vec\":[1.1,2.2,3.3,4.4]}",
      "{\"id\":2,\"vec\":[2.25,4.5,8.75]}"
    )
    val schema = StructType(Seq(
      StructField("id", IntegerType, false),
      StructField("vec", new TestUDT.MyDenseVectorUDT, false)
    ))

    val jsonRDD = spark.read.schema(schema).json(data.toDS())
    checkAnswer(
      jsonRDD,
      Row(1, new TestUDT.MyDenseVector(Array(1.1, 2.2, 3.3, 4.4))) ::
        Row(2, new TestUDT.MyDenseVector(Array(2.25, 4.5, 8.75))) ::
        Nil
    )
  }

  test("UDTs with JSON and Dataset") {
    val data = Seq(
      "{\"id\":1,\"vec\":[1.1,2.2,3.3,4.4]}",
      "{\"id\":2,\"vec\":[2.25,4.5,8.75]}"
    )

    val schema = StructType(Seq(
      StructField("id", IntegerType, false),
      StructField("vec", new TestUDT.MyDenseVectorUDT, false)
    ))

    val jsonDataset = spark.read.schema(schema).json(data.toDS())
      .as[(Int, TestUDT.MyDenseVector)]
    checkDataset(
      jsonDataset,
      (1, new TestUDT.MyDenseVector(Array(1.1, 2.2, 3.3, 4.4))),
      (2, new TestUDT.MyDenseVector(Array(2.25, 4.5, 8.75)))
    )
  }

  test("SPARK-10472 UserDefinedType.typeName") {
    assert(IntegerType.typeName === "integer")
    assert(new TestUDT.MyDenseVectorUDT().typeName === "mydensevector")
  }

  test("Catalyst type converter null handling for UDTs") {
    val udt = new TestUDT.MyDenseVectorUDT()
    val toScalaConverter = CatalystTypeConverters.createToScalaConverter(udt)
    assert(toScalaConverter(null) === null)

    val toCatalystConverter = CatalystTypeConverters.createToCatalystConverter(udt)
    assert(toCatalystConverter(null) === null)
  }

  test("SPARK-15658: Analysis exception if Dataset.map returns UDT object") {
    // call `collect` to make sure this query can pass analysis.
    pointsRDD.as[MyLabeledPoint].map(_.copy(label = 2.0)).collect()
  }

  test("SPARK-19311: UDFs disregard UDT type hierarchy") {
    UDTRegistration.register(classOf[IExampleBaseType].getName,
      classOf[ExampleBaseTypeUDT].getName)
    UDTRegistration.register(classOf[IExampleSubType].getName,
      classOf[ExampleSubTypeUDT].getName)

    // UDF that returns a base class object
    sqlContext.udf.register("doUDF", (param: Int) => {
      new ExampleBaseClass(param)
    }: IExampleBaseType)

    // UDF that returns a derived class object
    sqlContext.udf.register("doSubTypeUDF", (param: Int) => {
      new ExampleSubClass(param)
    }: IExampleSubType)

    // UDF that takes a base class object as parameter
    sqlContext.udf.register("doOtherUDF", (obj: IExampleBaseType) => {
      obj.field
    }: Int)

    // this worked already before the fix SPARK-19311:
    // return type of doUDF equals parameter type of doOtherUDF
    checkAnswer(sql("SELECT doOtherUDF(doUDF(41))"), Row(41) :: Nil)

    // this one passes only with the fix SPARK-19311:
    // return type of doSubUDF is a subtype of the parameter type of doOtherUDF
    checkAnswer(sql("SELECT doOtherUDF(doSubTypeUDF(42))"), Row(42) :: Nil)
  }

  test("except on UDT") {
    checkAnswer(
      pointsRDD.except(pointsRDD2),
      Seq(Row(0.0, new TestUDT.MyDenseVector(Array(0.2, 2.0)))))
  }

  test("SPARK-23054 Cast UserDefinedType to string") {
    val udt = new TestUDT.MyDenseVectorUDT()
    val vector = new TestUDT.MyDenseVector(Array(1.0, 3.0, 5.0, 7.0, 9.0))
    val data = udt.serialize(vector)
    val ret = Cast(Literal(data, udt), StringType, None)
    checkEvaluation(ret, "(1.0, 3.0, 5.0, 7.0, 9.0)")
  }

  test("SPARK-52583: Cast UserDefinedType to string with custom stringifyValue") {
    val udt = new TestUDT.MyDenseVectorUDT() {
      override def stringifyValue(obj: Any): String = {
        val v = obj.asInstanceOf[TestUDT.MyDenseVector]
        v.toString.stripPrefix("(").stripSuffix(")")
      }
    }
    val vector = new TestUDT.MyDenseVector(Array(1.0, 3.0, 5.0, 7.0, 9.0))
    val data = udt.serialize(vector)
    val ret = Cast(Literal(data, udt), StringType, None)
    checkEvaluation(ret, "1.0, 3.0, 5.0, 7.0, 9.0")
  }

  test("SPARK-28497 Can't up cast UserDefinedType to string") {
    val udt = new TestUDT.MyDenseVectorUDT()
    assert(!Cast.canUpCast(udt, StringType))
  }

  test("typeof user defined type") {
    val schema = new StructType().add("a", new TestUDT.MyDenseVectorUDT())
    val data = Arrays.asList(
      RowFactory.create(new TestUDT.MyDenseVector(Array(1.0, 3.0, 5.0, 7.0, 9.0))))
    checkAnswer(spark.createDataFrame(data, schema).selectExpr("typeof(a)"),
      Seq(Row("array<double>")))
  }

  test("SPARK-30993: UserDefinedType matched to fixed length SQL type shouldn't be corrupted") {
    def concatFoo(a: FooWithDate, b: FooWithDate): FooWithDate = {
      FooWithDate(b.year, a.s + b.s, a.i)
    }

    UDTRegistration.register(classOf[Year].getName, classOf[YearUDT].getName)

    val year = Year.now()
    val inputDS = List(FooWithDate(year, "Foo", 1), FooWithDate(year, "Foo", 3),
      FooWithDate(year, "Foo", 3)).toDS()
    val agg = inputDS.groupByKey(x => x.i).mapGroups((_, iter) => iter.reduce(concatFoo))
    val result = agg.collect()

    assert(result.toSet === Set(FooWithDate(year, "FooFoo", 3), FooWithDate(year, "Foo", 1)))
  }

  test("SPARK-59717: group by a UserDefinedType column backed by a primitive type") {
    UDTRegistration.register(classOf[Year].getName, classOf[YearUDT].getName)

    val y1 = Year.of(2024)
    val y2 = Year.of(2025)
    val df = Seq((y1, 1), (y2, 2), (y1, 3)).toDF("y", "v")
    Seq("false", "true").foreach { vectorized =>
      withSQLConf(
        SQLConf.ENABLE_TWOLEVEL_AGG_MAP.key -> "true",
        SQLConf.ENABLE_VECTORIZED_HASH_MAP.key -> vectorized) {
        checkAnswer(df.groupBy("y").agg(sum("v")), Row(y1, 4L) :: Row(y2, 2L) :: Nil)
        checkAnswer(df.select("y").distinct(), Row(y1) :: Row(y2) :: Nil)
      }
    }
  }

  test("SPARK-62803: array_agg ordered by its own user-defined type value") {
    UDTRegistration.register(classOf[Year].getName, classOf[YearUDT].getName)

    val df = Seq(2025, 2023, 2024, 2023).map(y => (Year.of(y), y)).toDF("y", "v")
    val ascending = Seq(2023, 2023, 2024, 2025).map(Year.of)
    Seq(
      "array_agg(y ORDER BY y)" -> ascending,
      "array_agg(y) WITHIN GROUP (ORDER BY y DESC)" -> ascending.reverse,
      "array_agg(DISTINCT y ORDER BY y)" -> ascending.distinct
    ).foreach { case (agg, expected) =>
      val query = df.selectExpr(agg)
      // Ordered by the value itself, so the buffer sorts the UDT values by their SQL type.
      val collectLists = query.queryExecution.analyzed.flatMap(_.expressions)
        .flatMap(_.collect { case c: CollectList => c })
      assert(collectLists.map(_.needSaveOrderValue) == Seq(false), query.queryExecution.analyzed)
      checkAnswer(query, Row(expected))
    }
  }

  test("Test unwrap_udt function") {
    val unwrappedFeatures = pointsRDD.select(unwrap_udt(col("features")))
      .rdd.map { (row: Row) => row.getAs[Seq[Double]](0).toArray }
    val unwrappedFeaturesArrays: Array[Array[Double]] = unwrappedFeatures.collect()
    assert(unwrappedFeaturesArrays.length === 2)

    assert(Arrays.equals(unwrappedFeaturesArrays(0), Array(0.1, 1.0)))
    assert(Arrays.equals(unwrappedFeaturesArrays(1), Array(0.2, 2.0)))
  }

  test("Test wrap_udt function") {
    val udt = new TestUDT.MyDenseVectorUDT()
    val df = Seq(Array(0.1, 1.0), Array(0.2, 2.0)).toDF("features")
    val wrappedFeatures = df.select(wrap_udt(col("features"), udt).as("features"))

    assert(wrappedFeatures.schema("features").dataType === udt)
    checkAnswer(
      wrappedFeatures,
      Seq(
        Row(new TestUDT.MyDenseVector(Array(0.1, 1.0))),
        Row(new TestUDT.MyDenseVector(Array(0.2, 2.0)))))
  }

  test("Test unwrap_udt and wrap_udt round trip") {
    val udt = new TestUDT.MyDenseVectorUDT()
    val roundTrip = pointsRDD.select(wrap_udt(unwrap_udt(col("features")), udt).as("features"))

    assert(roundTrip.schema("features").dataType === udt)
    checkAnswer(
      roundTrip,
      Seq(
        Row(new TestUDT.MyDenseVector(Array(0.1, 1.0))),
        Row(new TestUDT.MyDenseVector(Array(0.2, 2.0)))))
  }

  test("SPARK-46289: UDT ordering") {
    val settings = Seq(
      ("true", CodegenObjectFactoryMode.CODEGEN_ONLY.toString),
      ("false", CodegenObjectFactoryMode.NO_CODEGEN.toString))
    withTempView("v1") {
      pointsRDD.createOrReplaceTempView("v1")
      for ((wsSetting, cgSetting) <- settings) {
        withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wsSetting,
          SQLConf.CODEGEN_FACTORY_MODE.key -> cgSetting) {
          val df = sql("select label from v1 order by features")
          checkAnswer(df, Row(1.0) :: Row(0.0) :: Nil)
        }
      }
    }
  }

  test("SPARK-63221: compare NaN in a UDT over DOUBLE as in a DOUBLE column") {
    def createView(name: String, columns: Seq[String], rows: Seq[Double]*): Unit = {
      val data = rows.map(values => Row.fromSeq(values.map(WrappedDouble(_))))
      val schema = StructType(columns.map(StructField(_, new WrappedDoubleUDT)))
      spark.createDataFrame(spark.sparkContext.parallelize(data, 1), schema)
        .createOrReplaceTempView(name)
    }
    def wrapped(values: Double*): Seq[Row] = values.map(v => Row(WrappedDouble(v)))
    val nan = Double.NaN

    withTempView("e", "o", "j", "w") {
      createView("e", Seq("a", "b"), Seq(nan, nan), Seq(nan, 1.0), Seq(1.0, nan))
      createView("o", Seq("v"), Seq(nan), Seq(1.0), Seq(2.0), Seq(nan), Seq(0.5))
      createView("j", Seq("v"), Seq(1.0), Seq(nan), Seq(2.0))
      createView("w", Seq("v"), Seq(nan), Seq(1.0), Seq(nan))

      Seq("true", "false").foreach { wholeStage =>
        withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
            SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString,
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
          checkAnswer(
            sql("SELECT a = b, a <=> b, a IN (b), a < b, a > b, a BETWEEN b AND b FROM e"),
            Seq(
              Row(true, true, true, false, false, true),
              Row(false, false, false, false, true, false),
              Row(false, false, false, true, false, false)))
          checkAnswer(sql("SELECT v FROM o ORDER BY v"), wrapped(0.5, 1.0, 2.0, nan, nan))
          checkAnswer(
            sql("SELECT max(v), min(v) FROM o"),
            Row(WrappedDouble(nan), WrappedDouble(0.5)))
          checkAnswer(
            sql("SELECT max_by(v, v), min_by(v, v) FROM j"),
            Row(WrappedDouble(nan), WrappedDouble(1.0)))
          checkAnswer(
            sql("SELECT rank() OVER (ORDER BY v), v FROM w"),
            Seq(Row(1, WrappedDouble(1.0)), Row(2, WrappedDouble(nan)), Row(2, WrappedDouble(nan))))

          val joined = sql("SELECT /*+ MERGE(y) */ count(*) FROM j x JOIN j y ON x.v = y.v")
          checkAnswer(joined, Row(3))
          assert(joined.queryExecution.executedPlan.collect {
            case j: SortMergeJoinExec => j
          }.size == 1)
        }
      }
    }
  }

  test("SPARK-52666: Map UDT to correct MutableValue in SpecificInternalRow") {
    val udt = new YearUDT()
    val row = new SpecificInternalRow(Seq(udt))
    row.setInt(0, udt.serialize(Year.of(2018)))
    assert(row.getInt(0) == 2018)
  }

  test("SPARK-52694: Add Encoders#udt") {
    val udt = new YearUDT()
    implicit val yearEncoder: Encoder[Year] = Encoders.udt(udt)
    val ds = spark.createDataset(Seq(Year.of(2018), Year.of(2019)))
    assert(ds.schema.head.dataType == udt)
    checkAnswer(ds.toDF("year"), Seq(Row(Year.of(2018)), Row(Year.of(2019))))
    checkDataset(
      spark.range(10).map(i => Year.of(i.toInt + 2018)),
      (0 to 9).map(i => Year.of(i + 2018)): _*)
  }

  test("SPARK-53518: No truncation for catalogString of User Defined Type") {
    withSQLConf(SQLConf.MAX_TO_STRING_FIELDS.key -> "3") {
      val string = new ExampleIntRowUDT(4).catalogString
      assert(string == "struct<col0:int,col1:int,col2:int,col3:int>")
    }
  }
}
