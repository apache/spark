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

import scala.reflect.runtime.universe.TypeTag

import org.apache.spark.{SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.catalyst.DefinedByConstructorParams
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.objects.MapObjects
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{
  ArrayType, BooleanType, CalendarIntervalType, Decimal, DoubleType, FloatType, IntegerType,
  LongType, MapType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.CalendarInterval

/**
 * A test suite to test DataFrame/SQL functionalities with complex types (i.e. array, struct, map).
 */
class DataFrameComplexTypeSuite extends SharedSparkSession {
  import testImplicits._

  test("ArrayTransform with scan input") {
    withTempPath { f =>
      spark.sql("select array(array(1, null, 3), array(4, 5, null), array(null, 8, 9)) as a")
        .write.parquet(f.getAbsolutePath)
      val df = spark.read.parquet(f.getAbsolutePath).selectExpr("transform(a, (x, i) -> x)")
      checkAnswer(df, Row(Seq(Seq(1, null, 3), Seq(4, 5, null), Seq(null, 8, 9))))
    }
  }

  test("UDF on struct") {
    val f = udf((a: String) => a)
    val df = sparkContext.parallelize(Seq((1, 1))).toDF("a", "b")
    df.select(struct($"a").as("s")).select(f($"s.a")).collect()
  }

  test("UDF on named_struct") {
    val f = udf((a: String) => a)
    val df = sparkContext.parallelize(Seq((1, 1))).toDF("a", "b")
    df.selectExpr("named_struct('a', a) s").select(f($"s.a")).collect()
  }

  test("UDF on array") {
    val f = udf((a: String) => a)
    val df = sparkContext.parallelize(Seq((1, 1))).toDF("a", "b")
    df.select(array($"a").as("s")).select(f($"s".getItem(0))).collect()
  }

  test("UDF on map") {
    val f = udf((a: String) => a)
    val df = Seq("a" -> 1).toDF("a", "b")
    df.select(map($"a", $"b").as("s")).select(f($"s".getItem("a"))).collect()
  }

  test("SPARK-53635 array of structure to Seq[Row]") {
    val f = udf((items: Seq[Row], num: Int) => items.length + num)
    val df = spark.sql("SELECT array(struct(1 as a), struct(2 as a), struct(3 as a)) as items")
    val result = df.select(f($"items", lit(3)).alias("countNum")).collect()
    assert(result.length == 1)
    assert(result(0).getAs[Int]("countNum") == 6)
  }

  test("SPARK-12477 accessing null element in array field") {
    val df = sparkContext.parallelize(Seq((Seq("val1", null, "val2"),
      Seq(Some(1), None, Some(2))))).toDF("s", "i")
    val nullStringRow = df.selectExpr("s[1]").collect()(0)
    assert(nullStringRow == org.apache.spark.sql.Row(null))
    val nullIntRow = df.selectExpr("i[1]").collect()(0)
    assert(nullIntRow == org.apache.spark.sql.Row(null))
  }

  test("SPARK-15285 Generated SpecificSafeProjection.apply method grows beyond 64KB") {
    val ds100_5 = Seq(S100_5()).toDS()
    ds100_5.rdd.count()
  }

  test("SPARK-29503 nest unsafe struct inside safe array") {
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      val df = spark.sparkContext.parallelize(Seq(Seq(1, 2, 3))).toDF("items")

      // items: Seq[Int] => items.map { item => Seq(Struct(item)) }
      val result = df.select(
        Column(MapObjects(
          (item: Expression) => array(struct(Column(item))).expr,
          $"items".expr,
          df.schema("items").dataType.asInstanceOf[ArrayType].elementType
        )) as "items"
      ).collect()

      assert(result.length === 1)
      assert(result === Row(Seq(Seq(Row(1)), Seq(Row(2)), Seq(Row(3)))) :: Nil)
    }
  }

  test("access complex data") {
    assert(complexData.filter(complexData("a").getItem(0) === 2).count() == 1)
    if (!conf.ansiEnabled) {
      assert(complexData.filter(complexData("m").getItem("1") === 1).count() == 1)
    }
    assert(complexData.filter(complexData("s").getField("key") === 1).count() == 1)
  }

  test("SPARK-7133: Implement struct, array, and map field accessor") {
    assert(complexData.filter(complexData("a")(0) === 2).count() == 1)
    if (!conf.ansiEnabled) {
      assert(complexData.filter(complexData("m")("1") === 1).count() == 1)
    }
    assert(complexData.filter(complexData("s")("key") === 1).count() == 1)
    assert(complexData.filter(complexData("m")(complexData("s")("value")) === 1).count() == 1)
    assert(complexData.filter(complexData("a")(complexData("s")("key")) === 1).count() == 1)
  }

  test("SPARK-24313: access map with binary keys") {
    val mapWithBinaryKey = map(lit(Array[Byte](1.toByte)), lit(1))
    checkAnswer(spark.range(1).select(mapWithBinaryKey.getItem(Array[Byte](1.toByte))), Row(1))
  }

  test("SPARK-61239: access a map with an integral key of a wider type than the map keys") {
    withTable("t") {
      // Read the maps and the keys from a table, so that the lookups are not constant folded.
      // Each key that is out of the range of a map key type wraps around to 44 in that type:
      // 300 and -212 in TINYINT, 65580 in TINYINT and SMALLINT, 4294967340 in all three.
      sql(
        """CREATE TABLE t USING parquet AS SELECT
          |  map(CAST(1 AS TINYINT), 'a', CAST(44 AS TINYINT), 'b') AS m8,
          |  map(CAST(1 AS SMALLINT), 'a', CAST(44 AS SMALLINT), 'b') AS m16,
          |  map(1, 'a', 44, 'b') AS m32,
          |  k,
          |  TRY_CAST(k AS INT) AS ki
          |FROM VALUES (1L), (44L), (300L), (-212L), (65580L), (4294967340L), (NULL) AS v(k)
          |""".stripMargin)
      val t = spark.table("t")
      val values = Seq("a", "b", null, null, null, null, null)
      val keys = Seq[java.lang.Long](1L, 44L, 300L, -212L, 65580L, 4294967340L, null)
      val expected = keys.zip(values).map { case (k, v) => Row(k, v, v, v, v, v) }

      Seq(true, false).foreach { ansi =>
        Seq(
          ("true", CodegenObjectFactoryMode.CODEGEN_ONLY),
          ("false", CodegenObjectFactoryMode.NO_CODEGEN)).foreach { case (wholeStage, mode) =>
          withSQLConf(
              SQLConf.ANSI_ENABLED.key -> ansi.toString,
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
              SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString) {
            checkAnswer(
              sql("SELECT k, m8[k], m16[k], m32[k], m8[ki], m16[ki] FROM t"),
              expected)
            checkAnswer(
              t.select($"k", $"m8"($"k"), $"m16".getItem($"k"), $"m32"($"k"), $"m8"($"ki"),
                $"m16".getItem($"ki")),
              expected)
            checkAnswer(
              sql("SELECT m8[300], m8[-212], m16[65580], m32[4294967340L], m8[44], m32[44L] " +
                "FROM t WHERE k = 1"),
              Row(null, null, null, null, "b", "b"))
            checkAnswer(
              t.where($"k" === 1).select($"m8"(300), $"m16".getItem(65580), $"m32"(4294967340L),
                $"m8"(44L)),
              Row(null, null, null, "b"))
          }
        }
      }
    }
  }

  test("SPARK-37855: IllegalStateException when transforming an array inside a nested struct") {
    def makeInput(): DataFrame = {
      val innerElement1 = Row(3, 3.12)
      val innerElement2 = Row(4, 2.1)
      val innerElement3 = Row(1, 985.2)
      val innerElement4 = Row(10, 757548.0)
      val innerElement5 = Row(1223, 0.665)

      val outerElement1 = Row(1, Row(List(innerElement1, innerElement2)))
      val outerElement2 = Row(2, Row(List(innerElement3)))
      val outerElement3 = Row(3, Row(List(innerElement4, innerElement5)))

      val data = Seq(
        Row("row1", List(outerElement1)),
        Row("row2", List(outerElement2, outerElement3))
      )

      val schema = new StructType()
        .add("name", StringType)
        .add("outer_array", ArrayType(new StructType()
          .add("id", IntegerType)
          .add("inner_array_struct", new StructType()
            .add("inner_array", ArrayType(new StructType()
              .add("id", IntegerType)
              .add("value", DoubleType)
            ))
          )
        ))

      spark.createDataFrame(spark.sparkContext.parallelize(data), schema)
    }

    val df = makeInput().limit(2)

    val res = df.withColumn("extracted", transform(
      col("outer_array"),
      c1 => {
        struct(
          c1.getField("id").alias("outer_id"),
          transform(
            c1.getField("inner_array_struct").getField("inner_array"),
            c2 => {
              struct(
                c2.getField("value").alias("inner_value")
              )
            }
          )
        )
      }
    ))

    assert(res.collect().length == 2)
  }

  test("SPARK-39293: The accumulator of ArrayAggregate to handle complex types properly") {
    val reverse = udf((s: String) => s.reverse)

    val df = Seq(Array("abc", "def")).toDF("array")
    val testArray = df.select(
      aggregate(
        col("array"),
        array().cast("array<string>"),
        (acc, s) => concat(acc, array(reverse(s)))))
    checkAnswer(testArray, Row(Array("cba", "fed")) :: Nil)

    val testMap = df.select(
      aggregate(
        col("array"),
        map().cast("map<string, string>"),
        (acc, s) => map_concat(acc, map(s, reverse(s)))))
    checkAnswer(testMap, Row(Map("abc" -> "cba", "def" -> "fed")) :: Nil)
  }

  test("ArrayAggregate codegen respects widened accumulator nested nullability") {
    val queries = Seq(
      """
        |SELECT aggregate(
        |  array(1),
        |  array(1),
        |  (acc, x) -> array(CAST(NULL AS INT)),
        |  acc -> acc[0])
        |""".stripMargin,
      """
        |SELECT aggregate(
        |  array(1),
        |  map(1, 1),
        |  (acc, x) -> map(1, CAST(NULL AS INT)),
        |  acc -> acc[1])
        |""".stripMargin)

    Seq(CodegenObjectFactoryMode.CODEGEN_ONLY, CodegenObjectFactoryMode.NO_CODEGEN).foreach {
      codegenMode =>
        withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode.toString) {
          queries.foreach { query =>
            checkAnswer(sql(query), Row(null))
          }
        }
    }
  }

  test("ArrayAggregate resolves nested lambda arguments before inspecting their types") {
    val positionType = StructType(Seq(
      StructField("turn_idx", LongType, nullable = false),
      StructField("turn_kind", StringType, nullable = false),
      StructField("start_message_index", LongType, nullable = false),
      StructField("previous_start_message_index", LongType, nullable = true)))
    val positionsType = ArrayType(positionType, containsNull = false)
    val messages = array(struct(
      lit("user").as("turn_kind"),
      lit(0L).as("message_index")))
    val candidates = filter(
      transform(messages, message => struct(
        message.getField("turn_kind").as("turn_kind"),
        message.getField("message_index").as("message_index"))),
      candidate => candidate.getField("turn_kind").isNotNull)
    // The aggregate first sees `candidates` with its transform/filter lambdas still unbound. Those
    // argument expressions must resolve before the aggregate inspects their complex data types.
    val lastPosition = aggregate(
      candidates,
      array().cast(positionsType),
      (positions, candidate) => {
        val previousPosition = try_element_at(positions, lit(-1))
        when(
          previousPosition.getField("turn_kind").eqNullSafe(candidate.getField("turn_kind")),
          positions).otherwise(
          concat(positions, array(struct(
            (size(positions).cast(LongType) + 1L).as("turn_idx"),
            candidate.getField("turn_kind").as("turn_kind"),
            candidate.getField("message_index").as("start_message_index"),
            previousPosition.getField("start_message_index")
              .as("previous_start_message_index")))))
      },
      positions => try_element_at(positions, lit(-1)))

    checkAnswer(
      spark.range(1).select(lastPosition),
      Row(Row(1L, "user", 0L, null)))
  }

  test("SPARK-31552: array encoder with different types") {
    // primitives
    val booleans = Array(true, false)
    checkAnswer(Seq(booleans).toDF(), Row(booleans))

    val bytes = Array(1.toByte, 2.toByte)
    checkAnswer(Seq(bytes).toDF(), Row(bytes))
    val shorts = Array(1.toShort, 2.toShort)
    checkAnswer(Seq(shorts).toDF(), Row(shorts))
    val ints = Array(1, 2)
    checkAnswer(Seq(ints).toDF(), Row(ints))
    val longs = Array(1L, 2L)
    checkAnswer(Seq(longs).toDF(), Row(longs))

    val floats = Array(1.0F, 2.0F)
    checkAnswer(Seq(floats).toDF(), Row(floats))
    val doubles = Array(1.0D, 2.0D)
    checkAnswer(Seq(doubles).toDF(), Row(doubles))

    val strings = Array("2020-04-24", "2020-04-25")
    checkAnswer(Seq(strings).toDF(), Row(strings))

    // tuples
    val decOne = Decimal(1, 38, 18)
    val decTwo = Decimal(2, 38, 18)
    val tuple1 = (1, 2.2, "3.33", decOne, Date.valueOf("2012-11-22"))
    val tuple2 = (2, 3.3, "4.44", decTwo, Date.valueOf("2022-11-22"))
    checkAnswer(Seq(Array(tuple1, tuple2)).toDF(), Seq(Seq(tuple1, tuple2)).toDF())

    // case classes
    val gbks = Array(GroupByKey(1, 2), GroupByKey(4, 5))
    checkAnswer(Seq(gbks).toDF(), Row(Array(Row(1, 2), Row(4, 5))))

    // We can move this implicit def to [[SQLImplicits]] when we eventually make fully
    // support for array encoder like Seq and Set
    // For now cases below, decimal/datetime/interval/binary/nested types, etc,
    // are not supported by array
    implicit def newArrayEncoder[T <: Array[_] : TypeTag]: Encoder[T] = ExpressionEncoder()

    // decimals
    val decSpark = Array(decOne, decTwo)
    val decScala = decSpark.map(_.toBigDecimal)
    val decJava = decSpark.map(_.toJavaBigDecimal)
    checkAnswer(Seq(decSpark).toDF(), Row(decJava))
    checkAnswer(Seq(decScala).toDF(), Row(decJava))
    checkAnswer(Seq(decJava).toDF(), Row(decJava))

    // datetimes and intervals
    val dates = strings.map(Date.valueOf)
    checkAnswer(Seq(dates).toDF(), Row(dates))
    val localDates = dates.map(d => DateTimeUtils.daysToLocalDate(DateTimeUtils.fromJavaDate(d)))
    checkAnswer(Seq(localDates).toDF(), Row(dates))

    val timestamps =
      Array(Timestamp.valueOf("2020-04-24 12:34:56"), Timestamp.valueOf("2020-04-24 11:22:33"))
    checkAnswer(Seq(timestamps).toDF(), Row(timestamps))
    val instants =
      timestamps.map(t => DateTimeUtils.microsToInstant(DateTimeUtils.fromJavaTimestamp(t)))
    checkAnswer(Seq(instants).toDF(), Row(timestamps))

    val intervals = Array(new CalendarInterval(1, 2, 3), new CalendarInterval(4, 5, 6))
    checkAnswer(Seq(intervals).toDF(), Row(intervals))

    // binary
    val bins = Array(Array(1.toByte), Array(2.toByte), Array(3.toByte), Array(4.toByte))
    checkAnswer(Seq(bins).toDF(), Row(bins))

    // nested
    val nestedIntArray = Array(Array(1), Array(2))
    checkAnswer(Seq(nestedIntArray).toDF(), Row(nestedIntArray.map(wrapIntArray)))
    val nestedDecArray = Array(decSpark)
    checkAnswer(Seq(nestedDecArray).toDF(), Row(Array(wrapRefArray(decJava))))
  }

  test("SPARK-24165: CaseWhen/If - nullability of nested types") {
    val rows = new java.util.ArrayList[Row]()
    rows.add(Row(true, ("x", 1), Seq("x", "y"), Map(0 -> "x")))
    rows.add(Row(false, (null, 2), Seq(null, "z"), Map(0 -> null)))
    val schema = StructType(Seq(
      StructField("cond", BooleanType, true),
      StructField("s", StructType(Seq(
        StructField("val1", StringType, true),
        StructField("val2", IntegerType, false)
      )), false),
      StructField("a", ArrayType(StringType, true)),
      StructField("m", MapType(IntegerType, StringType, true))
    ))

    val sourceDF = spark.createDataFrame(rows, schema)

    def structWhenDF: DataFrame = sourceDF
      .select(when($"cond",
        struct(lit("a").as("val1"), lit(10).as("val2"))).otherwise($"s") as "res")
      .select($"res".getField("val1"))
    def arrayWhenDF: DataFrame = sourceDF
      .select(when($"cond", array(lit("a"), lit("b"))).otherwise($"a") as "res")
      .select($"res".getItem(0))
    def mapWhenDF: DataFrame = sourceDF
      .select(when($"cond", map(lit(0), lit("a"))).otherwise($"m") as "res")
      .select($"res".getItem(0))

    def structIfDF: DataFrame = sourceDF
      .select(expr("if(cond, struct('a' as val1, 10 as val2), s)") as "res")
      .select($"res".getField("val1"))
    def arrayIfDF: DataFrame = sourceDF
      .select(expr("if(cond, array('a', 'b'), a)") as "res")
      .select($"res".getItem(0))
    def mapIfDF: DataFrame = sourceDF
      .select(expr("if(cond, map(0, 'a'), m)") as "res")
      .select($"res".getItem(0))

    def checkResult(): Unit = {
      checkAnswer(structWhenDF, Seq(Row("a"), Row(null)))
      checkAnswer(arrayWhenDF, Seq(Row("a"), Row(null)))
      checkAnswer(mapWhenDF, Seq(Row("a"), Row(null)))
      checkAnswer(structIfDF, Seq(Row("a"), Row(null)))
      checkAnswer(arrayIfDF, Seq(Row("a"), Row(null)))
      checkAnswer(mapIfDF, Seq(Row("a"), Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    checkResult()
    // Test with cached relation, the Project will be evaluated with codegen
    sourceDF.cache()
    checkResult()
  }

  // Map casts whose key cast turns two keys of the map into one, with the LAST_WIN result, and
  // whether only an ANSI cast resolves: without ANSI, a map cast resolves only when
  // `Cast.forceNullable` does not flag its key cast, and it flags STRING to INT, as 'a' becomes
  // NULL, and every fractional to integral cast, such as DOUBLE to INT. The `id` terms keep the
  // input from being constant-folded; the last cast is constant-folded.
  private val lossyMapKeyCasts = Seq(
    ("CAST(map(1.2D + id, 1, 1.7D, 2) AS MAP<INT, INT>)", Map(1 -> 2), true),
    ("CAST(map(timestamp_seconds(1704096000 + id), 1.5D, timestamp_seconds(1704139200), 2.5D) " +
      "AS MAP<DATE, DOUBLE>)", Map(Date.valueOf("2024-01-01") -> 2.5D), false),
    ("CAST(map('01', 1, CAST(1 + id AS STRING), 2) AS MAP<INT, INT>)", Map(1 -> 2), true),
    ("CAST(array(map(1.2D + id, 1, 1.7D, 2)) AS ARRAY<MAP<INT, INT>>)", Seq(Map(1 -> 2)), true),
    // A case-insensitive collation, whose keys the builder orders rather than hashes.
    ("CAST(map('a', 1, substr('A', 1 + id), 2) AS MAP<STRING COLLATE UTF8_LCASE, INT>)",
      Map("a" -> 2), false),
    ("CAST(named_struct('m', map(timestamp_seconds(1704096000 + id), 1.5D, " +
      "timestamp_seconds(1704139200), 2.5D)) AS STRUCT<m: MAP<DATE, DOUBLE>>)",
      Row(Map(Date.valueOf("2024-01-01") -> 2.5D)), false),
    ("CAST(map(1.2D, 1, 1.7D, 2) AS MAP<INT, INT>)", Map(1 -> 2), true))

  private def withEachCodegenMode(f: => Unit): Unit = {
    Seq("true" -> CodegenObjectFactoryMode.CODEGEN_ONLY,
      "false" -> CodegenObjectFactoryMode.NO_CODEGEN).foreach { case (wholeStage, mode) =>
      withSQLConf(
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
        SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString,
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        withClue(s"$mode: ")(f)
      }
    }
  }

  test("a map cast the analyzer adds applies spark.sql.mapKeyDedupPolicy") {
    // The UNION casts the MAP<BIGINT, INT> side to MAP<DOUBLE, INT>, and BIGINT to DOUBLE rounds
    // 2^53 + 1 to 2^53.
    val query = "SELECT map(9007199254740992L + id, 1, 9007199254740993L, 2) AS m FROM range(1) " +
      "UNION ALL SELECT map(1.0D, 1) AS m"
    withEachCodegenMode {
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
        val e = intercept[SparkRuntimeException](sql(query).collect())
        assert(e.getCondition == "DUPLICATED_MAP_KEY")
      }
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
        checkAnswer(sql(query), Seq(Row(Map(9007199254740992.0D -> 2)), Row(Map(1.0D -> 1))))
      }
    }
  }

  test("map casts whose key cast merges distinct keys apply spark.sql.mapKeyDedupPolicy") {
    withEachCodegenMode {
      for (ansi <- Seq(true, false); (castExpr, lastWin, ansiOnly) <- lossyMapKeyCasts
          if ansi || !ansiOnly) {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
          withClue(s"ansi=$ansi, $castExpr: ") {
            withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
              val e = intercept[SparkRuntimeException] {
                spark.range(1).selectExpr(castExpr).collect()
              }
              assert(e.getCondition == "DUPLICATED_MAP_KEY")
              if (!ansiOnly && castExpr.startsWith("CAST(map(")) {
                // TRY_CAST returns NULL instead.
                checkAnswer(
                  spark.range(1).selectExpr(castExpr.replaceFirst("CAST", "TRY_CAST")),
                  Row(null))
              }
            }
            withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
              checkAnswer(spark.range(1).selectExpr(castExpr), Row(lastWin))
            }
          }
        }
      }
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
        checkAnswer(
          spark.range(1).selectExpr(
            "CAST(map(timestamp_seconds(1704096000 + id), 1.5D, timestamp_seconds(1704139200), " +
              "2.5D) AS MAP<DATE, DOUBLE>) AS c")
            .selectExpr("size(c)", "c[DATE'2024-01-01']"),
          Row(1, 2.5D))
      }
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
        // A lossy key cast whose keys stay distinct, and a one-to-one key cast, keep every entry.
        checkAnswer(
          spark.range(1).selectExpr(
            "CAST(map(1.2D + id, 1, 2.7D, 2) AS MAP<INT, INT>)",
            "CAST(map(CAST(id AS INT), 1, 1, 2) AS MAP<BIGINT, INT>)"),
          Row(Map(1 -> 1, 2 -> 2), Map(0L -> 1, 1L -> 2)))
      }
    }
  }

  test("TRY_CAST of a map whose key cast merges distinct keys is nullable") {
    // BIGINT to DOUBLE is an up-cast, but it rounds 2^53 + 1 to 2^53.
    val tryCast =
      "TRY_CAST(map(id + 9007199254740992L, 1, 9007199254740993L, 2) AS MAP<DOUBLE, INT>)"
    withEachCodegenMode {
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
        val df = spark.range(1).selectExpr(tryCast)
        assert(df.schema.head.nullable)
        checkAnswer(df, Row(null))
        checkAnswer(spark.range(1).selectExpr(s"count($tryCast)"), Row(0L))
        checkAnswer(spark.range(1).selectExpr(s"$tryCast IS NULL"), Row(true))
      }
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
        checkAnswer(spark.range(1).selectExpr(tryCast), Row(Map(9007199254740992.0D -> 2)))
        checkAnswer(spark.range(1).selectExpr(s"count($tryCast)"), Row(1L))
      }
    }
  }

  test("TRY_CAST of a map whose key cast merges distinct keys into a NOT NULL field") {
    val input = "named_struct('m', map(id + 9007199254740992L, 1, 9007199254740993L, 2))"
    // No slot around the NOT NULL field can hold NULL, so the result takes it.
    withEachCodegenMode {
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
        val df = spark.range(1).selectExpr(
          s"TRY_CAST($input AS STRUCT<m: MAP<DOUBLE, INT> NOT NULL>) AS c")
        assert(df.schema.head.nullable)
        checkAnswer(df, Row(null))
      }
    }
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      checkAnswer(
        spark.range(1).selectExpr(s"TRY_CAST($input AS STRUCT<m: MAP<DOUBLE, INT>>)"),
        Row(Row(null)))
    }
    // A nullable field around the NOT NULL one takes the NULL instead.
    withEachCodegenMode {
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
        val df = spark.range(1).selectExpr(s"TRY_CAST(named_struct('s', $input) " +
          "AS STRUCT<s: STRUCT<m: MAP<DOUBLE, INT> NOT NULL>>) AS c")
        assert(!df.schema.head.nullable)
        checkAnswer(df, Row(Row(null)))
      }
    }
  }

  test("TRY_CAST of a NOT NULL struct holding a nullable map whose key cast merges keys") {
    // The map that fails becomes NULL in its nullable field; the struct around it stays.
    val tryCast = "TRY_CAST(named_struct('s', named_struct('m', " +
      "map(id + 9007199254740992L, 1, 9007199254740993L, 2))) " +
      "AS STRUCT<s: STRUCT<m: MAP<DOUBLE, INT>> NOT NULL>)"
    withEachCodegenMode {
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
        val df = spark.range(1).selectExpr(s"$tryCast AS c")
        assert(!df.schema.head.nullable)
        checkAnswer(df, Row(Row(Row(null))))
        checkAnswer(df.selectExpr("c.s IS NULL", "c.s.m IS NULL"), Row(false, true))
      }
    }
  }

  test("store assignment of a map whose key cast merges distinct keys") {
    // INSERT casts the keys and values and rebuilds the map with MapFromArrays, which applies
    // spark.sql.mapKeyDedupPolicy, also with the legacy config.
    withTable("t") {
      sql("CREATE TABLE t (m MAP<INT, INT>) USING parquet")
      val insert = "INSERT INTO t SELECT map(1.2D + id, 1, 1.7D, 2) FROM range(1)"
      withSQLConf(
        SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION",
        SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS.key -> "true") {
        val e = intercept[Exception](sql(insert))
        assert(Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).exists {
          case st: SparkThrowable => st.getCondition == "DUPLICATED_MAP_KEY"
          case _ => false
        }, e)
      }
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
        sql(insert)
        checkAnswer(spark.table("t"), Row(Map(1 -> 2)))
      }
    }
  }

  test("map casts whose keys are not orderable keep the keys as they are") {
    val interval = new CalendarInterval(0, 1, 0)
    val fromKey = new StructType().add("x", DoubleType).add("i", CalendarIntervalType)
    val toKey = new StructType().add("x", FloatType).add("i", CalendarIntervalType)
    val df = spark.createDataFrame(
      spark.sparkContext.parallelize(Seq(Row(Map(Row(1.5D, interval) -> 1)))),
      new StructType().add("m", MapType(fromKey, IntegerType)))
    withEachCodegenMode {
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
        checkAnswer(
          df.select(col("m").cast(MapType(toKey, IntegerType))),
          Row(Map(Row(1.5F, interval) -> 1)))
      }
    }
  }

  test("map casts whose key cast merges distinct keys keep every entry with the legacy config") {
    withEachCodegenMode {
      withSQLConf(
        SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
        checkAnswer(
          spark.range(1).selectExpr("CAST(map(1.2D + id, 1, 1.7D, 2) AS MAP<INT, INT>) AS c")
            .selectExpr("size(c)", "map_keys(c)", "c[1]"),
          Row(2, Seq(1, 1), 1))
      }
    }
  }
}

class S100(
  val s1: String = "1", val s2: String = "2", val s3: String = "3", val s4: String = "4",
  val s5: String = "5", val s6: String = "6", val s7: String = "7", val s8: String = "8",
  val s9: String = "9", val s10: String = "10", val s11: String = "11", val s12: String = "12",
  val s13: String = "13", val s14: String = "14", val s15: String = "15", val s16: String = "16",
  val s17: String = "17", val s18: String = "18", val s19: String = "19", val s20: String = "20",
  val s21: String = "21", val s22: String = "22", val s23: String = "23", val s24: String = "24",
  val s25: String = "25", val s26: String = "26", val s27: String = "27", val s28: String = "28",
  val s29: String = "29", val s30: String = "30", val s31: String = "31", val s32: String = "32",
  val s33: String = "33", val s34: String = "34", val s35: String = "35", val s36: String = "36",
  val s37: String = "37", val s38: String = "38", val s39: String = "39", val s40: String = "40",
  val s41: String = "41", val s42: String = "42", val s43: String = "43", val s44: String = "44",
  val s45: String = "45", val s46: String = "46", val s47: String = "47", val s48: String = "48",
  val s49: String = "49", val s50: String = "50", val s51: String = "51", val s52: String = "52",
  val s53: String = "53", val s54: String = "54", val s55: String = "55", val s56: String = "56",
  val s57: String = "57", val s58: String = "58", val s59: String = "59", val s60: String = "60",
  val s61: String = "61", val s62: String = "62", val s63: String = "63", val s64: String = "64",
  val s65: String = "65", val s66: String = "66", val s67: String = "67", val s68: String = "68",
  val s69: String = "69", val s70: String = "70", val s71: String = "71", val s72: String = "72",
  val s73: String = "73", val s74: String = "74", val s75: String = "75", val s76: String = "76",
  val s77: String = "77", val s78: String = "78", val s79: String = "79", val s80: String = "80",
  val s81: String = "81", val s82: String = "82", val s83: String = "83", val s84: String = "84",
  val s85: String = "85", val s86: String = "86", val s87: String = "87", val s88: String = "88",
  val s89: String = "89", val s90: String = "90", val s91: String = "91", val s92: String = "92",
  val s93: String = "93", val s94: String = "94", val s95: String = "95", val s96: String = "96",
  val s97: String = "97", val s98: String = "98", val s99: String = "99", val s100: String = "100")
extends DefinedByConstructorParams

case class S100_5(
  s1: S100 = new S100(), s2: S100 = new S100(), s3: S100 = new S100(),
  s4: S100 = new S100(), s5: S100 = new S100())
