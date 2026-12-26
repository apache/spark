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
import java.time.{Duration, Instant, LocalDate, LocalDateTime, Period}
import java.time.temporal.ChronoUnit
import java.util.Locale
import java.util.concurrent.atomic.AtomicInteger

import org.apache.hadoop.io.{LongWritable, Text}
import org.apache.hadoop.mapreduce.lib.input.{TextInputFormat => NewTextInputFormat}
import org.scalatest.matchers.should.Matchers._

import org.apache.spark.{SparkArithmeticException, SparkException, SparkRuntimeException,
  TaskContext}
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.IntegratedUDFTestUtils.{registerTestUDF, shouldTestPythonUDFs, TestPythonUDF}
import org.apache.spark.sql.UpdateFieldsBenchmark._
import org.apache.spark.sql.catalyst.expressions.{CaseWhen, GetStructField, InSet, Literal, NamedExpression,
  UpdateFields, With, WithField}
import org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.Join
import org.apache.spark.sql.catalyst.trees.TreePattern.WITH_EXPRESSION
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.{outstandingTimezonesIds, outstandingZoneIds}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils.foreachNanosPrecision
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.types.DayTimeIntervalType.DAY
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.ArrayImplicits._

class ColumnExpressionSuite extends SharedSparkSession {
  import testImplicits._

  private lazy val booleanData = {
    spark.createDataFrame(sparkContext.parallelize(
      Row(false, false) ::
      Row(false, true) ::
      Row(true, false) ::
      Row(true, true) :: Nil),
      StructType(Seq(StructField("a", BooleanType), StructField("b", BooleanType))))
  }

  private lazy val nullData = Seq(
    (Some(1), Some(1)), (Some(1), Some(2)), (Some(1), None), (None, None)).toDF("a", "b")

  test("column names with space") {
    val df = Seq((1, "a")).toDF("name with space", "name.with.dot")

    checkAnswer(
      df.select(df("name with space")),
      Row(1) :: Nil)

    checkAnswer(
      df.select($"name with space"),
      Row(1) :: Nil)

    checkAnswer(
      df.select(col("name with space")),
      Row(1) :: Nil)

    checkAnswer(
      df.select("name with space"),
      Row(1) :: Nil)

    checkAnswer(
      df.select(expr("`name with space`")),
      Row(1) :: Nil)
  }

  test("column names with dot") {
    val df = Seq((1, "a")).toDF("name with space", "name.with.dot").as("a")

    checkAnswer(
      df.select(df("`name.with.dot`")),
      Row("a") :: Nil)

    checkAnswer(
      df.select($"`name.with.dot`"),
      Row("a") :: Nil)

    checkAnswer(
      df.select(col("`name.with.dot`")),
      Row("a") :: Nil)

    checkAnswer(
      df.select("`name.with.dot`"),
      Row("a") :: Nil)

    checkAnswer(
      df.select(expr("`name.with.dot`")),
      Row("a") :: Nil)

    checkAnswer(
      df.select(df("a.`name.with.dot`")),
      Row("a") :: Nil)

    checkAnswer(
      df.select($"a.`name.with.dot`"),
      Row("a") :: Nil)

    checkAnswer(
      df.select(col("a.`name.with.dot`")),
      Row("a") :: Nil)

    checkAnswer(
      df.select("a.`name.with.dot`"),
      Row("a") :: Nil)

    checkAnswer(
      df.select(expr("a.`name.with.dot`")),
      Row("a") :: Nil)
  }

  test("alias and name") {
    val df = Seq((1, Seq(1, 2, 3))).toDF("a", "intList")
    assert(df.select(df("a").as("b")).columns.head === "b")
    assert(df.select(df("a").alias("b")).columns.head === "b")
    assert(df.select(df("a").name("b")).columns.head === "b")
  }

  test("as propagates metadata") {
    val metadata = new MetadataBuilder
    metadata.putString("key", "value")
    val origCol = $"a".as("b", metadata.build())
    val newCol = origCol.as("c")
    assert(newCol.expr.asInstanceOf[NamedExpression].metadata.getString("key") === "value")
  }

  test("SPARK-34805: as propagates metadata from nested column") {
    val metadata = new MetadataBuilder
    metadata.putString("key", "value")
    val df = spark.createDataFrame(sparkContext.emptyRDD[Row],
      StructType(Seq(
        StructField("parent", StructType(Seq(
          StructField("child", StringType, metadata = metadata.build())
        ))))
      ))
    val newCol = df("parent.child")
    assert(newCol.expr.asInstanceOf[NamedExpression].metadata.getString("key") === "value")
  }

  test("collect on column produced by a binary operator") {
    val df = Seq((1, 2, 3)).toDF("a", "b", "c")
    checkAnswer(df.select(df("a") + df("b")), Seq(Row(3)))
    checkAnswer(df.select(df("a") + df("b").as("c")), Seq(Row(3)))
  }

  test("star") {
    checkAnswer(testData.select($"*"), testData.collect().toSeq)
  }

  test("star qualified by data frame object") {
    val df = testData.toDF()
    val goldAnswer = df.collect().toSeq
    checkAnswer(df.select(df("*")), goldAnswer)

    val df1 = df.select(df("*"), lit("abcd").as("litCol"))
    checkAnswer(df1.select(df("*")), goldAnswer)
  }

  test("star qualified by table name") {
    checkAnswer(testData.as("testData").select($"testData.*"), testData.collect().toSeq)
  }

  test("SPARK-34199: star can be qualified by table name inside a non-count function") {
    checkAnswer(
      testData.as("testData").selectExpr("hash(testData.*)"),
      testData.as("testData").selectExpr("hash(testData.key, testData.value)")
    )
  }

  test("SPARK-34199: star cannot be qualified by table name inside a count function") {
    checkError(
      exception = intercept[AnalysisException] {
        testData.as("testData").selectExpr("count(testData.*)").collect()
      },
      condition = "INVALID_USAGE_OF_STAR_WITH_TABLE_IDENTIFIER_IN_COUNT",
      parameters = Map("tableName" -> "`testData`")
    )
  }

  test("SPARK-34199: table star can be qualified inside a count function with multiple arguments") {
    checkAnswer(
      testData.as("testData").selectExpr("count(testData.*, testData.key)"),
      testData.as("testData").selectExpr("count(testData.key, testData.value, testData.key)")
    )
  }

  test("+") {
    checkAnswer(
      testData2.select($"a" + 1),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) + 1)))

    checkAnswer(
      testData2.select($"a" + $"b" + 2),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) + r.getInt(1) + 2)))
  }

  test("-") {
    checkAnswer(
      testData2.select($"a" - 1),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) - 1)))

    checkAnswer(
      testData2.select($"a" - $"b" - 2),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) - r.getInt(1) - 2)))
  }

  test("*") {
    checkAnswer(
      testData2.select($"a" * 10),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) * 10)))

    checkAnswer(
      testData2.select($"a" * $"b"),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) * r.getInt(1))))
  }

  test("/") {
    checkAnswer(
      testData2.select($"a" / 2),
      testData2.collect().toSeq.map(r => Row(r.getInt(0).toDouble / 2)))

    checkAnswer(
      testData2.select($"a" / $"b"),
      testData2.collect().toSeq.map(r => Row(r.getInt(0).toDouble / r.getInt(1))))
  }


  test("%") {
    checkAnswer(
      testData2.select($"a" % 2),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) % 2)))

    checkAnswer(
      testData2.select($"a" % $"b"),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) % r.getInt(1))))
  }

  test("unary -") {
    checkAnswer(
      testData2.select(-$"a"),
      testData2.collect().toSeq.map(r => Row(-r.getInt(0))))
  }

  test("unary !") {
    checkAnswer(
      complexData.select(!$"b"),
      complexData.collect().toSeq.map(r => Row(!r.getBoolean(3))))
  }

  test("isNull") {
    checkAnswer(
      nullStrings.toDF().where($"s".isNull),
      nullStrings.collect().toSeq.filter(r => r.getString(1) eq null))

    checkAnswer(
      sql("select isnull(null), isnull(1)"),
      Row(true, false))
  }

  test("isNotNull") {
    checkAnswer(
      nullStrings.toDF().where($"s".isNotNull),
      nullStrings.collect().toSeq.filter(r => r.getString(1) ne null))

    checkAnswer(
      sql("select isnotnull(null), isnotnull('a')"),
      Row(false, true))
  }

  test("isNaN") {
    val testData = spark.createDataFrame(sparkContext.parallelize(
      Row(Double.NaN, Float.NaN) ::
      Row(math.log(-1), math.log(-3).toFloat) ::
      Row(null, null) ::
      Row(Double.MaxValue, Float.MinValue):: Nil),
      StructType(Seq(StructField("a", DoubleType), StructField("b", FloatType))))

    checkAnswer(
      testData.select($"a".isNaN, $"b".isNaN),
      Row(true, true) :: Row(true, true) :: Row(false, false) :: Row(false, false) :: Nil)

    checkAnswer(
      testData.select(isnan($"a"), isnan($"b")),
      Row(true, true) :: Row(true, true) :: Row(false, false) :: Row(false, false) :: Nil)

    if (!conf.ansiEnabled) {
      checkAnswer(
        sql("select isnan(15), isnan('invalid')"),
        Row(false, false))
    }
  }

  test("nanvl") {
    withTempView("t") {
      val testData = spark.createDataFrame(sparkContext.parallelize(
        Row(null, 3.0, Double.NaN, Double.PositiveInfinity, 1.0f, 4) :: Nil),
        StructType(Seq(StructField("a", DoubleType), StructField("b", DoubleType),
          StructField("c", DoubleType), StructField("d", DoubleType),
          StructField("e", FloatType), StructField("f", IntegerType))))

      checkAnswer(
        testData.select(
          nanvl($"a", lit(5)), nanvl($"b", lit(10)), nanvl(lit(10), $"b"),
          nanvl($"c", lit(null).cast(DoubleType)), nanvl($"d", lit(10)),
          nanvl($"b", $"e"), nanvl($"e", $"f")),
        Row(null, 3.0, 10.0, null, Double.PositiveInfinity, 3.0, 1.0)
      )
      testData.createOrReplaceTempView("t")
      checkAnswer(
        sql(
          "select nanvl(a, 5), nanvl(b, 10), nanvl(10, b), nanvl(c, null), nanvl(d, 10), " +
            " nanvl(b, e), nanvl(e, f) from t"),
        Row(null, 3.0, 10.0, null, Double.PositiveInfinity, 3.0, 1.0)
      )
    }
  }

  test("===") {
    checkAnswer(
      testData2.filter($"a" === 1),
      testData2.collect().toSeq.filter(r => r.getInt(0) == 1))

    checkAnswer(
      testData2.filter($"a" === $"b"),
      testData2.collect().toSeq.filter(r => r.getInt(0) == r.getInt(1)))
  }

  test("<=>") {
    checkAnswer(
      nullData.filter($"b" <=> 1),
      Row(1, 1) :: Nil)

    checkAnswer(
      nullData.filter($"b" <=> null),
      Row(1, null) :: Row(null, null) :: Nil)

    checkAnswer(
      nullData.filter($"a" <=> $"b"),
      Row(1, 1) :: Row(null, null) :: Nil)

    val nullData2 = spark.createDataFrame(sparkContext.parallelize(
        Row("abc") ::
        Row(null)  ::
        Row("xyz") :: Nil),
        StructType(Seq(StructField("a", StringType, true))))

    checkAnswer(
      nullData2.filter($"a" <=> null),
      Row(null) :: Nil)
  }

  test("=!=") {
    checkAnswer(
      nullData.filter($"b" =!= 1),
      Row(1, 2) :: Nil)

    checkAnswer(nullData.filter($"b" =!= null), Nil)

    checkAnswer(
      nullData.filter($"a" =!= $"b"),
      Row(1, 2) :: Nil)
  }

  test(">") {
    checkAnswer(
      testData2.filter($"a" > 1),
      testData2.collect().toSeq.filter(r => r.getInt(0) > 1))

    checkAnswer(
      testData2.filter($"a" > $"b"),
      testData2.collect().toSeq.filter(r => r.getInt(0) > r.getInt(1)))
  }

  test(">=") {
    checkAnswer(
      testData2.filter($"a" >= 1),
      testData2.collect().toSeq.filter(r => r.getInt(0) >= 1))

    checkAnswer(
      testData2.filter($"a" >= $"b"),
      testData2.collect().toSeq.filter(r => r.getInt(0) >= r.getInt(1)))
  }

  test("<") {
    checkAnswer(
      testData2.filter($"a" < 2),
      testData2.collect().toSeq.filter(r => r.getInt(0) < 2))

    checkAnswer(
      testData2.filter($"a" < $"b"),
      testData2.collect().toSeq.filter(r => r.getInt(0) < r.getInt(1)))
  }

  test("<=") {
    checkAnswer(
      testData2.filter($"a" <= 2),
      testData2.collect().toSeq.filter(r => r.getInt(0) <= 2))

    checkAnswer(
      testData2.filter($"a" <= $"b"),
      testData2.collect().toSeq.filter(r => r.getInt(0) <= r.getInt(1)))
  }

  test("between") {
    val testData = sparkContext.parallelize(
      (0, 1, 2) ::
      (1, 2, 3) ::
      (2, 1, 0) ::
      (2, 2, 4) ::
      (3, 1, 6) ::
      (3, 2, 0) :: Nil).toDF("a", "b", "c")
    val expectAnswer = testData.collect().toSeq.
      filter(r => r.getInt(0) >= r.getInt(1) && r.getInt(0) <= r.getInt(2))

    checkAnswer(testData.filter($"a".between($"b", $"c")), expectAnswer)
  }

  // Runs `f` on each of the three evaluation paths, since a `With` left in a conditional branch is
  // evaluated by all three and the memoization is implemented separately for interpretation and for
  // codegen.
  private def onEachEvalPath(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN")(f)
    withSQLConf(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY")(f)
    withSQLConf(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY")(f)
  }

  test("withField should evaluate a nondeterministic struct expression once") {
    onEachEvalPath {
      val counter = new java.util.concurrent.atomic.AtomicLong()
      val nextStruct = udf(() => {
        val value = counter.getAndIncrement()
        (value, value)
      }).asNondeterministic()
      val structExpr = nextStruct()
      val df = spark.range(0, 10, 1, 1)
      df.select(structExpr.withField("copy", structExpr)).collect().foreach { row =>
        val result = row.getStruct(0)
        val copy = result.getStruct(2)
        assert(result.getLong(0) == result.getLong(1))
        assert(copy.getLong(0) == copy.getLong(1))
        assert(result.getLong(0) != copy.getLong(0))
      }
    }
  }

  test("withField should evaluate a reused nondeterministic value separately") {
    onEachEvalPath {
      val counter = new java.util.concurrent.atomic.AtomicLong()
      val nextStruct = udf(() => {
        val value = counter.getAndIncrement()
        (value, value)
      }).asNondeterministic()
      val structExpr = nextStruct().expr
      val updated = Column(UpdateFields(structExpr,
        Seq(WithField("copy", GetStructField(structExpr, 0)))))
      val df = spark.range(0, 10, 1, 1)
      df.select(updated).collect().foreach { row =>
        val result = row.getStruct(0)
        assert(result.getLong(0) == result.getLong(1))
        assert(result.getLong(0) != result.getLong(2))
      }
    }
  }

  test("withField should evaluate a reused nested update separately") {
    onEachEvalPath {
      val counter = new java.util.concurrent.atomic.AtomicLong()
      val nextStruct = udf(() => {
        val value = counter.getAndIncrement()
        (value, value)
      }).asNondeterministic()
      val structExpr = nextStruct().expr
      val nestedUpdate = UpdateFields(structExpr, Seq(WithField("extra", Literal(1))))
      val updated = Column(UpdateFields(structExpr,
        Seq(WithField("copy", GetStructField(nestedUpdate, 0)))))
      val df = spark.range(0, 10, 1, 1)
      df.select(updated).collect().foreach { row =>
        val result = row.getStruct(0)
        assert(result.getLong(0) == result.getLong(1))
        assert(result.getLong(0) != result.getLong(2))
      }
    }
  }

  test("nested field updates should share their struct input with other columns") {
    onEachEvalPath {
      withSQLConf(SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true") {
        Seq(false, true).foreach { drop =>
          val calls = spark.sparkContext.longAccumulator
          val source = udf((id: Long) => {
            calls.add(1)
            ((id, id), id)
          }).asNonNullable()($"id")
          val updated = if (drop) source.dropFields("_1._2")
            else source.withField("_1.extra", lit(9L))
          val rows = spark.range(0, 10, 1, 1)
            .select(updated, source.getField("_2")).collect()
          rows.zipWithIndex.foreach { case (row, index) =>
            val value = index.toLong
            val nested = if (drop) Row(value) else Row(value, value, 9L)
            assert(row == Row(Row(nested, value), value))
          }
          assert(calls.value == 10, s"drop=$drop calls=${calls.value}")
        }
      }
    }
  }

  test("nested field updates should share always-evaluated values from a With body") {
    onEachEvalPath {
      withSQLConf(SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true") {
        val innerType = StructType(Seq(StructField("x", LongType, nullable = false)))
        val structType = StructType(Seq(
          StructField("a", innerType, nullable = false),
          StructField("b", LongType, nullable = false)))
        val schema = StructType(Seq(
          StructField("s", structType, nullable = false),
          StructField("id", LongType, nullable = false)))
        val input = (0L until 10L).map(value => Row(Row(Row(value), value), value))
        val df = spark.createDataFrame(sparkContext.parallelize(input, 1), schema)
        val calls = spark.sparkContext.longAccumulator
        val value = udf((id: Long) => {
          calls.add(1)
          id + 1
        }).apply($"id")
        val updated = col("s").withField("a.first", value).withField("a.second", value)
        val rows = df.select(updated, value).collect()
        rows.zipWithIndex.foreach { case (row, index) =>
          val original = index.toLong
          assert(row == Row(Row(Row(original, original + 1, original + 1), original),
            original + 1))
        }
        assert(calls.value == 10)
      }
    }
  }

  test("field updates should preserve shared value subexpression elimination") {
    withSQLConf(SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
      for {
        nested <- Seq(false, true)
        external <- Seq(false, true)
        opaque <- Seq(false, true)
      } {
        val calls = spark.sparkContext.longAccumulator
        val sourceCalls = spark.sparkContext.longAccumulator
        val value = udf((id: Long) => {
          calls.add(1)
          id + 1
        }).apply($"id")
        val source = if (opaque) {
          udf((id: Long) => {
            sourceCalls.add(1)
            ((id, id), id)
          }).asNonNullable().asNondeterministic()($"id")
        } else {
          struct(struct($"id", $"id").as("_1"), $"id".as("_2"))
        }
        val prefix = if (nested) "_1." else ""
        val updated = source.withField(s"${prefix}first", value)
          .withField(s"${prefix}second", value)
        val columns = if (external) Seq(updated, value) else Seq(updated)
        val rows = spark.range(0, 10, 1, 1).select(columns: _*).collect()
        rows.zipWithIndex.foreach { case (row, index) =>
          val result = if (nested) row.getStruct(0).getStruct(0) else row.getStruct(0)
          assert(result.getLong(2) == index + 1L)
          assert(result.getLong(3) == index + 1L)
          if (external) assert(row.getLong(1) == index + 1L)
        }
        val expectedCalls = if (nested && opaque) 10 * (if (external) 3 else 2) else 10
        assert(calls.value == expectedCalls,
          s"nested=$nested external=$external opaque=$opaque calls=${calls.value}")
        if (opaque) assert(sourceCalls.value == 10)
      }
    }
  }

  test("field updates should not hoist guarded shared values") {
    onEachEvalPath {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true") {
        val schema = StructType(Seq(StructField("a", IntegerType, nullable = false)))
        val source = when($"id" === 0, lit(null).cast(schema))
          .otherwise(struct(lit(1).as("a")))
        val shared = lit(1L) / $"id"
        checkAnswer(
          spark.range(0, 2, 1, 1).select(
            source.withField("b", shared).withField("c", shared)),
          Seq(Row(null), Row(Row(1, 1.0, 1.0))))
        val throwingSource = udf((id: Long) => {
          if (id >= 0) throw new IllegalStateException(s"evaluated for $id") else (id, id)
        }).asNonNullable()
        checkAnswer(
          spark.range(1).select(
            throwingSource($"id").withField("_1", lit(1L)).withField("_2", lit(2L))),
          Row(Row(1L, 2L)))
      }
    }
  }

  test("nested field updates on unresolved columns should remain linear") {
    val df = Seq((((1, 2), 3), 0)).toDF("s", "z")
    Seq(4, 8, 12).foreach { count =>
      val updated = (0 until count).foldLeft(col("s")) { (column, index) =>
        column.withField(s"_1.x$index", lit(index))
      }
      val query = df.select(updated).queryExecution
      Seq(query.analyzed, query.optimizedPlan).foreach { plan =>
        val nodes = plan.flatMap(_.expressions).map(_.collect { case _ => 1 }.size).sum
        assert(nodes < 30 * count, s"$count updates produced $nodes expression nodes")
      }
      checkAnswer(df.select(updated.dropFields((0 until count).map(i => s"_1.x$i"): _*)),
        Row(Row(Row(1, 2), 3)))
    }
  }

  test("nested field updates should prune dropped and overwritten values") {
    onEachEvalPath {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val df = Seq((((1, 2), 3), 0)).toDF("s", "z")
        val updated = col("s").withField("_1.d", lit(1) / col("z"))
        checkAnswer(df.select(updated.dropFields("_1")), Row(Row(3)))
        checkAnswer(df.select(updated.withField("_1.d", lit(4))),
          Row(Row(Row(1, 2, 4), 3)))
        checkAnswer(df.select(updated.getField("_2")), Row(3))
        val projected = df.select(
          col("s").withField("x", lit(1) / col("z")).as("t"))
        checkAnswer(projected.select(col("t").withField("y", lit(2)).getField("_2")), Row(3))
      }
    }
  }

  test("struct field updates should prune discarded aggregate expressions") {
    onEachEvalPath {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val df = Seq((1L, 0L)).toDF("x", "z")
        val source = struct(sum($"x").as("a"), sum($"x" / $"z").as("b"))
        checkAnswer(df.agg(source.dropFields("b")), Row(Row(1L)))
        checkAnswer(df.agg(source.withField("b", lit(2))), Row(Row(1L, 2)))
        checkAnswer(df.agg(source.as("s")).select(col("s").dropFields("b")),
          Row(Row(1L)))
        val nested = struct(source.as("inner"), sum($"x").as("c"))
        checkAnswer(df.agg(nested.withField("inner.d", lit(2)).dropFields("inner.b")),
          Row(Row(Row(1L, 2), 1L)))
      }
    }
  }

  test("extracting a re-updated nested struct should prune unrelated updates") {
    onEachEvalPath {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val nestedType = StructType(Seq(StructField("x", IntegerType)))
        val structType = StructType(Seq(StructField("a", nestedType)))
        Seq(false, true).foreach { nullable =>
          val schema = StructType(Seq(
            StructField("s", structType, nullable),
            StructField("z", IntegerType, nullable = false)))
          val rows = Seq(Row(Row(Row(1)), 0), Row(Row(null), 0)) ++
            (if (nullable) Seq(Row(null, 0)) else Nil)
          val df = spark.createDataFrame(sparkContext.parallelize(rows), schema)
          val input = if (nullable) {
            col("s").getField("a").withField("x", lit(1) / col("z"))
          } else {
            col("s").withField("a.x", lit(1) / col("z")).getField("a")
          }
          val updated = input.withField("y", lit(2)).getField("y")
          checkAnswer(df.select(updated), Seq(Row(2), Row(null)) ++
            (if (nullable) Seq(Row(null)) else Nil))
          val projected = df.select(input.as("t"))
          checkAnswer(projected.select(col("t").withField("y", lit(2)).getField("y")),
            Seq(Row(2), Row(null)) ++ (if (nullable) Seq(Row(null)) else Nil))
        }
      }
    }
  }

  test("nested field updates should retain resolved parents when case sensitivity changes") {
    val childType = StructType(Seq(
      StructField("x", IntegerType), StructField("y", IntegerType)))
    Seq(false, true).foreach { caseSensitive =>
      val parents = if (caseSensitive) Seq("a", "A") else Seq("a")
      val schema = StructType(Seq(StructField("s",
        StructType(parents.map(StructField(_, childType))))))
      val row = Row(Row.fromSeq(parents.indices.map(index => Row(index + 1, index + 2))))
      val source = spark.createDataFrame(sparkContext.parallelize(Seq(row)), schema)
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
        Seq(false, true).foreach { drop =>
          val column = if (drop) col("s").dropFields("A.x")
            else col("s").withField("A.x", lit(9))
          val updated = source.select(column.as("s"))
          val analyzedSchema = updated.schema
          val changedIndex = if (caseSensitive) 1 else 0
          val expected = Row(Row.fromSeq(parents.indices.map { index =>
            if (index != changedIndex) Row(index + 1, index + 2)
            else if (drop) Row(index + 2) else Row(9, index + 2)
          }))
          withTempView("nested_update_resolution") {
            updated.createOrReplaceTempView("nested_update_resolution")
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> (!caseSensitive).toString) {
              checkAnswer(updated, expected)
              assert(updated.queryExecution.optimizedPlan.schema == analyzedSchema)
              val view = spark.table("nested_update_resolution")
              checkAnswer(view, expected)
              assert(view.schema == analyzedSchema)
            }
          }
        }
      }
    }
  }

  test("three-part nested updates should evaluate their input once on every evaluation path") {
    onEachEvalPath {
      withSQLConf(SQLConf.CODEGEN_METHOD_SPLIT_THRESHOLD.key -> "1") {
        val counter = new java.util.concurrent.atomic.AtomicLong()
        val nextStruct = udf((id: Long) => {
          val value = counter.getAndIncrement()
          if (id == 0) null else (((value, value), value), value)
        }).asNondeterministic()
        val updated = nextStruct($"id").withField("_1._1.extra", lit(9L))
          .dropFields("_1._1._2")
        checkAnswer(spark.range(0, 10, 1, 1).select(updated),
          Row(null) +: (1L until 10L).map(value => Row(Row(Row(Row(value, 9L), value), value))))
      }
    }
  }

  test("chained nested field updates should use compact generated column names") {
    val df = Seq((((1, 2, 3), (4, 5, 6)), 0)).toDF("s", "z")
    val updated = df.select(
      col("s").withField("_1.x", lit(1)).withField("_1.y", lit(2)),
      col("s").withField("_1.x", lit(1)).withField("_2.y", lit(2)),
      col("s").withField("extra", lit(1)).withField("_1.x", lit(2)),
      col("s").withField("_1.x", lit(1)).withField("_1.x", lit(2)),
      col("s").dropFields("_1._1", "_1._2"))
    assert(updated.columns.toSeq == Seq(
      "update_fields(s, WithField(update_fields(s._1, WithField(1), WithField(2))))",
      "update_fields(s, WithField(update_fields(s._1, WithField(1))), " +
        "WithField(update_fields(s._2, WithField(2))))",
      "update_fields(s, WithField(1), WithField(update_fields(s._1, WithField(2))))",
      "update_fields(s, WithField(update_fields(s._1, WithField(2))))",
      "update_fields(s, WithField(update_fields(s._1, dropfield(), dropfield())))"))
  }

  test("nested field updates should preserve generated column names") {
    val df = Seq((((1, 2), (3, 4)), 0)).toDF("s", "z")
    val added = df.select(
      col("s").withField("_1.x", lit(1)),
      col("s").withField("_2.x", lit(1)))
    assert(added.columns.toSeq == Seq(
      "update_fields(s, WithField(update_fields(s._1, WithField(1))))",
      "update_fields(s, WithField(update_fields(s._2, WithField(1))))"))
    val dropped = df.select(col("s").dropFields("_1._2"), col("s").dropFields("_2._2"))
    assert(dropped.columns.toSeq == Seq(
      "update_fields(s, WithField(update_fields(s._1, dropfield())))",
      "update_fields(s, WithField(update_fields(s._2, dropfield())))"))
  }

  test("nested field updates should share an unresolved nondeterministic input") {
    onEachEvalPath {
      val counter = new java.util.concurrent.atomic.AtomicLong()
      val nextStruct = udf((id: Long) => {
        val value = counter.getAndIncrement() + id
        ((value, value), value)
      }).asNondeterministic()
      val updated = nextStruct(col("id")).withField("_1.copy", lit(1))
        .withField("_1.extra", lit(2)).withField("extra", lit(3))
      spark.range(10).select(updated).collect().foreach { row =>
        val result = row.getStruct(0)
        val nested = result.getStruct(0)
        assert(nested.getLong(0) == nested.getLong(1))
        assert(nested.getLong(0) == result.getLong(1))
      }
    }
  }

  test("nested field updates should discard paths overwritten before resolution") {
    val df = Seq((1, 2)).toDF("a", "b").select(struct(col("a"), col("b")).as("s"))
    checkAnswer(df.select(col("s").withField("a.x", lit(3)).withField("a", lit(4))),
      Row(Row(4, 2)))
    checkAnswer(df.select(col("s").withField("missing.x", lit(3))
      .withField("missing", lit(4))), Row(Row(1, 2, 4)))
  }

  test("withField should copy TIME fields from vectorized Parquet structs") {
    withSQLConf(
      SQLConf.TIME_TYPE_ENABLED.key -> "true",
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
      SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
      withTempPath { path =>
        spark.sql("SELECT named_struct('t', TIME '12:34:56', 'a', 1) AS s")
          .write.parquet(path.getCanonicalPath)
        val df = spark.read.parquet(path.getCanonicalPath)
        checkAnswer(df.select(col("s").withField("b", lit(2))),
          spark.sql("SELECT named_struct('t', TIME '12:34:56', 'a', 1, 'b', 2)"))
      }
    }
  }

  test("withField should copy geospatial fields from vectorized Parquet structs") {
    val point = "010100000000000000000031400000000000001C40"
      .grouped(2).map(Integer.parseInt(_, 16).toByte).toArray
    Seq(
      GeometryType(4326) -> Geometry.fromWKB(point, 4326),
      GeographyType(4326) -> Geography.fromWKB(point, 4326)).foreach { case (dataType, value) =>
      withSQLConf(
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
        withTempPath { path =>
          val schema = StructType(Seq(StructField("s", StructType(Seq(
            StructField("g", dataType), StructField("a", IntegerType))))))
          spark.createDataFrame(
            sparkContext.parallelize(Seq(Row(Row(value, 1)))), schema)
            .write.parquet(path.getCanonicalPath)
          val df = spark.read.parquet(path.getCanonicalPath)
          checkAnswer(df.select(col("s").withField("b", lit(2))), Row(Row(value, 1, 2)))
        }
      }
    }
  }

  test("withField should reuse an updated struct for a nested path") {
    onEachEvalPath {
      val counter = new java.util.concurrent.atomic.AtomicLong()
      val nextStruct = udf(() => {
        val value = counter.getAndIncrement()
        ((value, value), value)
      }).asNondeterministic()
      val structExpr = nextStruct().expr
      val baseUpdate = UpdateFields(structExpr, Seq(WithField("extra", Literal(1))))
      val updated = Column(UpdateFields(baseUpdate, "_1.copy", Literal(1)))
      val df = spark.range(0, 10, 1, 1)
      df.select(updated).collect().foreach { row =>
        val result = row.getStruct(0)
        val nested = result.getStruct(0)
        assert(nested.getLong(0) == nested.getLong(1))
        assert(nested.getLong(0) == result.getLong(1))
      }
    }
  }

  test("withField should preserve a nested path through a later update") {
    onEachEvalPath {
      val counter = new java.util.concurrent.atomic.AtomicLong()
      val nextStruct = udf(() => {
        val value = counter.getAndIncrement()
        ((value, value), value)
      }).asNondeterministic()
      val structExpr = nextStruct().expr
      val nestedUpdate = UpdateFields(structExpr, "_1.copy", Literal(1))
      val updated = Column(UpdateFields(nestedUpdate, Seq(WithField("extra", Literal(1)))))
      val df = spark.range(0, 10, 1, 1)
      df.select(updated).collect().foreach { row =>
        val result = row.getStruct(0)
        val nested = result.getStruct(0)
        assert(nested.getLong(0) == nested.getLong(1))
        assert(nested.getLong(0) == result.getLong(1))
      }
    }
  }

  test("withField should not evaluate a value expression for null structs") {
    onEachEvalPath {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val structType = StructType(Seq(StructField("a", IntegerType, nullable = false)))
        val df = spark.range(0, 3, 1, 1).select(
          $"id",
          when($"id" < 2, lit(null).cast(structType))
            .otherwise(struct(lit(1)).cast(structType)).as("s"))
        checkAnswer(
          df.select($"s".withField("b", lit(1.0) / ($"id" - 1))),
          Seq(Row(null), Row(null), Row(Row(1, 1.0))))
      }
    }
  }

  test("withField should remain inside a short-circuited branch") {
    onEachEvalPath {
      val throwingStruct = udf((id: Long) => {
        if (id >= 0) throw new IllegalStateException(s"evaluated for $id") else ((id, id), id)
      })
      val updated = throwingStruct($"id").withField("_1.extra", lit(1))
      checkAnswer(
        Seq((false, 0L), (false, 1L)).toDF("keep", "id")
          .filter($"keep" && updated.isNotNull).select($"id"),
        Seq.empty)
    }
  }

  test("dropFields should not evaluate omitted CreateNamedStruct fields") {
    onEachEvalPath {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val source = struct((lit(1) / $"id").as("dropped"), lit(1).as("kept"))
        checkAnswer(spark.range(1).select(source.dropFields("dropped")), Row(Row(1)))
      }
    }
  }

  test("withField should discard unused aggregate inputs behind casts") {
    onEachEvalPath {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val df = Seq((1, 0)).toDF("x", "z")
        val source = struct(sum($"x" / $"z").as("a")).cast("struct<a:string>")
        checkAnswer(df.agg(source.withField("a", lit(1))), Row(Row(1)))
        val nested = struct(source.as("nested")).cast("struct<nested:struct<a:string>>")
        checkAnswer(df.agg(nested.withField("nested.a", lit(1))), Row(Row(Row(1))))
      }
    }
  }

  test("SPARK-58902: BETWEEN on a nondeterministic input inside a conditional branch") {
    onEachEvalPath {
      // `BETWEEN` reads its input twice. Inlining the common expression into a branch gave each
      // read its own value, so the two comparisons saw two different ids and 6 of the 10 rows came
      // back true where 3 is correct. A single partition makes the id sequence 0, 1, 2, ... `id` is
      // selected alongside because `checkAnswer` compares rows as a bag: without it the assertion
      // would only count trues, and an off-by-one in the sequence would still pass.
      val df = spark.range(0, 10, 1, 1)
      checkAnswer(
        df.selectExpr(
          "id",
          "CASE WHEN id < 0 THEN false " +
            "ELSE monotonically_increasing_id() BETWEEN 3 AND 5 END"),
        (0 until 10).map(i => Row(i.toLong, i >= 3 && i <= 5)))
    }
  }

  test("SPARK-58902: a definition in a branch is evaluated only on the rows that reach it") {
    onEachEvalPath {
      // Rows 0 to 4 take the first branch, so the five rows that reach the ELSE see ids 0 to 4 --
      // the same values they would see if the branch were the whole expression. `id` is selected
      // alongside for the reason given in the case above.
      val df = spark.range(0, 10, 1, 1)
      checkAnswer(
        df.selectExpr(
          "id",
          "CASE WHEN id < 5 THEN NULL " +
            "ELSE monotonically_increasing_id() BETWEEN 1 AND 2 END"),
        (0 until 10).map { i =>
          if (i < 5) Row(i.toLong, null) else Row(i.toLong, i - 5 >= 1 && i - 5 <= 2)
        })
    }
  }

  test("SPARK-58902: a branch condition that can raise is not evaluated on other rows") {
    onEachEvalPath {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        // Nothing is relocated, so a condition is evaluated only where it always was. `a` runs
        // -2, -1, 0, 1, 2, 3: the first two take the third branch, 0 the first, 1 and 2 the second,
        // and 3 falls through. `rand` is in [0, 1), so a row reaching a BETWEEN is true whatever it
        // draws -- the answers here do not depend on memoization. What this rules out is the
        // alternative that was measured and rejected: hoisting the definition into a `Project` and
        // guarding that column with the branch condition, which puts `6 / a` outside conditional
        // evaluation and raises on the `a = 0` row under ANSI.
        val df = spark.range(0, 6, 1, 1).selectExpr("cast(id as int) - 2 as a")
        checkAnswer(
          df.selectExpr(
            "a",
            "CASE WHEN a = 0 THEN false " +
              "WHEN 6 / a > 2 THEN rand(1) BETWEEN 0 AND 1 " +
              "WHEN 6 / a < -2 THEN rand(2) BETWEEN 0 AND 1 " +
              "ELSE false END"),
          Seq(Row(-2, true), Row(-1, true), Row(0, false),
            Row(1, true), Row(2, true), Row(3, false)))
      }
    }
  }

  test("SPARK-58902: a nondeterministic input a branch cannot pre-evaluate is still read once") {
    onEachEvalPath {
      // 20 rows so the two copies an inlining implementation makes fall out of step: each owns an
      // identically seeded generator, and they diverge once a failed first comparison skips the
      // second. Both bounds therefore have to be failable, which the assertion below pins: with an
      // upper bound no 3-character draw can miss, the answer is the first comparison's alone and
      // inlining is invisible. The value is a string, so this also covers a non-primitive slot, and
      // `id` is selected alongside because `checkAnswer` compares as a bag.
      val df = spark.range(0, 20, 1, 1)
      val inBranch = df.selectExpr(
        "id", "CASE WHEN id < 0 THEN false ELSE randstr(3, 0) BETWEEN 'a' AND 'm' END")
      val draws = df.selectExpr("randstr(3, 0) as s").collect().map(_.getString(0))
      assert(draws.exists(_ < "a") && draws.exists(_ > "m"),
        s"a bound is not failable over these rows: ${draws.mkString(", ")}")
      val branchFreeStr = df.selectExpr("id", "randstr(3, 0) BETWEEN 'a' AND 'm'").collect()
      checkAnswer(inBranch, branchFreeStr.toSeq)

      // The same for a nondeterministic input wrapped in arithmetic, with the same requirement on
      // the window: `BETWEEN 0 AND 1` over `rand` is satisfied by every draw, which would keep the
      // two copies in lockstep.
      val branchFree = df.selectExpr("id", "(rand(7) / 1.0) BETWEEN 0.3 AND 0.6").collect()
      assert(branchFree.exists(!_.getBoolean(1)) && branchFree.exists(_.getBoolean(1)),
        s"the window is not selective over these rows: ${branchFree.mkString(", ")}")
      val inBranchRand = df.selectExpr(
        "id", "CASE WHEN id < 0 THEN false ELSE (rand(7) / 1.0) BETWEEN 0.3 AND 0.6 END")
      checkAnswer(inBranchRand, branchFree.toSeq)
    }
  }

  test("SPARK-58902: a nested With agrees across the evaluation paths") {
    // The outer `nullif`'s definition is the inner `nullif`, itself a `With`, and neither is cheap
    // or read once, so both survive inside the branch. This is about the two evaluation paths
    // agreeing on nested scopes, not about code size -- see `CommonExprSlots.fill` for that. `a` is
    // selected alongside so `checkAnswer`, which compares as a bag, compares per row.
    val query = "SELECT a, CASE WHEN a < 0 THEN NULL ELSE nullif(nullif(a + b, b), c) END AS r " +
      "FROM VALUES (0, 5, 3), (2, 5, 7), (4, 5, 6), (-1, 1, 1) AS t(a, b, c)"
    // The shape assertion keeps a rewrite change from leaving this with no `With` at all and still
    // passing on the answers. It survives `ConvertToLocalRelation` only because
    // `CommonExpressionDef` is `Unevaluable`; otherwise the whole `VALUES` projection would fold.
    // The conf block pins the default `NullIf` builds under, so a suite-level override cannot turn
    // this into a test of the inlining path.
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
      val withs = spark.sql(query).queryExecution.optimizedPlan.collect {
        case p => p.expressions.flatMap(_.collect { case w: With => w })
      }.flatten
      assert(withs.size == 2, s"expected two surviving With nodes, got ${withs.size}")
      onEachEvalPath {
        // a = 0 makes `a + b` equal b, a = 2 makes it equal c, so both are null; a = 4 differs from
        // both and gives 9; a = -1 takes the first branch.
        checkAnswer(
          spark.sql(query),
          Seq(Row(0, null), Row(2, null), Row(4, 9), Row(-1, null)))
      }
    }
  }

  test("SPARK-58902: a surviving With in a Filter predicate reads its definition once per row") {
    // Every other end-to-end case goes through a Project. A `With` survives in a Filter predicate
    // the same way, and `FilterExec`'s whole-stage `doConsume` generates common state lazily, at
    // the first predicate that reads it, so the lazy fill and the in-place clearing land next to
    // machinery with its own ordering contract.
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
      onEachEvalPath {
        val df = spark.range(0, 10, 1, 1).toDF()
        // One id per row, so the ids are the row numbers and rows 3 to 5 pass. Inlining would let
        // the second comparison draw again and a different set of rows would come through.
        checkAnswer(
          df.filter("CASE WHEN id < 0 THEN false " +
            "ELSE monotonically_increasing_id() BETWEEN 3 AND 5 END"),
          Seq(Row(3L), Row(4L), Row(5L)))
      }
    }
  }

  test("SPARK-58902: a surviving With in a Sort key is generated once per comparison side") {
    // `GenerateOrdering` generates the key once per comparison side, each in its own scope with its
    // own slots. A slot shared between the sides would read the wrong row, and here, where
    // `Expression.reduceCodeSize` has hoisted each side's key into a method taking one row, would
    // not compile. What this does not cover is a comparison the ordering performs: the keys are
    // distinct, so `UnsafeInMemorySorter` settles them on their prefixes.
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
      onEachEvalPath {
        // The DataFrame is built inside, not outside: `QueryExecution.executedPlan` is a lazy val,
        // so one built ahead of these blocks would be planned under the first block's confs and the
        // whole-stage block would re-run that same physical plan.
        val df = spark.range(0, 5, 1, 1).toDF()
        val sorted = df.orderBy(expr("CASE WHEN id < 0 THEN 0 ELSE nullif(id * 2, -1) END").desc)
        val withs = sorted.queryExecution.optimizedPlan.collect {
          case p => p.expressions.flatMap(_.collect { case w: With => w })
        }.flatten
        assert(withs.size == 1, s"expected one surviving With node, got ${withs.size}")
        // `checkAnswer` compares in order when the plan holds a `Sort`.
        checkAnswer(sorted, Seq(Row(4L), Row(3L), Row(2L), Row(1L), Row(0L)))
      }
    }
  }

  test("SPARK-58902: a definition that has to fall back to eval works on every path") {
    // The only case whose definition is a real `CodegenFallback`, which covers it being generated
    // inside `fill`, its `Nondeterministic` state being initialized, and `INPUT_ROW` reaching it. A
    // regression there is a compile failure or an uninitialized-state error, not a wrong value.
    // These are two paths, not three: `CollapseCodegenStages` rejects an operator holding a
    // non-leaf `CodegenFallback`, which is what guarantees `With.doGenCode` an `INPUT_ROW`.
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
      val query = "SELECT CASE WHEN id < 0 THEN 'skipped' " +
        "ELSE nullif(reflect('java.util.UUID', 'randomUUID'), 'never') END AS r " +
        "FROM range(0, 3, 1, 1)"
      val withs = spark.sql(query).queryExecution.optimizedPlan.collect {
        case p => p.expressions.flatMap(_.collect { case w: With => w })
      }.flatten
      assert(withs.size == 1, s"expected one surviving With node, got ${withs.size}")
      onEachEvalPath {
        val got = spark.sql(query).collect().map(_.getString(0))
        assert(got.length == 3, s"expected three rows, got ${got.mkString(", ")}")
        assert(got.forall(_.length == 36), s"expected UUIDs, got ${got.mkString(", ")}")
        assert(got.distinct.length == 3, s"expected a UUID per row, got ${got.mkString(", ")}")
      }
    }
  }

  test("SPARK-58902: a surviving With inside a window expression is evaluated once per row") {
    // `ExtractWindowExpressions` moves the window function's argument into a `_w0` alias in the
    // `Project` it synthesizes below the `Window`, so the host is `ProjectExec` as above and what
    // this adds is that analyzer relocation. The definition is deterministic, so the values pin
    // per-row clearing rather than memoization; the shape assertion is what keeps the test from
    // passing on a plan that dropped the `With`.
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
      val query = "SELECT id, sum(CASE WHEN id < 0 THEN 0 ELSE nullif(id * 2, -1) END) " +
        "OVER (ORDER BY id) AS s FROM range(0, 4, 1, 1)"
      val withs = spark.sql(query).queryExecution.optimizedPlan.collect {
        case p => p.expressions.flatMap(_.collect { case w: With => w })
      }.flatten
      assert(withs.size == 1, s"expected one surviving With node, got ${withs.size}")
      onEachEvalPath {
        // Keys are 0, 2, 4, 6, so the running sums are 0, 2, 6, 12.
        checkAnswer(
          spark.sql(query),
          Seq(Row(0L, 0L), Row(1L, 2L), Row(2L, 6L), Row(3L, 12L)))
      }
    }
  }

  test("SPARK-62323: a NULLIF or BETWEEN in a lambda function reads its input once per element") {
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
      onEachEvalPath {
        // A definition that reads `x` was inlined, so each reference drew its own value, and
        // `nullif(_, true)` returned true and the empty BETWEEN window held for about a quarter and
        // a sixth of the 200 elements.
        checkAnswer(
          spark.sql("SELECT " +
            "size(filter(transform(sequence(1, 200), " +
            "x -> nullif(rand(1) + x * 0 > 0.5, true)), v -> v)), " +
            "size(filter(transform(sequence(1, 200), " +
            "x -> rand(2) + x * 0 BETWEEN 0.6 AND 0.4), v -> v))"),
          Row(0, 0))
        // A definition that reads no lambda variable was evaluated once per row, so every element
        // got the same value, and it was evaluated even for an empty array (the ANSI case below).
        checkAnswer(
          spark.sql(
            "SELECT size(array_distinct(transform(sequence(1, 100), x -> nullif(rand(3), 2))))"),
          Row(100))
        // A nondeterministic definition keeps its `With` too, so every element compares against
        // the same draw.
        checkAnswer(
          spark.sql("SELECT size(filter(transform(sequence(1, 200), " +
            "x -> nullif(rand(5) > 0.5, true)), v -> v)) FROM range(1)"),
          Row(0))
        // GCM generates an IV on each call. NULLIF must compare and return the same bit.
        val firstByte = "substring(hex(aes_encrypt(cast(id as string), 'abcdefghijklmnop')), 1, 2)"
        val bit = s"getbit(cast(conv($firstByte, 16, 10) as int), 0)"
        checkAnswer(
          spark.sql(
            s"""SELECT size(filter(transform(sequence(1, 200), x -> nullif($bit, 0)), v -> v = 0))
               |FROM range(3)""".stripMargin),
          Seq.fill(3)(Row(0)))
        // Deterministic AES encryption (ECB or an explicit non-empty IV) inlines its `With`,
        // allowing `EliminateOuterJoin` to turn the left join into an inner join.
        withTempView("a", "b") {
          spark.sql("SELECT id AS k, array(CAST(id AS INT), 5) AS arr FROM range(3)")
            .createOrReplaceTempView("a")
          spark.sql(
            "SELECT id AS k, array(CAST(id AS INT), 32) AS arr, CAST(id AS INT) AS y FROM range(2)")
            .createOrReplaceTempView("b")
          Seq(
            "length(aes_encrypt(cast(b.y AS STRING), 'abcdefghijklmnop', 'ECB'))",
            "length(aes_decrypt(aes_encrypt(cast(b.y AS STRING), 'abcdefghijklmnop', 'ECB'), " +
              "'abcdefghijklmnop', 'ECB'))",
            "length(aes_encrypt(cast(b.y AS STRING), 'abcdefghijklmnop', 'GCM', 'DEFAULT', " +
              "unhex('000000000000000000000000')))"
          ).foreach { aesExpr =>
            val df = spark.sql(
              s"""SELECT a.k FROM a LEFT JOIN b ON a.k = b.k
                 |WHERE exists(b.arr, x -> x > nullif($aesExpr, 0))""".stripMargin)
            val joins = df.queryExecution.optimizedPlan.collect { case j: Join => j.joinType }
            assert(joins == Seq(Inner), s"expected Inner join for $aesExpr, got $joins")
            checkAnswer(df, Seq(Row(0), Row(1)))
          }
        }
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          val df = Seq((Seq.empty[Int], 4, 0), (Seq(1, 2), 4, 2)).toDF("arr", "a", "b")
          checkAnswer(
            df.selectExpr("transform(arr, x -> nullif(a / b, 1))"),
            Seq(Row(Seq.empty[Double]), Row(Seq(2.0, 2.0))))
          // `zip_with` and `map_zip_with` evaluate their second argument only if the first one is
          // not null, and `aggregate` its start value only if the array is not null.
          checkAnswer(
            df.selectExpr(
              "zip_with(CAST(NULL AS ARRAY<INT>), array(nullif(a / b, 1)), (x, y) -> y)",
              "map_zip_with(CAST(NULL AS MAP<INT, INT>), map(1, nullif(a / b, 1)), " +
                "(k, v1, v2) -> v2)",
              "aggregate(CAST(NULL AS ARRAY<INT>), nullif(a / b, 1), (acc, x) -> acc)"),
            Seq(Row(null, null, null), Row(null, null, null)))
          // An expensive definition keeps its `With` in those arguments, and it is evaluated when
          // the argument is reached. One nested in the lambda of a generated function runs there.
          checkAnswer(
            Seq((Seq(1, 2), 4)).toDF("arr", "a").selectExpr(
              "zip_with(arr, array(nullif(array_join(array(cast(a as string)), '-'), 'x')), " +
                "(x, y) -> y)",
              "map_zip_with(map(1, 0), map(1, nullif(array_join(array(cast(a as string)), " +
                "'-'), 'x')), (k, v1, v2) -> v2)",
              "aggregate(arr, nullif(array_join(array(cast(a as string)), '-'), 'x'), " +
                "(acc, x) -> concat(acc, cast(x as string)))",
              "transform(arr, x -> nullif(nullif(x + length(array_join(array(cast(x as string)), " +
                "'-')), 2) + 1, 3))"),
            Row(Seq("4", null), Map(1 -> "4"), "412", Seq(null, 4)))
        }
      }
    }
  }

  test("SPARK-62323: a With in a lambda of a recursive CTE anchor") {
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
      // The anchor's Project holds a `With` in its lambda, and `UnionLoopExec` converts it to a
      // `LocalRelation` only if a definition's `Unevaluable` marker does not count. Otherwise the
      // previous level's Project is spliced into the recursion, and at three levels the two
      // lambdas share one variable id, which codegen rejects. This test uses an expensive
      // definition (`array_join`), which keeps its `With`.
      checkAnswer(
        spark.sql(
          """WITH RECURSIVE r(n, arr) AS (
            |  SELECT 1, transform(array(1, 2, 3),
            |    x -> nullif(x + length(array_join(array(cast(x as string)), '-')), 0))
            |  UNION ALL
            |  SELECT n + 1, transform(arr, x -> x * 2) FROM r WHERE n < 3)
            |SELECT * FROM r ORDER BY n""".stripMargin),
        Seq(Row(1, Seq(2, 3, 4)), Row(2, Seq(4, 6, 8)), Row(3, Seq(8, 12, 16))))
      // An anchor whose `With` sits in a conditional branch of its lambda reaches the same splice
      // path on master, where it fails before this change.
      checkAnswer(
        spark.sql(
          """WITH RECURSIVE r(n, arr) AS (
            |  SELECT 1, transform(array(1, 2, 3),
            |    x -> IF(x > 0,
            |      nullif(x + length(array_join(array(cast(x as string)), '-')), 0), 0))
            |  UNION ALL
            |  SELECT n + 1, transform(arr, x -> x * 2) FROM r WHERE n < 3)
            |SELECT * FROM r ORDER BY n""".stripMargin),
        Seq(Row(1, Seq(2, 3, 4)), Row(2, Seq(4, 6, 8)), Row(3, Seq(8, 12, 16))))
      // With a cheap definition, the lambda inlines it, so no `With` reaches `UnionLoopExec`.
      // Master keeps it in the conditional branch and fails this query the same way.
      checkAnswer(
        spark.sql(
          """WITH RECURSIVE r(n, arr) AS (
            |  SELECT 1, transform(array(1, 2, 3), x -> IF(x > 0, nullif(x + 1, 0), 0))
            |  UNION ALL
            |  SELECT n + 1, transform(arr, x -> x * 2) FROM r WHERE n < 3)
            |SELECT * FROM r ORDER BY n""".stripMargin),
        Seq(Row(1, Seq(2, 3, 4)), Row(2, Seq(4, 6, 8)), Row(3, Seq(8, 12, 16))))
    }
  }

  gridTest("SPARK-62323: a recursive CTE evaluates a task-dependent UDF in a task")(
      Seq("anchor", "step")) { location =>
    withUserDefinedFunction("task_only_inc" -> true) {
      spark.udf.register("task_only_inc", (i: Int) => {
        require(TaskContext.get() != null)
        i + 1
      })
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "",
        SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false",
        SQLConf.CTE_RECURSION_ANCHOR_ROWS_LIMIT_TO_CONVERT_TO_LOCAL_RELATION.key -> "100") {
        val lambda = "x -> IF(x > 0, nullif(task_only_inc(x), 0), 0)"
        val anchor = if (location == "anchor") {
          s"transform(array(1, 2), $lambda)"
        } else {
          "array(1, 2)"
        }
        val step = if (location == "anchor") "arr" else s"transform(arr, $lambda)"
        val query =
          s"""WITH RECURSIVE r(n, arr) AS (
             |  SELECT 1, $anchor
             |  UNION ALL
             |  SELECT n + 1, $step FROM r WHERE n < 3)
             |SELECT * FROM r""".stripMargin
        val expected = (1 to 3).map { n =>
          val increase = if (location == "anchor") 1 else n - 1
          Row(n, Seq(1 + increase, 2 + increase))
        }
        checkAnswer(spark.sql(query), expected)
      }
    }
  }

  gridTest("SPARK-62323: a recursive CTE keeps a task-dependent UDF in a memoized CASE on tasks")(
      Seq("anchor", "step")) { location =>
    withUserDefinedFunction("task_only_one" -> true) {
      spark.udf.register("task_only_one", () => {
        require(TaskContext.get() != null)
        1
      })
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "",
        SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false",
        SQLConf.CTE_RECURSION_ANCHOR_ROWS_LIMIT_TO_CONVERT_TO_LOCAL_RELATION.key -> "100") {
        // `MemoizeSimpleCaseOperand` keeps this `CASE` in a `With` outside of any conditional
        // branch, and the master branch evaluates it on tasks.
        val memoized = "CASE CAST(rand(0) * 3 AS INT) WHEN 0 THEN task_only_one() " +
          "WHEN 1 THEN task_only_one() WHEN 2 THEN task_only_one() END"
        val (anchor, step) = if (location == "anchor") {
          (s"SELECT 1, $memoized", "v")
        } else {
          ("SELECT * FROM VALUES (1, 1), (1, 1)", memoized)
        }
        val query =
          s"""WITH RECURSIVE r(n, v) AS (
             |  $anchor
             |  UNION ALL
             |  SELECT n + 1, $step FROM r WHERE n < 3)
             |SELECT n, v FROM r""".stripMargin
        val rows = if (location == "anchor") 1 else 2
        checkAnswer(spark.sql(query), (1 to 3).flatMap(n => Seq.fill(rows)(Row(n, 1))))
      }
    }
  }

  test("SPARK-62323: an excluded ConvertToLocalRelation keeps a recursive UDF on tasks") {
    withUserDefinedFunction("task_only_inc" -> true) {
      spark.udf.register("task_only_inc", (i: Int) => {
        require(TaskContext.get() != null)
        i + 1
      })
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConvertToLocalRelation.ruleName,
        SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false",
        SQLConf.CTE_RECURSION_ANCHOR_ROWS_LIMIT_TO_CONVERT_TO_LOCAL_RELATION.key -> "100") {
        val query =
          """WITH RECURSIVE r(n, arr) MAX RECURSION LEVEL 3 AS (
            |  SELECT * FROM VALUES (1, array(1, 2)), (1, array(2, 3)), (1, array(3, 4))
            |  UNION ALL
            |  SELECT n + 1, transform(arr, x -> nullif(task_only_inc(x), 0)) FROM r)
            |SELECT * FROM r""".stripMargin
        // Reaching the recursion limit shows that the intervening UDF evaluations ran on tasks.
        checkError(
          exception = intercept[SparkException] { spark.sql(query).collect() },
          condition = "RECURSION_LEVEL_LIMIT_EXCEEDED",
          parameters = Map("levelLimit" -> "3"))
      }
    }
  }

  test("SPARK-62323: job counts for recursive CTE levels with a retained With") {
    def jobsAndRows(
        step: String,
        anchor: String = "SELECT 1, array(1, 2, 3)"): (Int, Seq[Row]) = {
      val query =
        s"""WITH RECURSIVE r(n, arr) AS (
           |  $anchor
           |  UNION ALL
           |  SELECT n + 1, transform(arr, x -> $step) FROM r WHERE n < 5)
           |SELECT * FROM r""".stripMargin
      val jobs = new AtomicInteger(0)
      val listener = new SparkListener {
        override def onJobStart(jobStart: SparkListenerJobStart): Unit = jobs.incrementAndGet()
      }
      sparkContext.listenerBus.waitUntilEmpty()
      sparkContext.addSparkListener(listener)
      try {
        val rows = spark.sql(query).collect().toSeq.sortBy(_.getInt(0))
        sparkContext.listenerBus.waitUntilEmpty()
        (jobs.get(), rows)
      } finally {
        sparkContext.removeSparkListener(listener)
      }
    }
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "",
      SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false",
      SQLConf.CTE_RECURSION_ANCHOR_ROWS_LIMIT_TO_CONVERT_TO_LOCAL_RELATION.key -> "100") {
      // `array_join` is expensive, so the definition keeps its `With`; for a one-digit `x` the
      // step adds 1, as the plain one does.
      val step = "nullif(x + length(array_join(array(cast(x as string)), '-')), 0)"
      val (jobs, rows) = jobsAndRows(step)
      val (plainJobs, plainRows) = jobsAndRows("x + 1")
      assert(rows == plainRows)
      assert(rows.last == Row(5, Seq(5, 6, 7)))
      assert(jobs == plainJobs, s"$jobs jobs with NULLIF, $plainJobs without")

      withUserDefinedFunction("counted_task_inc" -> true) {
        val calls = sparkContext.longAccumulator("recursive UDF calls")
        spark.udf.register("counted_task_inc", (i: Int) => {
          require(TaskContext.get() != null)
          calls.add(1L)
          i + 1
        })
        val (udfJobs, udfRows) = jobsAndRows("IF(x > 0, nullif(counted_task_inc(x), 0), 0)")
        assert(udfRows == plainRows)
        // Four recursive levels each evaluate the UDF once for each of the three elements.
        assert(calls.value == 12L, s"$udfJobs jobs with the UDF")
        assert(udfJobs <= plainJobs + 4, s"$udfJobs jobs with the UDF, $plainJobs for x + 1")
      }

      val anchor = "SELECT * FROM VALUES (1, array(1, 2)), (1, array(2, 3)), (1, array(3, 4))"
      val limit = SQLConf.CTE_RECURSION_ANCHOR_ROWS_LIMIT_TO_CONVERT_TO_LOCAL_RELATION.key
      val (anchorPlainJobs, anchorPlainRows) = jobsAndRows("x + 1", anchor)
      assert(anchorPlainRows.length == 15)
      // A nonconditional projection with a UDF folds on the driver, including in an IF predicate
      // above the row limit.
      withUserDefinedFunction("plain_inc" -> true) {
        spark.udf.register("plain_inc", (i: Int) => i + 1)
        val udfStep = "nullif(plain_inc(x), 0)"
        val (oneRowJobs, oneRowRows) = jobsAndRows(udfStep)
        assert(oneRowRows == plainRows)
        assert(oneRowJobs == plainJobs, s"$oneRowJobs jobs with the UDF, $plainJobs for x + 1")
        val (threeRowJobs, threeRowRows) = jobsAndRows(udfStep, anchor)
        assert(threeRowRows.toSet == anchorPlainRows.toSet)
        assert(threeRowRows.length == anchorPlainRows.length)
        assert(threeRowJobs == anchorPlainJobs,
          s"$threeRowJobs jobs with the UDF, $anchorPlainJobs for x + 1")

        val (predicateJobs, predicateRows) = withSQLConf(limit -> "2") {
          jobsAndRows(s"IF($udfStep > 0, x + 1, x)", anchor)
        }
        assert(predicateRows.toSet == anchorPlainRows.toSet)
        assert(predicateRows.length == anchorPlainRows.length)
        assert(predicateJobs == anchorPlainJobs,
          s"$predicateJobs jobs with a UDF in the predicate, $anchorPlainJobs for x + 1")
      }
      // An eligible projection over an existing local relation folds even above the row limit
      // or at limit 0.
      val (aboveJobs, aboveRows) = withSQLConf(limit -> "2") {
        jobsAndRows(step, anchor)
      }
      assert(aboveRows.toSet == anchorPlainRows.toSet)
      assert(aboveRows.length == anchorPlainRows.length)
      assert(aboveJobs == anchorPlainJobs,
        s"$aboveJobs jobs above the row limit, $anchorPlainJobs for a plain step")
      val (zeroJobs, zeroRows) = withSQLConf(limit -> "0") {
        jobsAndRows(step, anchor)
      }
      assert(zeroRows.toSet == anchorPlainRows.toSet)
      assert(zeroRows.length == anchorPlainRows.length)
      assert(zeroJobs == anchorPlainJobs,
        s"$zeroJobs jobs with the limit 0, $anchorPlainJobs for a plain step")

      // A retained With in an always-evaluated IF predicate can fold above the row limit.
      val (predicateJobs, predicateRows) = withSQLConf(limit -> "2") {
        jobsAndRows(s"IF($step > 0, x + 1, x)", anchor)
      }
      assert(predicateRows.toSet == anchorPlainRows.toSet)
      assert(predicateRows.length == anchorPlainRows.length)
      assert(predicateJobs == anchorPlainJobs,
        s"$predicateJobs jobs with a With in the predicate, $anchorPlainJobs for a plain step")

      val partitionStep = "nullif(x + spark_partition_id(), 0)"
      val (partitionJobs, partitionRows) = jobsAndRows(partitionStep, anchor)
      val (_, driverPartitionRows) = jobsAndRows("x", anchor)
      assert(partitionRows.toSet == driverPartitionRows.toSet)
      assert(partitionRows.length == anchorPlainRows.length)
      assert(partitionJobs == anchorPlainJobs,
        s"$partitionJobs jobs for spark_partition_id, $anchorPlainJobs for a plain step")
      // A partition-dependent definition in a conditional branch still runs in a task.
      val (conditionalPartitionJobs, conditionalPartitionRows) =
        jobsAndRows(s"CASE WHEN x > 0 THEN $partitionStep END", anchor)
      assert(conditionalPartitionRows.length == anchorPlainRows.length)
      assert(conditionalPartitionJobs > anchorPlainJobs,
        s"$conditionalPartitionJobs jobs for conditional spark_partition_id, " +
          s"$anchorPlainJobs for x + 1")

      // A `With` in a conditional branch stays in the plan even outside any higher-order
      // function, so a level holding one, here in a lambda, converts only within the row limit.
      val conditionalStep = s"CASE WHEN x > 0 THEN $step END"
      val (atLimitJobs, atLimitRows) = withSQLConf(limit -> "3") {
        jobsAndRows(conditionalStep, anchor)
      }
      assert(atLimitRows.toSet == anchorPlainRows.toSet)
      assert(atLimitRows.length == anchorPlainRows.length)
      assert(atLimitJobs == anchorPlainJobs,
        s"$atLimitJobs jobs at the row limit, $anchorPlainJobs for a plain step")
      Seq("2", "0").foreach { rowLimit =>
        val (beyondJobs, beyondRows) = withSQLConf(limit -> rowLimit) {
          jobsAndRows(conditionalStep, anchor)
        }
        assert(beyondRows.toSet == anchorPlainRows.toSet)
        assert(beyondRows.length == anchorPlainRows.length)
        assert(beyondJobs > anchorPlainJobs,
          s"$beyondJobs jobs at limit $rowLimit, $anchorPlainJobs for a plain step")
      }
    }
  }

  test("SPARK-62323: a With in a conditional branch is not folded before a filter is pushed") {
    // The test session excludes `ConvertToLocalRelation`; with it enabled, a projection holding a
    // `With` must still not fold, or the row the filter above removes would be evaluated first.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true", SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "",
      SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
      checkAnswer(
        spark.sql(
          "SELECT v FROM (SELECT a, CASE WHEN a > 0 THEN nullif(10 / (a - 1), 0) END AS v " +
            "FROM VALUES (1), (2) AS t(a)) WHERE a = 2"),
        Row(10.0))
    }
  }

  test("SPARK-59954: a With in a DECLARE VARIABLE default is evaluated once") {
    // `CreateVariableExec` evaluates the default on the driver, so the accumulator needs no job to
    // read. `plus_one_counted` is deterministic but not cheap, so its definition is worth
    // memoizing, and the NULLIF and BETWEEN defaults below each read it twice. The conf block pins
    // the `With` form of `NullIf` and `Between`, so a suite-level override cannot switch this test
    // to the inlined form.
    val calls = sparkContext.longAccumulator("calls")
    withUserDefinedFunction("plus_one_counted" -> true) {
      spark.udf.register("plus_one_counted", (i: Int) => { calls.add(1); i + 1 })
      withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
        withSessionVariable("v1", "v2", "v3") {
          sql("DECLARE OR REPLACE VARIABLE v1 INT DEFAULT nullif(plus_one_counted(1), 3)")
          assert(calls.value == 1, s"the NULLIF default called the UDF ${calls.value} times")
          checkAnswer(sql("SELECT v1"), Row(2))

          calls.reset()
          sql("DECLARE OR REPLACE VARIABLE v2 BOOLEAN DEFAULT plus_one_counted(1) BETWEEN 1 AND 3")
          assert(calls.value == 1, s"the BETWEEN default called the UDF ${calls.value} times")
          checkAnswer(sql("SELECT v2"), Row(true))

          // A seeded form of the SPARK-59954 repro. This checks that the command is planned and the
          // `Rand` inside the definition is initialized, not the value: every copy of `rand(5)`
          // would draw the same first number.
          sql("DECLARE OR REPLACE VARIABLE v3 DOUBLE DEFAULT nullif(rand(5), 0.5)")
          checkAnswer(sql("SELECT v3 IS NULL OR (v3 >= 0 AND v3 < 1)"), Row(true))
        }
      }
    }
  }

  test("SPARK-62715: simple CASE reads a nondeterministic operand once") {
    // Pins the memoizing default against a suite-level override, and ANSI mode, so that reading the
    // operand on the b = 0 row below would fail.
    withSQLConf(
        SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      val caseOverRand =
        "CASE CAST(rand(0) * 3 AS INT) WHEN 0 THEN 'a' WHEN 1 THEN 'b' WHEN 2 THEN 'c' END"
      onEachEvalPath {
        // The operand is always 0, 1 or 2, so read once it matches a WHEN on every row. Read again
        // at each WHEN, it can miss all three and give NULL.
        val df = spark.range(0, 1000, 1, 1).selectExpr(s"$caseOverRand AS v")
        checkAnswer(df.where("v IS NULL"), Nil)

        // The same for an operand that the optimizer replaces, as `nvl` is replaced by `coalesce`.
        val replaced = spark.range(0, 1000, 1, 1).selectExpr(
          "CASE nvl(CAST(rand(0) * 3 AS INT), 0) WHEN 0 THEN 'a' WHEN 1 THEN 'b' WHEN 2 THEN 'c' " +
            "END AS v")
        checkAnswer(replaced.where("v IS NULL"), Nil)

        // The optimizer copies the inner CASE into each condition of the outer one, and those
        // copies read the inner operand once between them.
        val nested = spark.range(0, 1000, 1, 1).selectExpr(
          s"CASE ($caseOverRand) WHEN 'a' THEN 1 WHEN 'b' THEN 2 WHEN 'c' THEN 3 END AS v")
        checkAnswer(nested.where("v IS NULL"), Nil)

        // The operand is still read where the CASE is: the AND never lets the row with b = 0
        // reach the CASE, so its division does not run.
        checkAnswer(
          sql("SELECT a FROM VALUES (1, 0), (2, 1) AS t(a, b) WHERE b <> 0 AND " +
            "CASE (CAST(rand(0) * 2 AS INT) + a) DIV b WHEN 0 THEN false WHEN 1 THEN false " +
            "ELSE true END"),
          Row(2))

        // A CASE in a lambda function reads its operand per element, even when the CASE around
        // the call cannot find its own operand: `reduce` is an alias, whose node carries a tag of
        // its own. A sum of 50 bits read per element is neither 0 nor 50.
        val sums = spark.range(0, 20, 1, 1).selectExpr(
          "CASE reduce(sequence(1, 50), 0, (acc, x) -> acc + CASE CAST(rand(0) * 2 AS INT) " +
            "WHEN 0 THEN 0 WHEN 1 THEN 1 END) WHEN 0 THEN 'zero' WHEN 50 THEN 'all' " +
            "ELSE 'mixed' END AS v")
        checkAnswer(sums.where("v <> 'mixed'"), Nil)
      }

      // A deterministic operand reads the same value at every WHEN, so it is left as it is, even
      // next to a nondeterministic WHEN value.
      val plan = spark.range(3)
        .selectExpr("CASE id % 3 WHEN CAST(rand(0) * 3 AS INT) THEN 'a' WHEN 1 THEN 'b' END")
        .queryExecution.optimizedPlan
      assert(!plan.containsPattern(WITH_EXPRESSION), s"expected no With in $plan")

      // The other optimizer rules still see the CASE as written: the comparison is pushed into
      // its branches, which a `With` around the CASE would have hidden from them.
      val pushed = spark.range(3).where(s"($caseOverRand) = 'a'")
        .queryExecution.optimizedPlan.collect {
          case p => p.expressions.flatMap(_.collect { case c: CaseWhen => c.dataType })
        }.flatten
      assert(pushed == Seq(BooleanType), s"expected the comparison in the branches, got $pushed")
    }
  }

  test("SPARK-62715: nested simple CASE reads the inner operand once when only some outer WHEN " +
      "values are literals") {
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
      val inner =
        "CASE CAST(rand(0) * 3 AS INT) WHEN 0 THEN 'a' WHEN 1 THEN 'b' WHEN 2 THEN 'c' END"
      // `s1` and `s` hold 'a' and 'b' but are not foldable: a comparison with one of them keeps
      // the inner CASE whole, while one with a literal is pushed into a copy of the inner CASE.
      val df = spark.range(0, 1000, 1, 1).selectExpr(
        "concat('a', substr(CAST(id AS STRING), 1, 0)) AS s1",
        "concat('b', substr(CAST(id AS STRING), 1, 0)) AS s")
      onEachEvalPath {
        // The copies of the inner operand in the whole inner CASE are read with those in the
        // copies that the literals were pushed into.
        checkAnswer(
          df.selectExpr(s"CASE ($inner) WHEN 'a' THEN 1 WHEN s THEN 2 WHEN 'c' THEN 3 END AS v")
            .where("v IS NULL"),
          Nil)

        // The whole inner CASE, read once as the outer operand, reads the inner operand that the
        // copy the literal was pushed into reads.
        checkAnswer(
          df.selectExpr(s"CASE ($inner) WHEN s1 THEN 1 WHEN s THEN 2 WHEN 'c' THEN 3 END AS v")
            .where("v IS NULL"),
          Nil)
      }
    }
  }

  test("SPARK-62715: nested simple CASE reads the inner operand in a Python UDF around it") {
    assume(shouldTestPythonUDFs)
    withUserDefinedFunction("pyudf" -> true) {
      registerTestUDF(TestPythonUDF(name = "pyudf"), spark)
      withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
        val inner =
          "CASE CAST(rand(0) * 3 AS INT) WHEN 0 THEN 'a' WHEN 1 THEN 'b' WHEN 2 THEN 'c' END"
        val df = spark.range(0, 1000, 1, 1)
          .selectExpr("concat('b', substr(CAST(id AS STRING), 1, 0)) AS s")
        onEachEvalPath {
          // The UDF call is the outer operand, and holds every copy of the inner operand, so the
          // inner operand is read in the call, which `ExtractPythonUDFs` moves out of the CASE.
          val v = df.selectExpr(
            s"CASE pyudf($inner) WHEN 'a' THEN 1 WHEN s THEN 2 WHEN 'c' THEN 3 END AS v")
          checkAnswer(v.where("v IS NULL"), Nil)
        }
      }
    }
  }

  test("SPARK-62715: nested simple CASE reads the inner operand in a Python UDF around it when " +
      "the outer operand loses its mark") {
    assume(shouldTestPythonUDFs)
    withUserDefinedFunction("pyudf" -> true) {
      registerTestUDF(TestPythonUDF(name = "pyudf"), spark)
      withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
        val inner =
          "CASE CAST(rand(0) * 3 AS INT) WHEN 0 THEN 'a' WHEN 1 THEN 'b' WHEN 2 THEN 'c' END"
        // `ifnull` is registered as an alias, so the outer operand loses its mark, and each copy
        // of it holds a UDF call that `ExtractPythonUDFs` moves out of the outer CASE.
        val operand = s"ifnull(pyudf($inner), 'z')"
        onEachEvalPath {
          val v = spark.range(0, 1000, 1, 1).selectExpr(
            s"CASE $operand WHEN 'a' THEN 1 WHEN 'b' THEN 2 WHEN 'c' THEN 3 END AS v")
          checkAnswer(v.where("v IS NULL"), Nil)
        }
      }
    }
  }

  test("SPARK-62715: simple CASE in a recursive CTE reads its operand only where the CASE is") {
    withSQLConf(
        SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      onEachEvalPath {
        // `UnionLoopExec` optimizes the recursive step again, and the AND still keeps the rows with
        // a % 3 = 0 from the division in the operand.
        checkAnswer(
          sql(
            """WITH RECURSIVE r(a) AS (
              |  SELECT id FROM range(0, 300, 1, 1)
              |  UNION ALL
              |  SELECT a + 1000 FROM r WHERE a < 1000 AND a % 3 <> 0 AND
              |    CASE (CAST(rand(0) * 2 AS INT) + a) DIV (a % 3)
              |      WHEN 0 THEN false WHEN 1 THEN true WHEN 2 THEN true END)
              |SELECT count(*) FROM r
              |""".stripMargin),
          Row(302))
      }
    }
  }

  test("SPARK-62715: simple CASE in a lambda function in a recursive CTE reads its operand per " +
      "element") {
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
      // `UnionLoopExec` optimizes the anchor and the recursive step again. The lambda function is
      // in the first condition of the CASE around it, which is always evaluated, and still reads
      // the operand per element there, so a sum of 50 bits is neither 0 nor 50.
      val lambdaCase = "CASE reduce(sequence(1, 50), 0, (acc, x) -> acc + CASE " +
        "CAST(rand(0) * 2 AS INT) WHEN 0 THEN 0 WHEN 1 THEN 1 END) WHEN 0 THEN 'zero' " +
        "WHEN 50 THEN 'all' ELSE 'mixed' END"
      onEachEvalPath {
        checkAnswer(
          sql(
            s"""WITH RECURSIVE r(a, v) AS (
               |  SELECT id, $lambdaCase FROM range(0, 20, 1, 1)
               |  UNION ALL
               |  SELECT a + 1000, $lambdaCase FROM r WHERE a < 1000)
               |SELECT * FROM r WHERE v <> 'mixed'
               |""".stripMargin),
          Nil)
      }
    }
  }

  test("in") {
    val df = Seq((1, "x"), (2, "y"), (3, "z")).toDF("a", "b")
    checkAnswer(df.filter($"a".isin(1, 2)),
      df.collect().toSeq.filter(r => r.getInt(0) == 1 || r.getInt(0) == 2))
    checkAnswer(df.filter($"a".isin(3, 2)),
      df.collect().toSeq.filter(r => r.getInt(0) == 3 || r.getInt(0) == 2))
    checkAnswer(df.filter($"a".isin(3, 1)),
      df.collect().toSeq.filter(r => r.getInt(0) == 3 || r.getInt(0) == 1))
    checkAnswer(df.filter($"b".isin("y", "x")),
      df.collect().toSeq.filter(r => r.getString(1) == "y" || r.getString(1) == "x"))
    checkAnswer(df.filter($"b".isin("z", "x")),
      df.collect().toSeq.filter(r => r.getString(1) == "z" || r.getString(1) == "x"))
    checkAnswer(df.filter($"b".isin("z", "y")),
      df.collect().toSeq.filter(r => r.getString(1) == "z" || r.getString(1) == "y"))

    // Auto casting should work with mixture of different types in collections
    checkAnswer(df.filter($"a".isin(1.toShort, "2")),
      df.collect().toSeq.filter(r => r.getInt(0) == 1 || r.getInt(0) == 2))
    checkAnswer(df.filter($"a".isin("3", 2.toLong)),
      df.collect().toSeq.filter(r => r.getInt(0) == 3 || r.getInt(0) == 2))
    checkAnswer(df.filter($"a".isin(3, "1")),
      df.collect().toSeq.filter(r => r.getInt(0) == 3 || r.getInt(0) == 1))

    val df2 = Seq((1, Seq(1)), (2, Seq(2)), (3, Seq(3))).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df2.filter($"a".isin($"b"))
      },
      condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
      parameters = Map(
        "functionName" -> "`in`",
        "dataType" -> "[\"INT\", \"ARRAY<INT>\"]",
        "sqlExpr" -> "\"(a IN (b))\""),
      context = ExpectedContext(fragment = "isin", callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("IN/INSET with bytes, shorts, ints, dates") {
    def check(): Unit = {
      val values = Seq(
        (Byte.MinValue, Some(Short.MinValue), Int.MinValue, Date.valueOf("2017-01-01")),
        (Byte.MaxValue, None, Int.MaxValue, null))
      val df = values.toDF("b", "s", "i", "d")
      checkAnswer(df.select($"b".isin(Byte.MinValue, Byte.MaxValue)), Seq(Row(true), Row(true)))
      checkAnswer(df.select($"b".isin(-1.toByte, 2.toByte)), Seq(Row(false), Row(false)))
      checkAnswer(df.select($"s".isin(Short.MinValue, 1.toShort)), Seq(Row(true), Row(null)))
      checkAnswer(df.select($"s".isin(0.toShort, null)), Seq(Row(null), Row(null)))
      checkAnswer(df.select($"i".isin(0, Int.MinValue)), Seq(Row(true), Row(false)))
      checkAnswer(df.select($"i".isin(null, Int.MinValue)), Seq(Row(true), Row(null)))
      checkAnswer(
        df.select($"d".isin(Date.valueOf("1950-01-01"), Date.valueOf("2017-01-01"))),
        Seq(Row(true), Row(null)))
      checkAnswer(
        df.select($"d".isin(Date.valueOf("1950-01-01"), null)),
        Seq(Row(null), Row(null)))
    }

    withSQLConf(SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "10") {
      check()
    }

    withSQLConf(
      SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "0",
      SQLConf.OPTIMIZER_INSET_SWITCH_THRESHOLD.key -> "0") {
      check()
    }

    withSQLConf(
      SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "0",
      SQLConf.OPTIMIZER_INSET_SWITCH_THRESHOLD.key -> "20") {
      check()
    }
  }

  test("isInCollection: Scala Collection") {
    Seq(0, 1, 10).foreach { optThreshold =>
      Seq(0, 1, 10).foreach { switchThreshold =>
        withSQLConf(
          SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> optThreshold.toString,
          SQLConf.OPTIMIZER_INSET_SWITCH_THRESHOLD.key -> switchThreshold.toString) {
          val df = Seq((1, "x"), (2, "y"), (3, "z")).toDF("a", "b")
          // Test with different types of collections
          checkAnswer(df.filter($"a".isInCollection(Seq(3, 1))),
            df.collect().toSeq.filter(r => r.getInt(0) == 3 || r.getInt(0) == 1))
          checkAnswer(df.filter($"a".isInCollection(Seq(1, 2).toSet)),
            df.collect().toSeq.filter(r => r.getInt(0) == 1 || r.getInt(0) == 2))
          checkAnswer(df.filter($"a".isInCollection(Seq(3, 2).toArray)),
            df.collect().toSeq.filter(r => r.getInt(0) == 3 || r.getInt(0) == 2))
          checkAnswer(df.filter($"a".isInCollection(Seq(3, 1).toList)),
            df.collect().toSeq.filter(r => r.getInt(0) == 3 || r.getInt(0) == 1))

          val df2 = Seq((1, Seq(1)), (2, Seq(2)), (3, Seq(3))).toDF("a", "b")
          checkError(
            exception = intercept[AnalysisException] {
              df2.filter($"a".isInCollection(Seq($"b")))
            },
            condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
            parameters = Map(
              "functionName" -> "`in`",
              "dataType" -> "[\"INT\", \"ARRAY<INT>\"]",
              "sqlExpr" -> "\"(a IN (b))\""),
            context = ExpectedContext(
              fragment = "isInCollection",
              callSitePattern = getCurrentClassCallSitePattern)
          )
        }
      }
    }
  }

  test("SPARK-31553: isInCollection - collection element types") {
    val expected = Seq(Row(true), Row(false))
    Seq(0, 1, 10).foreach { optThreshold =>
      Seq(0, 1, 10).foreach { switchThreshold =>
        withSQLConf(
          SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> optThreshold.toString,
          SQLConf.OPTIMIZER_INSET_SWITCH_THRESHOLD.key -> switchThreshold.toString) {
          checkAnswer(Seq(0).toDS().select($"value".isInCollection(Seq(null))), Seq(Row(null)))
          checkAnswer(
            Seq(true).toDS().select($"value".isInCollection(Seq(true, false))),
            Seq(Row(true)))
          checkAnswer(
            Seq(0.toByte, 1.toByte).toDS().select($"value".isInCollection(Seq(0.toByte, 2.toByte))),
            expected)
          checkAnswer(
            Seq(0.toShort, 1.toShort).toDS()
              .select($"value".isInCollection(Seq(0.toShort, 2.toShort))),
            expected)
          checkAnswer(Seq(0, 1).toDS().select($"value".isInCollection(Seq(0, 2))), expected)
          checkAnswer(Seq(0L, 1L).toDS().select($"value".isInCollection(Seq(0L, 2L))), expected)
          checkAnswer(Seq(0.0f, 1.0f).toDS()
            .select($"value".isInCollection(Seq(0.0f, 2.0f))), expected)
          checkAnswer(Seq(0.0D, 1.0D).toDS()
            .select($"value".isInCollection(Seq(0.0D, 2.0D))), expected)
          checkAnswer(
            Seq(BigDecimal(0), BigDecimal(2)).toDS()
              .select($"value".isInCollection(Seq(BigDecimal(0), BigDecimal(1)))),
            expected)
          checkAnswer(
            Seq("abc", "def").toDS().select($"value".isInCollection(Seq("abc", "xyz"))),
            expected)
          checkAnswer(
            Seq(Date.valueOf("2020-04-29"), Date.valueOf("2020-05-01")).toDS()
              .select($"value".isInCollection(
                Seq(Date.valueOf("2020-04-29"), Date.valueOf("2020-04-30")))),
            expected)
          checkAnswer(
            Seq(new Timestamp(0), new Timestamp(2)).toDS()
              .select($"value".isInCollection(Seq(new Timestamp(0), new Timestamp(1)))),
            expected)
          checkAnswer(
            Seq(Array("a", "b"), Array("c", "d")).toDS()
              .select($"value".isInCollection(Seq(Array("a", "b"), Array("x", "z")))),
            expected)
        }
      }
    }
  }

  test("&&") {
    checkAnswer(
      booleanData.filter($"a" && true),
      Row(true, false) :: Row(true, true) :: Nil)

    checkAnswer(
      booleanData.filter($"a" && false),
      Nil)

    checkAnswer(
      booleanData.filter($"a" && $"b"),
      Row(true, true) :: Nil)
  }

  test("||") {
    checkAnswer(
      booleanData.filter($"a" || true),
      booleanData.collect().toImmutableArraySeq)

    checkAnswer(
      booleanData.filter($"a" || false),
      Row(true, false) :: Row(true, true) :: Nil)

    checkAnswer(
      booleanData.filter($"a" || $"b"),
      Row(false, true) :: Row(true, false) :: Row(true, true) :: Nil)
  }

  test("SPARK-7321 when conditional statements") {
    val testData = (1 to 3).map(i => (i, i.toString)).toDF("key", "value")

    checkAnswer(
      testData.select(when($"key" === 1, -1).when($"key" === 2, -2).otherwise(0)),
      Seq(Row(-1), Row(-2), Row(0))
    )

    // Without the ending otherwise, return null for unmatched conditions.
    // Also test putting a non-literal value in the expression.
    checkAnswer(
      testData.select(when($"key" === 1, lit(0) - $"key").when($"key" === 2, -2)),
      Seq(Row(-1), Row(-2), Row(null))
    )

    // Test error handling for invalid expressions.
    intercept[IllegalArgumentException] { $"key".when($"key" === 1, -1) }
    intercept[IllegalArgumentException] { $"key".otherwise(-1) }
    intercept[IllegalArgumentException] { when($"key" === 1, -1).otherwise(-1).otherwise(-1) }
  }

  test("sqrt") {
    checkAnswer(
      testData.select(sqrt($"key")).orderBy($"key".asc),
      (1 to 100).map(n => Row(math.sqrt(n)))
    )

    checkAnswer(
      testData.select(sqrt($"value"), $"key").orderBy($"key".asc, $"value".asc),
      (1 to 100).map(n => Row(math.sqrt(n), n))
    )

    checkAnswer(
      testData.select(sqrt(lit(null))),
      (1 to 100).map(_ => Row(null))
    )
  }

  test("upper") {
    checkAnswer(
      lowerCaseData.select(upper($"l")),
      ('a' to 'd').map(c => Row(c.toString.toUpperCase(Locale.ROOT)))
    )

    checkAnswer(
      testData.select(upper($"value"), $"key"),
      (1 to 100).map(n => Row(n.toString, n))
    )

    checkAnswer(
      testData.select(upper(lit(null))),
      (1 to 100).map(n => Row(null))
    )

    checkAnswer(
      sql("SELECT upper('aB'), ucase('cDe')"),
      Row("AB", "CDE"))
  }

  test("lower") {
    checkAnswer(
      upperCaseData.select(lower($"L")),
      ('A' to 'F').map(c => Row(c.toString.toLowerCase(Locale.ROOT)))
    )

    checkAnswer(
      testData.select(lower($"value"), $"key"),
      (1 to 100).map(n => Row(n.toString, n))
    )

    checkAnswer(
      testData.select(lower(lit(null))),
      (1 to 100).map(n => Row(null))
    )

    checkAnswer(
      sql("SELECT lower('aB'), lcase('cDe')"),
      Row("ab", "cde"))
  }

  test("monotonically_increasing_id") {
    // Make sure we have 2 partitions, each with 2 records.
    val df = sparkContext.parallelize(Seq[Int](), 2).mapPartitions { _ =>
      Iterator(Tuple1(1), Tuple1(2))
    }.toDF("a")
    checkAnswer(
      df.select(monotonically_increasing_id(), expr("monotonically_increasing_id()")),
      Row(0L, 0L) ::
        Row(1L, 1L) ::
        Row((1L << 33) + 0L, (1L << 33) + 0L) ::
        Row((1L << 33) + 1L, (1L << 33) + 1L) :: Nil
    )
  }

  test("spark_partition_id") {
    // Make sure we have 2 partitions, each with 2 records.
    val df = sparkContext.parallelize(Seq[Int](), 2).mapPartitions { _ =>
      Iterator(Tuple1(1), Tuple1(2))
    }.toDF("a")
    checkAnswer(
      df.select(spark_partition_id()),
      Row(0) :: Row(0) :: Row(1) :: Row(1) :: Nil
    )
  }

  test("input_file_name, input_file_block_start, input_file_block_length - more than one source") {
    withTempView("tempView1") {
      withTable("tab1", "tab2") {
        val data = sparkContext.parallelize(0 to 9).toDF("id")
        data.write.saveAsTable("tab1")
        data.write.saveAsTable("tab2")
        data.createOrReplaceTempView("tempView1")
        Seq(
          ("input_file_name", 26),
          ("input_file_block_start", 33),
          ("input_file_block_length", 34)).foreach { case (f, e) =>
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"SELECT *, $f() FROM tab1 JOIN tab2 ON tab1.id = tab2.id")
            },
            condition = "MULTI_SOURCES_UNSUPPORTED_FOR_EXPRESSION",
            parameters = Map("expr" -> s""""$f()""""),
            context = ExpectedContext(
              fragment = s"$f()",
              start = 10,
              stop = e)
          )
        }

        def checkResult(
            fromClause: String,
            exceptionExpected: Boolean,
            numExpectedRows: Int = 0): Unit = {
          val stmt = s"SELECT *, input_file_name() FROM ($fromClause)"
          if (exceptionExpected) {
            checkError(
              exception = intercept[AnalysisException] {
                sql(stmt)
              },
              condition = "MULTI_SOURCES_UNSUPPORTED_FOR_EXPRESSION",
              parameters = Map("expr" -> """"input_file_name()""""),
              context = ExpectedContext(
                fragment = s"input_file_name()",
                start = 10,
                stop = 26)
            )
          } else {
            assert(sql(stmt).count() == numExpectedRows)
          }
        }

        checkResult(
          "SELECT * FROM tab1 UNION ALL SELECT * FROM tab2 UNION ALL SELECT * FROM tab2",
          exceptionExpected = false,
          numExpectedRows = 30)

        checkResult(
          "(SELECT * FROM tempView1 NATURAL JOIN tab2) UNION ALL SELECT * FROM tab2",
          exceptionExpected = false,
          numExpectedRows = 20)

        checkResult(
          "(SELECT * FROM tab1 UNION ALL SELECT * FROM tab2) NATURAL JOIN tempView1",
          exceptionExpected = false,
          numExpectedRows = 20)

        checkResult(
          "(SELECT * FROM tempView1 UNION ALL SELECT * FROM tab2) NATURAL JOIN tab2",
          exceptionExpected = true)

        checkResult(
          "(SELECT * FROM tab1 NATURAL JOIN tab2) UNION ALL SELECT * FROM tab2",
          exceptionExpected = true)

        checkResult(
          "(SELECT * FROM tab1 UNION ALL SELECT * FROM tab2) NATURAL JOIN tab2",
          exceptionExpected = true)
      }
    }
  }

  test("input_file_name, input_file_block_start, input_file_block_length - FileScanRDD") {
    withTempPath { dir =>
      val data = sparkContext.parallelize(0 to 10).toDF("id")
      data.write.parquet(dir.getCanonicalPath)

      // Test the 3 expressions when reading from files
      val q = spark.read.parquet(dir.getCanonicalPath).select(
        input_file_name(), expr("input_file_block_start()"), expr("input_file_block_length()"))
      val firstRow = q.head()
      assert(firstRow.getString(0).contains(dir.toURI.getPath))
      assert(firstRow.getLong(1) == 0)
      assert(firstRow.getLong(2) > 0)

      // Now read directly from the original RDD without going through any files to make sure
      // we are returning empty string, -1, and -1.
      checkAnswer(
        data.select(
          input_file_name(), expr("input_file_block_start()"), expr("input_file_block_length()")
        ).limit(1),
        Row("", -1L, -1L))
    }
  }

  test("input_file_name, input_file_block_start, input_file_block_length - HadoopRDD") {
    withTempPath { dir =>
      val data = sparkContext.parallelize((0 to 10).map(_.toString)).toDF()
      data.write.text(dir.getCanonicalPath)
      val df = spark.sparkContext.textFile(dir.getCanonicalPath).toDF()

      // Test the 3 expressions when reading from files
      val q = df.select(
        input_file_name(), expr("input_file_block_start()"), expr("input_file_block_length()"))
      val firstRow = q.head()
      assert(firstRow.getString(0).contains(dir.toURI.getPath))
      assert(firstRow.getLong(1) == 0)
      assert(firstRow.getLong(2) > 0)

      // Now read directly from the original RDD without going through any files to make sure
      // we are returning empty string, -1, and -1.
      checkAnswer(
        data.select(
          input_file_name(), expr("input_file_block_start()"), expr("input_file_block_length()")
        ).limit(1),
        Row("", -1L, -1L))
    }
  }

  test("input_file_name, input_file_block_start, input_file_block_length - NewHadoopRDD") {
    withTempPath { dir =>
      val data = sparkContext.parallelize((0 to 10).map(_.toString)).toDF()
      data.write.text(dir.getCanonicalPath)
      val rdd = spark.sparkContext.newAPIHadoopFile(
        dir.getCanonicalPath,
        classOf[NewTextInputFormat],
        classOf[LongWritable],
        classOf[Text])
      val df = rdd.map(pair => pair._2.toString).toDF()

      // Test the 3 expressions when reading from files
      val q = df.select(
        input_file_name(), expr("input_file_block_start()"), expr("input_file_block_length()"))
      val firstRow = q.head()
      assert(firstRow.getString(0).contains(dir.toURI.getPath))
      assert(firstRow.getLong(1) == 0)
      assert(firstRow.getLong(2) > 0)

      // Now read directly from the original RDD without going through any files to make sure
      // we are returning empty string, -1, and -1.
      checkAnswer(
        data.select(
          input_file_name(), expr("input_file_block_start()"), expr("input_file_block_length()")
        ).limit(1),
        Row("", -1L, -1L))
    }
  }

  test("columns can be compared") {
    assert($"key".desc == $"key".desc)
    assert($"key".desc != $"key".asc)
  }

  test("alias with metadata") {
    val metadata = new MetadataBuilder()
      .putString("originName", "value")
      .build()
    val schema = testData
      .select($"*", col("value").as("abc", metadata))
      .schema
    assert(schema("value").metadata === Metadata.empty)
    assert(schema("abc").metadata === metadata)
  }

  test("rand") {
    val randCol = testData.select($"key", rand(5L).as("rand"))
    randCol.columns.length should be (2)
    val rows = randCol.collect()
    rows.foreach { row =>
      assert(row.getDouble(1) <= 1.0)
      assert(row.getDouble(1) >= 0.0)
    }

    def checkNumProjects(df: DataFrame, expectedNumProjects: Int): Unit = {
      val projects = df.queryExecution.sparkPlan.collect {
        case tungstenProject: ProjectExec => tungstenProject
      }
      assert(projects.size === expectedNumProjects)
    }

    // We first create a plan with two Projects.
    // Project [rand + 1 AS rand1, rand - 1 AS rand2]
    //   Project [key, (Rand 5 + 1) AS rand]
    //     LogicalRDD [key, value]
    // Because Rand function is not deterministic, the column rand is not deterministic.
    // So, in the optimizer, we will not collapse Project [rand + 1 AS rand1, rand - 1 AS rand2]
    // and Project [key, Rand 5 AS rand]. The final plan still has two Projects.
    val dfWithTwoProjects =
      testData
        .select($"key", (rand(5L) + 1).as("rand"))
        .select(($"rand" + 1).as("rand1"), ($"rand" - 1).as("rand2"))
    checkNumProjects(dfWithTwoProjects, 2)

    // Now, we add one more project rand1 - rand2 on top of the query plan.
    // Since rand1 and rand2 are deterministic (they basically apply +/- to the generated
    // rand value), we can collapse rand1 - rand2 to the Project generating rand1 and rand2.
    // So, the plan will be optimized from ...
    // Project [(rand1 - rand2) AS (rand1 - rand2)]
    //   Project [rand + 1 AS rand1, rand - 1 AS rand2]
    //     Project [key, (Rand 5 + 1) AS rand]
    //       LogicalRDD [key, value]
    // to ...
    // Project [((rand + 1 AS rand1) - (rand - 1 AS rand2)) AS (rand1 - rand2)]
    //   Project [key, Rand 5 AS rand]
    //     LogicalRDD [key, value]
    val dfWithThreeProjects = dfWithTwoProjects.select($"rand1" - $"rand2")
    checkNumProjects(dfWithThreeProjects, 2)
    dfWithThreeProjects.collect().foreach { row =>
      assert(row.getDouble(0) === 2.0 +- 0.0001)
    }
  }

  test("randn") {
    val randCol = testData.select($"key", randn(5L).as("rand"))
    randCol.columns.length should be (2)
    val rows = randCol.collect()
    rows.foreach { row =>
      assert(row.getDouble(1) <= 4.0)
      assert(row.getDouble(1) >= -4.0)
    }
  }

  test("bitwiseAND") {
    checkAnswer(
      testData2.select($"a".bitwiseAND(75)),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) & 75)))

    checkAnswer(
      testData2.select($"a".bitwiseAND($"b").bitwiseAND(22)),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) & r.getInt(1) & 22)))
  }

  test("bitwiseOR") {
    checkAnswer(
      testData2.select($"a".bitwiseOR(170)),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) | 170)))

    checkAnswer(
      testData2.select($"a".bitwiseOR($"b").bitwiseOR(42)),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) | r.getInt(1) | 42)))
  }

  test("bitwiseXOR") {
    checkAnswer(
      testData2.select($"a".bitwiseXOR(112)),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) ^ 112)))

    checkAnswer(
      testData2.select($"a".bitwiseXOR($"b").bitwiseXOR(39)),
      testData2.collect().toSeq.map(r => Row(r.getInt(0) ^ r.getInt(1) ^ 39)))
  }

  test("SPARK-37646: lit") {
    assert(lit($"foo") == $"foo")
    assert(lit($"foo") == $"foo")
    assert(lit(1).expr == Literal(1))
    assert(lit(null).expr == Literal(null, NullType))
  }

  test("typedLit") {
    assert(typedLit($"foo") == $"foo")
    assert(typedLit($"foo") == $"foo")
    assert(typedLit(1).expr == Literal(1))
    assert(typedLit[String](null).expr == Literal(null, StringType))

    val df = Seq(Tuple1(0)).toDF("a")
    // Only check the types `lit` cannot handle
    checkAnswer(
      df.select(typedLit(Seq(1, 2, 3))),
      Row(Seq(1, 2, 3)) :: Nil)
    checkAnswer(
      df.select(typedLit(Map("a" -> 1, "b" -> 2))),
      Row(Map("a" -> 1, "b" -> 2)) :: Nil)
    checkAnswer(
      df.select(typedLit(("a", 2, 1.0))),
      Row(Row("a", 2, 1.0)) :: Nil)
  }

  test("SPARK-31563: sql of InSet for UTF8String collection") {
    val inSet = InSet(Literal("a"), Set("a", "b").map(UTF8String.fromString))
    assert(inSet.sql === "('a' IN ('a', 'b'))")
  }

  def checkAnswer(
      df: => DataFrame,
      expectedAnswer: Seq[Row],
      expectedSchema: StructType): Unit = {
    checkAnswer(df, expectedAnswer)
    assert(df.schema == expectedSchema)
  }

  private lazy val structType = StructType(Seq(
    StructField("a", IntegerType, nullable = false),
    StructField("b", IntegerType, nullable = true),
    StructField("c", IntegerType, nullable = false)))

  private lazy val structLevel1: DataFrame = spark.createDataFrame(
    sparkContext.parallelize(Row(Row(1, null, 3)) :: Nil),
    StructType(Seq(StructField("a", structType, nullable = false))))

  private lazy val nullableStructLevel1: DataFrame = spark.createDataFrame(
    sparkContext.parallelize(Row(null) :: Row(Row(1, null, 3)) :: Nil),
    StructType(Seq(StructField("a", structType, nullable = true))))

  private lazy val structLevel2: DataFrame = spark.createDataFrame(
    sparkContext.parallelize(Row(Row(Row(1, null, 3))) :: Nil),
    StructType(Seq(
      StructField("a", StructType(Seq(
        StructField("a", structType, nullable = false))),
        nullable = false))))

  private lazy val nullableStructLevel2: DataFrame = spark.createDataFrame(
    sparkContext.parallelize(Row(null) :: Row(Row(null)) :: Row(Row(Row(1, null, 3))) :: Nil),
    StructType(Seq(
      StructField("a", StructType(Seq(
        StructField("a", structType, nullable = true))),
        nullable = true))))

  private lazy val structLevel3: DataFrame = spark.createDataFrame(
    sparkContext.parallelize(Row(Row(Row(Row(1, null, 3)))) :: Nil),
    StructType(Seq(
      StructField("a", StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", structType, nullable = false))),
          nullable = false))),
        nullable = false))))

  test("nested updates should report type errors through non-struct inputs") {
    val cases = Seq(
      (testData, "key", "a.b", "key", "a"),
      (structLevel1, "a", "b.x.y", "a.b", "x"))
    cases.foreach { case (df, column, path, input, parent) =>
      Seq("withField", "dropFields").foreach { operation =>
        val value = if (operation == "withField") "WithField(2)" else "dropfield()"
        checkError(
          exception = intercept[AnalysisException] {
            val updated = if (operation == "withField") {
              col(column).withField(path, lit(2))
            } else {
              col(column).dropFields(path)
            }
            df.select(updated)
          },
          condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
          parameters = Map(
            "sqlExpr" ->
              s""""update_fields($input, WithField(update_fields($input.$parent, $value)))"""",
            "paramIndex" -> "first",
            "inputSql" -> s""""$input"""",
            "inputType" -> "\"INT\"",
            "requiredType" -> "\"STRUCT\""),
          context = ExpectedContext(
            fragment = operation,
            callSitePattern = getCurrentClassCallSitePattern))
      }
    }
  }

  test("withField should throw an exception if called on a non-StructType column") {
    checkError(
      exception = intercept[AnalysisException] {
        testData.withColumn("key", $"key".withField("a", lit(2)))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"update_fields(key, WithField(2))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"key\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"STRUCT\""),
      context = ExpectedContext(
        fragment = "withField",
        callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("withField should throw an exception if either fieldName or col argument are null") {
    intercept[IllegalArgumentException] {
      structLevel1.withColumn("a", $"a".withField(null, lit(2)))
    }.getMessage should include("fieldName cannot be null")

    intercept[IllegalArgumentException] {
      structLevel1.withColumn("a", $"a".withField("b", null))
    }.getMessage should include("col cannot be null")

    intercept[IllegalArgumentException] {
      structLevel1.withColumn("a", $"a".withField(null, null))
    }.getMessage should include("fieldName cannot be null")
  }

  test("withField should throw an exception if any intermediate structs don't exist") {
    checkError(
      exception = intercept[AnalysisException] {
        structLevel2.withColumn("a", $"a".withField("x.b", lit(2)))
      },
      condition = "FIELD_NOT_FOUND",
      parameters = Map("fieldName" -> "`x`", "fields" -> "`a`"))

    checkError(
      exception = intercept[AnalysisException] {
        structLevel3.withColumn("a", $"a".withField("a.x.b", lit(2)))
      },
      condition = "FIELD_NOT_FOUND",
      parameters = Map("fieldName" -> "`x`", "fields" -> "`a`"))
  }

  test("withField should throw an exception if intermediate field is not a struct") {
    checkError(
      exception = intercept[AnalysisException] {
        structLevel1.withColumn("a", $"a".withField("b.a", lit(2)))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"update_fields(a.b, WithField(2))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"a.b\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"STRUCT\""),
      context = ExpectedContext(
        fragment = "withField",
        callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("withField should throw an exception if intermediate field reference is ambiguous") {
    checkError(
      exception = intercept[AnalysisException] {
        val structLevel2: DataFrame = spark.createDataFrame(
          sparkContext.parallelize(Row(Row(Row(1, null, 3), 4)) :: Nil),
          StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", structType, nullable = false),
              StructField("a", structType, nullable = false))),
              nullable = false))))

        structLevel2.withColumn("a", $"a".withField("a.b", lit(2)))
      },
      condition = "AMBIGUOUS_REFERENCE_TO_FIELDS",
      sqlState = "42000",
      parameters = Map("field" -> "`a`", "count" -> "2")
    )
  }

  test("withField should add field with no name") {
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("", lit(4))),
      Row(Row(1, null, 3, 4)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = true),
          StructField("c", IntegerType, nullable = false),
          StructField("", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("withField should add field to struct") {
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("d", lit(4))),
      Row(Row(1, null, 3, 4)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = true),
          StructField("c", IntegerType, nullable = false),
          StructField("d", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("withField should add field to nullable struct") {
    checkAnswer(
      nullableStructLevel1.withColumn("a", $"a".withField("d", lit(4))),
      Row(null) :: Row(Row(1, null, 3, 4)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = true),
          StructField("c", IntegerType, nullable = false),
          StructField("d", IntegerType, nullable = false))),
          nullable = true))))
  }

  test("withField should add field to nested nullable struct") {
    checkAnswer(
      nullableStructLevel2.withColumn("a", $"a".withField("a.d", lit(4))),
      Row(null) :: Row(Row(null)) :: Row(Row(Row(1, null, 3, 4))) :: Nil,
      StructType(
        Seq(StructField("a", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("b", IntegerType, nullable = true),
            StructField("c", IntegerType, nullable = false),
            StructField("d", IntegerType, nullable = false))),
            nullable = true))),
          nullable = true))))
  }

  test("withField should add null field to struct") {
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("d", lit(null).cast(IntegerType))),
      Row(Row(1, null, 3, null)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = true),
          StructField("c", IntegerType, nullable = false),
          StructField("d", IntegerType, nullable = true))),
          nullable = false))))
  }

  test("withField should add multiple fields to struct") {
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("d", lit(4)).withField("e", lit(5))),
      Row(Row(1, null, 3, 4, 5)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = true),
          StructField("c", IntegerType, nullable = false),
          StructField("d", IntegerType, nullable = false),
          StructField("e", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("withField should add multiple fields to nullable struct") {
    checkAnswer(
      nullableStructLevel1.withColumn("a", $"a"
        .withField("d", lit(4)).withField("e", lit(5))),
      Row(null) :: Row(Row(1, null, 3, 4, 5)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = true),
          StructField("c", IntegerType, nullable = false),
          StructField("d", IntegerType, nullable = false),
          StructField("e", IntegerType, nullable = false))),
          nullable = true))))
  }

  test("withField should add field to nested struct") {
    Seq(
      structLevel2.withColumn("a", $"a".withField("a.d", lit(4))),
      structLevel2.withColumn("a", $"a".withField("a", $"a.a".withField("d", lit(4))))
    ).foreach { df =>
      checkAnswer(
        df,
        Row(Row(Row(1, null, 3, 4))) :: Nil,
        StructType(
          Seq(StructField("a", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = true),
              StructField("c", IntegerType, nullable = false),
              StructField("d", IntegerType, nullable = false))),
              nullable = false))),
            nullable = false))))
    }
  }

  test("withField should add multiple fields to nested struct") {
    Seq(
      col("a").withField("a", $"a.a".withField("d", lit(4)).withField("e", lit(5))),
      col("a").withField("a.d", lit(4)).withField("a.e", lit(5))
    ).foreach { column =>
      checkAnswer(
        structLevel2.select(column.as("a")),
        Row(Row(Row(1, null, 3, 4, 5))) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = true),
              StructField("c", IntegerType, nullable = false),
              StructField("d", IntegerType, nullable = false),
              StructField("e", IntegerType, nullable = false))),
              nullable = false))),
            nullable = false))))
    }
  }

  test("withField should add multiple fields to nested nullable struct") {
    Seq(
      col("a").withField("a", $"a.a".withField("d", lit(4)).withField("e", lit(5))),
      col("a").withField("a.d", lit(4)).withField("a.e", lit(5))
    ).foreach { column =>
      checkAnswer(
        nullableStructLevel2.select(column.as("a")),
        Row(null) :: Row(Row(null)) :: Row(Row(Row(1, null, 3, 4, 5))) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = true),
              StructField("c", IntegerType, nullable = false),
              StructField("d", IntegerType, nullable = false),
              StructField("e", IntegerType, nullable = false))),
              nullable = true))),
            nullable = true))))
    }
  }

  test("withField should add field to deeply nested struct") {
    checkAnswer(
      structLevel3.withColumn("a", $"a".withField("a.a.d", lit(4))),
      Row(Row(Row(Row(1, null, 3, 4)))) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = true),
              StructField("c", IntegerType, nullable = false),
              StructField("d", IntegerType, nullable = false))),
              nullable = false))),
            nullable = false))),
          nullable = false))))
  }

  test("withField should replace field in struct") {
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("b", lit(2))),
      Row(Row(1, 2, 3)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false),
          StructField("c", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("withField should replace field in nullable struct") {
    checkAnswer(
      nullableStructLevel1.withColumn("a", $"a".withField("b", lit("foo"))),
      Row(null) :: Row(Row(1, "foo", 3)) ::  Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", StringType, nullable = false),
          StructField("c", IntegerType, nullable = false))),
          nullable = true))))
  }

  test("withField should replace field in nested nullable struct") {
    checkAnswer(
      nullableStructLevel2.withColumn("a", $"a".withField("a.b", lit("foo"))),
      Row(null) :: Row(Row(null)) :: Row(Row(Row(1, "foo", 3))) :: Nil,
      StructType(
        Seq(StructField("a", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("b", StringType, nullable = false),
            StructField("c", IntegerType, nullable = false))),
            nullable = true))),
          nullable = true))))
  }

  test("withField should replace field with null value in struct") {
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("c", lit(null).cast(IntegerType))),
      Row(Row(1, null, null)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = true),
          StructField("c", IntegerType, nullable = true))),
          nullable = false))))
  }

  test("withField should replace multiple fields in struct") {
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("a", lit(10)).withField("b", lit(20))),
      Row(Row(10, 20, 3)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false),
          StructField("c", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("withField should replace multiple fields in nullable struct") {
    checkAnswer(
      nullableStructLevel1.withColumn("a", $"a".withField("a", lit(10))
        .withField("b", lit(20))),
      Row(null) :: Row(Row(10, 20, 3)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false),
          StructField("c", IntegerType, nullable = false))),
          nullable = true))))
  }

  test("withField should replace field in nested struct") {
    Seq(
      structLevel2.withColumn("a", $"a".withField("a.b", lit(2))),
      structLevel2.withColumn("a", $"a".withField("a", $"a.a".withField("b", lit(2))))
    ).foreach { df =>
      checkAnswer(
        df,
        Row(Row(Row(1, 2, 3))) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false),
              StructField("c", IntegerType, nullable = false))),
              nullable = false))),
            nullable = false))))
    }
  }

  test("withField should replace multiple fields in nested struct") {
    Seq(
      col("a").withField("a", $"a.a".withField("a", lit(10)).withField("b", lit(20))),
      col("a").withField("a.a", lit(10)).withField("a.b", lit(20))
    ).foreach { column =>
      checkAnswer(
        structLevel2.select(column.as("a")),
        Row(Row(Row(10, 20, 3))) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false),
              StructField("c", IntegerType, nullable = false))),
              nullable = false))),
            nullable = false))))
    }
  }

  test("withField should replace multiple fields in nested nullable struct") {
    Seq(
      col("a").withField("a", $"a.a".withField("a", lit(10)).withField("b", lit(20))),
      col("a").withField("a.a", lit(10)).withField("a.b", lit(20))
    ).foreach { column =>
      checkAnswer(
        nullableStructLevel2.select(column.as("a")),
        Row(null) :: Row(Row(null)) :: Row(Row(Row(10, 20, 3))) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false),
              StructField("c", IntegerType, nullable = false))),
              nullable = true))),
            nullable = true))))
    }
  }

  test("withField should replace field in deeply nested struct") {
    checkAnswer(
      structLevel3.withColumn("a", $"a".withField("a.a.b", lit(2))),
      Row(Row(Row(Row(1, 2, 3)))) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false),
              StructField("c", IntegerType, nullable = false))),
              nullable = false))),
            nullable = false))),
          nullable = false))))
  }

  test("withField should replace all fields with given name in struct") {
    val structLevel1 = spark.createDataFrame(
      sparkContext.parallelize(Row(Row(1, 2, 3)) :: Nil),
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false))),
          nullable = false))))

    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("b", lit(100))),
      Row(Row(1, 100, 100)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("withField should replace fields in struct in given order") {
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("b", lit(2)).withField("b", lit(20))),
      Row(Row(1, 20, 3)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false),
          StructField("c", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("withField should add field and then replace same field in struct") {
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("d", lit(4)).withField("d", lit(5))),
      Row(Row(1, null, 3, 5)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = true),
          StructField("c", IntegerType, nullable = false),
          StructField("d", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("withField should handle fields with dots in their name if correctly quoted") {
    val df: DataFrame = spark.createDataFrame(
      sparkContext.parallelize(Row(Row(Row(1, null, 3))) :: Nil),
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a.b", StructType(Seq(
            StructField("c.d", IntegerType, nullable = false),
            StructField("e.f", IntegerType, nullable = true),
            StructField("g.h", IntegerType, nullable = false))),
            nullable = false))),
          nullable = false))))

    checkAnswer(
      df.withColumn("a", $"a".withField("`a.b`.`e.f`", lit(2))),
      Row(Row(Row(1, 2, 3))) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a.b", StructType(Seq(
            StructField("c.d", IntegerType, nullable = false),
            StructField("e.f", IntegerType, nullable = false),
            StructField("g.h", IntegerType, nullable = false))),
            nullable = false))),
          nullable = false))))

    checkError(
      exception = intercept[AnalysisException] {
        df.withColumn("a", $"a".withField("a.b.e.f", lit(2)))
      },
      condition = "FIELD_NOT_FOUND",
      parameters = Map("fieldName" -> "`a`", "fields" -> "`a`.`b`"))
  }

  private lazy val mixedCaseStructLevel1: DataFrame = spark.createDataFrame(
    sparkContext.parallelize(Row(Row(1, 1)) :: Nil),
    StructType(Seq(
      StructField("a", StructType(Seq(
        StructField("a", IntegerType, nullable = false),
        StructField("B", IntegerType, nullable = false))),
        nullable = false))))

  test("withField should replace field in struct even if casing is different") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkAnswer(
        mixedCaseStructLevel1.withColumn("a", $"a".withField("A", lit(2))),
        Row(Row(2, 1)) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("A", IntegerType, nullable = false),
            StructField("B", IntegerType, nullable = false))),
            nullable = false))))

      checkAnswer(
        mixedCaseStructLevel1.withColumn("a", $"a".withField("b", lit(2))),
        Row(Row(1, 2)) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("b", IntegerType, nullable = false))),
            nullable = false))))
    }
  }

  test("withField should add field to struct because casing is different") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkAnswer(
        mixedCaseStructLevel1.withColumn("a", $"a".withField("A", lit(2))),
        Row(Row(1, 1, 2)) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("B", IntegerType, nullable = false),
            StructField("A", IntegerType, nullable = false))),
            nullable = false))))

      checkAnswer(
        mixedCaseStructLevel1.withColumn("a", $"a".withField("b", lit(2))),
        Row(Row(1, 1, 2)) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("B", IntegerType, nullable = false),
            StructField("b", IntegerType, nullable = false))),
            nullable = false))))
    }
  }

  private lazy val mixedCaseStructLevel2: DataFrame = spark.createDataFrame(
    sparkContext.parallelize(Row(Row(Row(1, 1), Row(1, 1))) :: Nil),
    StructType(Seq(
      StructField("a", StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false))),
          nullable = false),
        StructField("B", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false))),
          nullable = false))),
        nullable = false))))

  test("withField should replace nested field in struct even if casing is different") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkAnswer(
        mixedCaseStructLevel2.withColumn("a", $"a".withField("A.a", lit(2))),
        Row(Row(Row(2, 1), Row(1, 1))) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("A", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false))),
              nullable = false),
            StructField("B", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false))),
              nullable = false))),
            nullable = false))))

      checkAnswer(
        mixedCaseStructLevel2.withColumn("a", $"a".withField("b.a", lit(2))),
        Row(Row(Row(1, 1), Row(2, 1))) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false))),
              nullable = false),
            StructField("b", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false))),
              nullable = false))),
            nullable = false))))
    }
  }

  test("withField should throw an exception because casing is different") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkError(
        exception = intercept[AnalysisException] {
          mixedCaseStructLevel2.withColumn("a", $"a".withField("A.a", lit(2)))
        },
        condition = "FIELD_NOT_FOUND",
        parameters = Map("fieldName" -> "`A`", "fields" -> "`a`, `B`"))

      checkError(
        exception = intercept[AnalysisException] {
          mixedCaseStructLevel2.withColumn("a", $"a".withField("b.a", lit(2)))
        },
        condition = "FIELD_NOT_FOUND",
        parameters = Map("fieldName" -> "`b`", "fields" -> "`a`, `B`"))
    }
  }

  test("withField user-facing examples") {
    checkAnswer(
      sql("SELECT named_struct('a', 1, 'b', 2) struct_col")
        .select($"struct_col".withField("c", lit(3))),
      Row(Row(1, 2, 3)))

    checkAnswer(
      sql("SELECT named_struct('a', 1, 'b', 2) struct_col")
        .select($"struct_col".withField("b", lit(3))),
      Row(Row(1, 3)))

    checkAnswer(
      sql("SELECT CAST(NULL AS struct<a:int,b:int>) struct_col")
        .select($"struct_col".withField("c", lit(3))),
      Row(null))

    checkAnswer(
      sql("SELECT named_struct('a', 1, 'b', 2, 'b', 3) struct_col")
        .select($"struct_col".withField("b", lit(100))),
      Row(Row(1, 100, 100)))

    checkAnswer(
      sql("SELECT named_struct('a', named_struct('a', 1, 'b', 2)) struct_col")
        .select($"struct_col".withField("a.c", lit(3))),
      Row(Row(Row(1, 2, 3))))

    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT named_struct('a', named_struct('b', 1), 'a', named_struct('c', 2)) struct_col")
          .select($"struct_col".withField("a.c", lit(3)))
      },
      condition = "AMBIGUOUS_REFERENCE_TO_FIELDS",
      sqlState = "42000",
      parameters = Map("field" -> "`a`", "count" -> "2")
    )

    checkAnswer(
      sql("SELECT named_struct('a', named_struct('a', 1, 'b', 2)) struct_col")
        .select($"struct_col".withField("a.c", lit(3)).withField("a.d", lit(4))),
      Row(Row(Row(1, 2, 3, 4))))

    checkAnswer(
      sql("SELECT named_struct('a', named_struct('a', 1, 'b', 2)) struct_col")
        .select($"struct_col".withField("a",
          $"struct_col.a".withField("c", lit(3)).withField("d", lit(4)))),
      Row(Row(Row(1, 2, 3, 4))))
  }

  test("SPARK-32641: extracting field from non-null struct column after withField should return " +
    "field value") {
    // extract newly added field
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("d", lit(4)).getField("d")),
      Row(4) :: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = false))))

    // extract newly replaced field
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("a", lit(4)).getField("a")),
      Row(4) :: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = false))))

    // add new field, extract another field from original struct
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("d", lit(4)).getField("c")),
      Row(3):: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = false))))

    // replace field, extract another field from original struct
    checkAnswer(
      structLevel1.withColumn("a", $"a".withField("a", lit(4)).getField("c")),
      Row(3):: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = false))))
  }

  test("SPARK-32641: extracting field from null struct column after withField should return " +
    "null if the original struct was null") {
    val nullStructLevel1 = spark.createDataFrame(
      sparkContext.parallelize(Row(null) :: Nil),
      StructType(Seq(StructField("a", structType, nullable = true))))

    // extract newly added field
    checkAnswer(
      nullStructLevel1.withColumn("a", $"a".withField("d", lit(4)).getField("d")),
      Row(null) :: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = true))))

    // extract newly replaced field
    checkAnswer(
      nullStructLevel1.withColumn("a", $"a".withField("a", lit(4)).getField("a")),
      Row(null):: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = true))))

    // add new field, extract another field from original struct
    checkAnswer(
      nullStructLevel1.withColumn("a", $"a".withField("d", lit(4)).getField("c")),
      Row(null):: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = true))))

    // replace field, extract another field from original struct
    checkAnswer(
      nullStructLevel1.withColumn("a", $"a".withField("a", lit(4)).getField("c")),
      Row(null):: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = true))))
  }

  test("SPARK-32641: extracting field from nullable struct column which contains both null and " +
    "non-null values after withField should return null if the original struct was null") {
    val df = spark.createDataFrame(
      sparkContext.parallelize(Row(Row(1, null, 3)) :: Row(null) :: Nil),
      StructType(Seq(StructField("a", structType, nullable = true))))

    // extract newly added field
    checkAnswer(
      df.withColumn("a", $"a".withField("d", lit(4)).getField("d")),
      Row(4) :: Row(null) :: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = true))))

    // extract newly replaced field
    checkAnswer(
      df.withColumn("a", $"a".withField("a", lit(4)).getField("a")),
      Row(4) :: Row(null):: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = true))))

    // add new field, extract another field from original struct
    checkAnswer(
      df.withColumn("a", $"a".withField("d", lit(4)).getField("c")),
      Row(3) :: Row(null):: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = true))))

    // replace field, extract another field from original struct
    checkAnswer(
      df.withColumn("a", $"a".withField("a", lit(4)).getField("c")),
      Row(3) :: Row(null):: Nil,
      StructType(Seq(StructField("a", IntegerType, nullable = true))))
  }

  test("SPARK-35213: chained withField operations should have correct schema for new columns") {
    val df = spark.createDataFrame(
      sparkContext.parallelize(Row(null) :: Nil),
      StructType(Seq(StructField("data", NullType))))

    checkAnswer(
      df.withColumn("data", struct()
        .withField("a", struct())
        .withField("b", struct())
        .withField("a.aa", lit("aa1"))
        .withField("b.ba", lit("ba1"))
        .withField("a.ab", lit("ab1"))),
        Row(Row(Row("aa1", "ab1"), Row("ba1"))) :: Nil,
        StructType(Seq(
          StructField("data", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("aa", StringType, nullable = false),
              StructField("ab", StringType, nullable = false)
            )), nullable = false),
            StructField("b", StructType(Seq(
              StructField("ba", StringType, nullable = false)
            )), nullable = false)
          )), nullable = false)
        ))
    )
  }

  test("SPARK-35213: optimized withField operations should maintain correct nested struct " +
    "ordering") {
    val df = spark.createDataFrame(
      sparkContext.parallelize(Row(null) :: Nil),
      StructType(Seq(StructField("data", NullType))))

    checkAnswer(
      df.withColumn("data", struct()
          .withField("a", struct().withField("aa", lit("aa1")))
          .withField("b", struct().withField("ba", lit("ba1")))
        )
        .withColumn("data", col("data").withField("b.bb", lit("bb1")))
        .withColumn("data", col("data").withField("a.ab", lit("ab1"))),
        Row(Row(Row("aa1", "ab1"), Row("ba1", "bb1"))) :: Nil,
        StructType(Seq(
          StructField("data", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("aa", StringType, nullable = false),
              StructField("ab", StringType, nullable = false)
            )), nullable = false),
            StructField("b", StructType(Seq(
              StructField("ba", StringType, nullable = false),
              StructField("bb", StringType, nullable = false)
            )), nullable = false)
          )), nullable = false)
        ))
    )
  }

  test("dropFields should throw an exception if called on a non-StructType column") {
    checkError(
      exception = intercept[AnalysisException] {
        testData.withColumn("key", $"key".dropFields("a"))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"update_fields(key, dropfield())\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"key\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"STRUCT\""),
      context = ExpectedContext(
        fragment = "dropFields",
        callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("dropFields should throw an exception if fieldName argument is null") {
    intercept[IllegalArgumentException] {
      structLevel1.withColumn("a", $"a".dropFields(null))
    }.getMessage should include("fieldName cannot be null")
  }

  test("dropFields should throw an exception if any intermediate structs don't exist") {
    checkError(
      exception = intercept[AnalysisException] {
        structLevel2.withColumn("a", $"a".dropFields("x.b"))
      },
      condition = "FIELD_NOT_FOUND",
      parameters = Map("fieldName" -> "`x`", "fields" -> "`a`"))

    checkError(
      exception = intercept[AnalysisException] {
        structLevel3.withColumn("a", $"a".dropFields("a.x.b"))
      },
      condition = "FIELD_NOT_FOUND",
      parameters = Map("fieldName" -> "`x`", "fields" -> "`a`"))
  }

  test("dropFields should throw an exception if intermediate field is not a struct") {
    checkError(
      exception = intercept[AnalysisException] {
        structLevel1.withColumn("a", $"a".dropFields("b.a"))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"update_fields(a.b, dropfield())\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"a.b\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"STRUCT\""),
      context = ExpectedContext(
        fragment = "dropFields",
        callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("dropFields should throw an exception if intermediate field reference is ambiguous") {
    checkError(
      exception = intercept[AnalysisException] {
        val structLevel2: DataFrame = spark.createDataFrame(
          sparkContext.parallelize(Row(Row(Row(1, null, 3), 4)) :: Nil),
          StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", structType, nullable = false),
              StructField("a", structType, nullable = false))),
              nullable = false))))

        structLevel2.withColumn("a", $"a".dropFields("a.b"))
      },
      condition = "AMBIGUOUS_REFERENCE_TO_FIELDS",
      sqlState = "42000",
      parameters = Map("field" -> "`a`", "count" -> "2")
    )
  }

  test("dropFields should drop field in struct") {
    checkAnswer(
      structLevel1.withColumn("a", $"a".dropFields("b")),
      Row(Row(1, 3)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("c", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("dropFields should drop field in nullable struct") {
    checkAnswer(
      nullableStructLevel1.withColumn("a", $"a".dropFields("b")),
      Row(null) :: Row(Row(1, 3)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("c", IntegerType, nullable = false))),
          nullable = true))))
  }

  test("dropFields should drop multiple fields in struct") {
    Seq(
      structLevel1.withColumn("a", $"a".dropFields("b", "c")),
      structLevel1.withColumn("a", $"a".dropFields("b").dropFields("c"))
    ).foreach { df =>
      checkAnswer(
        df,
        Row(Row(1)) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false))),
            nullable = false))))
    }
  }

  test("dropFields should throw an exception if no fields will be left in struct") {
    checkError(
      exception = intercept[AnalysisException] {
        structLevel1.withColumn("a", $"a".dropFields("a", "b", "c"))
      },
      condition = "DATATYPE_MISMATCH.CANNOT_DROP_ALL_FIELDS",
      parameters = Map("sqlExpr" -> "\"update_fields(a, dropfield(), dropfield(), dropfield())\""),
      context = ExpectedContext(
        fragment = "dropFields",
        callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("dropFields should drop field with no name in struct") {
    val structType = StructType(Seq(
      StructField("a", IntegerType, nullable = false),
      StructField("", IntegerType, nullable = false)))

    val structLevel1: DataFrame = spark.createDataFrame(
      sparkContext.parallelize(Row(Row(1, 2)) :: Nil),
      StructType(Seq(StructField("a", structType, nullable = false))))

    checkAnswer(
      structLevel1.withColumn("a", $"a".dropFields("")),
      Row(Row(1)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("dropFields should drop field in nested struct") {
    checkAnswer(
      structLevel2.withColumn("a", $"a".dropFields("a.b")),
      Row(Row(Row(1, 3))) :: Nil,
      StructType(
        Seq(StructField("a", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("c", IntegerType, nullable = false))),
            nullable = false))),
          nullable = false))))
  }

  test("dropFields should drop multiple fields in nested struct") {
    checkAnswer(
      structLevel2.withColumn("a", $"a".dropFields("a.b", "a.c")),
      Row(Row(Row(1))) :: Nil,
      StructType(
        Seq(StructField("a", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false))),
            nullable = false))),
          nullable = false))))
  }

  test("dropFields should drop field in nested nullable struct") {
    checkAnswer(
      nullableStructLevel2.withColumn("a", $"a".dropFields("a.b")),
      Row(null) :: Row(Row(null)) :: Row(Row(Row(1, 3))) :: Nil,
      StructType(
        Seq(StructField("a", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("c", IntegerType, nullable = false))),
            nullable = true))),
          nullable = true))))
  }

  test("dropFields should drop multiple fields in nested nullable struct") {
    checkAnswer(
      nullableStructLevel2.withColumn("a", $"a".dropFields("a.b", "a.c")),
      Row(null) :: Row(Row(null)) :: Row(Row(Row(1))) :: Nil,
      StructType(
        Seq(StructField("a", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false))),
            nullable = true))),
          nullable = true))))
  }

  test("dropFields should drop field in deeply nested struct") {
    checkAnswer(
      structLevel3.withColumn("a", $"a".dropFields("a.a.b")),
      Row(Row(Row(Row(1, 3)))) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("c", IntegerType, nullable = false))),
              nullable = false))),
            nullable = false))),
          nullable = false))))
  }

  test("dropFields should drop all fields with given name in struct") {
    val structLevel1 = spark.createDataFrame(
      sparkContext.parallelize(Row(Row(1, 2, 3)) :: Nil),
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = false))),
          nullable = false))))

    checkAnswer(
      structLevel1.withColumn("a", $"a".dropFields("b")),
      Row(Row(1)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("dropFields should drop field in struct even if casing is different") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkAnswer(
        mixedCaseStructLevel1.withColumn("a", $"a".dropFields("A")),
        Row(Row(1)) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("B", IntegerType, nullable = false))),
            nullable = false))))

      checkAnswer(
        mixedCaseStructLevel1.withColumn("a", $"a".dropFields("b")),
        Row(Row(1)) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false))),
            nullable = false))))
    }
  }

  test("dropFields should not drop field in struct because casing is different") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkAnswer(
        mixedCaseStructLevel1.withColumn("a", $"a".dropFields("A")),
        Row(Row(1, 1)) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("B", IntegerType, nullable = false))),
            nullable = false))))

      checkAnswer(
        mixedCaseStructLevel1.withColumn("a", $"a".dropFields("b")),
        Row(Row(1, 1)) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("B", IntegerType, nullable = false))),
            nullable = false))))
    }
  }

  test("dropFields should drop nested field in struct even if casing is different") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkAnswer(
        mixedCaseStructLevel2.withColumn("a", $"a".dropFields("A.a")),
        Row(Row(Row(1), Row(1, 1))) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("A", StructType(Seq(
              StructField("b", IntegerType, nullable = false))),
              nullable = false),
            StructField("B", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false))),
              nullable = false))),
            nullable = false))))

      checkAnswer(
        mixedCaseStructLevel2.withColumn("a", $"a".dropFields("b.a")),
        Row(Row(Row(1, 1), Row(1))) :: Nil,
        StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", StructType(Seq(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false))),
              nullable = false),
            StructField("b", StructType(Seq(
              StructField("b", IntegerType, nullable = false))),
              nullable = false))),
            nullable = false))))
    }
  }

  test("dropFields should throw an exception because casing is different") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkError(
        exception = intercept[AnalysisException] {
          mixedCaseStructLevel2.withColumn("a", $"a".dropFields("A.a"))
        },
        condition = "FIELD_NOT_FOUND",
        parameters = Map("fieldName" -> "`A`", "fields" -> "`a`, `B`"))

      checkError(
        exception = intercept[AnalysisException] {
          mixedCaseStructLevel2.withColumn("a", $"a".dropFields("b.a"))
        },
        condition = "FIELD_NOT_FOUND",
        parameters = Map("fieldName" -> "`b`", "fields" -> "`a`, `B`"))
    }
  }

  test("dropFields should drop only fields that exist") {
    checkAnswer(
      structLevel1.withColumn("a", $"a".dropFields("d")),
      Row(Row(1, null, 3)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = true),
          StructField("c", IntegerType, nullable = false))),
          nullable = false))))

    checkAnswer(
      structLevel1.withColumn("a", $"a".dropFields("b", "d")),
      Row(Row(1, 3)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("c", IntegerType, nullable = false))),
          nullable = false))))

    checkAnswer(
      structLevel2.withColumn("a", $"a".dropFields("a.b", "a.d")),
      Row(Row(Row(1, 3))) :: Nil,
      StructType(
        Seq(StructField("a", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("c", IntegerType, nullable = false))),
            nullable = false))),
          nullable = false))))
  }

  test("dropFields should drop multiple fields at arbitrary levels of nesting in a single call") {
    val df: DataFrame = spark.createDataFrame(
      sparkContext.parallelize(Row(Row(Row(1, null, 3), 4)) :: Nil),
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", structType, nullable = false),
          StructField("b", IntegerType, nullable = false))),
          nullable = false))))

    checkAnswer(
      df.withColumn("a", $"a".dropFields("a.b", "b")),
      Row(Row(Row(1, 3))) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("c", IntegerType, nullable = false))), nullable = false))),
          nullable = false))))
  }

  test("dropFields user-facing examples") {
    checkAnswer(
      sql("SELECT named_struct('a', 1, 'b', 2) struct_col")
        .select($"struct_col".dropFields("b")),
      Row(Row(1)))

    checkAnswer(
      sql("SELECT named_struct('a', 1, 'b', 2) struct_col")
        .select($"struct_col".dropFields("c")),
      Row(Row(1, 2)))

    checkAnswer(
      sql("SELECT named_struct('a', 1, 'b', 2, 'c', 3) struct_col")
        .select($"struct_col".dropFields("b", "c")),
      Row(Row(1)))

    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT named_struct('a', 1, 'b', 2) struct_col")
          .select($"struct_col".dropFields("a", "b"))
      },
      condition = "DATATYPE_MISMATCH.CANNOT_DROP_ALL_FIELDS",
      parameters = Map("sqlExpr" -> "\"update_fields(struct_col, dropfield(), dropfield())\""),
      context = ExpectedContext(
        fragment = "dropFields",
        callSitePattern = getCurrentClassCallSitePattern)
    )

    checkAnswer(
      sql("SELECT CAST(NULL AS struct<a:int,b:int>) struct_col")
        .select($"struct_col".dropFields("b")),
      Row(null))

    checkAnswer(
      sql("SELECT named_struct('a', 1, 'b', 2, 'b', 3) struct_col")
        .select($"struct_col".dropFields("b")),
      Row(Row(1)))

    checkAnswer(
      sql("SELECT named_struct('a', named_struct('a', 1, 'b', 2)) struct_col")
        .select($"struct_col".dropFields("a.b")),
      Row(Row(Row(1))))

    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT named_struct('a', named_struct('b', 1), 'a', named_struct('c', 2)) struct_col")
          .select($"struct_col".dropFields("a.c"))
      },
      condition = "AMBIGUOUS_REFERENCE_TO_FIELDS",
      sqlState = "42000",
      parameters = Map("field" -> "`a`", "count" -> "2")
    )

    checkAnswer(
      sql("SELECT named_struct('a', named_struct('a', 1, 'b', 2, 'c', 3)) struct_col")
        .select($"struct_col".dropFields("a.b", "a.c")),
      Row(Row(Row(1))))

    checkAnswer(
      sql("SELECT named_struct('a', named_struct('a', 1, 'b', 2, 'c', 3)) struct_col")
        .select($"struct_col".withField("a", $"struct_col.a".dropFields("b", "c"))),
      Row(Row(Row(1))))
  }

  test("should correctly handle different dropField + withField + getField combinations") {
    val structType = StructType(Seq(
      StructField("a", IntegerType, nullable = false),
      StructField("b", IntegerType, nullable = false)))

    val structLevel1: DataFrame = spark.createDataFrame(
      sparkContext.parallelize(Row(Row(1, 2)) :: Nil),
      StructType(Seq(StructField("a", structType, nullable = false))))

    val nullStructLevel1: DataFrame = spark.createDataFrame(
      sparkContext.parallelize(Row(null) :: Nil),
      StructType(Seq(StructField("a", structType, nullable = true))))

    val nullableStructLevel1: DataFrame = spark.createDataFrame(
      sparkContext.parallelize(Row(Row(1, 2)) :: Row(null) :: Nil),
      StructType(Seq(StructField("a", structType, nullable = true))))

    def check(
      fieldOps: Column => Column,
      getFieldName: String,
      expectedValue: Option[Int]): Unit = {

      def query(df: DataFrame): DataFrame =
        df.select(fieldOps(col("a")).getField(getFieldName).as("res"))

      checkAnswer(
        query(structLevel1),
        Row(expectedValue.orNull) :: Nil,
        StructType(Seq(StructField("res", IntegerType, nullable = expectedValue.isEmpty))))

      checkAnswer(
        query(nullStructLevel1),
        Row(null) :: Nil,
        StructType(Seq(StructField("res", IntegerType, nullable = true))))

      checkAnswer(
        query(nullableStructLevel1),
        Row(expectedValue.orNull) :: Row(null) :: Nil,
        StructType(Seq(StructField("res", IntegerType, nullable = true))))
    }

    // add attribute, extract an attribute from the original struct
    check(_.withField("c", lit(3)), "a", Some(1))
    check(_.withField("c", lit(3)), "b", Some(2))

    // add attribute, extract added attribute
    check(_.withField("c", lit(3)), "c", Some(3))
    check(_.withField("c", col("a.a")), "c", Some(1))
    check(_.withField("c", col("a.b")), "c", Some(2))
    check(_.withField("c", lit(null).cast(IntegerType)), "c", None)

    // replace attribute, extract an attribute from the original struct
    check(_.withField("b", lit(3)), "a", Some(1))
    check(_.withField("a", lit(3)), "b", Some(2))

    // replace attribute, extract replaced attribute
    check(_.withField("b", lit(3)), "b", Some(3))
    check(_.withField("b", lit(null).cast(IntegerType)), "b", None)
    check(_.withField("a", lit(3)), "a", Some(3))
    check(_.withField("a", lit(null).cast(IntegerType)), "a", None)

    // drop attribute, extract an attribute from the original struct
    check(_.dropFields("b"), "a", Some(1))
    check(_.dropFields("a"), "b", Some(2))

    // drop attribute, add attribute, extract an attribute from the original struct
    check(_.dropFields("b").withField("c", lit(3)), "a", Some(1))
    check(_.dropFields("a").withField("c", lit(3)), "b", Some(2))

    // drop attribute, add another attribute, extract added attribute
    check(_.dropFields("a").withField("c", lit(3)), "c", Some(3))
    check(_.dropFields("b").withField("c", lit(3)), "c", Some(3))

    // add attribute, drop attribute, extract an attribute from the original struct
    check(_.withField("c", lit(3)).dropFields("a"), "b", Some(2))
    check(_.withField("c", lit(3)).dropFields("b"), "a", Some(1))

    // add attribute, drop another attribute, extract added attribute
    check(_.withField("c", lit(3)).dropFields("a"), "c", Some(3))
    check(_.withField("c", lit(3)).dropFields("b"), "c", Some(3))

    // replace attribute, drop same attribute, extract an attribute from the original struct
    check(_.withField("b", lit(3)).dropFields("b"), "a", Some(1))
    check(_.withField("a", lit(3)).dropFields("a"), "b", Some(2))

    // add attribute, drop same attribute, extract an attribute from the original struct
    check(_.withField("c", lit(3)).dropFields("c"), "a", Some(1))
    check(_.withField("c", lit(3)).dropFields("c"), "b", Some(2))

    // add attribute, drop another attribute, extract added attribute
    check(_.withField("b", lit(3)).dropFields("a"), "b", Some(3))
    check(_.withField("a", lit(3)).dropFields("b"), "a", Some(3))
    check(_.withField("b", lit(null).cast(IntegerType)).dropFields("a"), "b", None)
    check(_.withField("a", lit(null).cast(IntegerType)).dropFields("b"), "a", None)

    // drop attribute, add same attribute, extract added attribute
    check(_.dropFields("b").withField("b", lit(3)), "b", Some(3))
    check(_.dropFields("a").withField("a", lit(3)), "a", Some(3))
    check(_.dropFields("b").withField("b", lit(null).cast(IntegerType)), "b", None)
    check(_.dropFields("a").withField("a", lit(null).cast(IntegerType)), "a", None)
    check(_.dropFields("c").withField("c", lit(3)), "c", Some(3))

    // add attribute, drop same attribute, add same attribute again, extract added attribute
    check(_.withField("c", lit(3)).dropFields("c").withField("c", lit(4)), "c", Some(4))
  }

  test("should move field up one level of nesting") {
    // move a field up one level
    checkAnswer(
      nullableStructLevel2.select(
        col("a").withField("c", col("a.a.c")).dropFields("a.c").as("res")),
      Row(null) :: Row(Row(null, null)) ::  Row(Row(Row(1, null), 3)) :: Nil,
      StructType(Seq(
        StructField("res", StructType(Seq(
          StructField("a", StructType(Seq(
            StructField("a", IntegerType, nullable = false),
            StructField("b", IntegerType, nullable = true))),
            nullable = true),
          StructField("c", IntegerType, nullable = true))),
          nullable = true))))

    // move a field up one level and then extract it
    checkAnswer(
      nullableStructLevel2.select(
        col("a").withField("c", col("a.a.c")).dropFields("a.c").getField("c").as("res")),
      Row(null) :: Row(null) :: Row(3) :: Nil,
      StructType(Seq(StructField("res", IntegerType, nullable = true))))
  }

  test("should be able to refer to newly added nested column") {
    checkError(
      exception = intercept[AnalysisException] {
        structLevel1.select($"a".withField("d", lit(4)).withField("e", $"a.d" + 1).as("a"))
      },
      condition = "FIELD_NOT_FOUND",
      parameters = Map("fieldName" -> "`d`", "fields" -> "`a`, `b`, `c`"),
      context = ExpectedContext(
        fragment = "$",
        callSitePattern = getCurrentClassCallSitePattern))

    checkAnswer(
      structLevel1
        .select($"a".withField("d", lit(4)).as("a"))
        .select($"a".withField("e", $"a.d" + 1).as("a")),
      Row(Row(1, null, 3, 4, 5)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = true),
          StructField("c", IntegerType, nullable = false),
          StructField("d", IntegerType, nullable = false),
          StructField("e", IntegerType, nullable = false))),
          nullable = false))))
  }

  test("should be able to drop newly added nested column") {
    Seq(
      structLevel1.select($"a".withField("d", lit(4)).dropFields("d").as("a")),
      structLevel1
        .select($"a".withField("d", lit(4)).as("a"))
        .select($"a".dropFields("d").as("a"))
    ).foreach { query =>
      checkAnswer(
        query,
        Row(Row(1, null, 3)) :: Nil,
        StructType(Seq(
          StructField("a", structType, nullable = false))))
    }
  }

  test("should still be able to refer to dropped column within the same select statement") {
    // we can still access the nested column even after dropping it within the same select statement
    checkAnswer(
      structLevel1.select($"a".dropFields("c").withField("z", $"a.c").as("a")),
      Row(Row(1, null, 3)) :: Nil,
      StructType(Seq(
        StructField("a", StructType(Seq(
          StructField("a", IntegerType, nullable = false),
          StructField("b", IntegerType, nullable = true),
          StructField("z", IntegerType, nullable = false))),
          nullable = false))))

    // we can't access the nested column in subsequent select statement after dropping it in a
    // previous select statement
    checkError(
      exception = intercept[AnalysisException]{
        structLevel1
          .select($"a".dropFields("c").as("a"))
          .select($"a".withField("z", $"a.c")).as("a")
      },
      condition = "FIELD_NOT_FOUND",
      parameters = Map("fieldName" -> "`c`", "fields" -> "`a`, `b`"),
      context = ExpectedContext(
        fragment = "$",
        callSitePattern = getCurrentClassCallSitePattern))
  }

  test("nestedDf should generate nested DataFrames") {
    checkAnswer(
      emptyNestedDf(1, 1, nullable = false),
      Seq.empty[Row],
      StructType(Seq(StructField("nested0Col0", StructType(Seq(
        StructField("nested1Col0", IntegerType, nullable = false))),
        nullable = false))))

    checkAnswer(
      emptyNestedDf(1, 2, nullable = false),
      Seq.empty[Row],
      StructType(Seq(StructField("nested0Col0", StructType(Seq(
        StructField("nested1Col0", IntegerType, nullable = false),
        StructField("nested1Col1", IntegerType, nullable = false))),
        nullable = false))))

    checkAnswer(
      emptyNestedDf(2, 1, nullable = false),
      Seq.empty[Row],
      StructType(Seq(StructField("nested0Col0", StructType(Seq(
        StructField("nested1Col0", StructType(Seq(
          StructField("nested2Col0", IntegerType, nullable = false))),
          nullable = false))),
        nullable = false))))

    checkAnswer(
      emptyNestedDf(2, 2, nullable = false),
      Seq.empty[Row],
      StructType(Seq(StructField("nested0Col0", StructType(Seq(
        StructField("nested1Col0", StructType(Seq(
          StructField("nested2Col0", IntegerType, nullable = false),
          StructField("nested2Col1", IntegerType, nullable = false))),
          nullable = false),
        StructField("nested1Col1", IntegerType, nullable = false))),
        nullable = false))))

    checkAnswer(
      emptyNestedDf(2, 2, nullable = true),
      Seq.empty[Row],
      StructType(Seq(StructField("nested0Col0", StructType(Seq(
        StructField("nested1Col0", StructType(Seq(
          StructField("nested2Col0", IntegerType, nullable = false),
          StructField("nested2Col1", IntegerType, nullable = false))),
          nullable = true),
        StructField("nested1Col1", IntegerType, nullable = false))),
        nullable = true))))
  }

  Seq(Performant, NonPerformant).foreach { method =>
    Seq(false, true).foreach { nullable =>
      test(s"should add and drop 1 column at each depth of nesting using ${method.name} method, " +
        s"nullable = $nullable") {
        val maxDepth = 3

        // dataframe with nested*Col0 to nested*Col2 at each depth
        val inputDf = emptyNestedDf(maxDepth, 3, nullable)

        // add nested*Col3 and drop nested*Col2
        val modifiedColumn = method(
          column = col(nestedColName(0, 0)),
          numsToAdd = Seq(3),
          numsToDrop = Seq(2),
          maxDepth = maxDepth
        ).as(nestedColName(0, 0))
        val resultDf = inputDf.select(modifiedColumn)

        // dataframe with nested*Col0, nested*Col1, nested*Col3 at each depth
        val expectedDf = {
          val colNums = Seq(0, 1, 3)
          val nestedColumnDataType = nestedStructType(colNums, nullable, maxDepth)

          spark.createDataFrame(
            spark.sparkContext.emptyRDD[Row],
            StructType(Seq(StructField(nestedColName(0, 0), nestedColumnDataType, nullable))))
        }

        checkAnswer(resultDf, expectedDf.collect().toImmutableArraySeq, expectedDf.schema)
      }
    }
  }

  test("assert_true") {
    // assert_true(condition, errMsgCol)
    val booleanDf = Seq((true), (false)).toDF("cond")
    checkAnswer(
      booleanDf.filter("cond = true").select(assert_true($"cond")),
      Row(null) :: Nil
    )
    checkError(
      exception = intercept[SparkRuntimeException] {
        booleanDf.select(assert_true($"cond", lit(null.asInstanceOf[String]))).collect()
      },
      condition = "USER_RAISED_EXCEPTION",
      parameters = Map("errorMessage" -> "null"))

    val nullDf = Seq(("first row", None), ("second row", Some(true))).toDF("n", "cond")
    checkAnswer(
      nullDf.filter("cond = true").select(assert_true($"cond", $"cond")),
      Row(null) :: Nil
    )
    checkError(
      exception = intercept[SparkRuntimeException] {
        nullDf.select(assert_true($"cond", $"n")).collect()
      },
      condition = "USER_RAISED_EXCEPTION",
      parameters = Map("errorMessage" -> "first row"))

    // assert_true(condition)
    val intDf = Seq((0, 1)).toDF("a", "b")
    checkAnswer(intDf.select(assert_true($"a" < $"b")), Row(null) :: Nil)
    val e3 = intercept[SparkRuntimeException] {
      intDf.select(assert_true($"a" > $"b")).collect()
    }
    assert(e3.getMessage.equals("[USER_RAISED_EXCEPTION] '(a > b)' is not true! SQLSTATE: P0001"))
  }

  test("raise_error") {
    val strDf = Seq(("hello")).toDF("a")

    checkError(
      exception = intercept[SparkRuntimeException] {
        strDf.select(raise_error(lit(null.asInstanceOf[String]))).collect()
      },
      condition = "USER_RAISED_EXCEPTION",
      parameters = Map("errorMessage" -> "null"))

    checkError(
      exception = intercept[SparkRuntimeException] {
        strDf.select(raise_error($"a")).collect()
      },
      condition = "USER_RAISED_EXCEPTION",
      parameters = Map("errorMessage" -> "hello"))
  }

  test("SPARK-34677: negate/add/subtract year-month and day-time intervals") {
    import testImplicits._
    val df = Seq((Period.ofMonths(10), Duration.ofDays(10), Period.ofMonths(1), Duration.ofDays(1)))
      .toDF("year-month-A", "day-time-A", "year-month-B", "day-time-B")
    val negatedDF = df.select(-$"year-month-A", -$"day-time-A")
    checkAnswer(negatedDF, Row(Period.ofMonths(-10), Duration.ofDays(-10)))
    val addDF = df.select($"year-month-A" + $"year-month-B", $"day-time-A" + $"day-time-B")
    checkAnswer(addDF, Row(Period.ofMonths(11), Duration.ofDays(11)))
    val subDF = df.select($"year-month-A" - $"year-month-B", $"day-time-A" - $"day-time-B")
    checkAnswer(subDF, Row(Period.ofMonths(9), Duration.ofDays(9)))
  }

  test("SPARK-34721: add a year-month interval to a date") {
    withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
      outstandingTimezonesIds.foreach { zid =>
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zid) {
          Seq(
            (LocalDate.of(1900, 10, 1), Period.ofMonths(0)) -> LocalDate.of(1900, 10, 1),
            (LocalDate.of(1970, 1, 1), Period.ofMonths(-1)) -> LocalDate.of(1969, 12, 1),
            (LocalDate.of(2021, 3, 11), Period.ofMonths(1)) -> LocalDate.of(2021, 4, 11),
            (LocalDate.of(2020, 12, 31), Period.ofMonths(2)) -> LocalDate.of(2021, 2, 28),
            (LocalDate.of(2021, 5, 31), Period.ofMonths(-3)) -> LocalDate.of(2021, 2, 28),
            (LocalDate.of(2020, 2, 29), Period.ofYears(1)) -> LocalDate.of(2021, 2, 28),
            (LocalDate.of(1, 1, 1), Period.ofYears(2020)) -> LocalDate.of(2021, 1, 1)
          ).foreach { case ((date, period), result) =>
            val df = Seq((date, period)).toDF("date", "interval")
            checkAnswer(
              df.select($"date" + $"interval", $"interval" + $"date"),
              Row(result, result))
          }
        }
      }

      val e = intercept[ArithmeticException] {
        Seq((LocalDate.of(2021, 3, 11), Period.ofMonths(Int.MaxValue)))
          .toDF("date", "interval")
          .select($"date" + $"interval")
          .collect()
      }
      assert(e.getMessage.contains("overflow"))
    }
  }

  test("SPARK-34721: subtract a year-month interval from a date") {
    withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
      outstandingTimezonesIds.foreach { zid =>
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zid) {
          Seq(
            (LocalDate.of(1582, 10, 4), Period.ofMonths(0)) -> LocalDate.of(1582, 10, 4),
            (LocalDate.of(1582, 10, 15), Period.ofMonths(1)) -> LocalDate.of(1582, 9, 15),
            (LocalDate.of(1, 1, 1), Period.ofMonths(-1)) -> LocalDate.of(1, 2, 1),
            (LocalDate.of(9999, 10, 31), Period.ofMonths(-2)) -> LocalDate.of(9999, 12, 31),
            (LocalDate.of(2021, 5, 31), Period.ofMonths(3)) -> LocalDate.of(2021, 2, 28),
            (LocalDate.of(2021, 2, 28), Period.ofYears(1)) -> LocalDate.of(2020, 2, 28),
            (LocalDate.of(2020, 2, 29), Period.ofYears(4)) -> LocalDate.of(2016, 2, 29)
          ).foreach { case ((date, period), result) =>
            val df = Seq((date, period)).toDF("date", "interval")
            checkAnswer(df.select($"date" - $"interval"), Row(result))
          }
        }
      }

      val e = intercept[ArithmeticException] {
        Seq((LocalDate.of(2021, 3, 11), Period.ofMonths(Int.MaxValue)))
          .toDF("date", "interval")
          .select($"date" - $"interval")
          .collect()
      }
      assert(e.getMessage.contains("overflow"))
    }
  }

  test("SPARK-34739: add a year-month interval to a timestamp") {
    withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
      outstandingZoneIds.foreach { zid =>
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zid.getId) {
          Seq(
            (LocalDateTime.of(1900, 1, 1, 0, 0, 0, 123456000), Period.ofMonths(0)) ->
              LocalDateTime.of(1900, 1, 1, 0, 0, 0, 123456000),
            (LocalDateTime.of(1970, 1, 1, 0, 0, 0, 1000), Period.ofMonths(-1)) ->
              LocalDateTime.of(1969, 12, 1, 0, 0, 0, 1000),
            (LocalDateTime.of(2021, 3, 14, 1, 2, 3, 0), Period.ofMonths(1)) ->
              LocalDateTime.of(2021, 4, 14, 1, 2, 3, 0),
            (LocalDateTime.of(2020, 12, 31, 23, 59, 59, 999999000), Period.ofMonths(2)) ->
              LocalDateTime.of(2021, 2, 28, 23, 59, 59, 999999000),
            (LocalDateTime.of(2021, 5, 31, 0, 0, 1, 0), Period.ofMonths(-3)) ->
              LocalDateTime.of(2021, 2, 28, 0, 0, 1, 0),
            (LocalDateTime.of(2020, 2, 29, 12, 13, 14), Period.ofYears(1)) ->
              LocalDateTime.of(2021, 2, 28, 12, 13, 14),
            (LocalDateTime.of(1, 1, 1, 1, 1, 1, 1000), Period.ofYears(2020)) ->
              LocalDateTime.of(2021, 1, 1, 1, 1, 1, 1000)
          ).foreach { case ((ldt, period), expected) =>
            val df = Seq((ldt.atZone(zid).toInstant, period)).toDF("ts", "interval")
            val result = expected.atZone(zid).toInstant
            checkAnswer(df.select($"ts" + $"interval", $"interval" + $"ts"), Row(result, result))
          }
        }
      }

      val e = intercept[SparkException] {
        Seq((Instant.parse("2021-03-14T18:55:00Z"), Period.ofMonths(Int.MaxValue)))
          .toDF("ts", "interval")
          .select($"ts" + $"interval")
          .collect()
      }.getCause
      assert(e.isInstanceOf[ArithmeticException])
      assert(e.getMessage == null || e.getMessage.contains("overflow"))
    }
  }

  test("SPARK-34739: subtract a year-month interval from a timestamp") {
    withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
      outstandingZoneIds.foreach { zid =>
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zid.getId) {
          Seq(
            (LocalDateTime.of(1582, 10, 4, 0, 0, 0), Period.ofMonths(0)) ->
              LocalDateTime.of(1582, 10, 4, 0, 0, 0),
            (LocalDateTime.of(1582, 10, 15, 23, 59, 59, 999999000), Period.ofMonths(1)) ->
              LocalDateTime.of(1582, 9, 15, 23, 59, 59, 999999000),
            (LocalDateTime.of(1, 1, 1, 1, 1, 1, 1000), Period.ofMonths(-1)) ->
              LocalDateTime.of(1, 2, 1, 1, 1, 1, 1000),
            (LocalDateTime.of(9999, 10, 31, 23, 59, 59, 999000000), Period.ofMonths(-2)) ->
              LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999000000),
            (LocalDateTime.of(2021, 5, 31, 0, 0, 0, 1000), Period.ofMonths(3)) ->
              LocalDateTime.of(2021, 2, 28, 0, 0, 0, 1000),
            (LocalDateTime.of(2021, 2, 28, 11, 12, 13, 123456000), Period.ofYears(1)) ->
              LocalDateTime.of(2020, 2, 28, 11, 12, 13, 123456000),
            (LocalDateTime.of(2020, 2, 29, 1, 2, 3, 5000), Period.ofYears(4)) ->
              LocalDateTime.of(2016, 2, 29, 1, 2, 3, 5000)
          ).foreach { case ((ldt, period), expected) =>
            val df = Seq((ldt.atZone(zid).toInstant, period)).toDF("ts", "interval")
            checkAnswer(df.select($"ts" - $"interval"), Row(expected.atZone(zid).toInstant))
          }
        }
      }

      val e = intercept[SparkException] {
        Seq((Instant.parse("2021-03-14T18:55:00Z"), Period.ofMonths(Int.MaxValue)))
          .toDF("ts", "interval")
          .select($"ts" - $"interval")
          .collect()
      }.getCause
      assert(e.isInstanceOf[ArithmeticException])
      assert(e.getMessage == null || e.getMessage.contains("overflow"))
    }
  }

  test("SPARK-34761, SPARK-34903: add/subtract a day-time interval to/from a timestamp") {
    withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
      outstandingZoneIds.foreach { zid =>
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zid.getId) {
          Seq(
            (LocalDateTime.of(1900, 1, 1, 0, 0, 0, 123456000), Duration.ofDays(0)) ->
              LocalDateTime.of(1900, 1, 1, 0, 0, 0, 123456000),
            (LocalDateTime.of(1970, 1, 1, 0, 0, 0, 100000000), Duration.ofDays(-1)) ->
              LocalDateTime.of(1969, 12, 31, 0, 0, 0, 100000000),
            (LocalDateTime.of(2021, 3, 14, 1, 2, 3), Duration.ofDays(1)) ->
              LocalDateTime.of(2021, 3, 15, 1, 2, 3),
            (LocalDateTime.of(2020, 12, 31, 23, 59, 59, 999000000),
              Duration.ofDays(2 * 30).plusMillis(1)) -> LocalDateTime.of(2021, 3, 2, 0, 0, 0),
            (LocalDateTime.of(2020, 3, 16, 0, 0, 0, 1000), Duration.of(-1, ChronoUnit.MICROS)) ->
              LocalDateTime.of(2020, 3, 16, 0, 0, 0),
            (LocalDateTime.of(2020, 2, 29, 12, 13, 14), Duration.ofDays(365)) ->
              LocalDateTime.of(2021, 2, 28, 12, 13, 14),
            (LocalDateTime.of(1582, 10, 4, 1, 2, 3, 40000000),
              Duration.ofDays(10).plusMillis(60)) ->
              LocalDateTime.of(1582, 10, 14, 1, 2, 3, 100000000)
          ).foreach { case ((ldt, duration), expected) =>
            val ts = ldt.atZone(zid).toInstant
            val result = expected.atZone(zid).toInstant
            val df = Seq((ts, duration, result)).toDF("ts", "interval", "result")
            checkAnswer(
              df.select($"ts" + $"interval", $"interval" + $"ts", $"result" - $"interval",
                $"result" - $"ts"),
              Row(result, result, ts, duration))
          }
        }
      }

      Seq(
        "2021-03-16T18:56:00Z" -> "ts + i",
        "1900-03-16T18:56:00Z" -> "ts - i").foreach { case (instant, op) =>
        val e = intercept[SparkException] {
          Seq(
            (Instant.parse(instant), Duration.of(Long.MaxValue, ChronoUnit.MICROS)))
            .toDF("ts", "i")
            .selectExpr(op)
            .collect()
        }.getCause
        assert(e.isInstanceOf[ArithmeticException])
        assert(e.getMessage == null || e.getMessage.contains("overflow"))
      }
    }
  }

  test("SPARK-34824: multiply year-month interval by numeric") {
    checkAnswer(
      Seq((Period.ofYears(0), 0)).toDF("i", "n").select($"i" * $"n"),
      Row(Period.ofYears(0)))
    checkAnswer(
      Seq((Period.ofMonths(0), 10.toByte)).toDF("i", "n").select($"i" * $"n"),
      Row(Period.ofMonths(0)))
    checkAnswer(
      Seq((Period.ofMonths(5), 3.toShort)).toDF("i", "n").select($"n" * $"i"),
      Row(Period.ofYears(1).plusMonths(3)))
    checkAnswer(
      Seq((Period.ofYears(1000), "2")).toDF("i", "n").select($"i" * $"n"),
      Row(Period.ofYears(2000)))
    checkAnswer(
      Seq((Period.ofMonths(1), 12L)).toDF("i", "n").select($"n" * $"i"),
      Row(Period.ofYears(1)))
    checkAnswer(
      Seq((Period.ofYears(100).plusMonths(11), Short.MaxValue)).toDF("i", "n").select($"n" * $"i"),
      Row(Period.ofYears(100).plusMonths(11).multipliedBy(Short.MaxValue).normalized()))
    checkAnswer(
      Seq((Period.ofMonths(-1), 0.499f)).toDF("i", "n").select($"i" * $"n"),
      Row(Period.ofMonths(0)))
    checkAnswer(
      Seq((Period.ofMonths(10000000), 0.0000001d)).toDF("i", "n").select($"i" * $"n"),
      Row(Period.ofMonths(1)))
    checkAnswer(
      Seq((Period.ofMonths(-10000000), BigDecimal(0.0000001d))).toDF("i", "n").select($"i" * $"n"),
      Row(Period.ofMonths(-1)))
    checkAnswer(
      Seq((Period.ofMonths(-1), BigDecimal(0.5))).toDF("i", "n").select($"i" * $"n"),
      Row(Period.ofMonths(-1)))

    val e = intercept[SparkException] {
      Seq((Period.ofYears(9999), Long.MinValue)).toDF("i", "n").select($"n" * $"i").collect()
    }.getCause
    assert(e.isInstanceOf[ArithmeticException])
    assert(e.getMessage.contains("overflow"))
  }

  test("SPARK-34850: multiply day-time interval by numeric") {
    checkAnswer(
      Seq((Duration.ofDays(0), 0)).toDF("i", "n").select($"i" * $"n"),
      Row(Duration.ofDays(0)))
    checkAnswer(
      Seq((Duration.ofDays(0), 10.toByte)).toDF("i", "n").select($"i" * $"n"),
      Row(Duration.ofDays(0)))
    checkAnswer(
      Seq((Duration.ofHours(12), 3.toShort)).toDF("i", "n").select($"n" * $"i"),
      Row(Duration.ofDays(1).plusHours(12)))
    checkAnswer(
      Seq((Duration.ofMinutes(1000), "2")).toDF("i", "n").select($"i" * $"n"),
      Row(Duration.ofMinutes(2000)))
    checkAnswer(
      Seq((Duration.ofSeconds(1), 60L)).toDF("i", "n").select($"n" * $"i"),
      Row(Duration.ofMinutes(1)))
    checkAnswer(
      Seq((Duration.of(-1, ChronoUnit.MICROS), 0.499f)).toDF("i", "n").select($"i" * $"n"),
      Row(Duration.of(0, ChronoUnit.MICROS)))
    checkAnswer(
      Seq((Duration.of(-1, ChronoUnit.MICROS), 0.51d)).toDF("i", "n").select($"i" * $"n"),
      Row(Duration.of(-1, ChronoUnit.MICROS)))
    checkAnswer(
      Seq((Duration.of(-10000000, ChronoUnit.MICROS), BigDecimal(0.0000001d)))
        .toDF("i", "n").select($"i" * $"n"),
      Row(Duration.of(-1, ChronoUnit.MICROS)))

    val e = intercept[SparkException] {
      Seq((Duration.ofDays(9999), Long.MinValue)).toDF("i", "n").select($"n" * $"i").collect()
    }.getCause
    assert(e.isInstanceOf[ArithmeticException])
    assert(e.getMessage.contains("overflow"))
  }

  test("SPARK-34868: divide year-month interval by numeric") {
    checkAnswer(
      Seq((Period.ofYears(0), 10.toByte)).toDF("i", "n").select($"i" / $"n"),
      Row(Period.ofYears(0)))
    checkAnswer(
      Seq((Period.ofYears(10), 3.toShort)).toDF("i", "n").select($"i" / $"n"),
      Row(Period.ofYears(3).plusMonths(4)))
    checkAnswer(
      Seq((Period.ofYears(1000), "2")).toDF("i", "n").select($"i" / $"n"),
      Row(Period.ofYears(500)))
    checkAnswer(
      Seq((Period.ofMonths(1).multipliedBy(Int.MaxValue), Int.MaxValue))
        .toDF("i", "n").select($"i" / $"n"),
      Row(Period.ofMonths(1)))
    checkAnswer(
      Seq((Period.ofYears(-1), 12L)).toDF("i", "n").select($"i" / $"n"),
      Row(Period.ofMonths(-1)))
    checkAnswer(
      Seq((Period.ofMonths(-1), 0.499f)).toDF("i", "n").select($"i" / $"n"),
      Row(Period.ofMonths(-2)))
    checkAnswer(
      Seq((Period.ofMonths(10000000), 10000000d)).toDF("i", "n").select($"i" / $"n"),
      Row(Period.ofMonths(1)))
    checkAnswer(
      Seq((Period.ofMonths(-1), BigDecimal(0.5))).toDF("i", "n").select($"i" / $"n"),
      Row(Period.ofMonths(-2)))

    val e = intercept[ArithmeticException] {
      Seq((Period.ofYears(9999), 0)).toDF("i", "n").select($"i" / $"n").collect()
    }
    assert(e.getMessage.contains("Division by zero"))

    val e2 = intercept[ArithmeticException] {
      Seq((Period.ofYears(9999), 0d)).toDF("i", "n").select($"i" / $"n").collect()
    }
    assert(e2.getMessage.contains("Division by zero"))

    val e3 = intercept[ArithmeticException] {
      Seq((Period.ofYears(9999), BigDecimal(0))).toDF("i", "n").select($"i" / $"n").collect()
    }
    assert(e3.getMessage.contains("Division by zero"))
  }

  test("SPARK-34875: divide day-time interval by numeric") {
    checkAnswer(
      Seq((Duration.ZERO, 10.toByte)).toDF("i", "n").select($"i" / $"n"),
      Row(Duration.ZERO))
    checkAnswer(
      Seq((Duration.ofDays(10), 3.toShort)).toDF("i", "n").select($"i" / $"n"),
      Row(Duration.ofDays(10).dividedBy(3)))
    checkAnswer(
      Seq((Duration.ofHours(1000), "2")).toDF("i", "n").select($"i" / $"n"),
      Row(Duration.ofHours(500)))
    checkAnswer(
      Seq((Duration.of(1, ChronoUnit.MICROS).multipliedBy(Long.MaxValue), Long.MaxValue))
        .toDF("i", "n").select($"i" / $"n"),
      Row(Duration.of(1, ChronoUnit.MICROS)))
    checkAnswer(
      Seq((Duration.ofMinutes(-1), 60L)).toDF("i", "n").select($"i" / $"n"),
      Row(Duration.ofSeconds(-1)))
    checkAnswer(
      Seq((Duration.ofDays(-1), 0.5f)).toDF("i", "n").select($"i" / $"n"),
      Row(Duration.ofDays(-2)))
    checkAnswer(
      Seq((Duration.ofMillis(10000000), 10000000d)).toDF("i", "n").select($"i" / $"n"),
      Row(Duration.ofMillis(1)))
    checkAnswer(
      Seq((Duration.of(-1, ChronoUnit.MICROS), BigDecimal(10000.0001)))
        .toDF("i", "n").select($"i" / $"n"),
      Row(Duration.of(-1, ChronoUnit.MICROS).multipliedBy(10000).dividedBy(100000001)))

    val e = intercept[ArithmeticException] {
      Seq((Duration.ofDays(9999), 0)).toDF("i", "n").select($"i" / $"n").collect()
    }
    assert(e.getMessage.contains("Division by zero"))

    val e2 = intercept[ArithmeticException] {
      Seq((Duration.ofDays(9999), 0d)).toDF("i", "n").select($"i" / $"n").collect()
    }
    assert(e2.getMessage.contains("Division by zero"))

    val e3 = intercept[ArithmeticException] {
      Seq((Duration.ofDays(9999), BigDecimal(0))).toDF("i", "n").select($"i" / $"n").collect()
    }
    assert(e3.getMessage.contains("Division by zero"))
  }

  test("SPARK-34896: return day-time interval from dates subtraction") {
    withSQLConf(
      SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true",
      SQLConf.LEGACY_INTERVAL_ENABLED.key -> "false") {
      outstandingTimezonesIds.foreach { zid =>
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zid) {
          Seq(
            (LocalDate.of(1582, 10, 15), LocalDate.of(1582, 10, 4)),
            (LocalDate.of(1900, 10, 1), LocalDate.of(1900, 10, 1)),
            (LocalDate.of(1969, 12, 1), LocalDate.of(1970, 1, 1)),
            (LocalDate.of(2021, 3, 1), LocalDate.of(2020, 2, 29)),
            (LocalDate.of(2021, 3, 15), LocalDate.of(2021, 3, 14)),
            (LocalDate.of(1, 1, 1), LocalDate.of(2021, 3, 29))
          ).foreach { case (end, start) =>
            val df = Seq((end, start)).toDF("end", "start")
            val daysBetween = Duration.ofDays(ChronoUnit.DAYS.between(start, end))
            val r = df.select($"end" - $"start").toDF("diff")
            checkAnswer(r, Row(daysBetween))
            assert(r.schema === new StructType().add("diff", DayTimeIntervalType(DAY)))
          }
        }
      }

      checkError(
        exception = intercept[SparkArithmeticException] {
          Seq((LocalDate.ofEpochDay(0), LocalDate.of(500000, 1, 1)))
            .toDF("start", "end")
            .select($"end" - $"start")
            .collect()
        },
        condition = "DATETIME_OVERFLOW",
        parameters = Map("operation" -> "subtract DATE '1970-01-01' from DATE '+500000-01-01'"),
        context = ExpectedContext(
          fragment = "minus", callSitePattern = getCurrentClassCallSitePattern))
    }
  }

  test("SPARK-34903: Return day-time interval from timestamps subtraction") {
    outstandingTimezonesIds.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        checkAnswer(
          sql("select timestamp '2021-03-31 19:11:10' - timestamp '2021-03-01 19:11:10'"),
          Row(Duration.ofDays(30)))
        checkAnswer(
          Seq((Instant.parse("2021-03-31T00:01:02Z"), Instant.parse("2021-04-01T00:00:00Z")))
            .toDF("start", "end").select($"end" - $"start" < Duration.ofDays(1)),
          Row(true))
        checkAnswer(
          Seq((Instant.parse("2021-03-31T00:01:02.777Z"), Duration.ofMillis(333)))
            .toDF("ts", "i")
            .select(($"ts" + $"i") - $"ts"),
          Row(Duration.ofMillis(333)))
        checkAnswer(
          Seq((LocalDateTime.of(2021, 3, 31, 10, 0, 0)
              .atZone(DateTimeUtils.getZoneId(tz)).toInstant, LocalDate.of(2020, 3, 31)))
            .toDF("ts", "d")
          .select($"ts" - $"d"),
          Row(Duration.ofDays(365).plusHours(10)))
      }
    }
  }

  test("SPARK-35051: add/subtract a day-time interval to/from a date") {
    withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
      outstandingZoneIds.foreach { zid =>
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zid.getId) {
          Seq(
            (LocalDate.of(1, 1, 1), Duration.ofDays(31)) -> LocalDateTime.of(1, 2, 1, 0, 0, 0),
            (LocalDate.of(1582, 9, 15), Duration.ofDays(30).plus(1, ChronoUnit.MICROS)) ->
              LocalDateTime.of(1582, 10, 15, 0, 0, 0, 1000),
            (LocalDate.of(1900, 1, 1), Duration.ofDays(0).plusHours(1)) ->
              LocalDateTime.of(1900, 1, 1, 1, 0, 0),
            (LocalDate.of(1970, 1, 1), Duration.ofDays(-1).minusMinutes(1)) ->
              LocalDateTime.of(1969, 12, 30, 23, 59, 0),
            (LocalDate.of(2021, 3, 14), Duration.ofDays(1)) ->
              LocalDateTime.of(2021, 3, 15, 0, 0, 0),
            (LocalDate.of(2020, 12, 31), Duration.ofDays(4 * 30).plusMinutes(30)) ->
              LocalDateTime.of(2021, 4, 30, 0, 30, 0),
            (LocalDate.of(2020, 2, 29), Duration.ofDays(365).plusSeconds(59)) ->
              LocalDateTime.of(2021, 2, 28, 0, 0, 59),
            (LocalDate.of(10000, 1, 1), Duration.ofDays(-2)) ->
              LocalDateTime.of(9999, 12, 30, 0, 0, 0)
          ).foreach { case ((date, duration), expected) =>
            val result = expected.atZone(zid).toInstant
            val ts = date.atStartOfDay(zid).toInstant
            val df = Seq((date, duration, result)).toDF("date", "interval", "result")
            checkAnswer(
              df.select($"date" + $"interval", $"interval" + $"date", $"result" - $"interval",
                $"result" - $"date"),
              Row(result, result, ts, duration))
          }
        }
      }

      Seq(
        "2021-04-14" -> "date + i",
        "1900-04-14" -> "date - i").foreach { case (date, op) =>
        val e = intercept[SparkException] {
          Seq(
            (LocalDate.parse(date), Duration.of(Long.MaxValue, ChronoUnit.MICROS)))
            .toDF("date", "i")
            .selectExpr(op)
            .collect()
        }.getCause
        assert(e.isInstanceOf[ArithmeticException])
        assert(e.getMessage == null || e.getMessage.contains("overflow"))
      }
    }
  }

  test("SPARK-35852: add/subtract a interval day to/from a date") {
    withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
      Seq(
        (LocalDate.of(1, 1, 1), Duration.ofDays(31)),
        (LocalDate.of(1582, 9, 15), Duration.ofDays(30)),
        (LocalDate.of(1900, 1, 1), Duration.ofDays(0)),
        (LocalDate.of(1970, 1, 1), Duration.ofDays(-1)),
        (LocalDate.of(2021, 3, 14), Duration.ofDays(1)),
        (LocalDate.of(2020, 12, 31), Duration.ofDays(4 * 30)),
        (LocalDate.of(2020, 2, 29), Duration.ofDays(365)),
        (LocalDate.of(10000, 1, 1), Duration.ofDays(-2))
      ).foreach { case (date, duration) =>
        val days = duration.toDays
        val add = date.plusDays(days)
        val sub = date.minusDays(days)
        val df = Seq((date, duration)).toDF("start", "diff")
          .select($"start", $"diff" cast DayTimeIntervalType(DAY) as "diff")
          .select($"start" + $"diff", $"diff" + $"start", $"start" - $"diff")
        checkAnswer(df, Row(add, add, sub))
      }
    }
  }

  test("SPARK-36778: add ilike API for scala") {
    // scalastyle:off
    // non ascii characters are not allowed in the code, so we disable the scalastyle here.
    // null handling
    val nullDf = Seq("a", null).toDF("src")
    checkAnswer(nullDf.filter($"src".ilike("A")), Row("a"))
    checkAnswer(nullDf.filter($"src".ilike(null)), spark.emptyDataFrame)
    // simple pattern
    val simpleDf = Seq("a", "A", "abdef", "a_%b", "addb", "abC", "a\nb").toDF("src")
    checkAnswer(simpleDf.filter($"src".ilike("a")), Seq("a", "A").toDF())
    checkAnswer(simpleDf.filter($"src".ilike("A")), Seq("a", "A").toDF())
    checkAnswer(simpleDf.filter($"src".ilike("b")), spark.emptyDataFrame)
    checkAnswer(simpleDf.filter($"src".ilike("aBdef")), Seq("abdef").toDF())
    checkAnswer(simpleDf.filter($"src".ilike("a\\__b")), Seq("a_%b").toDF())
    checkAnswer(simpleDf.filter($"src".ilike("A_%b")), Seq("a_%b", "addb", "a\nb").toDF())
    checkAnswer(simpleDf.filter($"src".ilike("a%")), simpleDf)
    checkAnswer(simpleDf.filter($"src".ilike("a_b")), Seq("a\nb").toDF())
    // double-escaping backslash
    val dEscDf = Seq("""\__""", """\\__""").toDF("src")
    checkAnswer(dEscDf.filter($"src".ilike("""\\\__""")), Seq("""\__""").toDF())
    checkAnswer(dEscDf.filter($"src".ilike("""%\\%\%""")), spark.emptyDataFrame)
    // unicode
    val uncDf = Seq("a\u20ACA", "A€a", "a€AA", "a\u20ACaz", "ЀЁЂѺΏỀ").toDF("src")
    checkAnswer(uncDf.filter($"src".ilike("_\u20AC_")), Seq("a\u20ACA", "A€a").toDF())
    checkAnswer(uncDf.filter($"src".ilike("_€_")), Seq("a\u20ACA", "A€a").toDF())
    checkAnswer(uncDf.filter($"src".ilike("_\u20AC_a")), Seq("a€AA").toDF())
    checkAnswer(uncDf.filter($"src".ilike("_€_Z")), Seq("a\u20ACaz").toDF())
    checkAnswer(uncDf.filter($"src".ilike("ѐёђѻώề")), Seq("ЀЁЂѺΏỀ").toDF())
    // scalastyle:on
  }

  test("SPARK-39093: divide period by integral expression") {
    val df = Seq(((Period.ofMonths(10)), 2)).toDF("pd", "num")
    checkAnswer(df.select($"pd" / ($"num" + 3)),
      Seq((Period.ofMonths(2))).toDF())
  }

  test("SPARK-39093: divide duration by integral expression") {
    val df = Seq(((Duration.ofDays(10)), 2)).toDF("dd", "num")
    checkAnswer(df.select($"dd" / ($"num" + 3)),
      Seq((Duration.ofDays(2))).toDF())
  }

  test("Column.transform: built-in functions") {
    val df = Seq("  hello  ", "  world  ").toDF("text")

    checkAnswer(
      df.select($"text".transform(trim).transform(upper)),
      Seq("HELLO", "WORLD").toDF()
    )
  }

  test("Column.transform: lambda functions") {
    val df = Seq(10, 20, 30).toDF("value")

    checkAnswer(
      df.select($"value".transform(_ + 5).transform(_ * 2).transform(_ - 10)),
      Seq(20, 40, 60).toDF()
    )
  }

  test("SPARK-57164: Column.cast/try_cast(String) and sessionState parser for nanos types") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      foreachNanosPrecision { p =>
        Seq(
          s"TIMESTAMP_NTZ($p)" -> TimestampNTZNanosType(p),
          s"TIMESTAMP_LTZ($p)" -> TimestampLTZNanosType(p),
          s"TIMESTAMP($p) WITHOUT TIME ZONE" -> TimestampNTZNanosType(p),
          s"TIMESTAMP($p) WITH LOCAL TIME ZONE" -> TimestampLTZNanosType(p)).foreach {
          case (spelling, expected) =>
            // Column.cast(String) / Column.try_cast(String) parse the type at call time.
            assert($"id".cast(spelling).expr.dataType === expected)
            assert($"id".try_cast(spelling).expr.dataType === expected)
            // The programmatic catalog-string entry point.
            assert(spark.sessionState.sqlParser.parseDataType(spelling) === expected)
        }
      }
    }
    // With the preview flag off, the string overloads reject the nanos spelling at call time.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
      Seq[() => Any](
        () => $"id".cast("TIMESTAMP_NTZ(9)"),
        () => $"id".try_cast("TIMESTAMP_LTZ(7)"),
        () => spark.sessionState.sqlParser.parseDataType("TIMESTAMP_NTZ(9)")).foreach { f =>
        checkError(
          exception = intercept[SparkException](f()),
          condition = "FEATURE_NOT_ENABLED",
          parameters = Map(
            "featureName" -> "Nanosecond-precision timestamp types",
            "configKey" -> "spark.sql.timestampNanosTypes.enabled",
            "configValue" -> "true"))
      }
    }
  }
}
