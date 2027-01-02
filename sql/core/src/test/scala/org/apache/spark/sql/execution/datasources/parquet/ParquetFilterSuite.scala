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

package org.apache.spark.sql.execution.datasources.parquet

import java.io.File
import java.lang.{Double => JDouble, Float => JFloat, Long => JLong}
import java.math.{BigDecimal => JBigDecimal}
import java.nio.charset.StandardCharsets
import java.sql.{Date, Timestamp}
import java.time.{Duration, Instant, LocalDate, LocalDateTime, LocalTime, Period, ZoneId}
import java.util.HashSet

import scala.reflect.ClassTag
import scala.reflect.runtime.universe.TypeTag

import org.apache.hadoop.fs.Path
import org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_1_0
import org.apache.parquet.example.data.simple.SimpleGroup
import org.apache.parquet.filter2.predicate.{FilterApi, FilterPredicate, Operators}
import org.apache.parquet.filter2.predicate.FilterApi._
import org.apache.parquet.filter2.predicate.Operators.{Column => _, Eq, Gt, GtEq, In => FilterIn, Lt, LtEq, NotEq, UserDefinedByInstance}
import org.apache.parquet.hadoop.{ParquetFileReader, ParquetInputFormat, ParquetOutputFormat}
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.io.api.RecordConsumer
import org.apache.parquet.schema.{MessageType, MessageTypeParser}

import org.apache.spark.{SparkConf, SparkException, SparkRuntimeException}
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.{InferFiltersFromConstraints, OptimizeIn}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.util.DateTimeConstants.{MICROS_PER_MILLIS, MILLIS_PER_DAY}
import org.apache.spark.sql.catalyst.util.RebaseDateTime.RebaseSpec
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.parseColumnPath
import org.apache.spark.sql.execution.ExplainMode
import org.apache.spark.sql.execution.datasources.{DataSourceStrategy, HadoopFsRelation, LogicalRelationWithTable, PushableColumnAndNestedColumn, VariantMetadata}
import org.apache.spark.sql.execution.datasources.v2.ExtractV2Scan
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetScan
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.internal.LegacyBehaviorPolicy.{CORRECTED, LEGACY}
import org.apache.spark.sql.internal.SQLConf.ParquetOutputTimestampType.{INT96, TIMESTAMP_MICROS, TIMESTAMP_MILLIS}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.tags.ExtendedSQLTest
import org.apache.spark.util.{AccumulatorContext, AccumulatorV2, Utils}
import org.apache.spark.util.ArrayImplicits._

/**
 * A test suite that tests Parquet filter2 API based filter pushdown optimization.
 *
 * NOTE:
 *
 * 1. `!(a cmp b)` is always transformed to its negated form `a cmp' b` by the
 *    `BooleanSimplification` optimization rule whenever possible. As a result, predicate `!(a < 1)`
 *    results in a `GtEq` filter predicate rather than a `Not`.
 *
 * 2. `Tuple1(Option(x))` is used together with `AnyVal` types like `Int` to ensure the inferred
 *    data type is nullable.
 *
 * NOTE:
 *
 * This file intendedly enables record-level filtering explicitly. If new test cases are
 * dependent on this configuration, don't forget you better explicitly set this configuration
 * within the test.
 */
abstract class ParquetFilterSuite extends ParquetTest with SharedSparkSession {
  import testImplicits.toRichColumn

  protected def createParquetFilters(
      schema: MessageType,
      caseSensitive: Option[Boolean] = None,
      datetimeRebaseSpec: RebaseSpec = RebaseSpec(LegacyBehaviorPolicy.CORRECTED),
      variantExtractionSchema: Option[StructType] = None,
      readSchema: Option[StructType] = None
    ): ParquetFilters =
    new ParquetFilters(schema, conf.parquetFilterPushDownDate, conf.parquetFilterPushDownTimestamp,
      conf.parquetFilterPushDownDecimal, conf.parquetFilterPushDownStringPredicate,
      conf.parquetFilterPushDownInFilterThreshold,
      caseSensitive.getOrElse(conf.caseSensitiveAnalysis),
      datetimeRebaseSpec,
      variantExtractionSchema = variantExtractionSchema,
      readSchema = readSchema)

  override def beforeEach(): Unit = {
    super.beforeEach()
    // Note that there are many tests here that require record-level filtering set to be true.
    spark.conf.set(SQLConf.PARQUET_RECORD_FILTER_ENABLED.key, "true")
  }

  override def afterEach(): Unit = {
    try {
      spark.conf.unset(SQLConf.PARQUET_RECORD_FILTER_ENABLED.key)
    } finally {
      super.afterEach()
    }
  }

  def checkFilterPredicate(
      df: DataFrame,
      predicate: Predicate,
      filterClass: Class[_ <: FilterPredicate],
      checker: (DataFrame, Seq[Row]) => Unit,
      expected: Seq[Row]): Unit

  private def checkFilterPredicate
      (predicate: Predicate, filterClass: Class[_ <: FilterPredicate], expected: Seq[Row])
      (implicit df: DataFrame): Unit = {
    checkFilterPredicate(df, predicate, filterClass, checkAnswer(_, _: Seq[Row]), expected)
  }

  private def checkFilterPredicate[T]
      (predicate: Predicate, filterClass: Class[_ <: FilterPredicate], expected: T)
      (implicit df: DataFrame): Unit = {
    checkFilterPredicate(predicate, filterClass, Seq(Row(expected)))(df)
  }

  /**
   * Takes a sequence of products `data` to generate multi-level nested
   * dataframes as new test data. It tests both non-nested and nested dataframes
   * which are written and read back with Parquet datasource.
   *
   * This is different from [[ParquetTest.withParquetDataFrame]] which does not
   * test nested cases.
   */
  private def withNestedParquetDataFrame[T <: Product: ClassTag: TypeTag](data: Seq[T])
      (runTest: (DataFrame, String, Any => Any) => Unit): Unit =
    withNestedParquetDataFrame(spark.createDataFrame(data))(runTest)

  private def withNestedParquetDataFrame(inputDF: DataFrame)
      (runTest: (DataFrame, String, Any => Any) => Unit): Unit = {
    withNestedDataFrame(inputDF).foreach { case (newDF, colName, resultFun) =>
      withTempPath { file =>
        newDF.write.format(dataSourceName).save(file.getCanonicalPath)
        // Callers only scan via checkFilterPredicate, which forces the vectorized reader off.
        readParquetFile(file.getCanonicalPath, testVectorized = false) { df =>
          runTest(df, colName, resultFun)
        }
      }
    }
  }

  private def testTimestampPushdown(data: Seq[String], java8Api: Boolean): Unit = {
    implicit class StringToTs(s: String) {
      def ts: Timestamp = Timestamp.valueOf(s)
    }
    assert(data.size === 4)
    val ts1 = data.head
    val ts2 = data(1)
    val ts3 = data(2)
    val ts4 = data(3)

    import testImplicits._
    val df = data.map(i => Tuple1(Timestamp.valueOf(i))).toDF()
    withNestedParquetDataFrame(df) { case (parquetDF, colName, fun) =>
      implicit val df: DataFrame = parquetDF

      def resultFun(tsStr: String): Any = {
        val parsed = if (java8Api) {
          LocalDateTime.parse(tsStr.replace(" ", "T"))
            .atZone(ZoneId.systemDefault())
            .toInstant
        } else {
          Timestamp.valueOf(tsStr)
        }
        fun(parsed)
      }

      val tsAttr = df(colName).expr
      assert(df(colName).expr.dataType === TimestampType)

      checkFilterPredicate(tsAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(tsAttr.isNotNull, classOf[NotEq[_]],
        data.map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(tsAttr === ts1.ts, classOf[Eq[_]], resultFun(ts1))
      checkFilterPredicate(tsAttr <=> ts1.ts, classOf[Eq[_]], resultFun(ts1))
      checkFilterPredicate(tsAttr =!= ts1.ts, classOf[NotEq[_]],
        Seq(ts2, ts3, ts4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(tsAttr < ts2.ts, classOf[Lt[_]], resultFun(ts1))
      checkFilterPredicate(tsAttr > ts1.ts, classOf[Gt[_]],
        Seq(ts2, ts3, ts4).map(i => Row.apply(resultFun(i))))
      checkFilterPredicate(tsAttr <= ts1.ts, classOf[LtEq[_]], resultFun(ts1))
      checkFilterPredicate(tsAttr >= ts4.ts, classOf[GtEq[_]], resultFun(ts4))

      checkFilterPredicate(Literal(ts1.ts) === tsAttr, classOf[Eq[_]], resultFun(ts1))
      checkFilterPredicate(Literal(ts1.ts) <=> tsAttr, classOf[Eq[_]], resultFun(ts1))
      checkFilterPredicate(Literal(ts2.ts) > tsAttr, classOf[Lt[_]], resultFun(ts1))
      checkFilterPredicate(Literal(ts3.ts) < tsAttr, classOf[Gt[_]], resultFun(ts4))
      checkFilterPredicate(Literal(ts1.ts) >= tsAttr, classOf[LtEq[_]], resultFun(ts1))
      checkFilterPredicate(Literal(ts4.ts) <= tsAttr, classOf[GtEq[_]], resultFun(ts4))

      checkFilterPredicate(!(tsAttr < ts4.ts), classOf[GtEq[_]], resultFun(ts4))
      checkFilterPredicate(tsAttr < ts2.ts || tsAttr > ts3.ts, classOf[Operators.Or],
        Seq(Row(resultFun(ts1)), Row(resultFun(ts4))))

      Seq(3, 20).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          checkFilterPredicate(
            In(tsAttr, Array(ts2.ts, ts3.ts, ts4.ts, "2021-05-01 00:01:02".ts).map(Literal.apply)
              .toImmutableArraySeq),
            if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
            Seq(Row(resultFun(ts2)), Row(resultFun(ts3)), Row(resultFun(ts4))))
        }
      }
    }
  }

  // This function tests that exactly go through the `keep`, `canDrop` and `inverseCanDrop`.
  private def testStringPredicate(dataFrame: DataFrame, filter: String,
      shouldFilterOut: Boolean, enableDictionary: Boolean = true): Unit = {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      dataFrame.write
        .option("parquet.block.size", 512)
        .option(ParquetOutputFormat.ENABLE_DICTIONARY, enableDictionary)
        .parquet(path)
      Seq(true, false).foreach { pushDown =>
        withSQLConf(
          SQLConf.PARQUET_FILTER_PUSHDOWN_STRING_PREDICATE_ENABLED.key -> pushDown.toString) {
          val accu = new NumRowGroupsAcc
          sparkContext.register(accu)

          val df = spark.read.parquet(path).filter(filter)
          df.foreachPartition((it: Iterator[Row]) => it.foreach(v => accu.add(0)))
          if (pushDown && shouldFilterOut) {
            assert(accu.value == 0)
          } else {
            assert(accu.value > 0)
          }

          AccumulatorContext.remove(accu.id)
        }
      }
    }
  }

  test("filter pushdown - boolean") {
    val data = (true :: false :: Nil).map(b => Tuple1.apply(Option(b)))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val booleanAttr = df(colName).expr
      assert(df(colName).expr.dataType === BooleanType)

      checkFilterPredicate(booleanAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(booleanAttr.isNotNull, classOf[NotEq[_]],
        Seq(Row(resultFun(true)), Row(resultFun(false))))

      checkFilterPredicate(booleanAttr === true, classOf[Eq[_]], resultFun(true))
      checkFilterPredicate(booleanAttr <=> true, classOf[Eq[_]], resultFun(true))
      checkFilterPredicate(booleanAttr =!= true, classOf[NotEq[_]], resultFun(false))

      // Above and below the IN filter threshold, an IN on a BOOLEAN column is pushed as an OR of
      // equalities (see `makeInPredicate`).
      Seq(1, 10).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          checkFilterPredicate(In(booleanAttr, Seq(Literal(true), Literal(false))),
            classOf[Operators.Or], Seq(Row(resultFun(true)), Row(resultFun(false))))
          checkFilterPredicate(
            In(booleanAttr, Seq(Literal(true), Literal.create(null, BooleanType))),
            classOf[Operators.Or], resultFun(true))
        }
      }
    }
  }

  test("filter pushdown - tinyint") {
    val data = (1 to 4).map(i => Tuple1(Option(i.toByte)))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val tinyIntAttr = df(colName).expr
      assert(df(colName).expr.dataType === ByteType)

      checkFilterPredicate(tinyIntAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(tinyIntAttr.isNotNull, classOf[NotEq[_]],
        (1 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(tinyIntAttr === 1.toByte, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(tinyIntAttr <=> 1.toByte, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(tinyIntAttr =!= 1.toByte, classOf[NotEq[_]],
        (2 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(tinyIntAttr < 2.toByte, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(tinyIntAttr > 3.toByte, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(tinyIntAttr <= 1.toByte, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(tinyIntAttr >= 4.toByte, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(Literal(1.toByte) === tinyIntAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(1.toByte) <=> tinyIntAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(2.toByte) > tinyIntAttr, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(Literal(3.toByte) < tinyIntAttr, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(Literal(1.toByte) >= tinyIntAttr, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(Literal(4.toByte) <= tinyIntAttr, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(!(tinyIntAttr < 4.toByte), classOf[GtEq[_]], resultFun(4))
      checkFilterPredicate(tinyIntAttr < 2.toByte || tinyIntAttr > 3.toByte,
        classOf[Operators.Or], Seq(Row(resultFun(1)), Row(resultFun(4))))
    }
  }

  test("filter pushdown - smallint") {
    val data = (1 to 4).map(i => Tuple1(Option(i.toShort)))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val smallIntAttr = df(colName).expr
      assert(df(colName).expr.dataType === ShortType)

      checkFilterPredicate(smallIntAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(smallIntAttr.isNotNull, classOf[NotEq[_]],
        (1 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(smallIntAttr === 1.toShort, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(smallIntAttr <=> 1.toShort, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(smallIntAttr =!= 1.toShort, classOf[NotEq[_]],
        (2 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(smallIntAttr < 2.toShort, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(smallIntAttr > 3.toShort, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(smallIntAttr <= 1.toShort, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(smallIntAttr >= 4.toShort, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(Literal(1.toShort) === smallIntAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(1.toShort) <=> smallIntAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(2.toShort) > smallIntAttr, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(Literal(3.toShort) < smallIntAttr, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(Literal(1.toShort) >= smallIntAttr, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(Literal(4.toShort) <= smallIntAttr, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(!(smallIntAttr < 4.toShort), classOf[GtEq[_]], resultFun(4))
      checkFilterPredicate(smallIntAttr < 2.toShort || smallIntAttr > 3.toShort,
        classOf[Operators.Or], Seq(Row(resultFun(1)), Row(resultFun(4))))
    }
  }

  test("filter pushdown - integer") {
    val data = (1 to 4).map(i => Tuple1(Option(i)))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val intAttr = df(colName).expr
      assert(df(colName).expr.dataType === IntegerType)

      checkFilterPredicate(intAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(intAttr.isNotNull, classOf[NotEq[_]],
        (1 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(intAttr === 1, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(intAttr <=> 1, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(intAttr =!= 1, classOf[NotEq[_]],
        (2 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(intAttr < 2, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(intAttr > 3, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(intAttr <= 1, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(intAttr >= 4, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(Literal(1) === intAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(1) <=> intAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(2) > intAttr, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(Literal(3) < intAttr, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(Literal(1) >= intAttr, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(Literal(4) <= intAttr, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(!(intAttr < 4), classOf[GtEq[_]], resultFun(4))
      checkFilterPredicate(intAttr < 2 || intAttr > 3, classOf[Operators.Or],
        Seq(Row(resultFun(1)), Row(resultFun(4))))

      Seq(3, 20).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          checkFilterPredicate(
            In(intAttr, Array(2, 3, 4, 5, 6, 7).map(Literal.apply).toImmutableArraySeq),
            if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
            Seq(Row(resultFun(2)), Row(resultFun(3)), Row(resultFun(4))))
        }
      }
    }
  }

  test("SPARK-40280: filter pushdown - int with annotation") {
    implicit val df = readResourceParquetFile("test-data/tagged_int.parquet")

    val intAttr = df("_c0").expr
    assert(intAttr.dataType === IntegerType)

    checkFilterPredicate(intAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
    checkFilterPredicate(intAttr.isNotNull, classOf[NotEq[_]],
      (1 to 4).map(i => Row.apply(i)))

    checkFilterPredicate(intAttr === 1, classOf[Eq[_]], 1)
    checkFilterPredicate(intAttr <=> 1, classOf[Eq[_]], 1)
    checkFilterPredicate(intAttr =!= 1, classOf[NotEq[_]],
      (2 to 4).map(i => Row.apply(i)))

    checkFilterPredicate(intAttr < 2, classOf[Lt[_]], 1)
    checkFilterPredicate(intAttr > 3, classOf[Gt[_]], 4)
    checkFilterPredicate(intAttr <= 1, classOf[LtEq[_]], 1)
    checkFilterPredicate(intAttr >= 4, classOf[GtEq[_]], 4)

    checkFilterPredicate(Literal(1) === intAttr, classOf[Eq[_]], 1)
    checkFilterPredicate(Literal(1) <=> intAttr, classOf[Eq[_]], 1)
    checkFilterPredicate(Literal(2) > intAttr, classOf[Lt[_]], 1)
    checkFilterPredicate(Literal(3) < intAttr, classOf[Gt[_]], 4)
    checkFilterPredicate(Literal(1) >= intAttr, classOf[LtEq[_]], 1)
    checkFilterPredicate(Literal(4) <= intAttr, classOf[GtEq[_]], 4)

    checkFilterPredicate(!(intAttr < 4), classOf[GtEq[_]], 4)
    checkFilterPredicate(intAttr < 2 || intAttr > 3, classOf[Operators.Or],
      Seq(Row(1), Row(4)))

    Seq(3, 20).foreach { threshold =>
      withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
        checkFilterPredicate(
          In(intAttr, Array(2, 3, 4, 5, 6, 7).map(Literal.apply).toImmutableArraySeq),
          if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
          Seq(Row(2), Row(3), Row(4)))
      }
    }
  }

  test("filter pushdown - long") {
    val data = (1 to 4).map(i => Tuple1(Option(i.toLong)))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val longAttr = df(colName).expr
      assert(df(colName).expr.dataType === LongType)

      checkFilterPredicate(longAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(longAttr.isNotNull, classOf[NotEq[_]],
        (1 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(longAttr === 1, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(longAttr <=> 1, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(longAttr =!= 1, classOf[NotEq[_]],
        (2 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(longAttr < 2, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(longAttr > 3, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(longAttr <= 1, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(longAttr >= 4, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(Literal(1) === longAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(1) <=> longAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(2) > longAttr, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(Literal(3) < longAttr, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(Literal(1) >= longAttr, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(Literal(4) <= longAttr, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(!(longAttr < 4), classOf[GtEq[_]], resultFun(4))
      checkFilterPredicate(longAttr < 2 || longAttr > 3, classOf[Operators.Or],
        Seq(Row(resultFun(1)), Row(resultFun(4))))

      Seq(3, 20).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          checkFilterPredicate(
            In(longAttr, Array(2L, 3L, 4L, 5L, 6L, 7L).map(Literal.apply).toImmutableArraySeq),
            if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
            Seq(Row(resultFun(2L)), Row(resultFun(3L)), Row(resultFun(4L))))
        }
      }
    }
  }

  test("SPARK-40280: filter pushdown - long with annotation") {
    implicit val df = readResourceParquetFile("test-data/tagged_long.parquet")

    val longAttr = df("_c0").expr
    assert(longAttr.dataType === LongType)

    checkFilterPredicate(longAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
    checkFilterPredicate(longAttr.isNotNull, classOf[NotEq[_]],
      (1 to 4).map(i => Row.apply(i)))

    checkFilterPredicate(longAttr === 1, classOf[Eq[_]], 1)
    checkFilterPredicate(longAttr <=> 1, classOf[Eq[_]], 1)
    checkFilterPredicate(longAttr =!= 1, classOf[NotEq[_]],
      (2 to 4).map(i => Row.apply(i)))

    checkFilterPredicate(longAttr < 2, classOf[Lt[_]], 1)
    checkFilterPredicate(longAttr > 3, classOf[Gt[_]], 4)
    checkFilterPredicate(longAttr <= 1, classOf[LtEq[_]], 1)
    checkFilterPredicate(longAttr >= 4, classOf[GtEq[_]], 4)

    checkFilterPredicate(Literal(1) === longAttr, classOf[Eq[_]], 1)
    checkFilterPredicate(Literal(1) <=> longAttr, classOf[Eq[_]], 1)
    checkFilterPredicate(Literal(2) > longAttr, classOf[Lt[_]], 1)
    checkFilterPredicate(Literal(3) < longAttr, classOf[Gt[_]], 4)
    checkFilterPredicate(Literal(1) >= longAttr, classOf[LtEq[_]], 1)
    checkFilterPredicate(Literal(4) <= longAttr, classOf[GtEq[_]], 4)

    checkFilterPredicate(!(longAttr < 4), classOf[GtEq[_]], 4)
    checkFilterPredicate(longAttr < 2 || longAttr > 3, classOf[Operators.Or],
      Seq(Row(1), Row(4)))

    Seq(3, 20).foreach { threshold =>
      withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
        checkFilterPredicate(
          In(longAttr, Array(2L, 3L, 4L, 5L, 6L, 7L).map(Literal.apply).toImmutableArraySeq),
          if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
          Seq(Row(2L), Row(3L), Row(4L)))
      }
    }
  }

  test("filter pushdown - float") {
    val data = (1 to 4).map(i => Tuple1(Option(i.toFloat)))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val floatAttr = df(colName).expr
      assert(df(colName).expr.dataType === FloatType)

      checkFilterPredicate(floatAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(floatAttr.isNotNull, classOf[NotEq[_]],
        (1 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(floatAttr === 1, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(floatAttr <=> 1, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(floatAttr =!= 1, classOf[NotEq[_]],
        (2 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(floatAttr < 2, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(floatAttr > 3, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(floatAttr <= 1, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(floatAttr >= 4, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(Literal(1) === floatAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(1) <=> floatAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(2) > floatAttr, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(Literal(3) < floatAttr, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(Literal(1) >= floatAttr, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(Literal(4) <= floatAttr, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(!(floatAttr < 4), classOf[GtEq[_]], resultFun(4))
      checkFilterPredicate(floatAttr < 2 || floatAttr > 3, classOf[Operators.Or],
        Seq(Row(resultFun(1)), Row(resultFun(4))))

      Seq(3, 20).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          checkFilterPredicate(
            In(floatAttr, Array(2F, 3F, 4F, 5F, 6F, 7F).map(Literal.apply).toImmutableArraySeq),
            if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
            Seq(Row(resultFun(2F)), Row(resultFun(3F)), Row(resultFun(4F))))
        }
      }
    }
  }

  test("filter pushdown - double") {
    val data = (1 to 4).map(i => Tuple1(Option(i.toDouble)))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val doubleAttr = df(colName).expr
      assert(df(colName).expr.dataType === DoubleType)

      checkFilterPredicate(doubleAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(doubleAttr.isNotNull, classOf[NotEq[_]],
        (1 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(doubleAttr === 1, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(doubleAttr <=> 1, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(doubleAttr =!= 1, classOf[NotEq[_]],
        (2 to 4).map(i => Row.apply(resultFun(i))))

      checkFilterPredicate(doubleAttr < 2, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(doubleAttr > 3, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(doubleAttr <= 1, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(doubleAttr >= 4, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(Literal(1) === doubleAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(1) <=> doubleAttr, classOf[Eq[_]], resultFun(1))
      checkFilterPredicate(Literal(2) > doubleAttr, classOf[Lt[_]], resultFun(1))
      checkFilterPredicate(Literal(3) < doubleAttr, classOf[Gt[_]], resultFun(4))
      checkFilterPredicate(Literal(1) >= doubleAttr, classOf[LtEq[_]], resultFun(1))
      checkFilterPredicate(Literal(4) <= doubleAttr, classOf[GtEq[_]], resultFun(4))

      checkFilterPredicate(!(doubleAttr < 4), classOf[GtEq[_]], resultFun(4))
      checkFilterPredicate(doubleAttr < 2 || doubleAttr > 3, classOf[Operators.Or],
        Seq(Row(resultFun(1)), Row(resultFun(4))))

      Seq(3, 20).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          checkFilterPredicate(
            In(doubleAttr, Array(2.0D, 3.0D, 4.0D, 5.0D, 6.0D, 7.0D).map(Literal.apply)
              .toImmutableArraySeq),
            if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
            Seq(Row(resultFun(2D)), Row(resultFun(3D)), Row(resultFun(4F))))
        }
      }
    }
  }

  test("filter pushdown - string") {
    val data = (1 to 4).map(i => Tuple1(Option(i.toString)))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val stringAttr = df(colName).expr
      assert(df(colName).expr.dataType === StringType)

      checkFilterPredicate(stringAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(stringAttr.isNotNull, classOf[NotEq[_]],
        (1 to 4).map(i => Row.apply(resultFun(i.toString))))

      checkFilterPredicate(stringAttr === "1", classOf[Eq[_]], resultFun("1"))
      checkFilterPredicate(stringAttr <=> "1", classOf[Eq[_]], resultFun("1"))
      checkFilterPredicate(stringAttr =!= "1", classOf[NotEq[_]],
        (2 to 4).map(i => Row.apply(resultFun(i.toString))))

      checkFilterPredicate(stringAttr < "2", classOf[Lt[_]], resultFun("1"))
      checkFilterPredicate(stringAttr > "3", classOf[Gt[_]], resultFun("4"))
      checkFilterPredicate(stringAttr <= "1", classOf[LtEq[_]], resultFun("1"))
      checkFilterPredicate(stringAttr >= "4", classOf[GtEq[_]], resultFun("4"))

      checkFilterPredicate(Literal("1") === stringAttr, classOf[Eq[_]], resultFun("1"))
      checkFilterPredicate(Literal("1") <=> stringAttr, classOf[Eq[_]], resultFun("1"))
      checkFilterPredicate(Literal("2") > stringAttr, classOf[Lt[_]], resultFun("1"))
      checkFilterPredicate(Literal("3") < stringAttr, classOf[Gt[_]], resultFun("4"))
      checkFilterPredicate(Literal("1") >= stringAttr, classOf[LtEq[_]], resultFun("1"))
      checkFilterPredicate(Literal("4") <= stringAttr, classOf[GtEq[_]], resultFun("4"))

      checkFilterPredicate(!(stringAttr < "4"), classOf[GtEq[_]], resultFun("4"))
      checkFilterPredicate(stringAttr < "2" || stringAttr > "3", classOf[Operators.Or],
        Seq(Row(resultFun("1")), Row(resultFun("4"))))

      Seq(3, 20).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          checkFilterPredicate(
            In(stringAttr, Array("2", "3", "4", "5", "6", "7").map(Literal.apply)
              .toImmutableArraySeq),
            if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
            Seq(Row(resultFun("2")), Row(resultFun("3")), Row(resultFun("4"))))
        }
      }
    }
  }

  test("filter pushdown - binary") {
    implicit class IntToBinary(int: Int) {
      def b: Array[Byte] = int.toString.getBytes(StandardCharsets.UTF_8)
    }

    val data = (1 to 4).map(i => Tuple1(Option(i.b)))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val binaryAttr: Expression = df(colName).expr
      assert(df(colName).expr.dataType === BinaryType)

      checkFilterPredicate(binaryAttr === 1.b, classOf[Eq[_]], resultFun(1.b))
      checkFilterPredicate(binaryAttr <=> 1.b, classOf[Eq[_]], resultFun(1.b))

      checkFilterPredicate(binaryAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(binaryAttr.isNotNull, classOf[NotEq[_]],
        (1 to 4).map(i => Row.apply(resultFun(i.b))))

      checkFilterPredicate(binaryAttr =!= 1.b, classOf[NotEq[_]],
        (2 to 4).map(i => Row.apply(resultFun(i.b))))

      checkFilterPredicate(binaryAttr < 2.b, classOf[Lt[_]], resultFun(1.b))
      checkFilterPredicate(binaryAttr > 3.b, classOf[Gt[_]], resultFun(4.b))
      checkFilterPredicate(binaryAttr <= 1.b, classOf[LtEq[_]], resultFun(1.b))
      checkFilterPredicate(binaryAttr >= 4.b, classOf[GtEq[_]], resultFun(4.b))

      checkFilterPredicate(Literal(1.b) === binaryAttr, classOf[Eq[_]], resultFun(1.b))
      checkFilterPredicate(Literal(1.b) <=> binaryAttr, classOf[Eq[_]], resultFun(1.b))
      checkFilterPredicate(Literal(2.b) > binaryAttr, classOf[Lt[_]], resultFun(1.b))
      checkFilterPredicate(Literal(3.b) < binaryAttr, classOf[Gt[_]], resultFun(4.b))
      checkFilterPredicate(Literal(1.b) >= binaryAttr, classOf[LtEq[_]], resultFun(1.b))
      checkFilterPredicate(Literal(4.b) <= binaryAttr, classOf[GtEq[_]], resultFun(4.b))

      checkFilterPredicate(!(binaryAttr < 4.b), classOf[GtEq[_]], resultFun(4.b))
      checkFilterPredicate(binaryAttr < 2.b || binaryAttr > 3.b, classOf[Operators.Or],
        Seq(Row(resultFun(1.b)), Row(resultFun(4.b))))

      Seq(3, 20).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          checkFilterPredicate(
            In(binaryAttr, Array(2.b, 3.b, 4.b, 5.b, 6.b, 7.b).map(Literal.apply)
              .toImmutableArraySeq),
            if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
            Seq(Row(resultFun(2.b)), Row(resultFun(3.b)), Row(resultFun(4.b))))
        }
      }
    }
  }

  test("filter pushdown - date") {
    implicit class StringToDate(s: String) {
      def date: Date = Date.valueOf(s)
    }

    val data = Seq("1000-01-01", "2018-03-19", "2018-03-20", "2018-03-21")
    import testImplicits._

    Seq(false, true).foreach { java8Api =>
      Seq(CORRECTED, LEGACY).foreach { rebaseMode =>
        withSQLConf(
          SQLConf.DATETIME_JAVA8API_ENABLED.key -> java8Api.toString,
          SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> rebaseMode.toString) {
          val dates = data.map(i => Tuple1(Date.valueOf(i))).toDF()
          withNestedParquetDataFrame(dates) { case (inputDF, colName, fun) =>
            implicit val df: DataFrame = inputDF

            def resultFun(dateStr: String): Any = {
              val parsed = if (java8Api) LocalDate.parse(dateStr) else Date.valueOf(dateStr)
              fun(parsed)
            }

            val dateAttr: Expression = df(colName).expr
            assert(df(colName).expr.dataType === DateType)

            checkFilterPredicate(dateAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
            checkFilterPredicate(dateAttr.isNotNull, classOf[NotEq[_]],
              data.map(i => Row.apply(resultFun(i))))

            checkFilterPredicate(dateAttr === "1000-01-01".date, classOf[Eq[_]],
              resultFun("1000-01-01"))
            checkFilterPredicate(dateAttr <=> "1000-01-01".date, classOf[Eq[_]],
              resultFun("1000-01-01"))
            checkFilterPredicate(dateAttr =!= "1000-01-01".date, classOf[NotEq[_]],
              Seq("2018-03-19", "2018-03-20", "2018-03-21").map(i => Row.apply(resultFun(i))))

            checkFilterPredicate(dateAttr < "2018-03-19".date, classOf[Lt[_]],
              resultFun("1000-01-01"))
            checkFilterPredicate(dateAttr > "2018-03-20".date, classOf[Gt[_]],
              resultFun("2018-03-21"))
            checkFilterPredicate(dateAttr <= "1000-01-01".date, classOf[LtEq[_]],
              resultFun("1000-01-01"))
            checkFilterPredicate(dateAttr >= "2018-03-21".date, classOf[GtEq[_]],
              resultFun("2018-03-21"))

            checkFilterPredicate(Literal("1000-01-01".date) === dateAttr, classOf[Eq[_]],
              resultFun("1000-01-01"))
            checkFilterPredicate(Literal("1000-01-01".date) <=> dateAttr, classOf[Eq[_]],
              resultFun("1000-01-01"))
            checkFilterPredicate(Literal("2018-03-19".date) > dateAttr, classOf[Lt[_]],
              resultFun("1000-01-01"))
            checkFilterPredicate(Literal("2018-03-20".date) < dateAttr, classOf[Gt[_]],
              resultFun("2018-03-21"))
            checkFilterPredicate(Literal("1000-01-01".date) >= dateAttr, classOf[LtEq[_]],
              resultFun("1000-01-01"))
            checkFilterPredicate(Literal("2018-03-21".date) <= dateAttr, classOf[GtEq[_]],
              resultFun("2018-03-21"))

            checkFilterPredicate(!(dateAttr < "2018-03-21".date), classOf[GtEq[_]],
              resultFun("2018-03-21"))
            checkFilterPredicate(
              dateAttr < "2018-03-19".date || dateAttr > "2018-03-20".date,
              classOf[Operators.Or],
              Seq(Row(resultFun("1000-01-01")), Row(resultFun("2018-03-21"))))

            Seq(3, 20).foreach { threshold =>
              withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
                checkFilterPredicate(
                  In(dateAttr, Array("2018-03-19".date, "2018-03-20".date, "2018-03-21".date,
                    "2018-03-22".date).map(Literal.apply).toList),
                  if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
                  Seq(Row(resultFun("2018-03-19")), Row(resultFun("2018-03-20")),
                    Row(resultFun("2018-03-21"))))
              }
            }
          }
        }
      }
    }
  }

  test("filter pushdown - timestamp") {
    val millisData = Seq(
      "1000-06-14 08:28:53.123",
      "1582-06-15 08:28:53.001",
      "1900-06-16 08:28:53.0",
      "2018-06-17 08:28:53.999")
    val microsData = Seq(
      "1000-06-14 08:28:53.123456",
      "1582-06-15 08:28:53.123456",
      "1900-06-16 08:28:53.123456",
      "2018-06-17 08:28:53.123456")

    Seq(true, false).foreach { java8Api =>
      Seq(CORRECTED, LEGACY).foreach { rebaseMode =>
        withSQLConf(
          SQLConf.DATETIME_JAVA8API_ENABLED.key -> java8Api.toString,
          SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> rebaseMode.toString,
          SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> TIMESTAMP_MILLIS.toString) {
          testTimestampPushdown(millisData, java8Api)
        }

        withSQLConf(
          SQLConf.DATETIME_JAVA8API_ENABLED.key -> java8Api.toString,
          SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> rebaseMode.toString,
          SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> TIMESTAMP_MICROS.toString) {
          testTimestampPushdown(microsData, java8Api)
        }
      }
    }

    // INT96 doesn't support pushdown
    withSQLConf(
      SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> CORRECTED.toString,
      SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> INT96.toString) {
      import testImplicits._
      withTempPath { file =>
        millisData.map(i => Tuple1(Timestamp.valueOf(i))).toDF()
          .write.format(dataSourceName).save(file.getCanonicalPath)
        readParquetFile(file.getCanonicalPath, testVectorized = false) { df =>
          val schema = new SparkToParquetSchemaConverter(conf).convert(df.schema)
          assertResult(None) {
            createParquetFilters(schema).createFilter(sources.IsNull("_1"))
          }
        }
      }
    }
  }

  /**
   * Checks that `filter` finds the only row of the file in `path` with the vectorized and the
   * row-based reader, with and without pushdown and the filter of single records.
   */
  private def checkOneRowInAllReaders(path: File, filter: String): Unit = {
    for {
      vectorized <- Seq(true, false)
      // The filter of single records needs the pushdown.
      (pushDown, recordFilter) <- Seq((false, false), (true, false), (true, true))
      // The vectorized reader does not filter single records.
      if !(vectorized && recordFilter)
    } {
      withSQLConf(
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized.toString,
        SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> pushDown.toString,
        SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> recordFilter.toString) {
        withClue(s"$filter, vectorized $vectorized, pushdown $pushDown, " +
            s"record filter $recordFilter: ") {
          val df = spark.read.format(dataSourceName).load(path.getCanonicalPath)
          assert(df.where(filter).count() === 1)
        }
      }
    }
  }

  test("SPARK-63352: filters on days that exist in one of the calendars only") {
    // The number of days since the epoch in the hybrid calendar, as Spark 2.4 stored them.
    val feb29 = -354221 // 1000-02-29, read as 1000-03-01
    val oct15 = -141427 // 1582-10-15, the day after 1582-10-04
    val may1 = -354159 // 1000-05-01
    val modern = 18262 // 2020-01-01
    val dateCases = Seq(
      (feb29, "=", "1000-03-01"),
      (feb29, "<=>", "1000-03-01"),
      (feb29, ">=", "1000-03-01"),
      (feb29, "IN", "1000-03-01"),
      (oct15, ">", "1582-10-10"),
      (oct15, "!=", "1582-10-10"),
      (may1, "=", "1000-05-01"),
      (modern, "=", "2020-01-01"))
    val metadata = Map(
      SPARK_VERSION_METADATA_KEY -> "2.4.8",
      SPARK_TIMEZONE_METADATA_KEY -> "UTC")

    def check(schema: String, stored: Any, filter: String): Unit = withTempPath { path =>
      ParquetCompatibilityTest.writeDirect(
        path.getCanonicalPath,
        s"message root { required $schema; }",
        metadata,
        { rc: RecordConsumer =>
          rc.startMessage()
          rc.startField("c", 0)
          stored match {
            case days: Int => rc.addInteger(days)
            case time: Long => rc.addLong(time)
          }
          rc.endField("c", 0)
          rc.endMessage()
        })
      withClue(s"$schema, $stored: ") {
        checkOneRowInAllReaders(path, filter)
      }
    }

    Seq(false, true).foreach { java8Api =>
      withSQLConf(
        SQLConf.DATETIME_JAVA8API_ENABLED.key -> java8Api.toString,
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        // `java.sql.Date` and `java.sql.Timestamp` cannot hold 1582-10-10, so without the Java 8
        // API the filter has another value before it comes to Parquet (SPARK-61739).
        dateCases.filter(java8Api || _._3 != "1582-10-10").foreach { case (day, op, date) =>
          def condition(tpe: String, value: String): String =
            if (op == "IN") s"c IN ($tpe'$value')" else s"c $op $tpe'$value'"
          check("int32 c (DATE)", day, condition("DATE", date))
          val noon = condition("TIMESTAMP", s"$date 12:00:00")
          val millis = day * MILLIS_PER_DAY + MILLIS_PER_DAY / 2
          check("int64 c (TIMESTAMP(MILLIS,true))", millis, noon)
          check("int64 c (TIMESTAMP(MICROS,true))", millis * MICROS_PER_MILLIS, noon)
        }
        // The stored 1000-02-29 12:00:00 is before 1000-03-01 06:00:00 but is read as a later one.
        check(
          "int64 c (TIMESTAMP(MICROS,true))",
          (feb29 * MILLIS_PER_DAY + MILLIS_PER_DAY / 2) * MICROS_PER_MILLIS,
          "c > TIMESTAMP'1000-03-01 06:00:00'")
      }
    }
  }

  test("SPARK-63352: push down only filters that rebasing keeps exact") {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int32 d (DATE);
        |  required int64 t (TIMESTAMP(MICROS,true));
        |}""".stripMargin)
    Seq(
      "-0100-03-01" -> false,
      "-0100-05-01" -> true,
      "0001-01-05" -> true,
      "1000-02-28" -> true,
      "1000-03-01" -> false,
      "1000-05-01" -> true,
      "1582-10-04" -> true,
      "1582-10-05" -> false,
      "1582-10-14" -> false,
      "2020-01-01" -> true
    ).foreach { case (date, exact) =>
      val day = LocalDate.parse(date)
      Seq(LEGACY -> exact, CORRECTED -> true).foreach { case (mode, pushed) =>
        withClue(s"$date in the $mode mode: ") {
          val filters = createParquetFilters(schema, datetimeRebaseSpec = RebaseSpec(mode))
          assert(filters.createFilter(sources.EqualTo("d", day)).isDefined === pushed)
        }
      }
    }
    Seq(
      "1000-03-01T12:00:00Z" -> false,
      "1000-05-01T12:00:00Z" -> true,
      "1582-10-10T12:00:00Z" -> false,
      "2020-01-01T12:00:00Z" -> true
    ).foreach { case (time, exact) =>
      for {
        // The tables of `RebaseDateTime` have no fixed offsets.
        timeZone <- Seq("UTC", "+05:00")
        (mode, pushed) <- Seq(LEGACY -> exact, CORRECTED -> true)
      } {
        withClue(s"$time, $timeZone, in the $mode mode: ") {
          val filters = createParquetFilters(
            schema, datetimeRebaseSpec = RebaseSpec(mode, Some(timeZone)))
          assert(
            filters.createFilter(sources.LessThan("t", Instant.parse(time))).isDefined === pushed)
        }
      }
    }
  }

  test("filter pushdown - decimal") {
    Seq(
      (false, Decimal.MAX_INT_DIGITS), // int32Writer
      (false, Decimal.MAX_LONG_DIGITS), // int64Writer
      (true, Decimal.MAX_LONG_DIGITS), // binaryWriterUsingUnscaledLong
      (false, DecimalType.MAX_PRECISION) // binaryWriterUsingUnscaledBytes
    ).foreach { case (legacyFormat, precision) =>
      withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> legacyFormat.toString) {
        val rdd =
          spark.sparkContext.parallelize((1 to 4).map(i => Row(new java.math.BigDecimal(i))))
        val dataFrame = spark.createDataFrame(rdd, StructType.fromDDL(s"a decimal($precision, 2)"))
        withNestedParquetDataFrame(dataFrame) { case (inputDF, colName, resultFun) =>
          implicit val df: DataFrame = inputDF

          val decimalAttr: Expression = df(colName).expr
          assert(df(colName).expr.dataType === DecimalType(precision, 2))

          checkFilterPredicate(decimalAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
          checkFilterPredicate(decimalAttr.isNotNull, classOf[NotEq[_]],
            (1 to 4).map(i => Row.apply(resultFun(i))))

          checkFilterPredicate(decimalAttr === 1, classOf[Eq[_]], resultFun(1))
          checkFilterPredicate(decimalAttr <=> 1, classOf[Eq[_]], resultFun(1))
          checkFilterPredicate(decimalAttr =!= 1, classOf[NotEq[_]],
            (2 to 4).map(i => Row.apply(resultFun(i))))

          checkFilterPredicate(decimalAttr < 2, classOf[Lt[_]], resultFun(1))
          checkFilterPredicate(decimalAttr > 3, classOf[Gt[_]], resultFun(4))
          checkFilterPredicate(decimalAttr <= 1, classOf[LtEq[_]], resultFun(1))
          checkFilterPredicate(decimalAttr >= 4, classOf[GtEq[_]], resultFun(4))

          checkFilterPredicate(Literal(1) === decimalAttr, classOf[Eq[_]], resultFun(1))
          checkFilterPredicate(Literal(1) <=> decimalAttr, classOf[Eq[_]], resultFun(1))
          checkFilterPredicate(Literal(2) > decimalAttr, classOf[Lt[_]], resultFun(1))
          checkFilterPredicate(Literal(3) < decimalAttr, classOf[Gt[_]], resultFun(4))
          checkFilterPredicate(Literal(1) >= decimalAttr, classOf[LtEq[_]], resultFun(1))
          checkFilterPredicate(Literal(4) <= decimalAttr, classOf[GtEq[_]], resultFun(4))

          checkFilterPredicate(!(decimalAttr < 4), classOf[GtEq[_]], resultFun(4))
          checkFilterPredicate(decimalAttr < 2 || decimalAttr > 3, classOf[Operators.Or],
            Seq(Row(resultFun(1)), Row(resultFun(4))))

          Seq(3, 20).foreach { threshold =>
            withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
              checkFilterPredicate(
                In(decimalAttr, Array(2, 3, 4, 5).map(Literal.apply)
                  .map(_.cast(DecimalType(precision, 2))).toImmutableArraySeq),
                if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
                Seq(Row(resultFun(2)), Row(resultFun(3)), Row(resultFun(4))))
            }
          }
        }
      }
    }
  }

  test("Ensure that filter value matched the parquet file schema") {
    val scale = 2
    val schema = StructType(Seq(
      StructField("cint", IntegerType),
      StructField("cdecimal1", DecimalType(Decimal.MAX_INT_DIGITS, scale)),
      StructField("cdecimal2", DecimalType(Decimal.MAX_LONG_DIGITS, scale)),
      StructField("cdecimal3", DecimalType(DecimalType.MAX_PRECISION, scale))
    ))

    val parquetSchema = new SparkToParquetSchemaConverter(conf).convert(schema)

    val decimal = new JBigDecimal(10).setScale(scale)
    val decimal1 = new JBigDecimal(10).setScale(scale + 1)
    assert(decimal.scale() === scale)
    assert(decimal1.scale() === scale + 1)

    val parquetFilters = createParquetFilters(parquetSchema)
    assertResult(Some(lt(intColumn("cdecimal1"), 1000: Integer))) {
      parquetFilters.createFilter(sources.LessThan("cdecimal1", decimal))
    }
    assertResult(None) {
      parquetFilters.createFilter(sources.LessThan("cdecimal1", decimal1))
    }

    assertResult(Some(lt(longColumn("cdecimal2"), 1000L: java.lang.Long))) {
      parquetFilters.createFilter(sources.LessThan("cdecimal2", decimal))
    }
    assertResult(None) {
      parquetFilters.createFilter(sources.LessThan("cdecimal2", decimal1))
    }

    assert(parquetFilters.createFilter(sources.LessThan("cdecimal3", decimal)).isDefined)
    assertResult(None) {
      parquetFilters.createFilter(sources.LessThan("cdecimal3", decimal1))
    }
  }

  test("don't push down sub-microsecond timestamp bounds on a micros column read as nanos") {
    // A micros timestamp column may be read under a nanosecond timestamp type (the read side of
    // widening TIMESTAMP(6) to nanosecond precision). Pushing a sub-microsecond bound through the
    // micros converter would truncate it and could over-prune row groups, so such a bound must not
    // be pushed down; a bound already on the microsecond grid still is.
    withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> TIMESTAMP_MICROS.toString) {
      val schema = StructType(Seq(StructField("cts", TimestampType)))
      val parquetSchema = new SparkToParquetSchemaConverter(conf).convert(schema)
      val parquetFilters = createParquetFilters(parquetSchema)

      val onGrid = Instant.parse("2020-01-01T00:00:00.000001Z")      // on the microsecond grid
      val subMicro = Instant.parse("2020-01-01T00:00:00.000000500Z") // 500 ns past the grid

      // A bound on the microsecond grid still pushes down.
      assert(parquetFilters.createFilter(sources.LessThan("cts", onGrid)).isDefined)
      // Sub-microsecond bounds must fall back to a full scan (no pushdown) for every predicate.
      Seq[sources.Filter](
        sources.LessThan("cts", subMicro),
        sources.LessThanOrEqual("cts", subMicro),
        sources.GreaterThan("cts", subMicro),
        sources.GreaterThanOrEqual("cts", subMicro),
        sources.EqualTo("cts", subMicro),
        sources.In("cts", Array[Any](subMicro))).foreach { f =>
        assert(parquetFilters.createFilter(f).isEmpty, s"should not push down sub-micro bound: $f")
      }
    }
  }

  test("don't push down filters that would result in overflows") {
    val schema = StructType(Seq(
      StructField("cbyte", ByteType),
      StructField("cshort", ShortType),
      StructField("cint", IntegerType)
    ))

    val parquetSchema = new SparkToParquetSchemaConverter(conf).convert(schema)
    val parquetFilters = createParquetFilters(parquetSchema)

    for {
      column <- Seq("cbyte", "cshort", "cint")
      value <- Seq(JLong.MAX_VALUE, JLong.MIN_VALUE).map(JLong.valueOf)
    } {
      val filters = Seq(
        sources.LessThan(column, value),
        sources.LessThanOrEqual(column, value),
        sources.GreaterThan(column, value),
        sources.GreaterThanOrEqual(column, value),
        sources.EqualTo(column, value),
        sources.EqualNullSafe(column, value),
        sources.Not(sources.EqualTo(column, value)),
        sources.In(column, Array(value))
      )
      for (filter <- filters) {
        assert(parquetFilters.createFilter(filter).isEmpty,
          s"Row group filter $filter shouldn't be pushed down.")
      }
    }
  }

  test("don't push down filters when value type doesn't match column type") {
    val schema = StructType(Seq(
      StructField("cbyte", ByteType),
      StructField("cshort", ShortType),
      StructField("cint", IntegerType),
      StructField("clong", LongType),
      StructField("cfloat", FloatType),
      StructField("cdouble", DoubleType),
      StructField("cboolean", BooleanType),
      StructField("cstring", StringType),
      StructField("cdate", DateType),
      StructField("ctimestamp", TimestampType),
      StructField("cbinary", BinaryType),
      StructField("cdecimal", DecimalType(10, 0))
    ))

    val parquetSchema = new SparkToParquetSchemaConverter(conf).convert(schema)
    val parquetFilters = createParquetFilters(parquetSchema)

    val filters = Seq(
      sources.LessThan("cbyte", String.valueOf("1")),
      sources.LessThan("cshort", JBigDecimal.valueOf(1)),
      sources.LessThan("cint", JFloat.valueOf(JFloat.NaN)),
      sources.LessThan("clong", String.valueOf("1")),
      sources.LessThan("cfloat", JDouble.valueOf(1.0D)),
      sources.LessThan("cdouble", JFloat.valueOf(1.0F)),
      sources.LessThan("cboolean", String.valueOf("true")),
      sources.LessThan("cstring", Integer.valueOf(1)),
      sources.LessThan("cdate", Timestamp.valueOf("2018-01-01 00:00:00")),
      sources.LessThan("ctimestamp", Date.valueOf("2018-01-01")),
      sources.LessThan("cbinary", Integer.valueOf(1)),
      sources.LessThan("cdecimal", Integer.valueOf(1234))
    )
    for (filter <- filters) {
      assert(parquetFilters.createFilter(filter).isEmpty,
        s"Row group filter $filter shouldn't be pushed down.")
    }
  }

  test("SPARK-6554: don't push down predicates which reference partition columns") {
    import testImplicits._

    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = s"${dir.getCanonicalPath}/part=1"
        (1 to 3).map(i => (i, i.toString)).toDF("a", "b").write.parquet(path)

        // If the "part = 1" filter gets pushed down, this query will throw an exception since
        // "part" is not a valid column in the actual Parquet file
        checkAnswer(
          spark.read.parquet(dir.getCanonicalPath).filter("part = 1"),
          (1 to 3).map(i => Row(i, i.toString, 1)))
      }
    }
  }

  test("SPARK-10829: Filter combine partition key and attribute doesn't work in DataSource scan") {
    import testImplicits._

    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = s"${dir.getCanonicalPath}/part=1"
        (1 to 3).map(i => (i, i.toString)).toDF("a", "b").write.parquet(path)

        // If the "part = 1" filter gets pushed down, this query will throw an exception since
        // "part" is not a valid column in the actual Parquet file
        checkAnswer(
          spark.read.parquet(dir.getCanonicalPath).filter("a > 0 and (part = 0 or a > 1)"),
          (2 to 3).map(i => Row(i, i.toString, 1)))
      }
    }
  }

  test("SPARK-12231: test the filter and empty project in partitioned DataSource scan") {
    import testImplicits._

    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = s"${dir.getCanonicalPath}"
        (1 to 3).map(i => (i, i + 1, i + 2, i + 3)).toDF("a", "b", "c", "d").
          write.partitionBy("a").parquet(path)

        // The filter "a > 1 or b < 2" will not get pushed down, and the projection is empty,
        // this query will throw an exception since the project from combinedFilter expect
        // two projection while the
        val df1 = spark.read.parquet(dir.getCanonicalPath)

        assert(df1.filter("a > 1 or b < 2").count() == 2)
      }
    }
  }

  test("SPARK-12231: test the new projection in partitioned DataSource scan") {
    import testImplicits._

    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = s"${dir.getCanonicalPath}"
        (1 to 3).map(i => (i, i + 1, i + 2, i + 3)).toDF("a", "b", "c", "d").
          write.partitionBy("a").parquet(path)

        // test the generate new projection case
        // when projects != partitionAndNormalColumnProjs

        val df1 = spark.read.parquet(dir.getCanonicalPath)

        checkAnswer(
          df1.filter("a > 1 or b > 2").orderBy("a").selectExpr("a", "b", "c", "d"),
          (2 to 3).map(i => Row(i, i + 1, i + 2, i + 3)))
      }
    }
  }


  test("Filter applied on merged Parquet schema with new column should work") {
    import testImplicits._
    withAllParquetReaders {
      withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.PARQUET_SCHEMA_MERGING_ENABLED.key -> "true") {
        withTempPath { dir =>
          val path1 = s"${dir.getCanonicalPath}/table1"
          (1 to 3).map(i => (i, i.toString)).toDF("a", "b").write.parquet(path1)
          val path2 = s"${dir.getCanonicalPath}/table2"
          (1 to 3).map(i => (i, i.toString)).toDF("c", "b").write.parquet(path2)

          // No matter "c = 1" gets pushed down or not, this query should work without exception.
          val df = spark.read.parquet(path1, path2).filter("c = 1").selectExpr("c", "b", "a")
          checkAnswer(
            df,
            Row(1, "1", null))

          val path3 = s"${dir.getCanonicalPath}/table3"
          val dfStruct = sparkContext.parallelize(Seq((1, 1))).toDF("a", "b")
          dfStruct.select(struct("a").as("s")).write.parquet(path3)

          val path4 = s"${dir.getCanonicalPath}/table4"
          val dfStruct2 = sparkContext.parallelize(Seq((1, 1))).toDF("c", "b")
          dfStruct2.select(struct("c").as("s")).write.parquet(path4)

          // No matter "s.c = 1" gets pushed down or not, this query should work without exception.
          val dfStruct3 = spark.read.parquet(path3, path4).filter("s.c = 1")
            .selectExpr("s")
          checkAnswer(dfStruct3, Row(Row(null, 1)))
        }
      }
    }
  }

  // The unsafe row RecordReader does not support row by row filtering so run it with it disabled.
  test("SPARK-11661 Still pushdown filters returned by unhandledFilters") {
    import testImplicits._
    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
        withTempPath { dir =>
          val path = s"${dir.getCanonicalPath}/part=1"
          (1 to 3).map(i => (i, i.toString)).toDF("a", "b").write.parquet(path)
          val df = spark.read.parquet(path).filter("a = 2")

          // The result should be single row.
          // When a filter is pushed to Parquet, Parquet can apply it to every row.
          // So, we can check the number of rows returned from the Parquet
          // to make sure our filter pushdown work.
          assert(stripSparkFilter(df).count() == 1)
        }
      }
    }
  }

  test("SPARK-12218: 'Not' is included in Parquet filter pushdown") {
    import testImplicits._

    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = s"${dir.getCanonicalPath}/table1"
        (1 to 5).map(i => (i, (i % 2).toString)).toDF("a", "b").write.parquet(path)

        checkAnswer(
          spark.read.parquet(path).where("not (a = 2) or not(b in ('1'))"),
          (1 to 5).map(i => Row(i, (i % 2).toString)))

        checkAnswer(
          spark.read.parquet(path).where("not (a = 2 and b in ('1'))"),
          (1 to 5).map(i => Row(i, (i % 2).toString)))
      }
    }
  }

  test("SPARK-12218 and SPARK-25559 Converting conjunctions into Parquet filter predicates") {
    val schema = StructType(Seq(
      StructField("a", IntegerType, nullable = false),
      StructField("b", StringType, nullable = true),
      StructField("c", DoubleType, nullable = true)
    ))

    val parquetSchema = new SparkToParquetSchemaConverter(conf).convert(schema)
    // Following tests are used to check one arm of AND/OR can't be pushed down,
    // so we disable string predicate pushdown here
    var parquetFilters: ParquetFilters = null
    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_STRING_PREDICATE_ENABLED.key -> "false") {
      parquetFilters = createParquetFilters(parquetSchema)
    }
    assertResult(Some(and(
      lt(intColumn("a"), 10: Integer),
      gt(doubleColumn("c"), 1.5: java.lang.Double)))
    ) {
      parquetFilters.createFilter(
        sources.And(
          sources.LessThan("a", 10),
          sources.GreaterThan("c", 1.5D)))
    }

    // Testing when `canRemoveOneSideInAnd == true`
    // case sources.And(lhs, rhs) =>
    //   ...
    //     case (Some(lhsFilter), None) if canRemoveOneSideInAnd => Some(lhsFilter)
    assertResult(Some(lt(intColumn("a"), 10: Integer))) {
      parquetFilters.createFilter(
        sources.And(
          sources.LessThan("a", 10),
          sources.StringContains("b", "prefix")))
    }

    // Testing when `canRemoveOneSideInAnd == true`
    // case sources.And(lhs, rhs) =>
    //   ...
    //     case (None, Some(rhsFilter)) if canRemoveOneSideInAnd => Some(rhsFilter)
    assertResult(Some(lt(intColumn("a"), 10: Integer))) {
      parquetFilters.createFilter(
        sources.And(
          sources.StringContains("b", "prefix"),
          sources.LessThan("a", 10)))
    }

    // Testing complex And conditions
    assertResult(Some(
      FilterApi.and(lt(intColumn("a"), 10: Integer), gt(intColumn("a"), 5: Integer)))) {
      parquetFilters.createFilter(
        sources.And(
          sources.And(
            sources.LessThan("a", 10),
            sources.StringContains("b", "prefix")
          ),
          sources.GreaterThan("a", 5)))
    }

    // Testing complex And conditions
    assertResult(Some(
      FilterApi.and(gt(intColumn("a"), 5: Integer), lt(intColumn("a"), 10: Integer)))) {
      parquetFilters.createFilter(
        sources.And(
          sources.GreaterThan("a", 5),
          sources.And(
            sources.StringContains("b", "prefix"),
            sources.LessThan("a", 10)
          )))
    }

    // Testing
    // case sources.Not(pred) =>
    //   createFilterHelper(nameToParquetField, pred, canRemoveOneSideInAnd = false)
    //     .map(FilterApi.not)
    //
    // and
    //
    // Testing when `canRemoveOneSideInAnd == false`
    // case sources.And(lhs, rhs) =>
    //   ...
    //     case (Some(lhsFilter), None) if canRemoveOneSideInAnd => Some(lhsFilter)
    assertResult(None) {
      parquetFilters.createFilter(
        sources.Not(
          sources.And(
            sources.GreaterThan("a", 1),
            sources.StringContains("b", "prefix"))))
    }

    // Testing
    // case sources.Not(pred) =>
    //   createFilterHelper(nameToParquetField, pred, canRemoveOneSideInAnd = false)
    //     .map(FilterApi.not)
    //
    // and
    //
    // Testing when `canRemoveOneSideInAnd == false`
    // case sources.And(lhs, rhs) =>
    //   ...
    //     case (None, Some(rhsFilter)) if canRemoveOneSideInAnd => Some(rhsFilter)
    assertResult(None) {
      parquetFilters.createFilter(
        sources.Not(
          sources.And(
            sources.StringContains("b", "prefix"),
            sources.GreaterThan("a", 1))))
    }

    // Testing
    // case sources.Not(pred) =>
    //   createFilterHelper(nameToParquetField, pred, canRemoveOneSideInAnd = false)
    //     .map(FilterApi.not)
    //
    // and
    //
    // Testing passing `canRemoveOneSideInAnd = false` into
    // case sources.And(lhs, rhs) =>
    //   val lhsFilterOption = createFilterHelper(nameToParquetField, lhs, canRemoveOneSideInAnd)
    assertResult(None) {
      parquetFilters.createFilter(
        sources.Not(
          sources.And(
            sources.And(
              sources.GreaterThan("a", 1),
              sources.StringContains("b", "prefix")),
            sources.GreaterThan("a", 2))))
    }

    // Testing
    // case sources.Not(pred) =>
    //   createFilterHelper(nameToParquetField, pred, canRemoveOneSideInAnd = false)
    //     .map(FilterApi.not)
    //
    // and
    //
    // Testing passing `canRemoveOneSideInAnd = false` into
    // case sources.And(lhs, rhs) =>
    //   val rhsFilterOption = createFilterHelper(nameToParquetField, rhs, canRemoveOneSideInAnd)
    assertResult(None) {
      parquetFilters.createFilter(
        sources.Not(
          sources.And(
            sources.GreaterThan("a", 2),
            sources.And(
              sources.GreaterThan("a", 1),
              sources.StringContains("b", "prefix")))))
    }
  }

  test("SPARK-27699 Converting disjunctions into Parquet filter predicates") {
    val schema = StructType(Seq(
      StructField("a", IntegerType, nullable = false),
      StructField("b", StringType, nullable = true),
      StructField("c", DoubleType, nullable = true)
    ))

    val parquetSchema = new SparkToParquetSchemaConverter(conf).convert(schema)
    // Following tests are used to check one arm of AND/OR can't be pushed down,
    // so we disable string predicate pushdown here
    var parquetFilters: ParquetFilters = null
    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_STRING_PREDICATE_ENABLED.key -> "false") {
      parquetFilters = createParquetFilters(parquetSchema)
    }
    // Testing
    // case sources.Or(lhs, rhs) =>
    //   ...
    //     lhsFilter <- createFilterHelper(nameToParquetField, lhs, canRemoveOneSideInAnd = true)
    assertResult(Some(
      FilterApi.or(gt(intColumn("a"), 1: Integer), gt(intColumn("a"), 2: Integer)))) {
      parquetFilters.createFilter(
        sources.Or(
          sources.And(
            sources.GreaterThan("a", 1),
            sources.StringContains("b", "prefix")),
          sources.GreaterThan("a", 2)))
    }

    // Testing
    // case sources.Or(lhs, rhs) =>
    //   ...
    //     rhsFilter <- createFilterHelper(nameToParquetField, rhs, canRemoveOneSideInAnd = true)
    assertResult(Some(
      FilterApi.or(gt(intColumn("a"), 2: Integer), gt(intColumn("a"), 1: Integer)))) {
      parquetFilters.createFilter(
        sources.Or(
          sources.GreaterThan("a", 2),
          sources.And(
            sources.GreaterThan("a", 1),
            sources.StringContains("b", "prefix"))))
    }

    // Testing
    // case sources.Or(lhs, rhs) =>
    //   ...
    //     lhsFilter <- createFilterHelper(nameToParquetField, lhs, canRemoveOneSideInAnd = true)
    //     rhsFilter <- createFilterHelper(nameToParquetField, rhs, canRemoveOneSideInAnd = true)
    assertResult(Some(
      FilterApi.or(gt(intColumn("a"), 1: Integer), lt(intColumn("a"), 0: Integer)))) {
      parquetFilters.createFilter(
        sources.Or(
          sources.And(
            sources.GreaterThan("a", 1),
            sources.StringContains("b", "prefix")),
          sources.And(
            sources.LessThan("a", 0),
            sources.StringContains("b", "foobar"))))
    }
  }

  test("SPARK-27698 Convertible Parquet filter predicates") {
    val schema = StructType(Seq(
      StructField("a", IntegerType, nullable = false),
      StructField("b", StringType, nullable = true),
      StructField("c", DoubleType, nullable = true)
    ))

    val parquetSchema = new SparkToParquetSchemaConverter(conf).convert(schema)
    // Following tests are used to check one arm of AND/OR can't be pushed down,
    // so we disable string predicate pushdown here
    var parquetFilters: ParquetFilters = null
    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_STRING_PREDICATE_ENABLED.key -> "false") {
      parquetFilters = createParquetFilters(parquetSchema)
    }
    assertResult(Seq(sources.And(sources.LessThan("a", 10), sources.GreaterThan("c", 1.5D)))) {
      parquetFilters.convertibleFilters(
        Seq(sources.And(
          sources.LessThan("a", 10),
          sources.GreaterThan("c", 1.5D))))
    }

    assertResult(Seq(sources.LessThan("a", 10))) {
      parquetFilters.convertibleFilters(
        Seq(sources.And(
          sources.LessThan("a", 10),
          sources.StringContains("b", "prefix"))))
    }

    assertResult(Seq(sources.LessThan("a", 10))) {
      parquetFilters.convertibleFilters(
        Seq(sources.And(
          sources.StringContains("b", "prefix"),
          sources.LessThan("a", 10))))
    }

    // Testing complex And conditions
    assertResult(Seq(sources.And(sources.LessThan("a", 10), sources.GreaterThan("a", 5)))) {
      parquetFilters.convertibleFilters(
        Seq(sources.And(
          sources.And(
            sources.LessThan("a", 10),
            sources.StringContains("b", "prefix")
          ),
          sources.GreaterThan("a", 5))))
    }

    // Testing complex And conditions
    assertResult(Seq(sources.And(sources.GreaterThan("a", 5), sources.LessThan("a", 10)))) {
      parquetFilters.convertibleFilters(
        Seq(sources.And(
          sources.GreaterThan("a", 5),
          sources.And(
            sources.StringContains("b", "prefix"),
            sources.LessThan("a", 10)
          ))))
    }

    // Testing complex And conditions
    assertResult(Seq(sources.Or(sources.GreaterThan("a", 1), sources.GreaterThan("a", 2)))) {
      parquetFilters.convertibleFilters(
        Seq(sources.Or(
          sources.And(
            sources.GreaterThan("a", 1),
            sources.StringContains("b", "prefix")),
          sources.GreaterThan("a", 2))))
    }

    // Testing complex And/Or conditions, the And condition under Or condition can't be pushed down.
    assertResult(Seq(sources.And(sources.LessThan("a", 10),
      sources.Or(sources.GreaterThan("a", 1), sources.GreaterThan("a", 2))))) {
      parquetFilters.convertibleFilters(
        Seq(sources.And(
          sources.LessThan("a", 10),
          sources.Or(
            sources.And(
              sources.GreaterThan("a", 1),
              sources.StringContains("b", "prefix")),
            sources.GreaterThan("a", 2)))))
    }

    assertResult(Seq(sources.Or(sources.GreaterThan("a", 2), sources.GreaterThan("c", 1.1)))) {
      parquetFilters.convertibleFilters(
        Seq(sources.Or(
          sources.GreaterThan("a", 2),
          sources.And(
            sources.GreaterThan("c", 1.1),
            sources.StringContains("b", "prefix")))))
    }

    // Testing complex Not conditions.
    assertResult(Seq.empty) {
      parquetFilters.convertibleFilters(
        Seq(sources.Not(
          sources.And(
            sources.GreaterThan("a", 1),
            sources.StringContains("b", "prefix")))))
    }

    assertResult(Seq.empty) {
      parquetFilters.convertibleFilters(
        Seq(sources.Not(
          sources.And(
            sources.StringContains("b", "prefix"),
            sources.GreaterThan("a", 1)))))
    }

    assertResult(Seq.empty) {
      parquetFilters.convertibleFilters(
        Seq(sources.Not(
          sources.And(
            sources.And(
              sources.GreaterThan("a", 1),
              sources.StringContains("b", "prefix")),
            sources.GreaterThan("a", 2)))))
    }

    assertResult(Seq.empty) {
      parquetFilters.convertibleFilters(
        Seq(sources.Not(
          sources.And(
            sources.GreaterThan("a", 2),
            sources.And(
              sources.GreaterThan("a", 1),
              sources.StringContains("b", "prefix"))))))
    }
  }

  test("SPARK-16371 Do not push down filters when inner name and outer name are the same") {
    withParquetDataFrame((1 to 4).map(i => Tuple1(Tuple1(i)))) { implicit df =>
      // Here the schema becomes as below:
      //
      // root
      //  |-- _1: struct (nullable = true)
      //  |    |-- _1: integer (nullable = true)
      //
      // The inner column name, `_1` and outer column name `_1` are the same.
      // Obviously this should not push down filters because the outer column is struct.
      assert(df.filter("_1 IS NOT NULL").count() === 4)
    }
  }

  test("SPARK-39393: Do not push down predicate filters for repeated primitive fields") {
    import ParquetCompatibilityTest._
    withTempDir { dir =>
      val protobufParquetFilePath = new File(dir, "protobuf-parquet").getCanonicalPath

      val protobufSchema =
        """message protobuf_style {
          |  repeated int32 f;
          |}
        """.stripMargin

      writeDirect(protobufParquetFilePath, protobufSchema, { rc =>
        rc.message {
          rc.field("f", 0) {
              rc.addInteger(1)
              rc.addInteger(2)
          }
        }
      })

      // If the "isnotnull(f)" filter gets pushed down, this query will throw an exception
      // since column "f" is repeated primitive column in the Parquet file.
      checkAnswer(
        spark.read.parquet(dir.getCanonicalPath).filter("isnotnull(f)"),
        Seq(Row(Seq(1, 2))))
    }
  }

  test("Filters should be pushed down for vectorized Parquet reader at row group level") {
    import testImplicits._

    withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      withTempPath { dir =>
        val path = s"${dir.getCanonicalPath}/table"
        (1 to 1024).map(i => (101, i)).toDF("a", "b").write.parquet(path)

        Seq(true, false).foreach { enablePushDown =>
          withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> enablePushDown.toString) {
            val accu = new NumRowGroupsAcc
            sparkContext.register(accu)

            val df = spark.read.parquet(path).filter("a < 100")
            df.foreachPartition((it: Iterator[Row]) => it.foreach(v => accu.add(0)))

            if (enablePushDown) {
              assert(accu.value == 0)
            } else {
              assert(accu.value > 0)
            }
            AccumulatorContext.remove(accu.id)
          }
        }
      }
    }
  }

  test("SPARK-17213: Broken Parquet filter push-down for string columns") {
    withAllParquetReaders {
      withTempPath { dir =>
        import testImplicits._

        val path = dir.getCanonicalPath
        // scalastyle:off nonascii
        Seq("a", "é").toDF("name").write.parquet(path)
        // scalastyle:on nonascii

        assert(spark.read.parquet(path).where("name > 'a'").count() == 1)
        assert(spark.read.parquet(path).where("name >= 'a'").count() == 2)

        // scalastyle:off nonascii
        assert(spark.read.parquet(path).where("name < 'é'").count() == 1)
        assert(spark.read.parquet(path).where("name <= 'é'").count() == 2)
        // scalastyle:on nonascii
      }
    }
  }

  test("SPARK-31026: Parquet predicate pushdown for fields having dots in the names") {
    import testImplicits._

    withAllParquetReaders {
      withSQLConf(
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> true.toString,
          SQLConf.SUPPORT_QUOTED_REGEX_COLUMN_NAME.key -> "false") {
        withTempPath { path =>
          Seq(Some(1), None).toDF("col.dots").write.parquet(path.getAbsolutePath)
          val readBack = spark.read.parquet(path.getAbsolutePath).where("`col.dots` IS NOT NULL")
          assert(readBack.count() == 1)
        }
      }

      withSQLConf(
          // Makes sure disabling 'spark.sql.parquet.recordFilter' still enables
          // row group level filtering.
          SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false",
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true") {

        withTempPath { path =>
          val data = (1 to 1024)
          data.toDF("col.dots").coalesce(1)
            .write.option("parquet.block.size", 512)
            .parquet(path.getAbsolutePath)
          val df = spark.read.parquet(path.getAbsolutePath).filter("`col.dots` == 500")
          // Here, we strip the Spark side filter and check the actual results from Parquet.
          val actual = stripSparkFilter(df).collect().length
          // Since those are filtered at row group level, the result count should be less
          // than the total length but should not be a single record.
          // Note that, if record level filtering is enabled, it should be a single record.
          // If no filter is pushed down to Parquet, it should be the total length of data.
          assert(actual > 1 && actual < data.length)
        }
      }
    }
  }

  test("Filters should be pushed down for Parquet readers at row group level") {
    import testImplicits._

    withSQLConf(
      // Makes sure disabling 'spark.sql.parquet.recordFilter' still enables
      // row group level filtering.
      SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false",
      SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true",
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
      withTempPath { path =>
        val data = (1 to 1024)
        data.toDF("a").coalesce(1)
          .write.option("parquet.block.size", 512)
          .parquet(path.getAbsolutePath)
        val df = spark.read.parquet(path.getAbsolutePath).filter("a == 500")
        // Here, we strip the Spark side filter and check the actual results from Parquet.
        val actual = stripSparkFilter(df).collect().length
        // Since those are filtered at row group level, the result count should be less
        // than the total length but should not be a single record.
        // Note that, if record level filtering is enabled, it should be a single record.
        // If no filter is pushed down to Parquet, it should be the total length of data.
        assert(actual > 1 && actual < data.length)
      }
    }
  }

  test("SPARK-23852: Broken Parquet push-down for partially-written stats") {
    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      // parquet-1217.parquet contains a single column with values -1, 0, 1, 2 and null.
      // The row-group statistics include null counts, but not min and max values, which
      // triggers PARQUET-1217.
      val df = readResourceParquetFile("test-data/parquet-1217.parquet")

      // Will return 0 rows if PARQUET-1217 is not fixed.
      assert(df.where("col > 0").count() === 2)
    }
  }

  private def checkStringFilterPushdown(
      stringPredicate: String => Expression,
      sourceFilter: (String, String) => sources.Filter): Unit = {
    withParquetDataFrame((1 to 4).map(i => Tuple1(s"${i}str$i")), testVectorized = false) {
      implicit df =>
      checkFilterPredicate(
        stringPredicate("").asInstanceOf[Predicate],
        classOf[UserDefinedByInstance[_, _]],
        Seq("1str1", "2str2", "3str3", "4str4").map(Row(_)))

      Seq("2", "2str2").foreach { str =>
        checkFilterPredicate(
          stringPredicate(str).asInstanceOf[Predicate],
          classOf[UserDefinedByInstance[_, _]],
          "2str2")
      }

      Seq("2S", "null", "2str22").foreach { str =>
        checkFilterPredicate(
          stringPredicate(str).asInstanceOf[Predicate],
          classOf[UserDefinedByInstance[_, _]],
          Seq.empty[Row])
      }

      checkFilterPredicate(
        !stringPredicate("").asInstanceOf[Predicate],
        classOf[Operators.Not],
        Seq().map(Row(_)))

      Seq("2", "2str2").foreach { str =>
        checkFilterPredicate(
          !stringPredicate(str).asInstanceOf[Predicate],
          classOf[Operators.Not],
          Seq("1str1", "3str3", "4str4").map(Row(_)))
      }

      Seq("2S", "null", "2str22").foreach { str =>
        checkFilterPredicate(
          !stringPredicate(str).asInstanceOf[Predicate],
          classOf[Operators.Not],
          Seq("1str1", "2str2", "3str3", "4str4").map(Row(_)))
      }

      val schema = new SparkToParquetSchemaConverter(conf).convert(df.schema)
      assertResult(None) {
        createParquetFilters(schema).createFilter(sourceFilter("_1", null))
      }
    }

    // SPARK-28371: make sure filter is null-safe.
    withParquetDataFrame(Seq(Tuple1[String](null)), testVectorized = false) { implicit df =>
      checkFilterPredicate(
        stringPredicate("blah").asInstanceOf[Predicate],
        classOf[UserDefinedByInstance[_, _]],
        Seq.empty[Row])
    }
  }

  test("filter pushdown - StringStartsWith") {
    checkStringFilterPushdown(
      str => $"_1".startsWith(str),
      (attr, value) => sources.StringStartsWith(attr, value))
  }

  test("filter pushdown - StringEndsWith") {
    checkStringFilterPushdown(
      str => $"_1".endsWith(str),
      (attr, value) => sources.StringEndsWith(attr, value))
  }

  test("filter pushdown - StringContains") {
    checkStringFilterPushdown(
      str => $"_1".contains(str),
      (attr, value) => sources.StringContains(attr, value))
  }

  test("filter pushdown - StringPredicate") {
    import testImplicits._
    // keep() should take effect on StartsWith/EndsWith/Contains
    Seq(
      "value like 'a%'", // StartsWith
      "value like '%a'", // EndsWith
      "value like '%a%'" // Contains
    ).foreach { filter =>
      testStringPredicate(
        // dictionary will be generated since there are duplicated values
        spark.range(1000).map(t => (t % 10).toString).toDF(),
        filter,
        true)
    }

    // canDrop() should take effect on StartsWith,
    // and has no effect on EndsWith/Contains
    Seq(
      ("value like 'a%'", true),      // StartsWith
      ("value like '%a'", false),     // EndsWith
      ("value like '%a%'", false)     // Contains
    ).foreach { case (filter, shouldFilterOut) =>
      testStringPredicate(
        spark.range(1024).map(_.toString).toDF(),
        filter,
        shouldFilterOut,
        enableDictionary = false)
    }

    // inverseCanDrop() should take effect on StartsWith,
    // and has no effect on EndsWith/Contains
    Seq(
      ("value not like '10%'", true),  // StartsWith
      ("value not like '%10'", false), // EndsWith
      ("value not like '%10%'", false) // Contains
    ).foreach { case (filter, shouldFilterOut) =>
      testStringPredicate(
        spark.range(1024).map(c => "100").toDF(),
        filter,
        shouldFilterOut,
        enableDictionary = false)
    }
  }

  test("SPARK-17091: Convert IN predicate to Parquet filter push-down") {
    val schema = StructType(Seq(
      StructField("a", IntegerType, nullable = false)
    ))

    val parquetSchema = new SparkToParquetSchemaConverter(conf).convert(schema)
    val parquetFilters = createParquetFilters(parquetSchema)
    assertResult(Some(FilterApi.eq(intColumn("a"), null: Integer))) {
      parquetFilters.createFilter(sources.In("a", Array(null)))
    }

    assertResult(Some(FilterApi.eq(intColumn("a"), 10: Integer))) {
      parquetFilters.createFilter(sources.In("a", Array(10)))
    }

    // Remove duplicates
    assertResult(Some(FilterApi.eq(intColumn("a"), 10: Integer))) {
      parquetFilters.createFilter(sources.In("a", Array(10, 10)))
    }

    assertResult(Some(or(or(
      FilterApi.eq(intColumn("a"), 10: Integer),
      FilterApi.eq(intColumn("a"), 20: Integer)),
      FilterApi.eq(intColumn("a"), 30: Integer)))
    ) {
      parquetFilters.createFilter(sources.In("a", Array(10, 20, 30)))
    }

    Seq(0, 10).foreach { threshold =>
      withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> threshold.toString) {
        assert(createParquetFilters(parquetSchema)
          .createFilter(sources.In("a", Array(10, 20, 30))).nonEmpty === threshold > 0)
      }
    }

    import testImplicits._
    withTempPath { path =>
      val data = 0 to 1024
      data.toDF("a").selectExpr("if (a = 1024, null, a) AS a") // convert 1024 to null
        .coalesce(1).write.option("parquet.block.size", 512)
        .parquet(path.getAbsolutePath)
      val df = spark.read.parquet(path.getAbsolutePath)
      Seq(true, false).foreach { pushEnabled =>
        withSQLConf(
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> pushEnabled.toString) {
          Seq(1, 5, 10, 11, 100).foreach { count =>
            val filter = s"a in(${Range(0, count).mkString(",")})"
            assert(df.where(filter).count() === count)
            val actual = stripSparkFilter(df.where(filter)).collect().length
            if (pushEnabled) {
              // We support push down In predicate if its value exceeds threshold since SPARK-32792.
              assert(actual > 1 && actual < data.length)
            } else {
              assert(actual === data.length)
            }
          }
          assert(df.where("a in(null)").count() === 0)
          assert(df.where("a = null").count() === 0)
          assert(df.where("a is null").count() === 1)
        }
      }
    }
  }

  test("SPARK-32792: Pushdown IN predicate to min-max filter") {
    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> "2") {
      val parquetFilters = createParquetFilters(
        new SparkToParquetSchemaConverter(conf).convert(StructType.fromDDL("a int")))

      var set = new HashSet[Integer]()
      (1 to 20) foreach (n => set.add(n))

      assertResult(Some(FilterApi.in(intColumn("a"), set))) {
        parquetFilters.createFilter(sources.In("a", (1 to 20).toArray))
      }

      set = new HashSet[Integer]()
      set.add(-100)
      set.add(10)
      set.add(-200)
      set.add(40)
      assertResult(Some(FilterApi.in(intColumn("a"), set))) {
        parquetFilters.createFilter(sources.In("A", Array(-100, 10, -200, 40)))
      }

      set = new HashSet[Integer]()
      set.add(2)
      set.add(3)
      set.add(7)
      set.add(6)
      assertResult(
        Some(or(FilterApi.eq(intColumn("a"), null: Integer), FilterApi.in(intColumn("a"), set)))
      ) {
        parquetFilters.createFilter(sources.In("a", Array(2, 3, 7, null, 6)))
      }

      assertResult(
        Some(FilterApi.not(or(
          FilterApi.eq(intColumn("a"), 2: Integer),
          FilterApi.eq(intColumn("a"), 3: Integer))))
      ) {
        parquetFilters.createFilter(sources.Not(sources.In("a", Array(2, 3))))
      }

      assertResult(
        None
      ) {
        parquetFilters.createFilter(sources.Not(sources.In("a", Array(2, 3, 7))))
      }
    }
  }

  test("SPARK-60916: Pushdown IN predicate on a BOOLEAN column") {
    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> "1") {
      val parquetFilters = createParquetFilters(
        new SparkToParquetSchemaConverter(conf).convert(StructType.fromDDL("b boolean")))

      // An OR of equalities rather than `FilterApi.in`, which the bloom filter level of
      // parquet-java cannot evaluate on a BOOLEAN column.
      assertResult(Some(or(
        FilterApi.eq(booleanColumn("b"), true: java.lang.Boolean),
        FilterApi.eq(booleanColumn("b"), false: java.lang.Boolean)))) {
        parquetFilters.createFilter(sources.In("b", Array(true, false, true)))
      }

      // The pushed filter must not be `eq(b, null)` (IS NULL) alone: the IN never keeps a NULL
      // row, so IS NULL alone would drop the rows that are true.
      assertResult(Some(or(
        FilterApi.eq(booleanColumn("b"), null: java.lang.Boolean),
        FilterApi.eq(booleanColumn("b"), true: java.lang.Boolean)))) {
        parquetFilters.createFilter(sources.In("b", Array(true, null)))
      }
    }
  }

  test("SPARK-60916: IN with NULL on a BOOLEAN column above the IN filter threshold") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      // Two files: one without NULLs, and one with only a NULL.
      sql("SELECT * FROM VALUES (true), (false) AS t(b)").coalesce(1)
        .write.parquet(path)
      sql("SELECT CAST(NULL AS BOOLEAN) AS b").write.mode("append").parquet(path)
      Seq(1, 10).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          val df = spark.read.parquet(path)
          checkAnswer(df.where("b IN (true, NULL)"), Row(true))
          checkAnswer(df.where("b IN (true, false, NULL)"), Seq(Row(true), Row(false)))
        }
      }
    }
  }

  test("SPARK-60916: IN on a BOOLEAN column with a bloom filter above the IN filter threshold") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      sql("SELECT b, named_struct('x', b) AS s FROM VALUES (true), (false) AS t(b)").coalesce(1)
        .write.option(ParquetOutputFormat.BLOOM_FILTER_ENABLED, true).parquet(path)
      withSQLConf(
          SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> "1",
          ParquetInputFormat.BLOOM_FILTERING_ENABLED -> "true") {
        withAllParquetReaders {
          val df = spark.read.parquet(path)
          Seq("b", "s.x").foreach { col =>
            checkAnswer(df.where(s"$col IN (true, false)").select("b"), Seq(Row(true), Row(false)))
            checkAnswer(df.where(s"$col IN (true, NULL)").select("b"), Row(true))
          }
        }
      }
    }
  }

  test("SPARK-60916: IN with only NULLs above the IN filter threshold") {
    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> "1") {
      val parquetFilters = createParquetFilters(new SparkToParquetSchemaConverter(conf)
        .convert(StructType.fromDDL("b boolean, i int")))
      // The IN matches no row, so its IS NULL disjunct alone is pushed, as below the threshold.
      assertResult(Some(FilterApi.eq(booleanColumn("b"), null: java.lang.Boolean))) {
        parquetFilters.createFilter(sources.In("b", Array(null, null)))
      }
      assertResult(Some(FilterApi.eq(intColumn("i"), null: Integer))) {
        parquetFilters.createFilter(sources.In("i", Array(null, null)))
      }
    }
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      sql("SELECT * FROM VALUES (true, 1), (NULL, NULL) AS t(b, i)").coalesce(1)
        .write.parquet(path)
      // OptimizeIn would otherwise replace the IN with NULL.
      withSQLConf(
          SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> "1",
          SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> OptimizeIn.ruleName) {
        val df = spark.read.parquet(path)
        checkAnswer(df.where("b IN (NULL, NULL)"), Seq.empty)
        checkAnswer(df.where("i IN (NULL, NULL)"), Seq.empty)
      }
    }
  }

  test("SPARK-25207: Case-insensitive field resolution for pushdown when reading parquet") {
    def testCaseInsensitiveResolution(
        schema: StructType,
        expected: FilterPredicate,
        filter: sources.Filter): Unit = {
      val parquetSchema = new SparkToParquetSchemaConverter(conf).convert(schema)
      val caseSensitiveParquetFilters =
        createParquetFilters(parquetSchema, caseSensitive = Some(true))
      val caseInsensitiveParquetFilters =
        createParquetFilters(parquetSchema, caseSensitive = Some(false))
      assertResult(Some(expected)) {
        caseInsensitiveParquetFilters.createFilter(filter)
      }
      assertResult(None) {
        caseSensitiveParquetFilters.createFilter(filter)
      }
    }

    val schema = StructType(Seq(StructField("cint", IntegerType)))

    testCaseInsensitiveResolution(
      schema, FilterApi.eq(intColumn("cint"), null.asInstanceOf[Integer]), sources.IsNull("CINT"))

    testCaseInsensitiveResolution(
      schema,
      FilterApi.notEq(intColumn("cint"), null.asInstanceOf[Integer]),
      sources.IsNotNull("CINT"))

    testCaseInsensitiveResolution(
      schema, FilterApi.eq(intColumn("cint"), 1000: Integer), sources.EqualTo("CINT", 1000))

    testCaseInsensitiveResolution(
      schema,
      FilterApi.notEq(intColumn("cint"), 1000: Integer),
      sources.Not(sources.EqualTo("CINT", 1000)))

    testCaseInsensitiveResolution(
      schema, FilterApi.eq(intColumn("cint"), 1000: Integer), sources.EqualNullSafe("CINT", 1000))

    testCaseInsensitiveResolution(
      schema,
      FilterApi.notEq(intColumn("cint"), 1000: Integer),
      sources.Not(sources.EqualNullSafe("CINT", 1000)))

    testCaseInsensitiveResolution(
      schema,
      FilterApi.lt(intColumn("cint"), 1000: Integer), sources.LessThan("CINT", 1000))

    testCaseInsensitiveResolution(
      schema,
      FilterApi.ltEq(intColumn("cint"), 1000: Integer),
      sources.LessThanOrEqual("CINT", 1000))

    testCaseInsensitiveResolution(
      schema, FilterApi.gt(intColumn("cint"), 1000: Integer), sources.GreaterThan("CINT", 1000))

    testCaseInsensitiveResolution(
      schema,
      FilterApi.gtEq(intColumn("cint"), 1000: Integer),
      sources.GreaterThanOrEqual("CINT", 1000))

    testCaseInsensitiveResolution(
      schema,
      FilterApi.or(
        FilterApi.eq(intColumn("cint"), 10: Integer),
        FilterApi.eq(intColumn("cint"), 20: Integer)),
      sources.In("CINT", Array(10, 20)))

    val dupFieldSchema = StructType(
      Seq(StructField("cint", IntegerType), StructField("cINT", IntegerType)))
    val dupParquetSchema = new SparkToParquetSchemaConverter(conf).convert(dupFieldSchema)
    val dupCaseInsensitiveParquetFilters =
      createParquetFilters(dupParquetSchema, caseSensitive = Some(false))
    assertResult(None) {
      dupCaseInsensitiveParquetFilters.createFilter(sources.EqualTo("CINT", 1000))
    }
  }

  test("SPARK-25207: exception when duplicate fields in case-insensitive mode") {
    withTempPath { dir =>
      val count = 10
      val tableName = "spark_25207"
      val tableDir = s"${dir.getAbsoluteFile}/table"
      withTable(tableName) {
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          spark.range(count).selectExpr("id as A", "id as B", "id as b")
            .write.mode("overwrite").parquet(tableDir)
        }
        sql(
          s"""
             |CREATE TABLE $tableName (A LONG, B LONG) USING PARQUET LOCATION '$tableDir'
           """.stripMargin)

        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
          val ex = intercept[SparkException] {
            sql(s"select a from $tableName where b > 0").collect()
          }
          assert(ex.getCondition.startsWith("FAILED_READ_FILE"))
          assert(ex.getCause.isInstanceOf[SparkRuntimeException])
          assert(ex.getCause.getMessage.contains(
            """Found duplicate field(s) "B": [B, b] in case-insensitive mode"""))
        }

        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          checkAnswer(sql(s"select A from $tableName where B > 0"), (1 until count).map(Row(_)))
        }
      }
    }
  }

  test("SPARK-30826: case insensitivity of StringStartsWith attribute") {
    import testImplicits._
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      withTable("t1") {
        withTempPath { dir =>
          val path = dir.toURI.toString
          Seq("42").toDF("COL").write.parquet(path)
          spark.sql(
            s"""
               |CREATE TABLE t1 (col STRING)
               |USING parquet
               |OPTIONS (path '$path')
           """.stripMargin)
          checkAnswer(
            spark.sql("SELECT * FROM t1 WHERE col LIKE '4%'"),
            Row("42"))
        }
      }
    }
  }

  test("Support Parquet column index") {
    // block 1:
    //                      null count  min                                       max
    // page-0                         0  0                                         99
    // page-1                         0  100                                       199
    // page-2                         0  200                                       299
    // page-3                         0  300                                       399
    // page-4                         0  400                                       449
    //
    // block 2:
    //                      null count  min                                       max
    // page-0                         0  450                                       549
    // page-1                         0  550                                       649
    // page-2                         0  650                                       749
    // page-3                         0  750                                       849
    // page-4                         0  850                                       899
    withTempPath { path =>
      spark.range(900)
        .repartition(1)
        .write
        .option(ParquetOutputFormat.PAGE_SIZE, "500")
        .option(ParquetOutputFormat.BLOCK_SIZE, "2000")
        .parquet(path.getCanonicalPath)

      val parquetFile = path.listFiles().filter(_.getName.startsWith("part")).last
      val in = HadoopInputFile.fromPath(
        new Path(parquetFile.getCanonicalPath),
        spark.sessionState.newHadoopConf())

      Utils.tryWithResource(ParquetFileReader.open(in)) { reader =>
        val blocks = reader.getFooter.getBlocks
        assert(blocks.size() > 1)
        val columns = blocks.get(0).getColumns
        assert(columns.size() === 1)
        val columnIndex = reader.readColumnIndex(columns.get(0))
        assert(columnIndex.getMinValues.size() > 1)

        val rowGroupCnt = blocks.get(0).getRowCount
        // Page count = Second page min value - first page min value
        val pageCnt = columnIndex.getMinValues.get(1).asLongBuffer().get() -
          columnIndex.getMinValues.get(0).asLongBuffer().get()
        assert(pageCnt < rowGroupCnt)
        Seq(true, false).foreach { columnIndex =>
          withSQLConf(ParquetInputFormat.COLUMN_INDEX_FILTERING_ENABLED -> s"$columnIndex") {
            val df = spark.read.parquet(parquetFile.getCanonicalPath).where("id = 1")
            df.collect()
            val plan = df.queryExecution.executedPlan
            val metrics = plan.collectLeaves().head.metrics
            val numOutputRows = metrics("numOutputRows").value
            if (columnIndex) {
              assert(numOutputRows === pageCnt)
            } else {
              assert(numOutputRows === rowGroupCnt)
            }
          }
        }
      }
    }
  }

  test("SPARK-34562: Bloom filter push down") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark.range(100).selectExpr("id * 2 AS id")
        .write
        .option(ParquetOutputFormat.BLOOM_FILTER_ENABLED + "#id", true)
        // Disable dictionary because the distinct values less than 40000.
        .option(ParquetOutputFormat.ENABLE_DICTIONARY, false)
        .parquet(path)

      Seq(true, false).foreach { bloomFilterEnabled =>
        withSQLConf(ParquetInputFormat.BLOOM_FILTERING_ENABLED -> bloomFilterEnabled.toString) {
          val accu = new NumRowGroupsAcc
          sparkContext.register(accu)

          val df = spark.read.parquet(path).filter("id = 19")
          df.foreachPartition((it: Iterator[Row]) => it.foreach(_ => accu.add(0)))
          if (bloomFilterEnabled) {
            assert(accu.value === 0)
          } else {
            assert(accu.value > 0)
          }

          AccumulatorContext.remove(accu.id)
        }
      }
    }
  }

  test("SPARK-36866: filter pushdown - year-month interval") {
    def months(m: Int): Period = Period.ofMonths(m)
    def monthsLit(m: Int): Literal = Literal(months(m))
    val data = (1 to 4).map(i => Tuple1(Option(months(i))))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val iAttr = df(colName).expr
      assert(df(colName).expr.dataType === YearMonthIntervalType())

      checkFilterPredicate(iAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(iAttr.isNotNull, classOf[NotEq[_]],
        (1 to 4).map(i => Row.apply(resultFun(months(i)))))

      checkFilterPredicate(iAttr === monthsLit(1), classOf[Eq[_]], resultFun(months(1)))
      checkFilterPredicate(iAttr <=> monthsLit(1), classOf[Eq[_]], resultFun(months(1)))
      checkFilterPredicate(iAttr =!= monthsLit(1), classOf[NotEq[_]],
        (2 to 4).map(i => Row.apply(resultFun(months(i)))))

      checkFilterPredicate(iAttr < monthsLit(2), classOf[Lt[_]], resultFun(months(1)))
      checkFilterPredicate(iAttr > monthsLit(3), classOf[Gt[_]], resultFun(months(4)))
      checkFilterPredicate(iAttr <= monthsLit(1), classOf[LtEq[_]], resultFun(months(1)))
      checkFilterPredicate(iAttr >= monthsLit(4), classOf[GtEq[_]], resultFun(months(4)))

      checkFilterPredicate(monthsLit(1) === iAttr, classOf[Eq[_]], resultFun(months(1)))
      checkFilterPredicate(monthsLit(1) <=> iAttr, classOf[Eq[_]], resultFun(months(1)))
      checkFilterPredicate(monthsLit(2) > iAttr, classOf[Lt[_]], resultFun(months(1)))
      checkFilterPredicate(monthsLit(3) < iAttr, classOf[Gt[_]], resultFun(months(4)))
      checkFilterPredicate(monthsLit(1) >= iAttr, classOf[LtEq[_]], resultFun(months(1)))
      checkFilterPredicate(monthsLit(4) <= iAttr, classOf[GtEq[_]], resultFun(months(4)))

      checkFilterPredicate(!(iAttr < monthsLit(4)), classOf[GtEq[_]], resultFun(months(4)))
      checkFilterPredicate(iAttr < monthsLit(2) || iAttr > monthsLit(3), classOf[Operators.Or],
        Seq(Row(resultFun(months(1))), Row(resultFun(months(4)))))

      Seq(3, 20).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          checkFilterPredicate(
            In(iAttr, Array(2, 3, 4, 5, 6, 7).map(monthsLit).toImmutableArraySeq),
            if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
            Seq(Row(resultFun(months(2))), Row(resultFun(months(3))), Row(resultFun(months(4)))))
        }
      }
    }
  }

  test("SPARK-36866: filter pushdown - day-time interval") {
    def secs(m: Int): Duration = Duration.ofSeconds(m)
    def secsLit(m: Int): Literal = Literal(secs(m))
    val data = (1 to 4).map(i => Tuple1(Option(secs(i))))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val iAttr = df(colName).expr
      assert(df(colName).expr.dataType === DayTimeIntervalType())

      checkFilterPredicate(iAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(iAttr.isNotNull, classOf[NotEq[_]],
        (1 to 4).map(i => Row.apply(resultFun(secs(i)))))

      checkFilterPredicate(iAttr === secsLit(1), classOf[Eq[_]], resultFun(secs(1)))
      checkFilterPredicate(iAttr <=> secsLit(1), classOf[Eq[_]], resultFun(secs(1)))
      checkFilterPredicate(iAttr =!= secsLit(1), classOf[NotEq[_]],
        (2 to 4).map(i => Row.apply(resultFun(secs(i)))))

      checkFilterPredicate(iAttr < secsLit(2), classOf[Lt[_]], resultFun(secs(1)))
      checkFilterPredicate(iAttr > secsLit(3), classOf[Gt[_]], resultFun(secs(4)))
      checkFilterPredicate(iAttr <= secsLit(1), classOf[LtEq[_]], resultFun(secs(1)))
      checkFilterPredicate(iAttr >= secsLit(4), classOf[GtEq[_]], resultFun(secs(4)))

      checkFilterPredicate(secsLit(1) === iAttr, classOf[Eq[_]], resultFun(secs(1)))
      checkFilterPredicate(secsLit(1) <=> iAttr, classOf[Eq[_]], resultFun(secs(1)))
      checkFilterPredicate(secsLit(2) > iAttr, classOf[Lt[_]], resultFun(secs(1)))
      checkFilterPredicate(secsLit(3) < iAttr, classOf[Gt[_]], resultFun(secs(4)))
      checkFilterPredicate(secsLit(1) >= iAttr, classOf[LtEq[_]], resultFun(secs(1)))
      checkFilterPredicate(secsLit(4) <= iAttr, classOf[GtEq[_]], resultFun(secs(4)))

      checkFilterPredicate(!(iAttr < secsLit(4)), classOf[GtEq[_]], resultFun(secs(4)))
      checkFilterPredicate(iAttr < secsLit(2) || iAttr > secsLit(3), classOf[Operators.Or],
        Seq(Row(resultFun(secs(1))), Row(resultFun(secs(4)))))

      Seq(3, 20).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          checkFilterPredicate(
            In(iAttr, Array(2, 3, 4, 5, 6, 7).map(secsLit).toImmutableArraySeq),
            if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
            Seq(Row(resultFun(secs(2))), Row(resultFun(secs(3))), Row(resultFun(secs(4)))))
        }
      }
    }
  }

  test("SPARK-38825: in and notIn filters") {
    import testImplicits._
    withTempPath { file =>
      Seq(3, 20).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          Seq(1, 2, 0, -1, 99, Integer.MAX_VALUE, 1000, 3, 7, Integer.MIN_VALUE, 2)
            .toDF("id").coalesce(1).write.mode("overwrite")
            .parquet(file.getCanonicalPath)
          var df = spark.read.parquet(file.getCanonicalPath)
          var in = df.filter(col("id")
            .isin(100, 3, 11, 12, 13, Integer.MAX_VALUE, Integer.MIN_VALUE))
          var notIn = df.filter(!col("id")
            .isin(100, 3, 11, 12, 13, Integer.MAX_VALUE, Integer.MIN_VALUE))
          checkAnswer(in, Seq(Row(3), Row(-2147483648), Row(2147483647)))
          checkAnswer(notIn,
            Seq(Row(1), Row(2), Row(0), Row(-1), Row(99), Row(1000), Row(7), Row(2)))

          Seq("mary", "martin", "lucy", "alex", null, "mary", "dan").toDF("name").coalesce(1)
            .write.mode("overwrite").parquet(file.getCanonicalPath)
          df = spark.read.parquet(file.getCanonicalPath)
          in = df.filter(col("name").isin("mary", "victor", "leo", "alex"))
          notIn = df.filter(!col("name").isin("mary", "victor", "leo", "alex"))
          checkAnswer(in, Seq(Row("mary"), Row("alex"), Row("mary")))
          checkAnswer(notIn, Seq(Row("martin"), Row("lucy"), Row("dan")))

          in = df.filter(col("name").isin("mary", "victor", "leo", "alex", null))
          notIn = df.filter(!col("name").isin("mary", "victor", "leo", "alex", null))
          checkAnswer(in, Seq(Row("mary"), Row("alex"), Row("mary")))
          checkAnswer(notIn, Seq())

          in = df.filter(col("name").isin(null))
          notIn = df.filter(!col("name").isin(null))
          checkAnswer(in, Seq())
          checkAnswer(notIn, Seq())
        }
      }
    }
  }

  test("SPARK-47120: subquery literal filter pushdown") {
    withTable("t1", "t2") {
      sql("create table t1(d date) using parquet")
      sql("create table t2(d date) using parquet")
      sql("insert into t1 values date'2021-01-01'")
      sql("insert into t2 values (null)")
      Seq("=", ">", ">=", "<", "<=", "!=").foreach { op =>
        checkAnswer(sql(s"select * from t1 where 1=1 and d $op (select d from t2)"), Seq.empty)
      }
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.NullPropagation") {
        Seq("=", ">", ">=", "<", "<=", "!=").foreach { op =>
          checkAnswer(sql(s"select * from t1 where d ${op} null"), Seq.empty)
        }
      }
    }
  }

  test("SPARK-51687: filter pushdown - time") {
    def secs(s: Int): LocalTime = LocalTime.ofSecondOfDay(s)
    def secsLit(s: Int): Literal = Literal(secs(s))
    val data = (1 to 4).map(i => Tuple1(secs(i)))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val iAttr = df(colName).expr
      assert(df(colName).expr.dataType === TimeType())

      checkFilterPredicate(iAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
      checkFilterPredicate(iAttr.isNotNull, classOf[NotEq[_]],
        (1 to 4).map(i => Row.apply(resultFun(secs(i)))))

      checkFilterPredicate(iAttr === secsLit(1), classOf[Eq[_]], resultFun(secs(1)))
      checkFilterPredicate(iAttr <=> secsLit(1), classOf[Eq[_]], resultFun(secs(1)))
      checkFilterPredicate(iAttr =!= secsLit(1), classOf[NotEq[_]],
        (2 to 4).map(i => Row.apply(resultFun(secs(i)))))

      checkFilterPredicate(iAttr < secsLit(2), classOf[Lt[_]], resultFun(secs(1)))
      checkFilterPredicate(iAttr > secsLit(3), classOf[Gt[_]], resultFun(secs(4)))
      checkFilterPredicate(iAttr <= secsLit(1), classOf[LtEq[_]], resultFun(secs(1)))
      checkFilterPredicate(iAttr >= secsLit(4), classOf[GtEq[_]], resultFun(secs(4)))

      checkFilterPredicate(secsLit(1) === iAttr, classOf[Eq[_]], resultFun(secs(1)))
      checkFilterPredicate(secsLit(1) <=> iAttr, classOf[Eq[_]], resultFun(secs(1)))
      checkFilterPredicate(secsLit(2) > iAttr, classOf[Lt[_]], resultFun(secs(1)))
      checkFilterPredicate(secsLit(3) < iAttr, classOf[Gt[_]], resultFun(secs(4)))
      checkFilterPredicate(secsLit(1) >= iAttr, classOf[LtEq[_]], resultFun(secs(1)))
      checkFilterPredicate(secsLit(4) <= iAttr, classOf[GtEq[_]], resultFun(secs(4)))

      checkFilterPredicate(!(iAttr < secsLit(4)), classOf[GtEq[_]], resultFun(secs(4)))
      checkFilterPredicate(iAttr < secsLit(2) || iAttr > secsLit(3), classOf[Operators.Or],
        Seq(Row(resultFun(secs(1))), Row(resultFun(secs(4)))))

      Seq(3, 20).foreach { threshold =>
        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
          checkFilterPredicate(
            In(iAttr, Array(2, 3, 4, 5, 6, 7).map(secsLit).toImmutableArraySeq),
            if (threshold == 3) classOf[FilterIn[_]] else classOf[Operators.Or],
            Seq(Row(resultFun(secs(2))), Row(resultFun(secs(3))), Row(resultFun(secs(4)))))
        }
      }
    }
  }

  test("SPARK-60358: filter pushdown - time read with a lower precision than the stored value") {
    // A TIME(6) value 12:00:00.1005 read as TIME(3) is truncated to 12:00:00.100, while Parquet
    // evaluates a pushed down predicate against the stored value. For example, a pushed down
    // `t = 12:00:00.100` would skip the row group that holds the matching row.
    import testImplicits._
    def time(s: String): LocalTime = LocalTime.parse(s)
    def time3(s: String): String = s"CAST('$s' AS TIME(3))"
    def toTime3(dt: DataType): DataType = dt match {
      case s: StructType => StructType(s.map(f => f.copy(dataType = toTime3(f.dataType))))
      case _: TimeType => TimeType(3)
      case other => other
    }
    val inputDF = Seq(Some(time("12:00:00.1005")), Some(time("12:00:01")), None).toDF()
    withNestedDataFrame(inputDF).foreach { case (df, colName, resultFun) =>
      withTempPath { dir =>
        df.coalesce(1).write.parquet(dir.getCanonicalPath)
        val readDF = spark.read.schema(toTime3(df.schema).asInstanceOf[StructType])
          .parquet(dir.getCanonicalPath)
        def check(condition: String, expected: Seq[String]): Unit = {
          checkAnswer(readDF.where(condition), expected.map(s => Row(resultFun(time(s)))))
        }
        withAllParquetReaders {
          check(s"$colName = ${time3("12:00:00.1")}", Seq("12:00:00.1"))
          check(s"$colName <=> ${time3("12:00:00.1")}", Seq("12:00:00.1"))
          check(s"$colName != ${time3("12:00:00.1")}", Seq("12:00:01"))
          check(s"$colName < ${time3("12:00:01")}", Seq("12:00:00.1"))
          check(s"$colName <= ${time3("12:00:00.1")}", Seq("12:00:00.1"))
          check(s"$colName > ${time3("12:00:00.1")}", Seq("12:00:01"))
          check(s"$colName >= ${time3("12:00:00.1")}", Seq("12:00:00.1", "12:00:01"))
          Seq(1, 10).foreach { threshold =>
            withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
              check(s"$colName IN (${time3("12:00:00.1")}, ${time3("12:00:02")})",
                Seq("12:00:00.1"))
            }
          }
          checkAnswer(readDF.where(s"$colName IS NULL"), Row(resultFun(null)))
          check(s"$colName IS NOT NULL", Seq("12:00:00.1", "12:00:01"))
        }
      }
    }
  }

  test("SPARK-60358: TIME(MICROS) predicates with a value are not pushed down for TIME(0-5)") {
    // The reader truncates TIME(MICROS) values to a read precision below 6, so only IsNull and
    // IsNotNull are pushed down then. Both isAdjustedToUTC flags of TIME(MICROS) are covered.
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional int64 t(TIME(MICROS,false));
        |  optional group s {
        |    optional int64 t(TIME(MICROS,true));
        |  }
        |}""".stripMargin)
    val noon = LocalTime.NOON
    (TimeType.MIN_PRECISION to TimeType.MAX_PRECISION).foreach { precision =>
      val readSchema = new StructType()
        .add("t", TimeType(precision))
        .add("s", new StructType().add("t", TimeType(precision)))
      val parquetFilters = createParquetFilters(schema, readSchema = Some(readSchema))
      Seq("t", "s.t").foreach { name =>
        Seq(sources.IsNull(name), sources.IsNotNull(name)).foreach { filter =>
          assert(parquetFilters.createFilter(filter).isDefined, s"$filter, TIME($precision)")
        }
        Seq(
          sources.EqualTo(name, noon),
          sources.EqualNullSafe(name, noon),
          sources.Not(sources.EqualTo(name, noon)),
          sources.LessThan(name, noon),
          sources.LessThanOrEqual(name, noon),
          sources.GreaterThan(name, noon),
          sources.GreaterThanOrEqual(name, noon),
          sources.In(name, Array[Any](noon))
        ).foreach { filter =>
          assert(parquetFilters.createFilter(filter).isDefined ===
            (precision >= TimeType.MICROS_PRECISION), s"$filter, TIME($precision)")
        }
      }
    }
    def checkReadSchema(readSchema: Option[StructType], name: String, pushed: Boolean): Unit = {
      val parquetFilters =
        createParquetFilters(schema, caseSensitive = Some(false), readSchema = readSchema)
      assert(parquetFilters.createFilter(sources.IsNotNull(name)).isDefined)
      assert(parquetFilters.createFilter(sources.EqualTo(name, noon)).isDefined === pushed,
        s"$name, $readSchema")
    }
    // The attributes of an OBJECT have a read type, as the fields of a STRUCT.
    Seq(6 -> true, 3 -> false).foreach { case (precision, pushed) =>
      val obj = SqlObjectType(Array(StructField("t", TimeType(precision))))
      checkReadSchema(Some(new StructType().add("s", obj)), "s.t", pushed)
    }
    // The read schema is resolved case-insensitively unless spark.sql.caseSensitive is true.
    checkReadSchema(Some(new StructType().add("T", TimeType(6))), "T", pushed = true)
    checkReadSchema(Some(new StructType().add("T", TimeType(3))), "T", pushed = false)
    // A field without a read type, i.e. without a read schema, missing from the read schema, or
    // ambiguous in case-insensitive mode, does not push down a predicate with a value either.
    checkReadSchema(None, "t", pushed = false)
    checkReadSchema(Some(new StructType().add("t", TimeType(6))), "s.t", pushed = false)
    checkReadSchema(
      Some(new StructType().add("t", TimeType(6)).add("T", TimeType(6))), "t", pushed = false)
  }

  test("SPARK-57822: filter pushdown - nanosecond timestamps") {
    // The value that reaches `ParquetFilters.createFilter` for a nanosecond timestamp column is
    // the externalized Java time value (Instant for LTZ, LocalDateTime for NTZ), NOT a
    // TimestampNanosVal. Both convert to the signed INT64 epoch-nanoseconds that
    // `TimestampNanosParquetOps` writes, so every operator must produce a `long`-column filter.
    // Threshold 1 so a 2-element `In` exceeds it and exercises the `makeInPredicate` nanos arm
    // (below the threshold, `In` expands to an `Or` of `Eq`, which is covered by the `Eq` arm).
    withSQLConf(
        SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
        SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> "1") {
      // NTZ column: filter values are LocalDateTime. Use a sub-microsecond fraction so the
      // epoch-nanos encoding (not truncated micros) is exercised.
      val ntzReadSchema = new StructType().add("c", TimestampNTZNanosType(9))
      val ntzSchema = new SparkToParquetSchemaConverter(conf).convert(ntzReadSchema)
      val ntzFilters = createParquetFilters(ntzSchema, readSchema = Some(ntzReadSchema))
      val ntz = LocalDateTime.parse("2020-01-01T12:34:56.000000123")
      val ntzHi = LocalDateTime.parse("2020-01-01T12:34:57.000000123")
      assert(ntzFilters.createFilter(sources.IsNull("c")).exists(_.isInstanceOf[Eq[_]]))
      assert(ntzFilters.createFilter(sources.IsNotNull("c")).exists(_.isInstanceOf[NotEq[_]]))
      assert(ntzFilters.createFilter(sources.EqualTo("c", ntz)).exists(_.isInstanceOf[Eq[_]]))
      assert(ntzFilters.createFilter(sources.EqualNullSafe("c", ntz))
        .exists(_.isInstanceOf[Eq[_]]))
      assert(ntzFilters.createFilter(sources.Not(sources.EqualTo("c", ntz)))
        .exists(_.isInstanceOf[NotEq[_]]))
      assert(ntzFilters.createFilter(sources.LessThan("c", ntz)).exists(_.isInstanceOf[Lt[_]]))
      assert(ntzFilters.createFilter(sources.LessThanOrEqual("c", ntz))
        .exists(_.isInstanceOf[LtEq[_]]))
      assert(ntzFilters.createFilter(sources.GreaterThan("c", ntz)).exists(_.isInstanceOf[Gt[_]]))
      assert(ntzFilters.createFilter(sources.GreaterThanOrEqual("c", ntz))
        .exists(_.isInstanceOf[GtEq[_]]))
      assert(ntzFilters.createFilter(sources.In("c", Array[Any](ntz, ntzHi)))
        .exists(_.isInstanceOf[FilterIn[_]]))

      // LTZ column: filter values are Instant.
      val ltzReadSchema = new StructType().add("c", TimestampLTZNanosType(9))
      val ltzSchema = new SparkToParquetSchemaConverter(conf).convert(ltzReadSchema)
      val ltzFilters = createParquetFilters(ltzSchema, readSchema = Some(ltzReadSchema))
      val ltz = Instant.parse("2020-01-01T12:34:56.000000123Z")
      val ltzHi = Instant.parse("2020-01-01T12:34:57.000000123Z")
      assert(ltzFilters.createFilter(sources.IsNull("c")).exists(_.isInstanceOf[Eq[_]]))
      assert(ltzFilters.createFilter(sources.IsNotNull("c")).exists(_.isInstanceOf[NotEq[_]]))
      assert(ltzFilters.createFilter(sources.EqualTo("c", ltz)).exists(_.isInstanceOf[Eq[_]]))
      assert(ltzFilters.createFilter(sources.EqualNullSafe("c", ltz))
        .exists(_.isInstanceOf[Eq[_]]))
      assert(ltzFilters.createFilter(sources.Not(sources.EqualTo("c", ltz)))
        .exists(_.isInstanceOf[NotEq[_]]))
      assert(ltzFilters.createFilter(sources.LessThan("c", ltz)).exists(_.isInstanceOf[Lt[_]]))
      assert(ltzFilters.createFilter(sources.LessThanOrEqual("c", ltz))
        .exists(_.isInstanceOf[LtEq[_]]))
      assert(ltzFilters.createFilter(sources.GreaterThan("c", ltz)).exists(_.isInstanceOf[Gt[_]]))
      assert(ltzFilters.createFilter(sources.GreaterThanOrEqual("c", ltz))
        .exists(_.isInstanceOf[GtEq[_]]))
      assert(ltzFilters.createFilter(sources.In("c", Array[Any](ltz, ltzHi)))
        .exists(_.isInstanceOf[FilterIn[_]]))
    }
  }

  test("SPARK-57822: don't push down nanosecond timestamp filters that would overflow int64") {
    // Values outside the int64 epoch-nanoseconds range (~1677-09-21 .. 2262-04-11) must NOT be
    // pushed down: encoding them would throw, and a truncated encoding could silently mis-skip a
    // row group. Falling back to a full scan is always correct (SPARK-46092 rationale).
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      val ntzReadSchema = new StructType().add("c", TimestampNTZNanosType(9))
      val ntzSchema = new SparkToParquetSchemaConverter(conf).convert(ntzReadSchema)
      val ntzFilters = createParquetFilters(ntzSchema, readSchema = Some(ntzReadSchema))
      val ltzReadSchema = new StructType().add("c", TimestampLTZNanosType(9))
      val ltzSchema = new SparkToParquetSchemaConverter(conf).convert(ltzReadSchema)
      val ltzFilters = createParquetFilters(ltzSchema, readSchema = Some(ltzReadSchema))

      // Out of range: must not push down.
      val ntzOverflow = LocalDateTime.parse("2300-01-01T00:00:00")
      val ltzOverflow = Instant.parse("2300-01-01T00:00:00Z")
      Seq(
        sources.LessThan("c", ntzOverflow),
        sources.LessThanOrEqual("c", ntzOverflow),
        sources.GreaterThan("c", ntzOverflow),
        sources.GreaterThanOrEqual("c", ntzOverflow),
        sources.EqualTo("c", ntzOverflow),
        sources.EqualNullSafe("c", ntzOverflow),
        sources.Not(sources.EqualTo("c", ntzOverflow)),
        sources.In("c", Array[Any](ntzOverflow))
      ).foreach { filter =>
        assert(ntzFilters.createFilter(filter).isEmpty,
          s"Row group filter $filter shouldn't be pushed down.")
      }
      Seq(
        sources.LessThan("c", ltzOverflow),
        sources.LessThanOrEqual("c", ltzOverflow),
        sources.GreaterThan("c", ltzOverflow),
        sources.GreaterThanOrEqual("c", ltzOverflow),
        sources.EqualTo("c", ltzOverflow),
        sources.EqualNullSafe("c", ltzOverflow),
        sources.Not(sources.EqualTo("c", ltzOverflow)),
        sources.In("c", Array[Any](ltzOverflow))
      ).foreach { filter =>
        assert(ltzFilters.createFilter(filter).isEmpty,
          s"Row group filter $filter shouldn't be pushed down.")
      }

      // In range: must push down.
      assert(ntzFilters.createFilter(
        sources.LessThan("c", LocalDateTime.parse("2020-01-01T00:00:00"))).isDefined)
      assert(ltzFilters.createFilter(
        sources.LessThan("c", Instant.parse("2020-01-01T00:00:00Z"))).isDefined)
    }
  }

  test("SPARK-57822: an In list mixing in-range and out-of-range nanos values isn't pushed down") {
    // A mixed In list (in-range head, out-of-range tail) must fall back to a full scan, not crash
    // filter creation. The In arm converts *every* element - per-element `makeEq` under the
    // pushdown threshold, `makeInPredicate` above it - so a head-only guard would let the
    // out-of-range tail reach the encoder, which throws (SPARK-46092: never throw, full scan
    // instead). Both branches are exercised by setting the threshold below and above the list
    // size. The list must lead with an in-range value so the fix is what rejects it, not the old
    // head check.
    Seq("1", "10").foreach { threshold =>
      withSQLConf(
          SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
          SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> threshold) {
        val ntzReadSchema = new StructType().add("c", TimestampNTZNanosType(9))
        val ntzFilters = createParquetFilters(
          new SparkToParquetSchemaConverter(conf).convert(ntzReadSchema),
          readSchema = Some(ntzReadSchema))
        val ltzReadSchema = new StructType().add("c", TimestampLTZNanosType(9))
        val ltzFilters = createParquetFilters(
          new SparkToParquetSchemaConverter(conf).convert(ltzReadSchema),
          readSchema = Some(ltzReadSchema))
        val ntzIn = sources.In("c", Array[Any](
          LocalDateTime.parse("2020-01-01T00:00:00"), LocalDateTime.parse("2300-01-01T00:00:00")))
        val ltzIn = sources.In("c", Array[Any](
          Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("2300-01-01T00:00:00Z")))
        // Must not throw, and must not push down (a single out-of-range element disqualifies the
        // whole In).
        assert(ntzFilters.createFilter(ntzIn).isEmpty,
          s"Mixed-range NTZ In (threshold=$threshold) shouldn't be pushed down.")
        assert(ltzFilters.createFilter(ltzIn).isEmpty,
          s"Mixed-range LTZ In (threshold=$threshold) shouldn't be pushed down.")
        // An all-in-range In of the same size still pushes down (the fix rejects only on a
        // non-pushable element, it doesn't disable In pushdown wholesale).
        assert(ntzFilters.createFilter(sources.In("c", Array[Any](
          LocalDateTime.parse("2020-01-01T00:00:00"),
          LocalDateTime.parse("2021-01-01T00:00:00")))).isDefined)
        assert(ltzFilters.createFilter(sources.In("c", Array[Any](
          Instant.parse("2020-01-01T00:00:00Z"),
          Instant.parse("2021-01-01T00:00:00Z")))).isDefined)
      }
    }
  }

  test("SPARK-60380: filter pushdown - nanosecond timestamp read with a lower precision") {
    // A TIMESTAMP(9) value 1970-01-01 00:00:00.123456789 read as TIMESTAMP(7) is truncated to
    // 00:00:00.1234567, while Parquet evaluates a pushed down predicate against the stored value.
    // For example, a pushed down `ts = 1970-01-01 00:00:00.1234567` would skip the row group that
    // holds the matching row.
    withSQLConf(
        SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      Seq(
        "TIMESTAMP_LTZ" -> ((s: String) => Instant.parse(s"1970-01-01T${s}Z")),
        "TIMESTAMP_NTZ" -> ((s: String) => LocalDateTime.parse(s"1970-01-01T$s"))
      ).foreach { case (tsType, toValue) =>
        withTempPath { dir =>
          sql(s"SELECT CAST(c AS $tsType(9)) AS ts FROM VALUES " +
            "('1970-01-01 00:00:00.123456789'), ('1970-01-01 00:00:01'), (NULL) AS t(c)")
            .coalesce(1).write.parquet(dir.getCanonicalPath)
          Seq(7, 8).foreach { p =>
            val readDF = spark.read.schema(s"ts $tsType($p)").parquet(dir.getCanonicalPath)
            // The stored 00:00:00.123456789 is read as `v`, e.g. 00:00:00.1234567 for p = 7.
            val v = "00:00:00." + "123456789".take(p)
            def lit(s: String): String = s"CAST('1970-01-01 $s' AS $tsType($p))"
            def check(condition: String, expected: Seq[String]): Unit = {
              checkAnswer(readDF.where(condition), expected.map(s => Row(toValue(s))))
            }
            withAllParquetReaders {
              check(s"ts = ${lit(v)}", Seq(v))
              check(s"ts <=> ${lit(v)}", Seq(v))
              check(s"ts != ${lit(v)}", Seq("00:00:01"))
              check(s"ts < ${lit("00:00:01")}", Seq(v))
              check(s"ts <= ${lit(v)}", Seq(v))
              check(s"ts > ${lit(v)}", Seq("00:00:01"))
              check(s"ts >= ${lit(v)}", Seq(v, "00:00:01"))
              Seq(1, 10).foreach { threshold =>
                withSQLConf(
                    SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> s"$threshold") {
                  check(s"ts IN (${lit(v)}, ${lit("00:00:02")})", Seq(v))
                }
              }
              checkAnswer(readDF.where("ts IS NULL"), Row(null))
              check("ts IS NOT NULL", Seq(v, "00:00:01"))
            }
          }
        }
      }
    }
  }

  test("SPARK-60380: TIMESTAMP(NANOS) predicates with a value are not pushed down below " +
      "precision 9") {
    // The reader truncates TIMESTAMP(NANOS) values to a read precision below 9, so only IsNull and
    // IsNotNull are pushed down then. Both LTZ (isAdjustedToUTC=true) and NTZ are covered.
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional int64 ltz(TIMESTAMP(NANOS,true));
        |  optional int64 ntz(TIMESTAMP(NANOS,false));
        |}""".stripMargin)
    val ltz = Instant.parse("1970-01-01T00:00:00.1234567Z")
    val ntz = LocalDateTime.parse("1970-01-01T00:00:00.1234567")
    Seq(7, 8, 9).foreach { p =>
      val readSchema = new StructType()
        .add("ltz", TimestampLTZNanosType(p))
        .add("ntz", TimestampNTZNanosType(p))
      val parquetFilters = createParquetFilters(schema, readSchema = Some(readSchema))
      Seq[(String, Any)]("ltz" -> ltz, "ntz" -> ntz).foreach { case (name, value) =>
        Seq(sources.IsNull(name), sources.IsNotNull(name)).foreach { filter =>
          assert(parquetFilters.createFilter(filter).isDefined, s"$filter, precision $p")
        }
        Seq(
          sources.EqualTo(name, value),
          sources.EqualNullSafe(name, value),
          sources.Not(sources.EqualTo(name, value)),
          sources.LessThan(name, value),
          sources.LessThanOrEqual(name, value),
          sources.GreaterThan(name, value),
          sources.GreaterThanOrEqual(name, value),
          sources.In(name, Array[Any](value))
        ).foreach { filter =>
          assert(parquetFilters.createFilter(filter).isDefined === (p == 9),
            s"$filter, precision $p")
        }
      }
    }
  }

  // ----------------------------------------------------------------------------------------------
  // Shredded-variant filter pushdown (SPARK-55817).
  //
  // PushVariantIntoScan rewrites variant_get(v, '$.a', 'bigint') > 999 into a struct-field access
  // "v.`0`" > 999 where "0" carries VariantMetadata for path "$.a". ParquetFilters maps that
  // logical path to the physical shredded leaf v.typed_value.a.typed_value and, for soundness,
  // guards it so a row group is skipped only when the leaf cannot match AND every value for the
  // path is provably in the leaf (see `makeShreddedFilter`).
  // ----------------------------------------------------------------------------------------------

  /** A variant-extraction StructField named by ordinal, carrying VariantMetadata for `path`. */
  private def variantField(name: String, dt: DataType, path: String): StructField =
    StructField(name, dt, metadata = VariantMetadata(path, failOnError = true, "UTC").toMetadata)

  /**
   * The variantExtractionSchema PushVariantIntoScan produces for a top-level variant column
   * `colName` with the given extraction fields (each an ordinal-named field with VariantMetadata).
   */
  private def variantExtractionSchema(colName: String, fields: StructField*): StructType =
    StructType(Seq(StructField(colName, StructType(fields))))

  test("shredded variant filter: single-level bigint resolves to leaf with residual guards") {
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group a {
        |        optional binary value;
        |        optional int64 typed_value;
        |      }
        |    }
        |  }
        |}""".stripMargin
    val extraction = variantExtractionSchema("v", variantField("0", LongType, "$.a"))
    val pf = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema), variantExtractionSchema = Some(extraction))
    val filter = pf.createFilter(sources.GreaterThan("v.`0`", 999L))
    assert(filter.isDefined, "Expected shredded variant predicate to be created")
    val s = filter.get.toString
    // Guarded shape: or(gt(leaf), and(or(notEq(residual)...), eq(leaf, null))).
    assert(s.contains("v.typed_value.a.typed_value"),
      s"Expected leaf column v.typed_value.a.typed_value in $s")
    assert(s.contains("v.typed_value.a.value"), s"Expected L1 residual guard in $s")
    assert(s.contains("v.value"), s"Expected top-level residual guard in $s")
    // The leaf-is-null arm must be present (this is what keeps the guard sound and effective).
    assert(s.contains("eq(v.typed_value.a.typed_value, null)"),
      s"Expected an isNull(leaf) guard arm in $s")
  }

  gridTest("shredded variant filter: quoted paths use the captured parser mode")(
      Seq(false, true)) { legacy =>
    val leafType = new StructType().add("value", BinaryType).add("typed_value", LongType)
    val keys = new StructType().add("a\nb", leafType).add("a\\nb", leafType)
    val variant = new StructType().add("value", BinaryType).add("typed_value", keys)
    val parquetSchema = new SparkToParquetSchemaConverter(conf)
      .convert(new StructType().add("v", variant))
    val metadata = VariantMetadata(
      "$['a\\nb']", failOnError = true, "UTC", legacyPathBackslashAsLiteral = legacy).toMetadata
    val extraction = variantExtractionSchema("v", StructField("0", LongType, metadata = metadata))
    withSQLConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> (!legacy).toString) {
      val pf = createParquetFilters(parquetSchema, variantExtractionSchema = Some(extraction))
      val filter = pf.createFilter(sources.GreaterThan("v.`0`", 1L))
      val key = if (legacy) "a\\nb" else "a\nb"
      assert(filter.exists(_.toString.contains(s"gt(v.typed_value.$key.typed_value, 1)")))
    }
  }

  test("shredded variant filter: without variantExtractionSchema the logical path is unknown") {
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group a {
        |        optional binary value;
        |        optional int64 typed_value;
        |      }
        |    }
        |  }
        |}""".stripMargin
    val pf = createParquetFilters(MessageTypeParser.parseMessageType(parquetSchema))
    assert(pf.createFilter(sources.GreaterThan("v.`0`", 999L)).isEmpty)
  }

  test("shredded variant filter: string leaf and all comparison operators") {
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group b {
        |        optional binary value;
        |        optional binary typed_value (STRING);
        |      }
        |    }
        |  }
        |}""".stripMargin
    val extraction = variantExtractionSchema("v", variantField("0", StringType, "$.b"))
    val pf = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema), variantExtractionSchema = Some(extraction))
    Seq(
      sources.EqualTo("v.`0`", "str"),
      sources.LessThan("v.`0`", "str"),
      sources.LessThanOrEqual("v.`0`", "str"),
      sources.GreaterThan("v.`0`", "str"),
      sources.GreaterThanOrEqual("v.`0`", "str")).foreach { f =>
      val filter = pf.createFilter(f)
      assert(filter.isDefined, s"Expected $f to push down")
      val s = filter.get.toString
      assert(s.contains("v.typed_value.b.typed_value"), s"Expected leaf column in $s for $f")
      assert(s.contains("v.typed_value.b.value") && s.contains("v.value"),
        s"Expected residual guards in $s for $f")
    }
  }

  test("shredded variant filter: In pushes OR of guarded equalities") {
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group a {
        |        optional binary value;
        |        optional int64 typed_value;
        |      }
        |    }
        |  }
        |}""".stripMargin
    val extraction = variantExtractionSchema("v", variantField("0", LongType, "$.a"))
    val pf = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema), variantExtractionSchema = Some(extraction))
    val filter = pf.createFilter(sources.In("v.`0`", Array[Any](1L, 2L, 3L)))
    assert(filter.isDefined, "Expected In on shredded column to push down")
    val s = filter.get.toString
    assert(s.contains("v.typed_value.a.typed_value"), s"Expected leaf column in $s")
    assert(s.contains("v.typed_value.a.value") && s.contains("v.value"),
      s"Expected residual guards in $s")
  }

  test("shredded variant filter: multi-level path resolves with a residual per level") {
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group a {
        |        optional binary value;
        |        optional group typed_value {
        |          optional group b {
        |            optional binary value;
        |            optional int64 typed_value;
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
    val extraction = variantExtractionSchema("v", variantField("0", LongType, "$.a.b"))
    val pf = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema), variantExtractionSchema = Some(extraction))
    val filter = pf.createFilter(sources.GreaterThan("v.`0`", 5L))
    assert(filter.isDefined, "Expected multi-level shredded predicate to be created")
    val s = filter.get.toString
    assert(s.contains("v.typed_value.a.typed_value.b.typed_value"),
      s"Expected multi-level leaf column in $s")
    // Three residual guards: L0, L1 (a), and leaf-level sibling (b).
    assert(s.contains("v.value"), s"Expected L0 residual guard in $s")
    assert(s.contains("v.typed_value.a.value"), s"Expected L1 residual guard in $s")
    assert(s.contains("v.typed_value.a.typed_value.b.value"),
      s"Expected leaf-level residual guard in $s")
  }

  test("shredded variant filter: array-index path is rejected") {
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group a {
        |        optional binary value;
        |        optional int64 typed_value;
        |      }
        |    }
        |  }
        |}""".stripMargin
    val extraction = variantExtractionSchema("v", variantField("0", LongType, "$.a[0]"))
    val pf = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema), variantExtractionSchema = Some(extraction))
    assert(pf.createFilter(sources.GreaterThan("v.`0`", 999L)).isEmpty,
      "Array-index paths must not resolve to a shredded leaf")
  }

  test("shredded variant filter: synthetic fields (placeholder / companion) resolve to None") {
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group a {
        |        optional binary value;
        |        optional int64 typed_value;
        |      }
        |    }
        |  }
        |}""".stripMargin
    val placeholder = variantField("0", BooleanType, "$.__placeholder_field__")
    val pfPlaceholder = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema),
      variantExtractionSchema = Some(variantExtractionSchema("v", placeholder)))
    assert(pfPlaceholder.createFilter(sources.EqualTo("v.`0`", true)).isEmpty,
      "Placeholder field must not resolve to a shredded leaf")

    // Full-variant passthrough path "$" yields no keys -> None.
    val passthrough = variantField("0", LongType, "$")
    val pfPassthrough = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema),
      variantExtractionSchema = Some(variantExtractionSchema("v", passthrough)))
    assert(pfPassthrough.createFilter(sources.GreaterThan("v.`0`", 1L)).isEmpty,
      "Full-variant passthrough must not resolve to a shredded leaf")
  }

  test("shredded variant filter: absent shredded field resolves to None") {
    // The physical schema does not shred `a` (no typed_value.a subtree); the value lives entirely
    // in the opaque residual. Nothing should be pushed.
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group c {
        |        optional binary value;
        |        optional int64 typed_value;
        |      }
        |    }
        |  }
        |}""".stripMargin
    val extraction = variantExtractionSchema("v", variantField("0", LongType, "$.a"))
    val pf = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema), variantExtractionSchema = Some(extraction))
    assert(pf.createFilter(sources.GreaterThan("v.`0`", 999L)).isEmpty,
      "A path not shredded in this file must not be pushed")
  }

  test("shredded variant filter: case-insensitive column name resolves; keys stay exact-case") {
    // The top-level variant column name is a Spark identifier, matched case-insensitively.
    // The object key is variant data, matched exact-case, so the physical key must equal the
    // requested path's key exactly.
    val parquetSchema =
      """message spark_schema {
        |  optional group V {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group a {
        |        optional binary value;
        |        optional int64 typed_value;
        |      }
        |    }
        |  }
        |}""".stripMargin
    // Logical column name `v` differs in case from physical `V`; key `a` matches exactly.
    val extraction = variantExtractionSchema("v", variantField("0", LongType, "$.a"))
    val pf = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema),
      caseSensitive = Some(false), variantExtractionSchema = Some(extraction))
    val filter = pf.createFilter(sources.GreaterThan("v.`0`", 999L))
    assert(filter.isDefined, "Case-insensitive column matching should resolve the shredded leaf")
    assert(filter.get.toString.toLowerCase(java.util.Locale.ROOT).contains("typed_value"),
      s"Expected a typed_value leaf predicate, got ${filter.get}")
  }

  test("shredded variant filter: object key is matched case-sensitively even when case-" +
      "insensitive analysis") {
    // Physical schema shreds a key `A` (uppercase). A request for `$.a` (lowercase) must NOT bind
    // to `A`, because variant keys are data resolved exact-case by the reader. Binding to `A`
    // would be unsound.
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group A {
        |        optional binary value;
        |        optional int64 typed_value;
        |      }
        |    }
        |  }
        |}""".stripMargin
    val extraction = variantExtractionSchema("v", variantField("0", LongType, "$.a"))
    val pf = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema),
      caseSensitive = Some(false), variantExtractionSchema = Some(extraction))
    assert(pf.createFilter(sources.GreaterThan("v.`0`", 999L)).isEmpty,
      "Key `$.a` must not case-insensitively bind to the physical `A` subtree")
  }

  test("shredded variant filter: negated predicate is not pushed") {
    // not(or(leaf, and(anyResidualNotNull, isNull(leaf)))) is rewritten by parquet-mr into
    // and(not(leaf), or(and(eq(residual, null)...), notEq(leaf, null))), which is droppable once
    // some residual has no nulls AND the leaf is entirely NULL -- an all-fallback row group. So a
    // negated shredded predicate must not be pushed.
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group a {
        |        optional binary value;
        |        optional int64 typed_value;
        |      }
        |    }
        |  }
        |}""".stripMargin
    val extraction = variantExtractionSchema("v", variantField("0", LongType, "$.a"))
    val pf = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema), variantExtractionSchema = Some(extraction))
    // != arrives as Not(EqualTo(...)); NOT IN as Not(In(...)); Not(GreaterThan(...)) likewise.
    assert(pf.createFilter(sources.Not(sources.EqualTo("v.`0`", 700L))).isEmpty,
      "Negated EqualTo on a shredded path must not be pushed")
    assert(pf.createFilter(sources.Not(sources.In("v.`0`", Array[Any](1L, 2L)))).isEmpty,
      "Negated In on a shredded path must not be pushed")
    assert(pf.createFilter(sources.Not(sources.GreaterThan("v.`0`", 700L))).isEmpty,
      "Negated GreaterThan on a shredded path must not be pushed")
    // Still pushed inside an AND alongside a negated shredded predicate? The AND can push the
    // non-negated side, but the negated shredded conjunct itself must be dropped.
    val andFilter = pf.createFilter(
      sources.And(sources.GreaterThan("v.`0`", 700L), sources.Not(sources.EqualTo("v.`0`", 900L))))
    assert(andFilter.isDefined, "AND should still push its non-negated shredded conjunct")
    assert(!andFilter.get.toString.contains("not("),
      s"AND must not contain a negated shredded predicate, got ${andFilter.get}")
  }

  test("shredded variant filter: extraction type narrower than the leaf is not pushed") {
    // Physical leaf is a plain int (INT32). A smallint extraction must NOT be pushed: the leaf
    // min/max is over int values, so a row group holding only out-of-int16-range values would be
    // wrongly skipped, turning an eager INVALID_VARIANT_CAST into an empty result.
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group a {
        |        optional binary value;
        |        optional int32 typed_value (INTEGER(32,true));
        |      }
        |    }
        |  }
        |}""".stripMargin
    val narrower = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema),
      variantExtractionSchema = Some(variantExtractionSchema("v", variantField("0", ShortType,
        "$.a"))))
    assert(narrower.createFilter(sources.GreaterThan("v.`0`", 5.toShort)).isEmpty,
      "A smallint extraction against an int leaf must not be pushed")
    // The exact type (int extraction against int leaf) is pushed.
    val exact = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema),
      variantExtractionSchema = Some(variantExtractionSchema("v", variantField("0", IntegerType,
        "$.a"))))
    assert(exact.createFilter(sources.GreaterThan("v.`0`", 5)).isDefined,
      "An int extraction against an int leaf should be pushed")
  }

  test("shredded variant filter: extraction type wider than the leaf is pushed (safe widening)") {
    // Physical leaf is a plain int (INT32); a bigint extraction is sound to push because every int
    // value casts to bigint losslessly and ordering is preserved.
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group a {
        |        optional binary value;
        |        optional int32 typed_value (INTEGER(32,true));
        |      }
        |    }
        |  }
        |}""".stripMargin
    val pf = createParquetFilters(
      MessageTypeParser.parseMessageType(parquetSchema),
      variantExtractionSchema = Some(variantExtractionSchema("v", variantField("0", LongType,
        "$.a"))))
    // A long literal within int range widens to the int leaf and is pushed.
    val filter = pf.createFilter(sources.GreaterThan("v.`0`", 5L))
    assert(filter.isDefined, "A bigint extraction over an int leaf should push (safe widening)")
    assert(filter.get.toString.contains("v.typed_value.a.typed_value"),
      s"Expected the int leaf column in ${filter.get}")
    // A long literal outside int range is still rejected by valueMatchesParquetType.
    assert(pf.createFilter(sources.GreaterThan("v.`0`", Int.MaxValue.toLong + 1L)).isEmpty,
      "An out-of-int-range literal must not be pushed against an int leaf")
  }

  test("shredded variant filter: large In above threshold still pushes") {
    val parquetSchema =
      """message spark_schema {
        |  optional group v {
        |    optional binary value;
        |    optional group typed_value {
        |      optional group a {
        |        optional binary value;
        |        optional int64 typed_value;
        |      }
        |    }
        |  }
        |}""".stripMargin
    val extraction = variantExtractionSchema("v", variantField("0", LongType, "$.a"))
    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> "2") {
      val pf = createParquetFilters(
        MessageTypeParser.parseMessageType(parquetSchema),
        variantExtractionSchema = Some(extraction))
      // 3 values > threshold 2: the regular path uses FilterApi.in; the shredded path must too,
      // OR-ed with the residual guards, rather than returning None.
      val filter = pf.createFilter(sources.In("v.`0`", Array[Any](1L, 2L, 3L)))
      assert(filter.isDefined, "A large In on a shredded path should still push down")
      val s = filter.get.toString
      assert(s.contains("v.typed_value.a.typed_value"), s"Expected leaf column in $s")
      assert(s.contains("v.typed_value.a.value") && s.contains("v.value"),
        s"Expected residual guards in $s")
    }
  }

  test("SPARK-53368: filter pushdown - TIME(MICROS, isAdjustedToUTC=true)") {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional int64 t(TIME(MICROS,true));
        |}""".stripMargin)

    def secs(s: Int): LocalTime = LocalTime.ofSecondOfDay(s)
    def secsLit(s: Int): Literal = Literal(secs(s))

    withTempDir { dir =>
      val tablePath = new Path(dir.getCanonicalPath, "part-0.parquet")
      val hadoopConf = spark.sessionState.newHadoopConf()
      val writer = ExampleParquetWriter.builder(tablePath)
        .withWriterVersion(PARQUET_1_0)
        .withType(schema)
        .withConf(hadoopConf)
        .build()
      (1 to 4).foreach { i =>
        val record = new SimpleGroup(schema)
        record.add(0, secs(i).toNanoOfDay / 1000L)
        writer.write(record)
      }
      writer.close()

      withSQLConf(SQLConf.PARQUET_TIME_TYPE_ALLOW_IS_ADJUSTED_TO_UTC_READ.key -> "true") {
        implicit val df: DataFrame = spark.read.parquet(dir.getCanonicalPath)

        val tAttr = df("t").expr
        assert(df("t").expr.dataType === TimeType())

        checkFilterPredicate(tAttr.isNull, classOf[Eq[_]], Seq.empty[Row])
        checkFilterPredicate(tAttr.isNotNull, classOf[NotEq[_]],
          (1 to 4).map(i => Row(secs(i))))

        checkFilterPredicate(tAttr === secsLit(1), classOf[Eq[_]], secs(1))
        checkFilterPredicate(tAttr =!= secsLit(1), classOf[NotEq[_]],
          (2 to 4).map(i => Row(secs(i))))

        checkFilterPredicate(tAttr < secsLit(2), classOf[Lt[_]], secs(1))
        checkFilterPredicate(tAttr > secsLit(3), classOf[Gt[_]], secs(4))
        checkFilterPredicate(tAttr <= secsLit(1), classOf[LtEq[_]], secs(1))
        checkFilterPredicate(tAttr >= secsLit(4), classOf[GtEq[_]], secs(4))

        withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD.key -> "3") {
          checkFilterPredicate(
            In(tAttr, Array(2, 3, 4, 5).map(secsLit).toImmutableArraySeq),
            classOf[FilterIn[_]],
            Seq(Row(secs(2)), Row(secs(3)), Row(secs(4))))
        }
      }
    }
  }

  test("SPARK-53368: TIME(MICROS) filter pushdown ignores sub-microsecond literals") {
    // TimeType is held internally as nanos-of-day, so a filter literal can carry a sub-microsecond
    // component that a TIME(MICROS) column cannot represent. Truncating such a literal to micros
    // would push a bound that skips matching rows (e.g. `t < 12:00:00.000000001` truncates to
    // `t < 12:00:00`, wrongly pruning a row at exactly 12:00:00; `!=` has the symmetric
    // false-negative). These literals must not be pushed down; a full scan is always correct. A
    // micros-exact literal (no sub-micro component) still pushes down. Both the isAdjustedToUTC
    // false (framework) and true (SPARK-53368) TIME(MICROS) encodings are covered.
    val subMicro = LocalTime.NOON.plusNanos(1)       // 12:00:00.000000001, not micros-representable
    val microsExact = LocalTime.NOON.plusNanos(1000) // 12:00:00.000001, micros-representable

    def check(schema: MessageType): Unit = {
      val readSchema = new StructType().add("t", TimeType(TimeType.MICROS_PRECISION))
      val filters = createParquetFilters(schema, readSchema = Some(readSchema))
      Seq(
        sources.LessThan("t", subMicro),
        sources.LessThanOrEqual("t", subMicro),
        sources.GreaterThan("t", subMicro),
        sources.GreaterThanOrEqual("t", subMicro),
        sources.EqualTo("t", subMicro),
        sources.EqualNullSafe("t", subMicro),
        sources.Not(sources.EqualTo("t", subMicro)),
        sources.In("t", Array[Any](subMicro)),
        // A single sub-microsecond element disqualifies the whole In list.
        sources.In("t", Array[Any](microsExact, subMicro))
      ).foreach { filter =>
        assert(filters.createFilter(filter).isEmpty,
          s"$filter shouldn't be pushed down for schema $schema.")
      }
      // A micros-exact literal still pushes down.
      assert(filters.createFilter(sources.LessThan("t", microsExact)).isDefined)
      assert(filters.createFilter(sources.EqualTo("t", microsExact)).isDefined)
      assert(filters.createFilter(sources.Not(sources.EqualTo("t", microsExact))).isDefined)
      assert(filters.createFilter(sources.In("t", Array[Any](microsExact))).isDefined)
    }

    // isAdjustedToUTC = false: the SparkToParquetSchemaConverter maps TimeType(<= 6) to
    // TIME(MICROS, false), routed through TimeTypeParquetOps.filterOps.
    check(new SparkToParquetSchemaConverter(conf)
      .convert(new StructType().add("t", TimeType(TimeType.MICROS_PRECISION))))
    // isAdjustedToUTC = true (SPARK-53368): routed through
    // TimeTypeParquetOps.filterOpsAdjustedToUtc via the same framework dispatch.
    check(MessageTypeParser.parseMessageType(
      """message root {
        |  optional int64 t(TIME(MICROS,true));
        |}""".stripMargin))
  }

  test("SPARK-60355: filter pushdown - time compared with a time of a larger precision") {
    // Comparing a TIME(6) column with a TIME(9) literal casts the column to TIME(9).
    // UnwrapCastInBinaryComparison moves the cast to the literal side, so the comparison is pushed
    // down. A literal with sub-microsecond digits is truncated to TIME(6) and the comparison is
    // adjusted, e.g. `t < 12:00:00.100000001` is pushed as `t <= 12:00:00.1`.
    def time(s: String): LocalTime = LocalTime.parse(s)
    def time9(s: String): Literal = Literal(time(s).toNanoOfDay, TimeType(9))
    val data = Seq("12:00:00.099999", "12:00:00.1", "12:00:00.100001").map(s => Tuple1(time(s)))
    withNestedParquetDataFrame(data) { case (inputDF, colName, resultFun) =>
      implicit val df: DataFrame = inputDF

      val tAttr = df(colName).expr
      assert(df(colName).expr.dataType === TimeType())

      checkFilterPredicate(tAttr === time9("12:00:00.1"), classOf[Eq[_]],
        resultFun(time("12:00:00.1")))
      checkFilterPredicate(tAttr <=> time9("12:00:00.1"), classOf[Eq[_]],
        resultFun(time("12:00:00.1")))
      checkFilterPredicate(time9("12:00:00.1") < tAttr, classOf[Gt[_]],
        resultFun(time("12:00:00.100001")))
      checkFilterPredicate(tAttr > time9("12:00:00.100000001"), classOf[Gt[_]],
        resultFun(time("12:00:00.100001")))
      checkFilterPredicate(tAttr < time9("12:00:00.100000001"), classOf[LtEq[_]],
        Seq("12:00:00.099999", "12:00:00.1").map(s => Row(resultFun(time(s)))))
      checkFilterPredicate(
        In(tAttr, Seq("12:00:00.1", "12:00:00.100000001", "12:00:00.100001").map(time9)),
        classOf[Operators.Or],
        Seq("12:00:00.1", "12:00:00.100001").map(s => Row(resultFun(time(s)))))
    }
  }
}

@ExtendedSQLTest
class ParquetV1FilterSuite extends ParquetFilterSuite {
  import testImplicits.ColumnConstructorExt

  override protected def sparkConf: SparkConf =
    super
      .sparkConf
      .set(SQLConf.USE_V1_SOURCE_LIST, "parquet")

  override def checkFilterPredicate(
      df: DataFrame,
      predicate: Predicate,
      filterClass: Class[_ <: FilterPredicate],
      checker: (DataFrame, Seq[Row]) => Unit,
      expected: Seq[Row]): Unit = {
    val output = predicate.collect { case a: Attribute => a }.distinct

    Seq(("parquet", true), ("", false)).foreach { case (pushdownDsList, nestedPredicatePushdown) =>
      withSQLConf(
        SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.PARQUET_FILTER_PUSHDOWN_DATE_ENABLED.key -> "true",
        SQLConf.PARQUET_FILTER_PUSHDOWN_TIMESTAMP_ENABLED.key -> "true",
        SQLConf.PARQUET_FILTER_PUSHDOWN_DECIMAL_ENABLED.key -> "true",
        SQLConf.PARQUET_FILTER_PUSHDOWN_STRING_STARTSWITH_ENABLED.key -> "true",
        // Disable adding filters from constraints because it adds, for instance,
        // is-not-null to pushed filters, which makes it hard to test if the pushed
        // filter is expected or not (this had to be fixed with SPARK-13495).
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> InferFiltersFromConstraints.ruleName,
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
        SQLConf.NESTED_PREDICATE_PUSHDOWN_FILE_SOURCE_LIST.key -> pushdownDsList) {
        val query = df
          .select(output.map(e => Column(e)): _*)
          .where(Column(predicate))

        val nestedOrAttributes = predicate.collectFirst {
          case g: GetStructField => g
          case a: Attribute => a
        }
        assert(nestedOrAttributes.isDefined, "No GetStructField nor Attribute is detected.")

        val parsed = parseColumnPath(
          PushableColumnAndNestedColumn.unapply(nestedOrAttributes.get).get)

        val containsNestedColumnOrDot = parsed.length > 1 || parsed(0).contains(".")

        var maybeRelation: Option[HadoopFsRelation] = None
        val maybeAnalyzedPredicate = query.queryExecution.optimizedPlan.collect {
          case PhysicalOperation(_, filters,
            LogicalRelationWithTable(relation: HadoopFsRelation, _)) =>
            maybeRelation = Some(relation)
            filters
        }.flatten.reduceLeftOption(_ && _)
        assert(maybeAnalyzedPredicate.isDefined, "No filter is analyzed from the given query")

        val (_, selectedFilters, _) =
          DataSourceStrategy.selectFilters(maybeRelation.get, maybeAnalyzedPredicate.toSeq)
        // If predicates contains nested column or dot, we push down the predicates only if
        // "parquet" is in `NESTED_PREDICATE_PUSHDOWN_V1_SOURCE_LIST`.
        if (nestedPredicatePushdown || !containsNestedColumnOrDot) {
          assert(selectedFilters.nonEmpty, "No filter is pushed down")
          val schema = new SparkToParquetSchemaConverter(conf).convert(df.schema)
          val parquetFilters = createParquetFilters(schema, readSchema = Some(df.schema))
          // In this test suite, all the simple predicates are convertible here.
          assert(parquetFilters.convertibleFilters(selectedFilters) === selectedFilters)
          val pushedParquetFilters = selectedFilters.map { pred =>
            val maybeFilter = parquetFilters.createFilter(pred)
            assert(maybeFilter.isDefined, s"Couldn't generate filter predicate for $pred")
            maybeFilter.get
          }
          // Doesn't bother checking type parameters here (e.g. `Eq[Integer]`)
          assert(pushedParquetFilters.exists(_.getClass === filterClass),
            s"${pushedParquetFilters.map(_.getClass).toList} did not contain ${filterClass}.")

          checker(stripSparkFilter(query), expected)
        } else {
          assert(selectedFilters.isEmpty, "There is filter pushed down")
        }
      }
    }
  }
}

@DataSourceV2Test
class ParquetV2FilterSuite extends ParquetFilterSuite {
  import testImplicits.ColumnConstructorExt

  // TODO: enable Parquet V2 write path after file source V2 writers are workable.
  override protected def sparkConf: SparkConf =
    super
      .sparkConf
      .set(SQLConf.USE_V1_SOURCE_LIST, "")

  override def checkFilterPredicate(
      df: DataFrame,
      predicate: Predicate,
      filterClass: Class[_ <: FilterPredicate],
      checker: (DataFrame, Seq[Row]) => Unit,
      expected: Seq[Row]): Unit = {
    val output = predicate.collect { case a: Attribute => a }.distinct

    withSQLConf(
      SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true",
      SQLConf.PARQUET_FILTER_PUSHDOWN_DATE_ENABLED.key -> "true",
      SQLConf.PARQUET_FILTER_PUSHDOWN_TIMESTAMP_ENABLED.key -> "true",
      SQLConf.PARQUET_FILTER_PUSHDOWN_DECIMAL_ENABLED.key -> "true",
      SQLConf.PARQUET_FILTER_PUSHDOWN_STRING_STARTSWITH_ENABLED.key -> "true",
      // Disable adding filters from constraints because it adds, for instance,
      // is-not-null to pushed filters, which makes it hard to test if the pushed
      // filter is expected or not (this had to be fixed with SPARK-13495).
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> InferFiltersFromConstraints.ruleName,
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
      val query = df
        .select(output.map(e => Column(e)): _*)
        .where(Column(predicate))

      query.queryExecution.optimizedPlan.collectFirst {
        case PhysicalOperation(_, filters,
            ExtractV2Scan(scan: ParquetScan)) =>
          assert(filters.nonEmpty, "No filter is analyzed from the given query")
          val sourceFilters = filters.flatMap(DataSourceStrategy.translateFilter(_, true)).toArray
          val pushedFilters = scan.pushedFilters
          assert(pushedFilters.nonEmpty, "No filter is pushed down")
          val schema = new SparkToParquetSchemaConverter(conf).convert(df.schema)
          val parquetFilters = createParquetFilters(schema, readSchema = Some(df.schema))
          // In this test suite, all the simple predicates are convertible here.
          assert(
            parquetFilters.convertibleFilters(sourceFilters.toImmutableArraySeq) === pushedFilters)
          val pushedParquetFilters = pushedFilters.map { pred =>
            val maybeFilter = parquetFilters.createFilter(pred)
            assert(maybeFilter.isDefined, s"Couldn't generate filter predicate for $pred")
            maybeFilter.get
          }
          // Doesn't bother checking type parameters here (e.g. `Eq[Integer]`)
          assert(pushedParquetFilters.exists(_.getClass === filterClass),
            s"${pushedParquetFilters.map(_.getClass).toList} did not contain ${filterClass}.")

          checker(stripSparkFilter(query), expected)

        case _ => assert(false, "Can not match ParquetTable in the query.")
      }
    }
  }

  test("SPARK-36889: Respect disabling of filters pushdown for DSv2 by explain") {
    import testImplicits._
    withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false") {
      withTempPath { path =>
        Seq(1, 2).toDF("c0").write.parquet(path.getAbsolutePath)
        val readback = spark.read.parquet(path.getAbsolutePath).where("c0 == 1")
        val explain = readback.queryExecution.explainString(ExplainMode.fromString("extended"))
        assert(explain.contains("PushedFilters: []"))
      }
    }
  }
}

class NumRowGroupsAcc extends AccumulatorV2[Integer, Integer] {
  private var _sum = 0

  override def isZero: Boolean = _sum == 0

  override def copy(): AccumulatorV2[Integer, Integer] = {
    val acc = new NumRowGroupsAcc()
    acc._sum = _sum
    acc
  }

  override def reset(): Unit = _sum = 0

  override def add(v: Integer): Unit = _sum += v

  override def merge(other: AccumulatorV2[Integer, Integer]): Unit = other match {
    case a: NumRowGroupsAcc => _sum += a._sum
    case _ => throw new UnsupportedOperationException(
      s"Cannot merge ${this.getClass.getName} with ${other.getClass.getName}")
  }

  override def value: Integer = _sum
}
