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

package org.apache.spark.sql.hive.execution

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInput, DataOutput, File}
import java.io.{ObjectInputStream, ObjectOutputStream, PrintWriter}
import java.sql.{Date, Timestamp}
import java.util.{ArrayList, Arrays, Properties}

import scala.jdk.CollectionConverters._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hive.common.`type`.HiveChar
import org.apache.hadoop.hive.ql.exec.UDF
import org.apache.hadoop.hive.ql.metadata.HiveException
import org.apache.hadoop.hive.ql.udf.{UDAFPercentile, UDFType}
import org.apache.hadoop.hive.ql.udf.generic._
import org.apache.hadoop.hive.ql.udf.generic.GenericUDF.DeferredObject
import org.apache.hadoop.hive.serde2.{AbstractSerDe, SerDeStats}
import org.apache.hadoop.hive.serde2.objectinspector.{ObjectInspector, ObjectInspectorFactory}
import org.apache.hadoop.hive.serde2.objectinspector.primitive.{
  HiveCharObjectInspector,
  PrimitiveObjectInspectorFactory}
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory
import org.apache.hadoop.io.{LongWritable, Writable}

import org.apache.spark.{SparkException, SparkFiles, SparkRuntimeException, TestUtils}
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{ApplyFunctionExpression, AttributeReference, BindReferences, CodegenObjectFactoryMode, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Project}
import org.apache.spark.sql.catalyst.util.{DateTimeUtils, GenericArrayData, RandomUUIDGenerator}
import org.apache.spark.sql.connector.catalog.functions.{ScalarFunction, SimpleFunction}
import org.apache.spark.sql.execution.{GenerateExec, GlobalLimitExec, ProjectExec, SortExec, WholeStageCodegenExec}
import org.apache.spark.sql.functions.{call_function, max}
import org.apache.spark.sql.hive.{HiveGenericUDF, HiveGenericUDTF}
import org.apache.spark.sql.hive.HiveShim.HiveFunctionWrapper
import org.apache.spark.sql.hive.test.{TestHiveSingleton, TestUDTFJar}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.tags.SlowHiveTest
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

case class Fields(f1: Int, f2: Int, f3: Int, f4: Int, f5: Int)

// Case classes for the custom UDF's.
case class IntegerCaseClass(i: Int)
case class ListListIntCaseClass(lli: Seq[(Int, Int, Int)])
case class StringCaseClass(s: String)
case class ListStringCaseClass(l: Seq[String])

/**
 * A test suite for Hive custom UDFs.
 */
@SlowHiveTest
class HiveUDFSuite extends QueryTest with TestHiveSingleton {
  import spark.implicits._

  import spark.udf

  for (seed <- Seq(0L, 42L, Long.MinValue); codegen <- Seq(true, false)) {
    test(s"SPARK-60634: Hive UDTFs initialize UUID arguments ($seed, $codegen)") {
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        withUserDefinedFunction("hive_uuid_explode" -> true) {
          sql(s"CREATE TEMPORARY FUNCTION hive_uuid_explode AS " +
            s"'${classOf[GenericUDTFExplode].getName}'")
          val expected = (0 until 2).flatMap { partition =>
            val generator = RandomUUIDGenerator(seed + partition)
            (0 until 3).flatMap { offset =>
              val id = partition * 3L + offset
              Seq(Row(id, generator.getNextUUID().toString), Row(id, null), Row(id, id.toString))
            }
          }
          val argument = s"array(uuid($seed), CAST(NULL AS STRING), CAST(id AS STRING))"
          checkAnswer(sql(s"SELECT id, hive_uuid_explode($argument) AS value " +
            "FROM range(0, 6, 1, 2)"), expected)
          checkAnswer(sql(s"SELECT id, value FROM range(0, 6, 1, 2) " +
            s"LATERAL VIEW hive_uuid_explode($argument) v AS value"), expected)
        }
      }
    }
  }

  test("SPARK-62157: LATERAL VIEW over a persistent UDTF named object") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second") {
      withUserDefinedFunction("default.object" -> false) {
        sql(s"CREATE FUNCTION default.object AS '${classOf[GenericUDTFExplode].getName}'")
        checkAnswer(
          sql("SELECT x FROM VALUES (array(1, 2)) AS t(a) LATERAL VIEW object(a) v AS x"),
          Seq(Row(1), Row(2)))
      }
    }
  }

  test("spark sql udf test that returns a struct") {
    udf.register("getStruct", (_: Int) => Fields(1, 2, 3, 4, 5))
    assert(sql(
      """
        |SELECT getStruct(1).f1,
        |       getStruct(1).f2,
        |       getStruct(1).f3,
        |       getStruct(1).f4,
        |       getStruct(1).f5 FROM src LIMIT 1
      """.stripMargin).head() === Row(1, 2, 3, 4, 5))
  }

  test("SPARK-4785 When called with arguments referring column fields, PMOD throws NPE") {
    checkAnswer(
      sql("SELECT PMOD(CAST(key as INT), 10) FROM src LIMIT 1"),
      Row(8)
    )
  }

  test("hive struct udf") {
    withTable("hiveUDFTestTable") {
      sql(
          """
          |CREATE TABLE hiveUDFTestTable (
          |   pair STRUCT<id: INT, value: INT>
          |)
          |PARTITIONED BY (partition STRING)
          |ROW FORMAT SERDE '%s'
          |STORED AS SEQUENCEFILE
        """.
            stripMargin.format(classOf[PairSerDe].getName))

      val location = getWorkspaceFilePath(
        "hive", "src", "test", "resources", "data", "files", "testUDF").toUri.toURL.getFile
      sql(s"""
        ALTER TABLE hiveUDFTestTable
        ADD IF NOT EXISTS PARTITION(partition='testUDF')
        LOCATION '$location'""")

      sql(s"CREATE TEMPORARY FUNCTION testUDF AS '${classOf[PairUDF].getName}'")
      sql("SELECT testUDF(pair) FROM hiveUDFTestTable")
      sql("DROP TEMPORARY FUNCTION IF EXISTS testUDF")
    }
  }

  test("Max/Min on named_struct") {
    checkAnswer(sql(
      """
        |SELECT max(named_struct(
        |           "key", key,
        |           "value", value)).value FROM src
      """.stripMargin), Seq(Row("val_498")))
    checkAnswer(sql(
      """
        |SELECT min(named_struct(
        |           "key", key,
        |           "value", value)).value FROM src
      """.stripMargin), Seq(Row("val_0")))

    // nested struct cases
    checkAnswer(sql(
      """
        |SELECT max(named_struct(
        |           "key", named_struct(
                            "key", key,
                            "value", value),
        |           "value", value)).value FROM src
      """.stripMargin), Seq(Row("val_498")))
    checkAnswer(sql(
      """
        |SELECT min(named_struct(
        |           "key", named_struct(
                           "key", key,
                           "value", value),
        |           "value", value)).value FROM src
      """.stripMargin), Seq(Row("val_0")))
  }

  test("SPARK-6409 UDAF Average test") {
    sql(s"CREATE TEMPORARY FUNCTION test_avg AS '${classOf[GenericUDAFAverage].getName}'")
    checkAnswer(
      sql("SELECT test_avg(1), test_avg(substr(value,5)) FROM src"),
      Seq(Row(1.0, 260.182)))
    sql("DROP TEMPORARY FUNCTION IF EXISTS test_avg")
    hiveContext.reset()
  }

  test("SPARK-2693 udaf aggregates test") {
    checkAnswer(sql("SELECT percentile(key, 1) FROM src LIMIT 1"),
      sql("SELECT max(key) FROM src").collect().toSeq)

    checkAnswer(sql("SELECT percentile(key, array(1, 1)) FROM src LIMIT 1"),
      sql("SELECT array(max(key), max(key)) FROM src").collect().toSeq)
  }

  test("Generic UDAF aggregates") {

    checkAnswer(sql(
     """
       |SELECT percentile_approx(2, 0.99999),
       |       sum(distinct 1),
       |       count(distinct 1,2,3,4) FROM src LIMIT 1
     """.stripMargin), sql("SELECT 2, 1, 1 FROM src LIMIT 1").collect().toSeq)

    checkAnswer(sql(
      """
        |SELECT ceiling(percentile_approx(distinct key, 0.99999)),
        |       count(distinct key),
        |       sum(distinct key),
        |       count(distinct 1),
        |       sum(distinct 1),
        |       sum(1) FROM src LIMIT 1
      """.stripMargin),
      sql(
        """
          |SELECT max(key),
          |       count(distinct key),
          |       sum(distinct key),
          |       1, 1, sum(1) FROM src LIMIT 1
        """.stripMargin).collect().toSeq)

    checkAnswer(sql(
      """
        |SELECT ceiling(percentile_approx(distinct key, 0.9 + 0.09999)),
        |       count(distinct key), sum(distinct key),
        |       count(distinct 1), sum(distinct 1),
        |       sum(1) FROM src LIMIT 1
      """.stripMargin),
      sql("SELECT max(key), count(distinct key), sum(distinct key), 1, 1, sum(1) FROM src LIMIT 1")
        .collect().toSeq)

    checkAnswer(sql("SELECT ceiling(percentile_approx(key, 0.99999D)) FROM src LIMIT 1"),
      sql("SELECT max(key) FROM src LIMIT 1").collect().toSeq)

    checkAnswer(sql("SELECT percentile_approx(100.0D, array(0.9D, 0.9D)) FROM src LIMIT 1"),
      sql("SELECT array(100, 100) FROM src LIMIT 1").collect().toSeq)
  }

  test("UDFIntegerToString") {
    val testData = spark.sparkContext.parallelize(
      IntegerCaseClass(1) :: IntegerCaseClass(2) :: Nil).toDF()
    testData.createOrReplaceTempView("integerTable")

    val udfName = classOf[UDFIntegerToString].getName
    sql(s"CREATE TEMPORARY FUNCTION testUDFIntegerToString AS '$udfName'")
    checkAnswer(
      sql("SELECT testUDFIntegerToString(i) FROM integerTable"),
      Seq(Row("1"), Row("2")))
    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFIntegerToString")

    hiveContext.reset()
  }

  test("UDFToListString") {
    val testData = spark.sparkContext.parallelize(StringCaseClass("") :: Nil).toDF()
    testData.createOrReplaceTempView("inputTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFToListString AS '${classOf[UDFToListString].getName}'")
    checkAnswer(
      sql("SELECT testUDFToListString(s) FROM inputTable"),
      Seq(Row(Seq("data1", "data2", "data3"))))

    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFToListString")
    hiveContext.reset()
  }

  test("UDFToListInt") {
    val testData = spark.sparkContext.parallelize(StringCaseClass("") :: Nil).toDF()
    testData.createOrReplaceTempView("inputTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFToListInt AS '${classOf[UDFToListInt].getName}'")
    checkAnswer(
      sql("SELECT testUDFToListInt(s) FROM inputTable"),
      Seq(Row(Seq(1, 2, 3))))

    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFToListInt")
    hiveContext.reset()
  }

  test("UDFToStringIntMap") {
    val testData = spark.sparkContext.parallelize(StringCaseClass("") :: Nil).toDF()
    testData.createOrReplaceTempView("inputTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFToStringIntMap " +
      s"AS '${classOf[UDFToStringIntMap].getName}'")
    checkAnswer(
      sql("SELECT testUDFToStringIntMap(s) FROM inputTable"),
      Seq(Row(Map("key1" -> 1, "key2" -> 2, "key3" -> 3))))

    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFToStringIntMap")
    hiveContext.reset()
  }

  test("UDFToIntIntMap") {
    val testData = spark.sparkContext.parallelize(StringCaseClass("") :: Nil).toDF()
    testData.createOrReplaceTempView("inputTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFToIntIntMap " +
      s"AS '${classOf[UDFToIntIntMap].getName}'")
    checkAnswer(
      sql("SELECT testUDFToIntIntMap(s) FROM inputTable"),
      Seq(Row(Map(1 -> 1, 2 -> 1, 3 -> 1))))

    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFToIntIntMap")
    hiveContext.reset()
  }

  test("UDFToListMapStringListInt") {
    val testData = spark.sparkContext.parallelize(StringCaseClass("") :: Nil).toDF()
    testData.createOrReplaceTempView("inputTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFToListMapStringListInt " +
      s"AS '${classOf[UDFToListMapStringListInt].getName}'")
    checkAnswer(
      sql("SELECT testUDFToListMapStringListInt(s) FROM inputTable"),
      Seq(Row(Seq(Map("a" -> Seq(1, 2), "b" -> Seq(3, 4))))))

    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFToListMapStringListInt")
    hiveContext.reset()
  }

  test("UDFRawList") {
    val testData = spark.sparkContext.parallelize(StringCaseClass("") :: Nil).toDF()
    testData.createOrReplaceTempView("inputTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFRawList " +
      s"AS '${classOf[UDFRawList].getName}'")
    val err = intercept[AnalysisException](sql("SELECT testUDFRawList(s) FROM inputTable"))
    checkError(
      exception = err.getCause.asInstanceOf[AnalysisException],
      condition = "UNSUPPORTED_HIVE_FUNCTION_TYPE.RAW_LIST",
      parameters = Map.empty)

    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFRawList")
    hiveContext.reset()
  }

  test("UDFRawMap") {
    val testData = spark.sparkContext.parallelize(StringCaseClass("") :: Nil).toDF()
    testData.createOrReplaceTempView("inputTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFRawMap " +
      s"AS '${classOf[UDFRawMap].getName}'")
    val err = intercept[AnalysisException](sql("SELECT testUDFRawMap(s) FROM inputTable"))
    checkError(
      exception = err.getCause.asInstanceOf[AnalysisException],
      condition = "UNSUPPORTED_HIVE_FUNCTION_TYPE.RAW_MAP",
      parameters = Map.empty)

    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFRawMap")
    hiveContext.reset()
  }

  test("UDFWildcardList") {
    val testData = spark.sparkContext.parallelize(StringCaseClass("") :: Nil).toDF()
    testData.createOrReplaceTempView("inputTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFWildcardList " +
      s"AS '${classOf[UDFWildcardList].getName}'")
    val err = intercept[AnalysisException](sql("SELECT testUDFWildcardList(s) FROM inputTable"))
    checkError(
      exception = err.getCause.asInstanceOf[AnalysisException],
      condition = "UNSUPPORTED_HIVE_FUNCTION_TYPE.WILDCARD",
      parameters = Map.empty)

    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFWildcardList")
    hiveContext.reset()
  }

  test("UDFRawSet") {
    val testData = spark.sparkContext.parallelize(StringCaseClass("") :: Nil).toDF()
    testData.createOrReplaceTempView("inputTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFRawSet " +
      s"AS '${classOf[UDFRawSet].getName}'")
    val err = intercept[AnalysisException](sql("SELECT testUDFRawSet(s) FROM inputTable"))
    checkError(
      exception = err.getCause.asInstanceOf[AnalysisException],
      condition = "UNSUPPORTED_HIVE_FUNCTION_TYPE.UNKNOWN_TYPE",
      parameters = Map("c" -> "interface java.util.Set"))

    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFRawSet")
    hiveContext.reset()
  }

  test("UDFListListInt") {
    val testData = spark.sparkContext.parallelize(
      ListListIntCaseClass(Nil) ::
      ListListIntCaseClass(Seq((1, 2, 3))) ::
      ListListIntCaseClass(Seq((4, 5, 6), (7, 8, 9))) :: Nil).toDF()
    testData.createOrReplaceTempView("listListIntTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFListListInt AS '${classOf[UDFListListInt].getName}'")
    checkAnswer(
      sql("SELECT testUDFListListInt(lli) FROM listListIntTable"),
      Seq(Row(0), Row(2), Row(13)))
    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFListListInt")

    hiveContext.reset()
  }

  test("UDFListString") {
    val testData = spark.sparkContext.parallelize(
      ListStringCaseClass(Seq("a", "b", "c")) ::
      ListStringCaseClass(Seq("d", "e")) :: Nil).toDF()
    testData.createOrReplaceTempView("listStringTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFListString AS '${classOf[UDFListString].getName}'")
    checkAnswer(
      sql("SELECT testUDFListString(l) FROM listStringTable"),
      Seq(Row("a,b,c"), Row("d,e")))
    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFListString")

    hiveContext.reset()
  }

  test("UDFStringString") {
    val testData = spark.sparkContext.parallelize(
      StringCaseClass("world") :: StringCaseClass("goodbye") :: Nil).toDF()
    testData.createOrReplaceTempView("stringTable")

    sql(s"CREATE TEMPORARY FUNCTION testStringStringUDF AS '${classOf[UDFStringString].getName}'")
    checkAnswer(
      sql("SELECT testStringStringUDF(\"hello\", s) FROM stringTable"),
      Seq(Row("hello world"), Row("hello goodbye")))

    checkAnswer(
      sql("SELECT testStringStringUDF(\"\", testStringStringUDF(\"hello\", s)) FROM stringTable"),
      Seq(Row(" hello world"), Row(" hello goodbye")))

    sql("DROP TEMPORARY FUNCTION IF EXISTS testStringStringUDF")

    hiveContext.reset()
  }

  test("UDFTwoListList") {
    val testData = spark.sparkContext.parallelize(
      ListListIntCaseClass(Nil) ::
      ListListIntCaseClass(Seq((1, 2, 3))) ::
      ListListIntCaseClass(Seq((4, 5, 6), (7, 8, 9))) ::
      Nil).toDF()
    testData.createOrReplaceTempView("TwoListTable")

    sql(s"CREATE TEMPORARY FUNCTION testUDFTwoListList AS '${classOf[UDFTwoListList].getName}'")
    checkAnswer(
      sql("SELECT testUDFTwoListList(lli, lli) FROM TwoListTable"),
      Seq(Row("0, 0"), Row("2, 2"), Row("13, 13")))
    sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFTwoListList")

    hiveContext.reset()
  }

  test("non-deterministic children of UDF") {
    withUserDefinedFunction("testStringStringUDF" -> true, "testGenericUDFHash" -> true) {
      // HiveSimpleUDF
      sql(s"CREATE TEMPORARY FUNCTION testStringStringUDF AS '${classOf[UDFStringString].getName}'")
      val df1 = sql("SELECT testStringStringUDF(rand(), \"hello\")")
      assert(!df1.logicalPlan.asInstanceOf[Project].projectList.forall(_.deterministic))

      // HiveGenericUDF
      sql(s"CREATE TEMPORARY FUNCTION testGenericUDFHash AS '${classOf[GenericUDFHash].getName}'")
      val df2 = sql("SELECT testGenericUDFHash(rand())")
      assert(!df2.logicalPlan.asInstanceOf[Project].projectList.forall(_.deterministic))
    }
  }

  test("SPARK-57556: TIME type is unsupported as a Hive UDF argument") {
    withUserDefinedFunction("testGenericUDFHash" -> true) {
      sql(s"CREATE TEMPORARY FUNCTION testGenericUDFHash AS '${classOf[GenericUDFHash].getName}'")
      // The Hive UDF resolver wraps the failure in CANNOT_INSTANTIATE_HIVE_FUNCTION and attaches
      // the underlying failure as the cause, which clearly identifies the unsupported TIME type
      // rather than surfacing a MatchError/internal error.
      val e = intercept[AnalysisException] {
        sql("SELECT testGenericUDFHash(TIME'12:01:02')").collect()
      }
      checkError(
        exception = e.getCause.asInstanceOf[AnalysisException],
        condition = "UNSUPPORTED_DATATYPE",
        parameters = Map("typeName" -> s"\"${TimeType().sql}\""))
    }
  }

  test("SPARK-60519: geospatial types are unsupported as Hive UDF arguments") {
    withUserDefinedFunction("testGenericUDFHash" -> true) {
      sql(s"CREATE TEMPORARY FUNCTION testGenericUDFHash AS '${classOf[GenericUDFHash].getName}'")
      // WKB of POINT(1 2).
      val wkb = "0101000000000000000000F03F0000000000000040"
      Seq(
        // Non-foldable arguments, which are mapped to Hive object inspectors by their data types.
        s"ST_GeomFromWKB(X'$wkb', 4326)" -> GeometryType(4326),
        s"ST_GeogFromWKB(X'$wkb')" -> GeographyType(4326),
        // Foldable arguments, which are mapped to constant Hive object inspectors.
        "CAST(NULL AS GEOMETRY(4326))" -> GeometryType(4326),
        "CAST(NULL AS GEOGRAPHY(4326))" -> GeographyType(4326)
      ).foreach { case (arg, dt) =>
        // The Hive UDF resolver wraps the failure in CANNOT_INSTANTIATE_HIVE_FUNCTION.
        val e = intercept[AnalysisException] {
          sql(s"SELECT testGenericUDFHash($arg)").collect()
        }
        checkError(
          exception = e.getCause.asInstanceOf[AnalysisException],
          condition = "UNSUPPORTED_DATATYPE",
          parameters = Map("typeName" -> s"\"${dt.sql}\""))
      }
    }
  }

  test("Hive UDFs with insufficient number of input arguments should trigger an analysis error") {
    withTempView("testUDF") {
      Seq((1, 2)).toDF("a", "b").createOrReplaceTempView("testUDF")

      def testErrorMsgForFunc(funcName: String, className: String): Unit = {
        withUserDefinedFunction(funcName -> true) {
          sql(s"CREATE TEMPORARY FUNCTION $funcName AS '$className'")
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"SELECT $funcName() FROM testUDF")
            },
            condition = "CANNOT_INSTANTIATE_HIVE_FUNCTION",
            parameters = Map("clazz" -> className),
            context = ExpectedContext(
              fragment = s"$funcName()",
              start = 7,
              stop = 6 + s"$funcName()".length))
        }
      }

      // HiveSimpleUDF
      testErrorMsgForFunc("testUDFTwoListList", classOf[UDFTwoListList].getName)

      // HiveGenericUDF
      testErrorMsgForFunc("testUDFAnd", classOf[GenericUDFOPAnd].getName)

      // Hive UDAF
      testErrorMsgForFunc("testUDAFPercentile", classOf[UDAFPercentile].getName)

      // AbstractGenericUDAFResolver
      testErrorMsgForFunc("testUDAFAverage", classOf[GenericUDAFAverage].getName)

      // AbstractGenericUDAFResolver
      testErrorMsgForFunc("testUDTFExplode", classOf[GenericUDTFExplode].getName)
    }
  }

  test("Hive UDF in group by") {
    withTempView("tab1") {
      Seq(Tuple1(1451400761)).toDF("test_date").createOrReplaceTempView("tab1")
      sql(s"CREATE TEMPORARY FUNCTION testUDFToDate AS '${classOf[GenericUDFToDate].getName}'")
      val count = sql("select testUDFToDate(timestamp_seconds(test_date))" +
        " from tab1 group by testUDFToDate(timestamp_seconds(test_date))").count()
      sql("DROP TEMPORARY FUNCTION IF EXISTS testUDFToDate")
      assert(count == 1)
    }
  }

  test("SPARK-11522 select input_file_name from non-parquet table") {

    withTempDir { tempDir =>

      // EXTERNAL OpenCSVSerde table pointing to LOCATION

      val file1 = new File(s"$tempDir/data1")
      Utils.tryWithResource(new PrintWriter(file1)) { writer =>
        writer.write("1,2")
      }

      val file2 = new File(s"$tempDir/data2")
      Utils.tryWithResource(new PrintWriter(file2)) { writer =>
        writer.write("1,2")
      }

      sql(
        s"""CREATE EXTERNAL TABLE csv_table(page_id INT, impressions INT)
        ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
        WITH SERDEPROPERTIES (
          \"separatorChar\" = \",\",
          \"quoteChar\"     = \"\\\"\",
          \"escapeChar\"    = \"\\\\\")
        LOCATION '${tempDir.toURI}'
      """)

      val answer1 =
        sql("SELECT input_file_name() FROM csv_table").head().getString(0)
      assert(answer1.contains("data1") || answer1.contains("data2"))

      val count1 = sql("SELECT input_file_name() FROM csv_table").distinct().count()
      assert(count1 == 2)
      sql("DROP TABLE csv_table")

      // EXTERNAL pointing to LOCATION

      sql(
        s"""CREATE EXTERNAL TABLE external_t5 (c1 int, c2 int)
        ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
        LOCATION '${tempDir.toURI}'
      """)

      val answer2 =
        sql("SELECT input_file_name() as file FROM external_t5").head().getString(0)
      assert(answer1.contains("data1") || answer1.contains("data2"))

      val count2 = sql("SELECT input_file_name() as file FROM external_t5").distinct().count()
      assert(count2 == 2)
      sql("DROP TABLE external_t5")
    }

    withTempDir { tempDir =>

      // External parquet pointing to LOCATION

      val parquetLocation = s"${tempDir.toURI}/external_parquet"
      sql("SELECT 1, 2").write.parquet(parquetLocation)

      sql(
        s"""CREATE EXTERNAL TABLE external_parquet(c1 int, c2 int)
        STORED AS PARQUET
        LOCATION '$parquetLocation'
      """)

      val answer3 =
        sql("SELECT input_file_name() as file FROM external_parquet").head().getString(0)
      assert(answer3.contains("external_parquet"))

      val count3 = sql("SELECT input_file_name() as file FROM external_parquet").distinct().count()
      assert(count3 == 1)
      sql("DROP TABLE external_parquet")
    }

    // Non-External parquet pointing to /tmp/...
    sql("CREATE TABLE parquet_tmp STORED AS parquet AS SELECT 1, 2")

    val answer4 =
      sql("SELECT input_file_name() as file FROM parquet_tmp").head().getString(0)
    assert(answer4.contains("parquet_tmp"))

    val count4 = sql("SELECT input_file_name() as file FROM parquet_tmp").distinct().count()
    assert(count4 == 1)
    sql("DROP TABLE parquet_tmp")
  }

  test("Hive Stateful UDF") {
    withUserDefinedFunction("statefulUDF" -> true, "statelessUDF" -> true) {
      sql(s"CREATE TEMPORARY FUNCTION statefulUDF AS '${classOf[StatefulUDF].getName}'")
      sql(s"CREATE TEMPORARY FUNCTION statelessUDF AS '${classOf[StatelessUDF].getName}'")
      val testData = spark.range(10).repartition(1)

      // Expected Max(s) is 10 as statefulUDF returns the sequence number starting from 1.
      checkAnswer(testData.selectExpr("statefulUDF() as s").agg(max($"s")), Row(10))

      // Expected Max(s) is 5 as statefulUDF returns the sequence number starting from 1,
      // and the data is evenly distributed into 2 partitions.
      checkAnswer(testData.repartition(2)
        .selectExpr("statefulUDF() as s").agg(max($"s")), Row(5))

      // Expected Max(s) is 1, as stateless UDF is deterministic and foldable and replaced
      // by constant 1 by ConstantFolding optimizer.
      checkAnswer(testData.selectExpr("statelessUDF() as s").agg(max($"s")), Row(1))
    }
  }

  test("Invoke a persist hive function with call_function") {
    val testData = spark.range(5).repartition(1)
    withUserDefinedFunction("custom_avg" -> false) {
      sql(s"CREATE FUNCTION custom_avg AS '${classOf[GenericUDAFAverage].getName}'")
      checkAnswer(
        testData.select(
          call_function("custom_avg", $"id"),
          call_function("default.custom_avg", $"id"),
          call_function("spark_catalog.default.custom_avg", $"id")),
        Row(2.0, 2.0, 2.0))
    }
  }

  test("Temp function has dots in the names") {
    withUserDefinedFunction("test_avg" -> false, "`default.test_avg`" -> true) {
      sql(s"CREATE FUNCTION test_avg AS '${classOf[GenericUDAFAverage].getName}'")
      checkAnswer(sql("SELECT test_avg(1)"), Row(1.0))
      // temp function containing dots in the name
      spark.udf.register("default.test_avg", () => { Math.random() + 2})
      assert(sql("SELECT `default.test_avg`()").head().getDouble(0) >= 2.0)
      checkAnswer(sql("SELECT test_avg(1)"), Row(1.0))
    }
  }

  test("Call the function registered in the not-current database") {
    Seq("true", "false").foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
        withDatabase("dAtABaSe1") {
          sql("CREATE DATABASE dAtABaSe1")
          withUserDefinedFunction("dAtABaSe1.test_avg" -> false) {
            sql(s"CREATE FUNCTION dAtABaSe1.test_avg AS '${classOf[GenericUDAFAverage].getName}'")
            checkAnswer(sql("SELECT dAtABaSe1.test_avg(1)"), Row(1.0))
          }
          checkError(
            exception = intercept[AnalysisException] {
              sql("SELECT dAtABaSe1.unknownFunc(1)")
            },
            condition = "UNRESOLVED_ROUTINE",
            parameters = Map(
              "routineName" -> "`dAtABaSe1`.`unknownFunc`",
              "searchPath" ->
                "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"),
            context = ExpectedContext(
              fragment = "dAtABaSe1.unknownFunc(1)",
              start = 7,
              stop = 30))
        }
      }
    }
  }

  private lazy val testUDTFJar: File = TestUDTFJar.jar

  test("UDTF") {
    withUserDefinedFunction("udtf_count2" -> true) {
      sql(s"ADD JAR ${testUDTFJar.getCanonicalPath}")
      // The function source code can be found at:
      // https://cwiki.apache.org/confluence/display/Hive/DeveloperGuide+UDTF
      sql(
        """
          |CREATE TEMPORARY FUNCTION udtf_count2
          |AS 'org.apache.spark.sql.hive.execution.GenericUDTFCount2'
        """.stripMargin)

      checkAnswer(
        sql("SELECT key, cc FROM src LATERAL VIEW udtf_count2(value) dd AS cc"),
        Row(97, 500) :: Row(97, 500) :: Nil)

      checkAnswer(
        sql("SELECT udtf_count2(a) FROM (SELECT 1 AS a FROM src LIMIT 3) t"),
        Row(3) :: Row(3) :: Nil)
    }
  }

  test("SPARK-61573: non-root LIMIT over a Hive UDTF keeps the sorted input's rows") {
    withUserDefinedFunction("hive_explode" -> true) {
      sql(s"CREATE TEMPORARY FUNCTION hive_explode AS '${classOf[GenericUDTFExplode].getName}'")
      withTempView("t") {
        (1 to 10).map(v => (v, v * 2, Seq(v, -v))).toDF("k", "c", "a")
          .createOrReplaceTempView("t")
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1") {
          val sorted = "(SELECT * FROM t ORDER BY k DESC) s"
          // Passes `c` through, so the rule adds the sort key `k` and re-sorts after the shuffle.
          val withInput =
            sql(s"SELECT c, e FROM $sorted LATERAL VIEW hive_explode(a) x AS e").limit(2)
          assert(hasLocalSortAfterShuffle(withInput))
          val expected = Seq(Row(20, 10), Row(20, -10))
          checkAnswer(withInput.union(withInput), expected ++ expected)
          // Selects only the UDTF's output, whose terminate() rows have no input row to pair
          // with, so it keeps the previous plan.
          val generatorOnly = sql(s"SELECT hive_explode(a) FROM $sorted").limit(2)
          assert(!hasLocalSortAfterShuffle(generatorOnly))
          val generate = generatorOnly.distinct().queryExecution.executedPlan.collectFirst {
            case g: GenerateExec => g
          }
          assert(generate.exists(_.requiredChildOutput.isEmpty))
        }
      }
    }
  }

  test("SPARK-61573: non-root LIMIT over a Hive UDTF that forwards rows from close() " +
      "on an empty partition") {
    withUserDefinedFunction("udtf_count2" -> true) {
      sql(s"ADD JAR ${testUDTFJar.getCanonicalPath}")
      sql("CREATE TEMPORARY FUNCTION udtf_count2 " +
        "AS 'org.apache.spark.sql.hive.execution.GenericUDTFCount2'")
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql("SELECT udtf_count2(value) FROM " +
          "(SELECT key, value FROM src WHERE key < 0 ORDER BY key) s").limit(2)
        checkAnswer(df.union(df), Seq.fill(4)(Row(0)))
      }
    }
  }

  // Whether the single-partition shuffle of a non-root LIMIT is followed by a local sort.
  private def hasLocalSortAfterShuffle(limited: DataFrame): Boolean = {
    // DISTINCT makes the LIMIT non-root, so it is planned as GlobalLimitExec over a shuffle.
    val plan = limited.distinct().queryExecution.executedPlan
    plan.exists {
      case GlobalLimitExec(_, s: SortExec, _) => !s.global
      case GlobalLimitExec(_, ProjectExec(_, s: SortExec), _) => !s.global
      case _ => false
    }
  }

  test("permanent UDTF") {
    withUserDefinedFunction("udtf_count_temp" -> false) {
      sql(
        s"""
           |CREATE FUNCTION udtf_count_temp
           |AS 'org.apache.spark.sql.hive.execution.GenericUDTFCount2'
           |USING JAR '${testUDTFJar.toURI}'
        """.stripMargin)

      checkAnswer(
        sql("SELECT key, cc FROM src LATERAL VIEW udtf_count_temp(value) dd AS cc"),
        Row(97, 500) :: Row(97, 500) :: Nil)

      checkAnswer(
        sql("SELECT udtf_count_temp(a) FROM (SELECT 1 AS a FROM src LIMIT 3) t"),
        Row(3) :: Row(3) :: Nil)
    }
  }

  test("SPARK-25768 constant argument expecting Hive UDF") {
    withTempView("inputTable") {
      spark.range(10).createOrReplaceTempView("inputTable")
      withUserDefinedFunction("testGenericUDAFPercentileApprox" -> false) {
        val numFunc = spark.catalog.listFunctions().count()
        sql(s"CREATE FUNCTION testGenericUDAFPercentileApprox AS '" +
          s"${classOf[GenericUDAFPercentileApprox].getName}'")
        checkAnswer(
          sql("SELECT testGenericUDAFPercentileApprox(id, 0.5) FROM inputTable"),
          Seq(Row(4.0)))
      }
    }
  }
  test("SPARK-28012 Hive UDF supports struct type foldable expression") {
    withUserDefinedFunction("testUDFStructType" -> false) {
      // Simulate a hive udf that supports struct parameters
      sql("CREATE FUNCTION testUDFStructType AS '" +
        s"${classOf[GenericUDFArray].getName}'")
      checkAnswer(
        sql("SELECT testUDFStructType(named_struct('name', 'xx', 'value', 1))[0].value"),
        Seq(Row(1)))
    }
  }

  test("SPARK-32877: add test for Hive UDF complex decimal type") {
    withUserDefinedFunction("testArraySum" -> false) {
      sql(s"CREATE FUNCTION testArraySum AS '${classOf[ArraySumUDF].getName}'")
      checkAnswer(
        sql("SELECT testArraySum(array(1, 1.1, 1.2))"),
        Seq(Row(3.3)))

      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT testArraySum(1)")
        },
        condition = "CANNOT_INSTANTIATE_HIVE_FUNCTION",
        parameters = Map("clazz" -> classOf[ArraySumUDF].getCanonicalName),
        context = ExpectedContext(fragment = "testArraySum(1)", start = 7, stop = 21))

      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT testArraySum(1, 2)")
        },
        condition = "CANNOT_INSTANTIATE_HIVE_FUNCTION",
        parameters = Map("clazz" -> classOf[ArraySumUDF].getCanonicalName),
        context = ExpectedContext(fragment = "testArraySum(1, 2)", start = 7, stop = 24))
    }
  }

  test("SPARK-35236: CREATE FUNCTION should take an archive in USING clause") {
    withTempDir { dir =>
      withUserDefinedFunction("testListFiles1" -> false) {
        val text1 = File.createTempFile("test1_", ".txt", dir)
        val json1 = File.createTempFile("test1_", ".json", dir)
        val zipFile1 = File.createTempFile("test1_", ".zip", dir)
        TestUtils.createJar(Seq(text1, json1), zipFile1)

        sql(s"CREATE FUNCTION testListFiles1 AS '${classOf[ListFiles].getName}' " +
          s"USING ARCHIVE '${zipFile1.getAbsolutePath}'")
        val df1 = sql(s"SELECT testListFiles1('${SparkFiles.get(zipFile1.getName)}')")
        val fileList1 =
          df1.collect().map(_.getList[String](0)).head.asScala.filter(_ != "META-INF")

        assert(fileList1.length === 2)
        assert(fileList1.contains(text1.getName))
        assert(fileList1.contains(json1.getName))
      }

      // Test for file#alias style archive registration.
      withUserDefinedFunction("testListFiles2" -> false) {
        val text2 = File.createTempFile("test2_", ".txt", dir)
        val json2 = File.createTempFile("test2_", ".json", dir)
        val csv2 = File.createTempFile("test2", ".csv", dir)
        val zipFile2 = File.createTempFile("test2_", ".zip", dir)
        TestUtils.createJar(Seq(text2, json2, csv2), zipFile2)

        sql(s"CREATE FUNCTION testListFiles2 AS '${classOf[ListFiles].getName}' " +
          s"USING ARCHIVE '${zipFile2.getAbsolutePath}#foo'")
        val df2 = sql(s"SELECT testListFiles2('${SparkFiles.get("foo")}')")
        val fileList2 =
          df2.collect().map(_.getList[String](0)).head.asScala.filter(_ != "META-INF")

        assert(fileList2.length === 3)
        assert(fileList2.contains(text2.getName))
        assert(fileList2.contains(json2.getName))
        assert(fileList2.contains(csv2.getName))
      }
    }
  }

  test("SPARK-42051: HiveGenericUDF Codegen Support") {
    withUserDefinedFunction("CodeGenHiveGenericUDF" -> false) {
      sql(s"CREATE FUNCTION CodeGenHiveGenericUDF AS '${classOf[GenericUDFMaskHash].getName}'")
      withTable("HiveGenericUDFTable") {
        sql(s"create table HiveGenericUDFTable as select 'Spark SQL' as v")
        val df = sql("SELECT CodeGenHiveGenericUDF(v) from HiveGenericUDFTable")
        val plan = df.queryExecution.executedPlan
        assert(plan.isInstanceOf[WholeStageCodegenExec])
        checkAnswer(df, Seq(Row("14ab8df5135825bc9f5ff7c30609f02f")))
      }
    }
  }

  test("SPARK-42051: HiveGenericUDF Codegen Support w/ execution failure") {
    withUserDefinedFunction("CodeGenHiveGenericUDF" -> false) {
      sql(s"CREATE FUNCTION CodeGenHiveGenericUDF AS '${classOf[GenericUDFAssertTrue].getName}'")
      withTable("HiveGenericUDFTable") {
        sql(s"create table HiveGenericUDFTable as select false as v")
        val df = sql("SELECT CodeGenHiveGenericUDF(v) from HiveGenericUDFTable")
        checkError(
          intercept[SparkException](df.collect()),
          "FAILED_EXECUTE_UDF",
          parameters = Map(
            "functionName" ->
              "`org`.`apache`.`hadoop`.`hive`.`ql`.`udf`.`generic`.`GenericUDFAssertTrue`",
            "signature" -> "boolean",
            "result" -> "void",
            "reason" ->
              "org.apache.hadoop.hive.ql.metadata.HiveException: ASSERT_TRUE(): assertion failed."))
      }
    }
  }

  test("SPARK-42052: HiveSimpleUDF Codegen Support") {
    withUserDefinedFunction("CodeGenHiveSimpleUDF" -> false) {
      sql(s"CREATE FUNCTION CodeGenHiveSimpleUDF AS '${classOf[UDFStringString].getName}'")
      withTable("HiveSimpleUDFTable") {
        sql(s"create table HiveSimpleUDFTable as select 'Spark SQL' as v")
        val df = sql("SELECT CodeGenHiveSimpleUDF('Hello', v) from HiveSimpleUDFTable")
        val plan = df.queryExecution.executedPlan
        assert(plan.isInstanceOf[WholeStageCodegenExec])
        checkAnswer(df, Seq(Row("Hello Spark SQL")))
      }
    }
  }

  test("SPARK-42052: HiveSimpleUDF Codegen Support w/ execution failure") {
    withUserDefinedFunction("CodeGenHiveSimpleUDF" -> false) {
      sql(s"CREATE FUNCTION CodeGenHiveSimpleUDF AS '${classOf[SimpleUDFAssertTrue].getName}'")
      withTable("HiveSimpleUDFTable") {
        sql(s"create table HiveSimpleUDFTable as select false as v")
        val df = sql("SELECT CodeGenHiveSimpleUDF(v) from HiveSimpleUDFTable")

        val reason = """
          |org.apache.hadoop.hive.ql.metadata.HiveException: Unable to execute method public
          |boolean org.apache.spark.sql.hive.execution.SimpleUDFAssertTrue.evaluate(boolean) with
          |arguments {false}:ASSERT_TRUE(): assertion failed."""
          .stripMargin.replaceAll("\n", " ").trim

        checkError(
          exception = intercept[SparkException](df.collect()),
          condition = "FAILED_EXECUTE_UDF",
          parameters = Map(
            "functionName" ->
              "`org`.`apache`.`spark`.`sql`.`hive`.`execution`.`SimpleUDFAssertTrue`",
            "signature" -> "boolean",
            "result" -> "boolean",
            "reason" -> reason
          )
        )
      }
    }
  }

  test("SPARK-48845: GenericUDF catch exceptions from child UDFs") {
    withTable("test_catch_exception") {
      withUserDefinedFunction("udf_throw_exception" -> true, "udf_catch_exception" -> true) {
        Seq("9", "9-1").toDF("a").write.saveAsTable("test_catch_exception")
        sql("CREATE TEMPORARY FUNCTION udf_throw_exception AS " +
          s"'${classOf[UDFThrowException].getName}'")
        sql("CREATE TEMPORARY FUNCTION udf_catch_exception AS " +
          s"'${classOf[UDFCatchException].getName}'")
        Seq(
          CodegenObjectFactoryMode.FALLBACK.toString,
          CodegenObjectFactoryMode.NO_CODEGEN.toString
        ).foreach { codegenMode =>
          withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
            val df = sql(
              "SELECT udf_catch_exception(udf_throw_exception(a)) FROM test_catch_exception")
            checkAnswer(df, Seq(Row("9"), Row(null)))
          }
        }
      }
    }
  }

  test("SPARK-52014: Support FoldableUnevaluable in HiveGenericUDFEvaluator") {
    withUserDefinedFunction("hive_concat" -> true) {
      sql(s"CREATE TEMPORARY FUNCTION hive_concat AS '${classOf[GenericUDFConcat].getName}'")
      assert(sql(
        s"""SELECT hive_concat(
           |         date_format(CAST(CURRENT_DATE() AS DATE), 'yyyyMMdd'),
           |         now())""".stripMargin).collect().length == 1)
    }
    hiveContext.reset()
  }

  test("SPARK-59277: Hive UDF and UDTF support first-class CHAR/VARCHAR") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withUserDefinedFunction(
          "hive_simple_concat" -> true,
          "hive_char_padded" -> true,
          "hive_upper" -> true,
          "hive_explode" -> true) {
        sql(s"CREATE TEMPORARY FUNCTION hive_simple_concat AS " +
          s"'${classOf[UDFStringString].getName}'")
        sql(s"CREATE TEMPORARY FUNCTION hive_char_padded AS " +
          s"'${classOf[InspectCharGenericUDF].getName}'")
        sql(s"CREATE TEMPORARY FUNCTION hive_upper AS '${classOf[GenericUDFUpper].getName}'")
        sql(s"CREATE TEMPORARY FUNCTION hive_explode AS '${classOf[GenericUDTFExplode].getName}'")

        val simple = sql(
          """SELECT hive_simple_concat(
            |  CAST('A' AS CHAR(3)),
            |  CAST('b' AS VARCHAR(2))) AS value""".stripMargin)
        assert(simple.schema.head.dataType === StringType)
        // Hive's simple-UDF conversion from CHAR to a Java String strips trailing spaces.
        checkAnswer(simple, Row("A b"))

        // A GenericUDF reading the HiveChar directly observes the padded CHAR value.
        checkAnswer(
          sql("SELECT hive_char_padded(CAST('A' AS CHAR(3)))"),
          Row("A  "))

        val scalar = sql(
          "SELECT hive_upper(CAST('Ab' AS CHAR(5) COLLATE UTF8_LCASE)) AS value")
        assert(scalar.schema.head.dataType === CharType(5))
        checkAnswer(scalar, Row("AB   "))

        val table = sql(
          """SELECT value
            |FROM (
            |  SELECT array(CAST('abc' AS VARCHAR(7) COLLATE UNICODE_CI)) AS values
            |) input
            |LATERAL VIEW hive_explode(values) exploded AS value
            |""".stripMargin)
        assert(table.schema.head.dataType === VarcharType(7))
        checkAnswer(table, Row("abc"))
      }
    }
  }

  test("SPARK-59277: Hive UDF supports preserved CHAR without standard semantics") {
    withSQLConf(
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      withUserDefinedFunction("hive_upper" -> true) {
        sql(s"CREATE TEMPORARY FUNCTION hive_upper AS '${classOf[GenericUDFUpper].getName}'")

        val result = sql("SELECT hive_upper(CAST('Ab' AS CHAR(5))) AS value")
        assert(result.schema.head.dataType === CharType(5))
        checkAnswer(result, Row("AB   "))
      }
    }
  }

  test("SPARK-59277: persisted views use their captured Hive conversion types") {
    withUserDefinedFunction(
        "hive_upper" -> false,
        "hive_max" -> false,
        "hive_explode" -> false) {
      withView("first_class_hive_view", "first_class_hive_udtf_view", "legacy_hive_view") {
        sql(s"CREATE FUNCTION hive_upper AS '${classOf[GenericUDFUpper].getName}'")
        sql(s"CREATE FUNCTION hive_max AS '${classOf[GenericUDAFMax].getName}'")
        sql(s"CREATE FUNCTION hive_explode AS '${classOf[GenericUDTFExplode].getName}'")
        val query =
          """SELECT
            |  hive_upper(CAST('Ab' AS CHAR(5))) AS scalar_value,
            |  hive_max(CAST('cd' AS CHAR(4))) AS aggregate_value""".stripMargin
        val udtfQuery =
          """SELECT value
            |FROM (
            |  SELECT array(CAST('xy' AS CHAR(5))) AS values
            |) input
            |LATERAL VIEW hive_explode(values) exploded AS value
            |""".stripMargin

        withSQLConf(
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
            SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
          sql(s"CREATE VIEW first_class_hive_view AS $query")
          sql(s"CREATE VIEW first_class_hive_udtf_view AS $udtfQuery")
        }
        withSQLConf(
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
            SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
            SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.NO_CODEGEN.toString) {
          val result = sql("SELECT * FROM first_class_hive_view")
          assert(result.schema.map(_.dataType) === Seq(StringType, StringType))
          checkAnswer(result, Row("AB   ", "cd  "))

          val udtfResult = sql("SELECT * FROM first_class_hive_udtf_view")
          assert(udtfResult.schema.head.dataType === StringType)
          checkAnswer(udtfResult, Row("xy   "))
        }

        withSQLConf(
            SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true",
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
            SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
          sql(s"CREATE VIEW legacy_hive_view AS $query")
        }
        withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
          val result = sql("SELECT * FROM legacy_hive_view")
          assert(result.schema.map(_.dataType) === Seq(StringType, StringType))
          checkAnswer(result, Row("AB", "cd"))
        }
      }
    }
  }

  test("SPARK-59277: HiveGenericUDF Java serialization preserves its Catalyst type") {
    def serialize(expression: HiveGenericUDF): Array[Byte] = {
      val bytes = new ByteArrayOutputStream()
      val output = new ObjectOutputStream(bytes)
      try {
        output.writeObject(expression)
      } finally {
        output.close()
      }
      bytes.toByteArray
    }

    def deserialize(bytes: Array[Byte]): HiveGenericUDF = {
      val input = new ObjectInputStream(new ByteArrayInputStream(bytes))
      try {
        input.readObject().asInstanceOf[HiveGenericUDF]
      } finally {
        input.close()
      }
    }

    val inferredBytes = withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      val expression = HiveGenericUDF(
        "return_char",
        HiveFunctionWrapper(classOf[ReturnCharGenericUDF].getName),
        Seq(Literal("ab")))
      assert(expression.dataType === CharType(5))
      val copied = expression.withNewChildren(Seq(Literal("cd"))).asInstanceOf[HiveGenericUDF]
      assert(copied.dataType === CharType(5))
      serialize(expression)
    }

    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
      val expression = deserialize(inferredBytes)
      assert(expression.dataType === CharType(5))
      assert(expression.eval(InternalRow.empty) === UTF8String.fromString("ab   "))
    }

    val (charBytes, varcharBytes) = withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
      def resolvedExpression(value: String, dataType: DataType) = {
        val expression = HiveGenericUDF(
          "return_string",
          HiveFunctionWrapper(classOf[ReturnStringGenericUDF].getName),
          Seq(Literal(value)),
          dataType)
        assert(expression.dataType === dataType)
        serialize(expression)
      }
      (
        resolvedExpression("ab", CharType(5)),
        resolvedExpression("abcd", VarcharType(3)))
    }

    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      val charExpression = deserialize(charBytes)
      assert(charExpression.dataType === CharType(5))
      assert(charExpression.eval(InternalRow.empty) === UTF8String.fromString("ab   "))

      val varcharExpression = deserialize(varcharBytes)
      assert(varcharExpression.dataType === VarcharType(3))
      val exception = intercept[SparkException] {
        varcharExpression.eval(InternalRow.empty)
      }
      checkError(
        exception = exception.getCause.asInstanceOf[SparkRuntimeException],
        condition = "EXCEED_LIMIT_LENGTH",
        parameters = Map("limit" -> "3"))
    }
  }

  test("SPARK-59277: HiveGenericUDF keeps analysis type after child constantness changes") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val attr = AttributeReference("value", CharType(5))()
      val original = HiveGenericUDF(
        "hive_upper",
        HiveFunctionWrapper(classOf[GenericUDFUpper].getName),
        Seq(Literal.create(UTF8String.fromString("Ab"), CharType(5))))
      assert(original.dataType === CharType(5))
      val copied = original.withNewChildren(Seq(attr)).asInstanceOf[HiveGenericUDF]
      assert(copied.dataType === CharType(5))
      val bound = BindReferences.bindReference(copied, Seq(attr))
      assert(bound.eval(InternalRow(UTF8String.fromString("Ab   "))) ===
        UTF8String.fromString("AB   "))
    }
  }

  test("SPARK-59277: HiveGenericUDTF keeps analysis schema after child constantness changes") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val arrayType = ArrayType(VarcharType(7))
      val values = new GenericArrayData(Array[Any](UTF8String.fromString("abc")))
      val original = HiveGenericUDTF(
        "hive_explode",
        HiveFunctionWrapper(classOf[GenericUDTFExplode].getName),
        Seq(Literal(values, arrayType)))
      assert(original.elementSchema.head.dataType === VarcharType(7))
      val attr = AttributeReference("values", arrayType)()
      val copied = original.withNewChildren(Seq(attr)).asInstanceOf[HiveGenericUDTF]
      assert(copied.elementSchema === original.elementSchema)
      val bound = BindReferences.bindReference(copied, Seq(attr))
        .asInstanceOf[HiveGenericUDTF]
      val rows = bound.eval(InternalRow(values)).iterator.toSeq
      assert(rows.map(_.get(0, VarcharType(7))) === Seq(UTF8String.fromString("abc")))
    }
  }

  test("SPARK-59277: incompatible UDF runtime inspector triggers mismatch error") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      // ReturnCharGenericUDF always returns CHAR(5), but we force VarcharType(5) as
      // the captured analysis type. The runtime check must detect the mismatch.
      val udf = HiveGenericUDF(
        "return_char",
        HiveFunctionWrapper(classOf[ReturnCharGenericUDF].getName),
        Seq(Literal("x")),
        VarcharType(5))
      intercept[SparkException] { udf.eval(InternalRow.empty) }
    }
  }

  test("SPARK-59277: incompatible UDTF runtime inspector triggers mismatch error") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      // GenericUDTFExplode returns the element type of its input. Feeding it
      // ARRAY<CHAR(5)> makes its runtime inspector return CHAR(5). We supply a
      // captured schema claiming VARCHAR(5), so the check must fire.
      val arrayType = ArrayType(CharType(5))
      val values = new GenericArrayData(
        Array[Any](UTF8String.fromString("abc  ")))
      val schema = StructType(Seq(StructField("col", VarcharType(5))))
      val udtf = HiveGenericUDTF(
        "hive_explode",
        HiveFunctionWrapper(classOf[GenericUDTFExplode].getName),
        Seq(Literal(values, arrayType)),
        schema)
      intercept[SparkException] { udtf.eval(InternalRow.empty) }
    }
  }

  test("SPARK-58792: copied HiveGenericUDF nodes must not share a mutable GenericUDF") {
    val tsAttr = AttributeReference("ts", TimestampType, nullable = false)()
    val constTs = Literal(
      DateTimeUtils.fromJavaTimestamp(Timestamp.valueOf("2024-09-10 01:02:03")), TimestampType)
    val original = HiveGenericUDF(
      "default.date_add",
      HiveFunctionWrapper(classOf[GenericUDFDateAdd].getName),
      Seq(tsAttr, Literal(1)))
    // Optimizer-created copies of a HiveGenericUDF (via withNewChildrenInternal) share
    // one HiveFunctionWrapper, and used to share the single mutable GenericUDF
    // instance cached inside it.
    val constCopy = original.copy(children = Seq(constTs, Literal(1)))
    assert(original.funcWrapper eq constCopy.funcWrapper)

    val boundOriginal = BindReferences.bindReference(original, Seq(tsAttr))
    val input = InternalRow(DateTimeUtils.fromJavaTimestamp(
      Timestamp.valueOf("2023-12-25 10:00:00")))
    // Interleave evaluation of the two copies the way a Project/Filter would. With a
    // shared instance, the second evaluation of constCopy reuses the converters that
    // the attribute copy's initialize() installed on the shared instance, and throws
    // ClassCastException: TimestampWritable cannot be cast to java.sql.Timestamp.
    (1 to 2).foreach { _ =>
      assert(constCopy.eval(input) == DateTimeUtils.fromJavaDate(Date.valueOf("2024-09-11")))
      assert(boundOriginal.eval(input) == DateTimeUtils.fromJavaDate(Date.valueOf("2023-12-26")))
    }
  }

  test("SPARK-58792: inferred literal-binding conjunct must not corrupt a copied Hive UDF") {
    // InferFiltersFromConstraints substitutes the pt = literal binding into the UDF
    // conjunct and ANDs the substituted copy into the same Filter, so the Filter holds
    // two copies of one UDF expression whose argument constness differs (literal vs.
    // attribute). The conjunct is a bare boolean UDF call rather than a
    // BinaryComparison, so ConstantPropagation (which substitutes into BinaryComparisons
    // only) never rewrites the original conjunct into the same constant form, and the
    // divergent pair reaches execution with stock rules - no rules excluded. A real
    // table is used because a LocalRelation source lets the optimizer evaluate the
    // Filter on the driver per-conjunct, which does not interleave the two copies.
    // With a shared GenericUDF instance, the second row threw ClassCastException:
    // TimestampWritable cannot be cast to java.sql.Timestamp.
    // A Hive UDF can fail, so InferFiltersFromConstraints only copies it with the legacy
    // configuration.
    withSQLConf(SQLConf.LEGACY_INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true") {
      withUserDefinedFunction("hive_gt" -> true) {
        sql(s"CREATE TEMPORARY FUNCTION hive_gt AS '${classOf[GenericUDFOPGreaterThan].getName}'")
        withTable("gt_table") {
          sql("CREATE TABLE gt_table (id INT, pt DATE, created_at TIMESTAMP) STORED AS PARQUET")
          sql("""
            |INSERT INTO gt_table VALUES
            |  (1, DATE '2024-09-10', TIMESTAMP '2024-09-01 00:00:00'),
            |  (2, DATE '2024-09-10', TIMESTAMP '2024-09-05 00:00:00'),
            |  (3, DATE '2024-09-10', TIMESTAMP '2024-09-15 00:00:00'),
            |  (4, DATE '2024-09-11', TIMESTAMP '2024-09-01 00:00:00')
            |""".stripMargin)
          val df = sql("""
            |SELECT id FROM gt_table
            |WHERE pt = DATE '2024-09-10'
            |  AND hive_gt(CAST(pt AS TIMESTAMP), created_at)
            |ORDER BY id
            |""".stripMargin)
          // Guard against the test going silently vacuous: the optimized Filter must
          // hold both copies, exactly one of them with a literal first argument.
          val udfs = df.queryExecution.optimizedPlan.collect {
            case f: Filter => f.condition.collect { case u: HiveGenericUDF => u }
          }.flatten
          assert(udfs.size == 2)
          assert(udfs.count(_.children.head.isInstanceOf[Literal]) == 1)
          checkAnswer(df, Row(1) :: Row(2) :: Nil)
        }
      }
    }
    hiveContext.reset()
  }

  test("class implementing both GenericUDF and a V2 function runs as a V2 function") {
    withUserDefinedFunction("dual_strlen" -> false) {
      sql(s"CREATE FUNCTION dual_strlen AS '${classOf[GenericUDFAndV2StrLen].getName}'")
      val df = sql("SELECT dual_strlen('abc')")
      val analyzed = df.queryExecution.analyzed
      assert(!analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[HiveGenericUDF]))))
      assert(analyzed.exists(_.expressions.exists(_.exists(
        _.isInstanceOf[ApplyFunctionExpression]))))
      checkAnswer(df, Row(3))
    }
  }
}

/**
 * A function that runs in Hive as a [[GenericUDF]] and in Spark as a V2 function.
 */
class GenericUDFAndV2StrLen extends GenericUDF with SimpleFunction with ScalarFunction[Int] {
  override def initialize(arguments: Array[ObjectInspector]): ObjectInspector =
    PrimitiveObjectInspectorFactory.javaIntObjectInspector

  override def evaluate(arguments: Array[DeferredObject]): AnyRef =
    Int.box(arguments(0).get().toString.length)

  override def getDisplayString(children: Array[String]): String =
    s"dual_strlen(${children.mkString(", ")})"

  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "dual_strlen"
  override def description(): String = "dual_strlen(string) -> int"
  override def produceResult(input: InternalRow): Int = input.getUTF8String(0).numChars()
}

class TestPair(x: Int, y: Int) extends Writable with Serializable {
  def this() = this(0, 0)
  var entry: (Int, Int) = (x, y)

  override def write(output: DataOutput): Unit = {
    output.writeInt(entry._1)
    output.writeInt(entry._2)
  }

  override def readFields(input: DataInput): Unit = {
    val x = input.readInt()
    val y = input.readInt()
    entry = (x, y)
  }
}

class PairSerDe extends AbstractSerDe {
  override def initialize(p1: Configuration, p2: Properties): Unit = {}

  override def getObjectInspector: ObjectInspector = {
    ObjectInspectorFactory
      .getStandardStructObjectInspector(
        Arrays.asList("pair"),
        Arrays.asList(ObjectInspectorFactory.getStandardStructObjectInspector(
          Arrays.asList("id", "value"),
          Arrays.asList(PrimitiveObjectInspectorFactory.javaIntObjectInspector,
                        PrimitiveObjectInspectorFactory.javaIntObjectInspector))
    ))
  }

  override def getSerializedClass: Class[_ <: Writable] = classOf[TestPair]

  override def getSerDeStats: SerDeStats = null

  override def serialize(p1: scala.Any, p2: ObjectInspector): Writable = null

  override def deserialize(value: Writable): AnyRef = {
    val pair = value.asInstanceOf[TestPair]

    val row = new ArrayList[ArrayList[AnyRef]]
    row.add(new ArrayList[AnyRef](2))
    row.get(0).add(Integer.valueOf(pair.entry._1))
    row.get(0).add(Integer.valueOf(pair.entry._2))

    row
  }
}

class PairUDF extends GenericUDF {
  override def initialize(p1: Array[ObjectInspector]): ObjectInspector =
    ObjectInspectorFactory.getStandardStructObjectInspector(
      Arrays.asList("id", "value"),
      Arrays.asList(PrimitiveObjectInspectorFactory.javaIntObjectInspector,
                    PrimitiveObjectInspectorFactory.javaIntObjectInspector)
  )

  override def evaluate(args: Array[DeferredObject]): AnyRef = {
    Integer.valueOf(args(0).get.asInstanceOf[TestPair].entry._2)
  }

  override def getDisplayString(p1: Array[String]): String = ""
}

class ReturnCharGenericUDF extends GenericUDF {
  override def initialize(arguments: Array[ObjectInspector]): ObjectInspector =
    PrimitiveObjectInspectorFactory.getPrimitiveJavaObjectInspector(
      TypeInfoFactory.getCharTypeInfo(5))

  override def evaluate(arguments: Array[DeferredObject]): AnyRef =
    new HiveChar(arguments(0).get.toString, 5)

  override def getDisplayString(children: Array[String]): String = "return_char"
}

class ReturnStringGenericUDF extends GenericUDF {
  override def initialize(arguments: Array[ObjectInspector]): ObjectInspector =
    PrimitiveObjectInspectorFactory.javaStringObjectInspector

  override def evaluate(arguments: Array[DeferredObject]): AnyRef =
    arguments(0).get.toString

  override def getDisplayString(children: Array[String]): String = "return_string"
}

class InspectCharGenericUDF extends GenericUDF {
  private var inspector: HiveCharObjectInspector = _

  override def initialize(arguments: Array[ObjectInspector]): ObjectInspector = {
    inspector = arguments(0).asInstanceOf[HiveCharObjectInspector]
    PrimitiveObjectInspectorFactory.javaStringObjectInspector
  }

  override def evaluate(arguments: Array[DeferredObject]): AnyRef =
    inspector.getPrimitiveJavaObject(arguments(0).get).getPaddedValue

  override def getDisplayString(children: Array[String]): String = "inspect_char"
}

@UDFType(stateful = true)
class StatefulUDF extends UDF {
  private val result = new LongWritable(0)

  def evaluate(): LongWritable = {
    result.set(result.get() + 1)
    result
  }
}

class StatelessUDF extends UDF {
  private val result = new LongWritable(0)

  def evaluate(): LongWritable = {
    result.set(result.get() + 1)
    result
  }
}

class ArraySumUDF extends UDF {
  def evaluate(values: java.util.List[java.lang.Double]): java.lang.Double = {
    var r = 0d
    for (v <- values.asScala) {
      r += v
    }
    r
  }
}

class ListFiles extends UDF {
  import java.util.{ArrayList, Arrays, List => JList}
  def evaluate(path: String): JList[String] = {
    val fileArray = new File(path).list()
    if (fileArray != null) Arrays.asList(fileArray: _*) else new ArrayList[String]()
  }
}

class SimpleUDFAssertTrue extends UDF {
  def evaluate(condition: Boolean): Boolean = {
    if (!condition) {
      throw new HiveException("ASSERT_TRUE(): assertion failed.");
    }
    condition
  }
}
