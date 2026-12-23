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

package org.apache.spark.sql.hive

import java.io.File
import java.nio.file.Files
import java.util.Locale

import org.apache.hadoop.fs.Path
import org.scalatest.BeforeAndAfter

import org.apache.spark.{SparkException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.{QueryTest, _}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.Hex
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.execution.CommandExecutionMode
import org.apache.spark.sql.hive.execution.{HiveTempPath, InsertIntoHiveTable}
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.util.Utils

case class TestData(key: Int, value: String)

case class ThreeColumnTable(key: Int, value: String, key1: String)

class InsertSuite extends QueryTest with TestHiveSingleton with BeforeAndAfter {
  import spark.implicits._

  override lazy val testData = spark.sparkContext.parallelize(
    (1 to 100).map(i => TestData(i, i.toString))).toDF()

  before {
    // Since every we are doing tests for DDL statements,
    // it is better to reset before every test.
    hiveContext.reset()
    // Creates a temporary view with testData, which will be used in all tests.
    testData.createOrReplaceTempView("testData")
  }

  test("SPARK-60366: Dynamic partition overwrite of a converted Hive ORC table with a " +
      "committer that is not a FileOutputCommitter") {
    // Hadoop 3.3.5+ binds `abfs` and `gs` to the manifest committer. Converted Hive ORC tables
    // always use dynamic partition overwrite.
    withSQLConf(
        "mapreduce.outputcommitter.factory.scheme.file" ->
          "org.apache.hadoop.mapreduce.lib.output.committer.manifest.ManifestCommitterFactory",
        "hive.exec.dynamic.partition.mode" -> "nonstrict") {
      withTable("t") {
        sql("CREATE TABLE t (c1 INT) PARTITIONED BY (p1 INT) STORED AS ORC")
        sql("INSERT INTO t PARTITION (p1) VALUES (1, 1), (2, 2)")
        val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t")).location
        // Unlike FileOutputCommitter, the manifest committer writes a JSON summary.
        assert(new File(location.getPath, "_SUCCESS").length() > 0)

        sql("INSERT OVERWRITE TABLE t PARTITION (p1) SELECT 3, 1")
        checkAnswer(spark.table("t"), Seq(Row(3, 1), Row(2, 2)))
      }
    }
  }

  test("insertInto() HiveTable") {
    withTable("createAndInsertTest") {
      sql("CREATE TABLE createAndInsertTest (key int, value string)")

      // Add some data.
      testData.write.mode(SaveMode.Append).insertInto("createAndInsertTest")

      // Make sure the table has also been updated.
      checkAnswer(
        sql("SELECT * FROM createAndInsertTest"),
        testData.collect().toSeq
      )

      // Add more data.
      testData.write.mode(SaveMode.Append).insertInto("createAndInsertTest")

      // Make sure the table has been updated.
      checkAnswer(
        sql("SELECT * FROM createAndInsertTest"),
        testData.toDF().collect().toSeq ++ testData.toDF().collect().toSeq
      )

      // Now overwrite.
      testData.write.mode(SaveMode.Overwrite).insertInto("createAndInsertTest")

      // Make sure the registered table has also been updated.
      checkAnswer(
        sql("SELECT * FROM createAndInsertTest"),
        testData.collect().toSeq
      )
    }
  }

  test("Double create fails when allowExisting = false") {
    withTable("doubleCreateAndInsertTest") {
      sql("CREATE TABLE doubleCreateAndInsertTest (key int, value string)")

      intercept[AnalysisException] {
        sql("CREATE TABLE doubleCreateAndInsertTest (key int, value string)")
      }
    }
  }

  test("Double create does not fail when allowExisting = true") {
    withTable("doubleCreateAndInsertTest") {
      sql("CREATE TABLE doubleCreateAndInsertTest (key int, value string)")
      sql("CREATE TABLE IF NOT EXISTS doubleCreateAndInsertTest (key int, value string)")
    }
  }

  test("SPARK-4052: scala.collection.Map as value type of MapType") {
    val schema = StructType(StructField("m", MapType(StringType, StringType), true) :: Nil)
    val rowRDD = spark.sparkContext.parallelize(
      (1 to 100).map(i => Row(scala.collection.mutable.HashMap(s"key$i" -> s"value$i"))))
    val df = spark.createDataFrame(rowRDD, schema)
    df.createOrReplaceTempView("tableWithMapValue")
    sql("CREATE TABLE hiveTableWithMapValue(m MAP <STRING, STRING>)")
    sql("INSERT OVERWRITE TABLE hiveTableWithMapValue SELECT m FROM tableWithMapValue")

    checkAnswer(
      sql("SELECT * FROM hiveTableWithMapValue"),
      rowRDD.collect().toSeq
    )

    sql("DROP TABLE hiveTableWithMapValue")
  }

  test("SPARK-4203:random partition directory order") {
    sql("CREATE TABLE tmp_table (key int, value string)")
    val tmpDir = Utils.createTempDir()
    // The default value of hive.exec.stagingdir.
    val stagingDir = ".hive-staging"

    sql(
      s"""
         |CREATE TABLE table_with_partition(c1 string)
         |PARTITIONED by (p1 string,p2 string,p3 string,p4 string,p5 string)
         |location '${tmpDir.toURI.toString}'
        """.stripMargin)
    sql(
      """
        |INSERT OVERWRITE TABLE table_with_partition
        |partition (p1='a',p2='b',p3='c',p4='c',p5='1')
        |SELECT 'blarr' FROM tmp_table
      """.stripMargin)
    sql(
      """
        |INSERT OVERWRITE TABLE table_with_partition
        |partition (p1='a',p2='b',p3='c',p4='c',p5='2')
        |SELECT 'blarr' FROM tmp_table
      """.stripMargin)
    sql(
      """
        |INSERT OVERWRITE TABLE table_with_partition
        |partition (p1='a',p2='b',p3='c',p4='c',p5='3')
        |SELECT 'blarr' FROM tmp_table
      """.stripMargin)
    sql(
      """
        |INSERT OVERWRITE TABLE table_with_partition
        |partition (p1='a',p2='b',p3='c',p4='c',p5='4')
        |SELECT 'blarr' FROM tmp_table
      """.stripMargin)
    def listFolders(path: File, acc: List[String]): List[List[String]] = {
      val dir = path.listFiles()
      val folders = dir.filter { e => e.isDirectory && !e.getName().startsWith(stagingDir) }.toList
      if (folders.isEmpty) {
        List(acc.reverse)
      } else {
        folders.flatMap(x => listFolders(x, x.getName :: acc))
      }
    }
    val expected = List(
      "p1=a"::"p2=b"::"p3=c"::"p4=c"::"p5=2"::Nil,
      "p1=a"::"p2=b"::"p3=c"::"p4=c"::"p5=3"::Nil,
      "p1=a"::"p2=b"::"p3=c"::"p4=c"::"p5=1"::Nil,
      "p1=a"::"p2=b"::"p3=c"::"p4=c"::"p5=4"::Nil
    )
    assert(listFolders(tmpDir, List()).sortBy(_.toString()) === expected.sortBy(_.toString))
    sql("DROP TABLE table_with_partition")
    sql("DROP TABLE tmp_table")
  }

  testPartitionedTable("INSERT OVERWRITE - partition IF NOT EXISTS") { tableName =>
    val selQuery = s"select a, b, c, d from $tableName"
    sql(
      s"""
         |INSERT OVERWRITE TABLE $tableName
         |partition (b=2, c=3)
         |SELECT 1, 4
        """.stripMargin)
    checkAnswer(sql(selQuery), Row(1, 2, 3, 4))

    sql(
      s"""
         |INSERT OVERWRITE TABLE $tableName
         |partition (b=2, c=3)
         |SELECT 5, 6
        """.stripMargin)
    checkAnswer(sql(selQuery), Row(5, 2, 3, 6))

    val e = intercept[ParseException] {
      sql(
        s"""
           |INSERT OVERWRITE TABLE $tableName
           |partition (b=2, c) IF NOT EXISTS
           |SELECT 7, 8, 3
          """.stripMargin)
    }
    assert(e.getMessage.contains("IF NOT EXISTS with dynamic partitions: c"))

    // If the partition already exists, the insert will overwrite the data
    // unless users specify IF NOT EXISTS
    sql(
      s"""
         |INSERT OVERWRITE TABLE $tableName
         |partition (b=2, c=3) IF NOT EXISTS
         |SELECT 9, 10
        """.stripMargin)
    checkAnswer(sql(selQuery), Row(5, 2, 3, 6))

    // ADD PARTITION has the same effect, even if no actual data is inserted.
    sql(s"ALTER TABLE $tableName ADD PARTITION (b=21, c=31)")
    sql(
      s"""
         |INSERT OVERWRITE TABLE $tableName
         |partition (b=21, c=31) IF NOT EXISTS
         |SELECT 20, 24
        """.stripMargin)
    checkAnswer(sql(selQuery), Row(5, 2, 3, 6))
  }

  test("Insert ArrayType.containsNull == false") {
    val schema = StructType(Seq(
      StructField("a", ArrayType(StringType, containsNull = false))))
    val rowRDD = spark.sparkContext.parallelize((1 to 100).map(i => Row(Seq(s"value$i"))))
    val df = spark.createDataFrame(rowRDD, schema)
    df.createOrReplaceTempView("tableWithArrayValue")
    sql("CREATE TABLE hiveTableWithArrayValue(a Array <STRING>)")
    sql("INSERT OVERWRITE TABLE hiveTableWithArrayValue SELECT a FROM tableWithArrayValue")

    checkAnswer(
      sql("SELECT * FROM hiveTableWithArrayValue"),
      rowRDD.collect().toSeq)

    sql("DROP TABLE hiveTableWithArrayValue")
  }

  test("Insert MapType.valueContainsNull == false") {
    val schema = StructType(Seq(
      StructField("m", MapType(StringType, StringType, valueContainsNull = false))))
    val rowRDD = spark.sparkContext.parallelize(
      (1 to 100).map(i => Row(Map(s"key$i" -> s"value$i"))))
    val df = spark.createDataFrame(rowRDD, schema)
    df.createOrReplaceTempView("tableWithMapValue")
    sql("CREATE TABLE hiveTableWithMapValue(m Map <STRING, STRING>)")
    sql("INSERT OVERWRITE TABLE hiveTableWithMapValue SELECT m FROM tableWithMapValue")

    checkAnswer(
      sql("SELECT * FROM hiveTableWithMapValue"),
      rowRDD.collect().toSeq)

    sql("DROP TABLE hiveTableWithMapValue")
  }

  test("Insert StructType.fields.exists(_.nullable == false)") {
    val schema = StructType(Seq(
      StructField("s", StructType(Seq(StructField("f", StringType, nullable = false))))))
    val rowRDD = spark.sparkContext.parallelize(
      (1 to 100).map(i => Row(Row(s"value$i"))))
    val df = spark.createDataFrame(rowRDD, schema)
    df.createOrReplaceTempView("tableWithStructValue")
    sql("CREATE TABLE hiveTableWithStructValue(s Struct <f: STRING>)")
    sql("INSERT OVERWRITE TABLE hiveTableWithStructValue SELECT s FROM tableWithStructValue")

    checkAnswer(
      sql("SELECT * FROM hiveTableWithStructValue"),
      rowRDD.collect().toSeq)

    sql("DROP TABLE hiveTableWithStructValue")
  }

  test("Test partition mode = strict") {
    withSQLConf(("hive.exec.dynamic.partition.mode", "strict")) {
      withTable("partitioned") {
        sql("CREATE TABLE partitioned (id bigint, data string) USING hive " +
          "PARTITIONED BY (part string)")
        val data = (1 to 10).map(i => (i, s"data-$i", if ((i % 2) == 0) "even" else "odd"))
          .toDF("id", "data", "part")

        intercept[SparkException] {
          data.write.insertInto("partitioned")
        }
      }
    }
  }

  test("Detect table partitioning") {
    withSQLConf(("hive.exec.dynamic.partition.mode", "nonstrict")) {
      withTable("source", "partitioned") {
        sql("CREATE TABLE source (id bigint, data string, part string)")
        val data = (1 to 10).map(i => (i, s"data-$i", if ((i % 2) == 0) "even" else "odd")).toDF()

        data.write.insertInto("source")
        checkAnswer(sql("SELECT * FROM source"), data.collect().toSeq)

        sql("CREATE TABLE partitioned (id bigint, data string) PARTITIONED BY (part string)")
        // this will pick up the output partitioning from the table definition
        spark.table("source").write.insertInto("partitioned")

        checkAnswer(sql("SELECT * FROM partitioned"), data.collect().toSeq)
      }
    }
  }

  private def testPartitionedHiveSerDeTable(testName: String)(f: String => Unit): Unit = {
    test(s"Hive SerDe table - $testName") {
      val hiveTable = "hive_table"

      withTable(hiveTable) {
        withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
          sql(
            s"""
              |CREATE TABLE $hiveTable (a INT, d INT)
              |PARTITIONED BY (b INT, c INT) STORED AS TEXTFILE
            """.stripMargin)
          f(hiveTable)
        }
      }
    }
  }

  private def testPartitionedDataSourceTable(testName: String)(f: String => Unit): Unit = {
    test(s"Data source table - $testName") {
      val dsTable = "ds_table"

      withTable(dsTable) {
        sql(
          s"""
             |CREATE TABLE $dsTable (a INT, b INT, c INT, d INT)
             |USING PARQUET PARTITIONED BY (b, c)
           """.stripMargin)
        f(dsTable)
      }
    }
  }

  private def testPartitionedTable(testName: String)(f: String => Unit): Unit = {
    testPartitionedHiveSerDeTable(testName)(f)
    testPartitionedDataSourceTable(testName)(f)
  }

  testPartitionedTable("partitionBy() can't be used together with insertInto()") { tableName =>
    checkError(
      exception = intercept[AnalysisException] {
        Seq((1, 2, 3, 4)).toDF("a", "b", "c", "d").write.partitionBy("b", "c").insertInto(tableName)
      },
      condition = "PARTITION_BY_NOT_ALLOWED_WITH_INSERT_INTO",
      parameters = Map("tableName" -> tableName)
    )
  }

  testPartitionedTable(
    "SPARK-16036: better error message when insert into a table with mismatch schema") {
    tableName =>
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"INSERT INTO TABLE $tableName PARTITION(b=1, c=2) SELECT 1, 2, 3")
        },
        condition = "INSERT_PARTITION_COLUMN_ARITY_MISMATCH",
        parameters = Map(
          "staticPartCols" -> "`b`, `c`",
          "tableColumns" -> "`a`, `d`, `b`, `c`",
          "dataColumns" -> "`1`, `2`, `3`",
          "tableName" -> s"`spark_catalog`.`default`.`${tableName}`")
      )
  }

  testPartitionedTable("SPARK-16037: INSERT statement should match columns by position") {
    tableName =>
      withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
        sql(s"INSERT INTO TABLE $tableName SELECT 1, 4, 2 AS c, 3 AS b")
        checkAnswer(sql(s"SELECT a, b, c, d FROM $tableName"), Row(1, 2, 3, 4))
        sql(s"INSERT OVERWRITE TABLE $tableName SELECT 1, 4, 2, 3")
        checkAnswer(sql(s"SELECT a, b, c, 4 FROM $tableName"), Row(1, 2, 3, 4))
      }
  }

  testPartitionedTable("INSERT INTO a partitioned table (semantic and error handling)") {
    tableName =>
      withSQLConf(("hive.exec.dynamic.partition.mode", "nonstrict")) {
        sql(s"INSERT INTO TABLE $tableName PARTITION (b=2, c=3) SELECT 1, 4")

        sql(s"INSERT INTO TABLE $tableName PARTITION (b=6, c=7) SELECT 5, 8")

        sql(s"INSERT INTO TABLE $tableName PARTITION (c=11, b=10) SELECT 9, 12")

        // The data is missing a column. The default value for the missing column is null.
        sql(s"INSERT INTO TABLE $tableName PARTITION (c=15, b=16) (a) SELECT 13")

        // c is defined twice. Analyzer will complain.
        intercept[ParseException] {
          sql(s"INSERT INTO TABLE $tableName PARTITION (b=14, c=15, c=16) SELECT 13")
        }

        // d is not a partitioning column.
        intercept[AnalysisException] {
          sql(s"INSERT INTO TABLE $tableName PARTITION (b=14, c=15, d=16) SELECT 13, 14")
        }

        // d is not a partitioning column. The total number of columns is correct.
        intercept[AnalysisException] {
          sql(s"INSERT INTO TABLE $tableName PARTITION (b=14, c=15, d=16) SELECT 13")
        }

        // d is not a partitioning column.
        intercept[AnalysisException] {
          sql(s"INSERT INTO TABLE $tableName PARTITION (b=15, d=15) SELECT 13, 14")
        }

        // The statement is missing a column.
        intercept[AnalysisException] {
          sql(s"INSERT INTO TABLE $tableName PARTITION (b=15) SELECT 13, 14")
        }

        // The statement is missing a column.
        intercept[AnalysisException] {
          sql(s"INSERT INTO TABLE $tableName PARTITION (b=15) SELECT 13, 14, 16")
        }

        sql(s"INSERT INTO TABLE $tableName PARTITION (b=14, c) SELECT 13, 16, 15")

        // Dynamic partitioning columns need to be after static partitioning columns.
        intercept[AnalysisException] {
          sql(s"INSERT INTO TABLE $tableName PARTITION (b, c=19) SELECT 17, 20, 18")
        }

        sql(s"INSERT INTO TABLE $tableName PARTITION (b, c) SELECT 17, 20, 18, 19")

        sql(s"INSERT INTO TABLE $tableName PARTITION (c, b) SELECT 21, 24, 22, 23")

        sql(s"INSERT INTO TABLE $tableName SELECT 25, 28, 26, 27")

        checkAnswer(
          sql(s"SELECT a, b, c, d FROM $tableName"),
          Row(1, 2, 3, 4) ::
            Row(5, 6, 7, 8) ::
            Row(9, 10, 11, 12) ::
            Row(13, 14, 15, 16) ::
            Row(13, 16, 15, null) ::
            Row(17, 18, 19, 20) ::
            Row(21, 22, 23, 24) ::
            Row(25, 26, 27, 28) :: Nil
        )
      }
  }

  testPartitionedTable("SPARK-54971: INSERT WITH SCHEMA EVOLUTION is currently unsupported") {
    tableName =>
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"INSERT WITH SCHEMA EVOLUTION INTO TABLE $tableName SELECT 25, 26, 27, 28")
        },
        condition = "UNSUPPORTED_INSERT_WITH_SCHEMA_EVOLUTION"
      )

      checkError(
        exception = intercept[AnalysisException] {
          sql(s"INSERT WITH SCHEMA EVOLUTION INTO TABLE $tableName SELECT 25, 26, 27, 28, 29")
        },
        condition = "UNSUPPORTED_INSERT_WITH_SCHEMA_EVOLUTION"
      )

      checkError(
        exception = intercept[AnalysisException] {
          sql(s"INSERT WITH SCHEMA EVOLUTION INTO TABLE $tableName SELECT 25, 26, 27, (28, 29)")
        },
        condition = "UNSUPPORTED_INSERT_WITH_SCHEMA_EVOLUTION"
      )
  }

  testPartitionedTable("INSERT INTO ... REPLACE ON is currently unsupported") {
    tableName =>
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"INSERT INTO $tableName AS t REPLACE ON t.a = 1 " +
            s"SELECT 25, 26, 27, 28")
        },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        sqlState = "0A000",
        parameters = Map(
          "tableName" -> s"`spark_catalog`.`default`.`$tableName`",
          "operation" -> "INSERT INTO ... REPLACE ON/USING")
      )
  }

  testPartitionedTable("INSERT INTO ... REPLACE USING is currently unsupported") {
    tableName =>
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"INSERT INTO $tableName AS t REPLACE USING (a) " +
            s"SELECT 25, 26, 27, 28")
        },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        sqlState = "0A000",
        parameters = Map(
          "tableName" -> s"`spark_catalog`.`default`.`$tableName`",
          "operation" -> "INSERT INTO ... REPLACE ON/USING")
      )
  }

  testPartitionedTable("insertInto() should match columns by position and ignore column names") {
    tableName =>
      withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
        // Columns `df.c` and `df.d` are resolved by position, and thus mapped to partition columns
        // `b` and `c` of the target table.
        val df = Seq((1, 2, 3, 4)).toDF("a", "b", "c", "d")
        df.write.insertInto(tableName)

        checkAnswer(
          sql(s"SELECT a, b, c, d FROM $tableName"),
          Row(1, 3, 4, 2)
        )
      }
  }

  testPartitionedTable("insertInto() should match unnamed columns by position") {
    tableName =>
      withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
        // Columns `c + 1` and `d + 1` are resolved by position, and thus mapped to partition
        // columns `b` and `c` of the target table.
        val df = Seq((1, 2, 3, 4)).toDF("a", "b", "c", "d")
        df.select($"a" + 1, $"b" + 1, $"c" + 1, $"d" + 1).write.insertInto(tableName)

        checkAnswer(
          sql(s"SELECT a, b, c, d FROM $tableName"),
          Row(2, 4, 5, 3)
        )
      }
  }

  testPartitionedTable("insertInto() should reject missing columns if null default is disabled") {
    tableName =>
      withTable("t") {
        sql("CREATE TABLE t (a INT, b INT)")
        withSQLConf(SQLConf.USE_NULLS_FOR_MISSING_DEFAULT_COLUMN_VALUES.key -> "false") {
          intercept[AnalysisException] {
            spark.table("t").write.insertInto(tableName)
          }
        }
      }
  }

  testPartitionedTable("insertInto() should reject extra columns") {
    tableName =>
      withTable("t") {
        sql("CREATE TABLE t (a INT, b INT, c INT, d INT, e INT)")

        intercept[AnalysisException] {
          spark.table("t").write.insertInto(tableName)
        }
      }
  }

  private def testBucketedTable(testName: String)(f: String => Unit): Unit = {
    test(s"Hive SerDe table - $testName") {
      val hiveTable = "hive_table"

      withTable(hiveTable) {
        withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
          sql(
            s"""
               |CREATE TABLE $hiveTable (a INT, d INT)
               |PARTITIONED BY (b INT, c INT)
               |CLUSTERED BY(a)
               |SORTED BY(a, d) INTO 256 BUCKETS
               |STORED AS TEXTFILE
            """.stripMargin)
          f(hiveTable)
        }
      }
    }
  }

  Seq("true", "false").foreach { enableHiveEnforce =>
    withSQLConf("hive.enforce.bucketing" -> enableHiveEnforce,
        "hive.enforce.sorting" -> enableHiveEnforce) {
      testBucketedTable(s"INSERT should NOT fail if strict bucketing is $enableHiveEnforce") {
        tableName =>
          sql(s"INSERT INTO TABLE $tableName SELECT 1, 4, 2 AS c, 3 AS b")
          checkAnswer(sql(s"SELECT a, b, c, d FROM $tableName"), Row(1, 2, 3, 4))
      }
    }
  }

  test("SPARK-20594: hive.exec.stagingdir was deleted by Hive") {
    // Set hive.exec.stagingdir under the table directory without start with ".".
    withSQLConf("hive.exec.stagingdir" -> "./test") {
      withTable("test_table") {
        sql("CREATE TABLE test_table (key int)")
        sql("INSERT OVERWRITE TABLE test_table SELECT 1")
        checkAnswer(sql("SELECT * FROM test_table"), Row(1))
      }
    }
  }

  test("SPARK-27552: hive.exec.stagingdir is invalid on Windows OS") {
    val conf = spark.sessionState.newHadoopConf()
    val inputPath = new Path("/tmp/b/c")
    var stagingDir = "tmp/b"
    val hiveTempPath = new HiveTempPath(null, conf, null)
    var path = hiveTempPath.getStagingDir(inputPath, stagingDir)
    assert(path.toString.indexOf("/tmp/b_hive_") != -1)

    stagingDir = "tmp/b/c"
    path = hiveTempPath.getStagingDir(inputPath, stagingDir)
    assert(path.toString.indexOf("/tmp/b/c/.hive-staging_hive_") != -1)

    stagingDir = "d/e"
    path = hiveTempPath.getStagingDir(inputPath, stagingDir)
    assert(path.toString.indexOf("/tmp/b/c/.hive-staging_hive_") != -1)

    stagingDir = ".d/e"
    path = hiveTempPath.getStagingDir(inputPath, stagingDir)
    assert(path.toString.indexOf("/tmp/b/c/.d/e_hive_") != -1)

    stagingDir = "/tmp/c/"
    path = hiveTempPath.getStagingDir(inputPath, stagingDir)
    assert(path.toString.indexOf("/tmp/c_hive_") != -1)
  }

  test("insert overwrite to dir from hive metastore table") {
    withTempDir { dir =>
      val path = dir.toURI.getPath

      sql(s"INSERT OVERWRITE LOCAL DIRECTORY '${path}' SELECT * FROM src where key < 10")

      sql(
        s"""
           |INSERT OVERWRITE LOCAL DIRECTORY '${path}'
           |STORED AS orc
           |SELECT * FROM src where key < 10
         """.stripMargin)

      // use orc data source to check the data of path is right.
      withTempView("orc_source") {
        sql(
          s"""
             |CREATE TEMPORARY VIEW orc_source
             |USING org.apache.spark.sql.hive.orc
             |OPTIONS (
             |  PATH '${dir.getCanonicalPath}'
             |)
           """.stripMargin)

        checkAnswer(
          sql("select * from orc_source"),
          sql("select * from src where key < 10"))
      }
    }
  }

  test("insert overwrite to local dir from temp table") {
    withTempView("test_insert_table") {
      spark.range(10).selectExpr("id", "id AS str").createOrReplaceTempView("test_insert_table")

      withTempDir { dir =>
        val path = dir.toURI.getPath

        sql(
          s"""
             |INSERT OVERWRITE LOCAL DIRECTORY '${path}'
             |ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
             |SELECT * FROM test_insert_table
           """.stripMargin)

        sql(
          s"""
             |INSERT OVERWRITE LOCAL DIRECTORY '${path}'
             |STORED AS orc
             |SELECT * FROM test_insert_table
           """.stripMargin)

        // use orc data source to check the data of path is right.
        checkAnswer(
          spark.read.orc(dir.getCanonicalPath),
          sql("select * from test_insert_table"))
      }
    }
  }

  test("SPARK-57556: TIME type is unsupported when writing to a Hive serde directory") {
    // Disable native data source conversion so that the write goes through the Hive serde
    // path (HiveFileFormat) instead of a native data source that may support TIME.
    withSQLConf(HiveUtils.CONVERT_METASTORE_INSERT_DIR.key -> "false") {
      withTempDir { dir =>
        // InsertIntoHiveDirCommand wraps the failure in a SparkException, so assert on the cause.
        val e = intercept[SparkException] {
          sql(
            s"""
               |INSERT OVERWRITE LOCAL DIRECTORY '${dir.toURI.getPath}'
               |STORED AS PARQUET
               |SELECT TIME'12:01:02' AS c
             """.stripMargin)
        }
        checkError(
          exception = e.getCause.asInstanceOf[AnalysisException],
          condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
          parameters = Map(
            "columnName" -> "`c`",
            "columnType" -> s"\"${TimeType().sql}\"",
            "format" -> "Hive"))
      }
    }
  }

  test("SPARK-57815: nanosecond timestamp is unsupported when writing to a Hive serde directory") {
    // Disable native data source conversion so that the write goes through the Hive serde path
    // (HiveFileFormat) instead of a native data source that supports nanosecond timestamps.
    withSQLConf(
        HiveUtils.CONVERT_METASTORE_INSERT_DIR.key -> "false",
        SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      Seq("ORC", "PARQUET").foreach { fileFormat =>
        Seq(
          "TIMESTAMP_NTZ(9)" -> TimestampNTZNanosType(9),
          "TIMESTAMP_LTZ(9)" -> TimestampLTZNanosType(9)).foreach { case (typeStr, dt) =>
          withTempDir { dir =>
            // InsertIntoHiveDirCommand wraps the failure in a SparkException, so assert on the
            // cause. Rejecting here avoids a silent downgrade to microsecond precision.
            val e = intercept[SparkException] {
              sql(
                s"""
                   |INSERT OVERWRITE LOCAL DIRECTORY '${dir.toURI.getPath}'
                   |STORED AS $fileFormat
                   |SELECT CAST('2025-01-06 12:30:45.123456789' AS $typeStr) AS c
                 """.stripMargin)
            }
            checkError(
              exception = e.getCause.asInstanceOf[AnalysisException],
              condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
              parameters = Map(
                "columnName" -> "`c`",
                "columnType" -> s"\"${dt.sql}\"",
                "format" -> "Hive"))
          }
        }
      }
    }
  }

  test("SPARK-60519: geospatial types are unsupported when writing to a Hive serde directory") {
    // WKB of POINT(1 2).
    val wkb = "0101000000000000000000F03F0000000000000040"
    // Disable native data source conversion so that PARQUET and ORC also go through the Hive
    // serde path (HiveFileFormat) like TEXTFILE.
    withSQLConf(HiveUtils.CONVERT_METASTORE_INSERT_DIR.key -> "false") {
      Seq("TEXTFILE", "PARQUET", "ORC").foreach { fileFormat =>
        Seq(
          s"ST_GeomFromWKB(X'$wkb', 4326)" -> GeometryType(4326),
          s"ST_GeogFromWKB(X'$wkb')" -> GeographyType(4326),
          s"ARRAY(ST_GeomFromWKB(X'$wkb', 4326))" -> ArrayType(GeometryType(4326))
        ).foreach { case (expr, dt) =>
          withTempDir { dir =>
            // InsertIntoHiveDirCommand wraps the failure in a SparkException, so assert on the
            // cause.
            val e = intercept[SparkException] {
              sql(
                s"""
                   |INSERT OVERWRITE LOCAL DIRECTORY '${dir.toURI.getPath}'
                   |STORED AS $fileFormat
                   |SELECT $expr AS c
                 """.stripMargin)
            }
            checkError(
              exception = e.getCause.asInstanceOf[AnalysisException],
              condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
              parameters = Map(
                "columnName" -> "`c`",
                "columnType" -> s"\"${dt.sql}\"",
                "format" -> "Hive"))
          }
        }
      }
    }
  }

  test("SPARK-60545: TIMESTAMP_NTZ type is unsupported when writing to a Hive serde directory") {
    // Disable native data source conversion so that PARQUET and ORC also go through the Hive
    // serde path (HiveFileFormat) like TEXTFILE.
    withSQLConf(HiveUtils.CONVERT_METASTORE_INSERT_DIR.key -> "false") {
      Seq("TEXTFILE", "PARQUET", "ORC").foreach { fileFormat =>
        Seq(
          "TIMESTAMP_NTZ'2026-01-01 00:00:00'" -> "TIMESTAMP_NTZ",
          "ARRAY(TIMESTAMP_NTZ'2026-01-01 00:00:00')" -> "ARRAY<TIMESTAMP_NTZ>"
        ).foreach { case (expr, columnType) =>
          withTempDir { dir =>
            // InsertIntoHiveDirCommand wraps the failure in a SparkException, so assert on the
            // cause.
            val e = intercept[SparkException] {
              sql(
                s"""
                   |INSERT OVERWRITE LOCAL DIRECTORY '${dir.toURI.getPath}'
                   |STORED AS $fileFormat
                   |SELECT $expr AS c
                 """.stripMargin)
            }
            checkError(
              exception = e.getCause.asInstanceOf[AnalysisException],
              condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
              parameters = Map(
                "columnName" -> "`c`",
                "columnType" -> s""""$columnType"""",
                "format" -> "Hive"))
          }
        }
      }
    }
  }

  test("SPARK-60565: Write collated strings to a Hive serde directory") {
    withTempDir { dir =>
      sql(
        s"""
           |INSERT OVERWRITE LOCAL DIRECTORY '${dir.toURI.getPath}'
           |ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' COLLECTION ITEMS TERMINATED BY ':'
           |SELECT 'a' COLLATE UNICODE_CI AS c1, ARRAY('b' COLLATE UNICODE_CI, 'c') AS c2
         """.stripMargin)
      checkAnswer(spark.read.text(dir.getCanonicalPath), Row("a,b:c"))
    }
  }

  test("insert overwrite to dir from temp table") {
    withTempView("test_insert_table") {
      spark.range(10).selectExpr("id", "id AS str").createOrReplaceTempView("test_insert_table")

      withTempDir { dir =>
        val pathUri = dir.toURI

        sql(
          s"""
             |INSERT OVERWRITE DIRECTORY '${pathUri}'
             |ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
             |SELECT * FROM test_insert_table
           """.stripMargin)

        sql(
          s"""
             |INSERT OVERWRITE DIRECTORY '${pathUri}'
             |STORED AS orc
             |SELECT * FROM test_insert_table
           """.stripMargin)

        // use orc data source to check the data of path is right.
        checkAnswer(
          spark.read.orc(dir.getCanonicalPath),
          sql("select * from test_insert_table"))
      }
    }
  }

  test("multi insert overwrite to dir") {
    withTempView("test_insert_table") {
      spark.range(10).selectExpr("id", "id AS str").createOrReplaceTempView("test_insert_table")

      withTempDir { dir =>
        val pathUri = dir.toURI

        withTempDir { dir2 =>
          val pathUri2 = dir2.toURI

          sql(
            s"""
               |FROM test_insert_table
               |INSERT OVERWRITE DIRECTORY '${pathUri}'
               |STORED AS orc
               |SELECT id
               |INSERT OVERWRITE DIRECTORY '${pathUri2}'
               |STORED AS orc
               |SELECT *
             """.stripMargin)

          // use orc data source to check the data of path is right.
          checkAnswer(
            spark.read.orc(dir.getCanonicalPath),
            sql("select id from test_insert_table"))

          checkAnswer(
            spark.read.orc(dir2.getCanonicalPath),
            sql("select * from test_insert_table"))
        }
      }
    }
  }

  test("insert overwrite to dir to illegal path") {
    withTempView("test_insert_table") {
      spark.range(10).selectExpr("id", "id AS str").createOrReplaceTempView("test_insert_table")

      val e = intercept[IllegalArgumentException] {
        sql(
          s"""
             |INSERT OVERWRITE LOCAL DIRECTORY 'abc://a'
             |ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
             |SELECT * FROM test_insert_table
           """.stripMargin)
      }.getMessage

      assert(e.contains("Wrong FS: abc://a, expected: file:///"))
    }
  }

  test("insert overwrite to dir with mixed syntax") {
    withTempView("test_insert_table") {
      spark.range(10).selectExpr("id", "id AS str").createOrReplaceTempView("test_insert_table")
      checkError(
        exception = intercept[ParseException] { sql(
          s"""INSERT OVERWRITE DIRECTORY 'file://tmp'
             |USING json
             |ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
             |SELECT * FROM test_insert_table""".stripMargin)
        },
        condition = "PARSE_SYNTAX_ERROR",
        parameters = Map("error" -> "'ROW'", "hint" -> ""))
    }
  }

  test("insert overwrite to dir with multi inserts") {
    withTempView("test_insert_table") {
      spark.range(10).selectExpr("id", "id AS str").createOrReplaceTempView("test_insert_table")
      checkError(
        exception = intercept[ParseException] {
          sql(
            s"""INSERT OVERWRITE DIRECTORY 'file://tmp2'
               |USING json
               |ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
               |SELECT * FROM test_insert_table
               |INSERT OVERWRITE DIRECTORY 'file://tmp2'
               |USING json
               |ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
               |SELECT * FROM test_insert_table""".stripMargin)
        },
        condition = "PARSE_SYNTAX_ERROR",
        parameters = Map("error" -> "'ROW'", "hint" -> ""))
    }
  }

  test("multi-insert rejects archiving rows of a Hive text table that an earlier clause prunes") {
    withTable("events", "events_archive") {
      // Hive serde text tables are written by InsertIntoHiveTable and read as HiveTableRelation.
      sql("CREATE TABLE events (id INT, d STRING) USING hive")
      sql("CREATE TABLE events_archive (id INT, d STRING) USING hive")
      sql("INSERT INTO events VALUES (1, '2026-01-01'), (2, '2026-06-01')")
      // The archiving clause runs after the overwrite, so it would not find the old rows.
      checkError(
        exception = intercept[AnalysisException] {
          sql(
            """FROM events
              |INSERT OVERWRITE TABLE events SELECT * WHERE d >= '2026-03-01'
              |INSERT INTO events_archive SELECT * WHERE d < '2026-03-01'
              |""".stripMargin)
        },
        condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
        sqlState = Some("42809"),
        parameters = Map(
          "relation" -> "`spark_catalog`.`default`.`events`",
          "readingClause" -> "2",
          "writingClause" -> "1"))
      checkAnswer(spark.table("events"), Seq(Row(1, "2026-01-01"), Row(2, "2026-06-01")))
      checkAnswer(spark.table("events_archive"), Nil)

      sql(
        """FROM events
          |INSERT INTO events_archive SELECT * WHERE d < '2026-03-01'
          |INSERT OVERWRITE TABLE events SELECT * WHERE d >= '2026-03-01'
          |""".stripMargin)
      checkAnswer(spark.table("events"), Row(2, "2026-06-01"))
      checkAnswer(spark.table("events_archive"), Row(1, "2026-01-01"))
    }
  }

  private def checkMultiInsertReadAfterWrite(
      query: String,
      relation: String,
      readingClause: Int,
      writingClause: Int): Unit = {
    checkError(
      exception = intercept[AnalysisException](sql(query)),
      condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
      sqlState = Some("42809"),
      parameters = Map(
        "relation" -> relation,
        "readingClause" -> readingClause.toString,
        "writingClause" -> writingClause.toString))
  }

  // Creates the Hive serde text tables t1 = (1), (2), t2 = (3) and an empty t3, which are written
  // by InsertIntoHiveTable and read as HiveTableRelation.
  private def withHiveTextMultiInsertTables(f: => Unit): Unit = {
    withTable("t1", "t2", "t3") {
      Seq("t1", "t2", "t3").foreach(t => sql(s"CREATE TABLE $t (i INT) STORED AS TEXTFILE"))
      sql("INSERT INTO t1 VALUES (1), (2)")
      sql("INSERT INTO t2 VALUES (3)")
      val insertPlan = spark.sessionState.executePlan(
        spark.sessionState.sqlParser.parsePlan("INSERT INTO t3 SELECT i FROM t1"),
        CommandExecutionMode.SKIP).analyzed
      assert(insertPlan.exists {
        case i: InsertIntoHiveTable => i.query.exists(_.isInstanceOf[HiveTableRelation])
        case _ => false
      })
      f
    }
  }

  // The shapes of the multi-insert tests of SQLInsertTestSuite on Hive serde text tables.
  // HiveSQLInsertTestSuite runs them on Parquet tables that Spark converts to file source
  // relations.
  Seq(
    ("that reads the source an earlier clause appends to",
      "FROM t1 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i", 2, 1),
    ("whose subquery reads a table an earlier clause writes",
      "FROM t2 INSERT INTO t1 SELECT i " +
        "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM t1)", 2, 1),
    ("that reads an earlier clause's target through a view",
      "FROM t2 INSERT INTO t3 SELECT i INSERT INTO t1 SELECT i " +
        "INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM v)", 3, 2)
  ).foreach { case (shape, query, readingClause, writingClause) =>
    test(s"multi-insert rejects a clause $shape on Hive text tables") {
      withHiveTextMultiInsertTables {
        withTempView("v") {
          sql("CREATE TEMPORARY VIEW v AS SELECT i FROM t1")
          checkMultiInsertReadAfterWrite(
            query, "`spark_catalog`.`default`.`t1`", readingClause, writingClause)
        }
        checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
        checkAnswer(spark.table("t2"), Row(3))
        checkAnswer(spark.table("t3"), Nil)
      }
    }
  }

  test("multi-insert allows a clause to read a table that only a later clause writes on Hive " +
      "text tables") {
    withHiveTextMultiInsertTables {
      sql("FROM t1 INSERT INTO t3 SELECT i INSERT INTO t1 SELECT i + 10")
      checkAnswer(spark.table("t3"), Seq(Row(1), Row(2)))
      checkAnswer(spark.table("t1"), Seq(Row(1), Row(2), Row(11), Row(12)))
    }
  }

  test("multi-insert allows several clauses to write the same table on Hive text tables") {
    withHiveTextMultiInsertTables {
      sql("FROM t1 INSERT INTO t3 SELECT i WHERE i < 2 INSERT INTO t3 SELECT i * 10 WHERE i >= 2")
      checkAnswer(spark.table("t3"), Seq(Row(1), Row(20)))
    }
  }

  test("multi-insert runs a clause that reads an earlier clause's target under the legacy conf " +
      "on Hive text tables") {
    withSQLConf(SQLConf.LEGACY_ALLOW_MULTI_INSERT_READ_AFTER_WRITE.key -> "true") {
      withHiveTextMultiInsertTables {
        // The second clause reads t1 after the first clause appended to it, as it did before the
        // check was added, so the contents of t3 are not checked.
        sql("FROM t1 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i")
        checkAnswer(spark.table("t1"), Seq(Row(1), Row(1), Row(2), Row(2)))
      }
    }
  }

  test("multi-insert rejects a clause that reads a Hive table at the location that an earlier " +
      "clause writes") {
    withTable("events", "events_alias", "events_archive") {
      sql("CREATE TABLE events (id INT, d STRING) STORED AS TEXTFILE")
      sql("CREATE TABLE events_archive (id INT, d STRING) STORED AS TEXTFILE")
      sql("INSERT INTO events VALUES (1, '2026-01-01'), (2, '2026-06-01')")
      val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("events")).location
      sql("CREATE EXTERNAL TABLE events_alias (id INT, d STRING) STORED AS TEXTFILE " +
        s"LOCATION '$location'")
      // events_alias reads the files that the overwrite of events replaces.
      checkMultiInsertReadAfterWrite(
        """FROM events_alias
          |INSERT OVERWRITE TABLE events SELECT * WHERE d >= '2026-03-01'
          |INSERT INTO events_archive SELECT * WHERE d < '2026-03-01'
          |""".stripMargin,
        "`spark_catalog`.`default`.`events`",
        readingClause = 2,
        writingClause = 1)
      checkAnswer(spark.table("events"), Seq(Row(1, "2026-01-01"), Row(2, "2026-06-01")))
      checkAnswer(spark.table("events_alias"), Seq(Row(1, "2026-01-01"), Row(2, "2026-06-01")))
      checkAnswer(spark.table("events_archive"), Nil)
    }
  }

  test("multi-insert rejects a clause that reads by path a Hive table that an earlier clause " +
      "writes") {
    withTable("events", "events_archive") {
      sql("CREATE TABLE events (id INT, d STRING) STORED AS TEXTFILE")
      sql("CREATE TABLE events_archive (id INT, d STRING) STORED AS TEXTFILE")
      sql("INSERT INTO events VALUES (1, '2026-01-01')")
      val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("events")).location
      withTempView("src") {
        sql("CREATE TEMPORARY VIEW src AS SELECT * FROM VALUES (2, '2026-06-01') AS src(id, d)")
        checkMultiInsertReadAfterWrite(
          "FROM src INSERT INTO events SELECT * " +
            s"INSERT INTO events_archive SELECT * WHERE EXISTS (SELECT 1 FROM text.`$location`)",
          "`spark_catalog`.`default`.`events`",
          readingClause = 2,
          writingClause = 1)
      }
      checkAnswer(spark.table("events"), Row(1, "2026-01-01"))
      checkAnswer(spark.table("events_archive"), Nil)
    }
  }

  test("multi-insert rejects a clause that reads as a Hive table the location that an earlier " +
      "file source clause writes") {
    withTempDir { dir =>
      withTable("logs_text", "logs_hive", "logs_archive") {
        // A data source table and a Hive serde table over one directory.
        sql(s"CREATE TABLE logs_text (value STRING) USING text LOCATION '${dir.toURI}'")
        sql("CREATE EXTERNAL TABLE logs_hive (value STRING) STORED AS TEXTFILE " +
          s"LOCATION '${dir.toURI}'")
        sql("CREATE TABLE logs_archive (value STRING) STORED AS TEXTFILE")
        sql("INSERT INTO logs_text VALUES ('a')")
        checkMultiInsertReadAfterWrite(
          "FROM logs_hive INSERT INTO logs_text SELECT value INSERT INTO logs_archive SELECT value",
          "`spark_catalog`.`default`.`logs_text`",
          readingClause = 2,
          writingClause = 1)
        checkAnswer(spark.table("logs_hive"), Row("a"))
        checkAnswer(spark.table("logs_archive"), Nil)
      }
    }
  }

  test("multi-insert rejects a clause that reads a Hive text table that an earlier dynamic " +
      "partition overwrite writes") {
    withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
      withTable("p", "snap") {
        sql("CREATE TABLE p (id INT) PARTITIONED BY (d STRING) STORED AS TEXTFILE")
        sql("CREATE TABLE snap (id INT, d STRING) STORED AS TEXTFILE")
        sql("INSERT INTO p VALUES (1, 'a'), (2, 'b')")
        // The overwrite of p is an InsertIntoHiveTable with a dynamic partition.
        val overwrite = spark.sessionState.executePlan(
          spark.sessionState.sqlParser.parsePlan(
            "INSERT OVERWRITE TABLE p PARTITION (d) SELECT id, d FROM snap"),
          CommandExecutionMode.SKIP).analyzed
        assert(overwrite.exists {
          case i: InsertIntoHiveTable => i.partition == Map("d" -> None)
          case _ => false
        }, overwrite.treeString)
        checkMultiInsertReadAfterWrite(
          "FROM p INSERT OVERWRITE TABLE p PARTITION (d) SELECT id * 10, d " +
            "INSERT INTO snap SELECT id, d",
          "`spark_catalog`.`default`.`p`",
          readingClause = 2,
          writingClause = 1)
        checkAnswer(spark.table("p"), Seq(Row(1, "a"), Row(2, "b")))
        checkAnswer(spark.table("snap"), Nil)
      }
    }
  }

  test("insert overwrite to dir from non-existent table") {
    withTempDir { dir =>
      val path = dir.toURI.getPath
      val stmt = s"INSERT OVERWRITE LOCAL DIRECTORY '${path}' TABLE nonexistent"
      val e = intercept[AnalysisException] {
        sql(stmt)
      }
      checkErrorTableNotFound(e, "`nonexistent`",
        ExpectedContext("nonexistent", stmt.length - "nonexistent".length,
          stmt.length - 1))
    }
  }

  test("SPARK-21165: FileFormatWriter should only rely on attributes from analyzed plan") {
    withSQLConf(("hive.exec.dynamic.partition.mode", "nonstrict")) {
      withTable("tab1", "tab2") {
        Seq(("a", "b", 3)).toDF("word", "first", "length").write.saveAsTable("tab1")

        spark.sql(
          """
            |CREATE TABLE tab2 (word string, length int)
            |PARTITIONED BY (first string)
          """.stripMargin)

        spark.sql(
          """
            |INSERT INTO TABLE tab2 PARTITION(first)
            |SELECT word, length, cast(first as string) as first FROM tab1
          """.stripMargin)

        checkAnswer(spark.table("tab2"), Row("a", 3, "b"))
      }
    }
  }

  test("SPARK-26307: CTAS - INSERT a partitioned table using Hive serde") {
    withTable("tab1") {
      withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
        val df = Seq(("a", 100)).toDF("part", "id")
        df.write.format("hive").partitionBy("part").mode("overwrite").saveAsTable("tab1")
        df.write.format("hive").partitionBy("part").mode("append").saveAsTable("tab1")
      }
    }
  }


  Seq("LOCAL", "").foreach { local =>
    Seq(true, false).foreach { caseSensitivity =>
      Seq("orc", "parquet").foreach { format =>
        test(s"SPARK-25389 INSERT OVERWRITE $local DIRECTORY ... STORED AS with duplicated names" +
          s"(caseSensitivity=$caseSensitivity, format=$format)") {
          withTempDir { dir =>
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> s"$caseSensitivity") {
              val e = intercept[AnalysisException] {
                sql(
                  s"""
                     |INSERT OVERWRITE $local DIRECTORY '${dir.toURI}'
                     |STORED AS $format
                     |SELECT 'id', 'id2' ${if (caseSensitivity) "id" else "ID"}
                   """.stripMargin)
              }
              checkError(
                exception = e,
                condition = "COLUMN_ALREADY_EXISTS",
                parameters = Map("columnName" -> "`id`"))
            }
          }
        }
      }
    }
  }

  test("SPARK-30201 HiveOutputWriter standardOI should use ObjectInspectorCopyOption.DEFAULT") {
    withTable("t1", "t2") {
      withTempDir { dir =>
        val file = new File(dir, "test.hex")
        val hex = "AABBCC"
        Files.write(file.toPath, Hex.unhex(hex))
        val path = file.getParent
        sql(s"create table t1 (c string) STORED AS TEXTFILE location '$path'")
        checkAnswer(
          sql("select hex(c) from t1"),
          Row(hex)
        )

        sql("create table t2 as select c from t1")
        checkAnswer(
          sql("select hex(c) from t2"),
          Row(hex)
        )
      }
    }
  }

  test("SPARK-32508 " +
    "Disallow empty part col values in partition spec before static partition writing") {
    withTable("t1") {
      spark.sql(
        """
          |CREATE TABLE t1 (c1 int)
          |PARTITIONED BY (d string)
          """.stripMargin)

      checkError(
        exception = intercept[AnalysisException] {
          spark.sql(
            """
              |INSERT OVERWRITE TABLE t1 PARTITION(d='')
              |SELECT 1
            """.stripMargin)
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> "The spec ([d=Some()]) contains an empty partition column value")
      )
    }
  }

  test("SPARK-62801: INSERT and saveAsTable append into a converted Hive table reject an " +
      "empty partition value for a NOT NULL partition column") {
    withSQLConf(
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString,
      HiveUtils.CONVERT_METASTORE_PARQUET.key -> "true",
      HiveUtils.CONVERT_INSERTING_PARTITIONED_TABLE.key -> "true",
      "hive.exec.dynamic.partition.mode" -> "nonstrict") {
      withTable("t") {
        sql("CREATE TABLE t(i INT, p STRING NOT NULL) STORED AS PARQUET PARTITIONED BY (p)")
        val df = Seq((1, "")).toDF("i", "p")
        Seq(
          () => sql("INSERT INTO t SELECT 1, ''"),
          () => df.write.mode(SaveMode.Append).format("hive").partitionBy("p").saveAsTable("t")
        ).foreach { write =>
          checkError(
            exception = intercept[SparkRuntimeException](write()),
            condition = "INVALID_NOT_NULL_PARTITION_VALUE",
            parameters = Map("columnName" -> "`p`"))
        }
      }
    }
  }

  test("SPARK-62801: INSERT into a Hive serde table rejects an empty partition value for a " +
      "NOT NULL partition column when enforceNotNull is enabled") {
    withSQLConf(
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString,
      SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "true",
      "hive.exec.dynamic.partition.mode" -> "nonstrict") {
      withTable("t") {
        sql("CREATE TABLE t(i INT, p STRING NOT NULL) STORED AS TEXTFILE PARTITIONED BY (p)")
        checkError(
          exception = intercept[SparkRuntimeException] {
            sql("INSERT INTO t SELECT 1, ''")
          },
          condition = "INVALID_NOT_NULL_PARTITION_VALUE",
          parameters = Map("columnName" -> "`p`"))
      }
    }
  }

  test("SPARK-35531: Insert data with different cases of bucket column") {
    def testDefaultColumn: Unit = {
      withTable("test1") {
        Seq(true, false).foreach { isHiveTable =>
          val createSpark = if (isHiveTable) {
            """
              |CREATE TABLE TEST1(
              |v1 BIGINT,
              |s1 INT)
              |PARTITIONED BY (pk BIGINT)
              |CLUSTERED BY (v1)
              |SORTED BY (s1)
              |INTO 200 BUCKETS
              |STORED AS PARQUET
              |""".stripMargin
          } else {
            """
              |CREATE TABLE test1(
              |v1 BIGINT,
              |s1 INT)
              |USING PARQUET
              |PARTITIONED BY (pk BIGINT)
              |CLUSTERED BY (v1)
              |SORTED BY (s1)
              |INTO 200 BUCKETS
              |""".stripMargin
          }

          val insertString =
            """
              |INSERT INTO test1
              |SELECT * FROM VALUES(1,1,1)
              |""".stripMargin

          val dropString = "DROP TABLE IF EXISTS test1"

          sql(dropString)
          sql(createSpark.toLowerCase(Locale.ROOT))

          sql(insertString.toLowerCase(Locale.ROOT))
          sql(insertString.toUpperCase(Locale.ROOT))

          sql(dropString)
          sql(createSpark.toUpperCase(Locale.ROOT))

          sql(insertString.toLowerCase(Locale.ROOT))
          sql(insertString.toUpperCase(Locale.ROOT))
        }
      }
    }
    withSQLConf(SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "false") {
      testDefaultColumn
    }
    withSQLConf(SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true",
      SQLConf.USE_NULLS_FOR_MISSING_DEFAULT_COLUMN_VALUES.key -> "false") {
      testDefaultColumn
    }
    withSQLConf(SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true",
      SQLConf.USE_NULLS_FOR_MISSING_DEFAULT_COLUMN_VALUES.key -> "true") {
      testDefaultColumn
    }
  }

  test("SPARK-60360: INSERT OVERWRITE into a converted table keeps the existing data when " +
      "it fails on an invalid write option") {
    Seq("parquet" -> "parquet.compression", "orc" -> "orc.compress").foreach {
      case (format, compressionProperty) =>
        withTable("t") {
          sql(s"CREATE TABLE t (id INT) STORED AS $format")
          sql("INSERT INTO t VALUES (1)")
          sql(s"ALTER TABLE t SET TBLPROPERTIES ('$compressionProperty' = 'bogus')")
          assert(intercept[SparkThrowable](sql("INSERT OVERWRITE TABLE t SELECT 2"))
            .getCondition === "CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION")
          sql(s"ALTER TABLE t UNSET TBLPROPERTIES ('$compressionProperty')")
          checkAnswer(spark.table("t"), Row(1))
        }
    }
  }
}
