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

package org.apache.spark.sql.sources

import java.io.{File, IOException}
import java.nio.file.Files
import java.sql.Date
import java.time.{Duration, Period}

import org.apache.hadoop.fs.{FileAlreadyExistsException, FSDataOutputStream, Path, RawLocalFileSystem}

import org.apache.spark.{SparkArithmeticException, SparkException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.connector.{FakeV2Provider, FakeV2ProviderWithCustomSchema}
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.DataSourceUtils
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.{PartitionOverwriteMode, StoreAssignmentPolicy}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import org.apache.spark.tags.ExtendedSQLTest
import org.apache.spark.util.Utils

class SimpleInsertSource extends SchemaRelationProvider {
  override def createRelation(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      schema: StructType): BaseRelation = {
    SimpleInsert(schema)(sqlContext.sparkSession)
  }
}

case class SimpleInsert(userSpecifiedSchema: StructType)(@transient val sparkSession: SparkSession)
  extends BaseRelation with InsertableRelation {

  override def sqlContext: SQLContext = sparkSession.sqlContext

  override def schema: StructType = userSpecifiedSchema

  override def insert(input: DataFrame, overwrite: Boolean): Unit = {
    input.collect()
  }
}

class SimpleSaveSource extends SimpleInsertSource with CreatableRelationProvider {
  override def createRelation(
      sqlContext: SQLContext,
      mode: SaveMode,
      parameters: Map[String, String],
      data: DataFrame): BaseRelation = {
    data.collect()
    SimpleInsert(data.schema)(sqlContext.sparkSession)
  }
}

@ExtendedSQLTest
class InsertSuite extends DataSourceTest with SharedSparkSession {
  import testImplicits._

  private var path: File = null

  override def beforeAll(): Unit = {
    super.beforeAll()
    path = Utils.createTempDir()
    val ds = (1 to 10).map(i => s"""{"a":$i, "b":"str$i"}""").toDS()
    spark.read.json(ds).createOrReplaceTempView("jt")
    sql(
      s"""
        |CREATE TEMPORARY VIEW jsonTable (a int, b string)
        |USING org.apache.spark.sql.json.DefaultSource
        |OPTIONS (
        |  path '${path.toURI.toString}'
        |)
      """.stripMargin)
  }

  override def afterAll(): Unit = {
    try {
      spark.catalog.dropTempView("jsonTable")
      spark.catalog.dropTempView("jt")
      Utils.deleteRecursively(path)
    } finally {
      super.afterAll()
    }
  }

  test("Simple INSERT OVERWRITE a JSONRelation") {
    sql(
      s"""
        |INSERT OVERWRITE TABLE jsonTable SELECT a, b FROM jt
      """.stripMargin)

    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      (1 to 10).map(i => Row(i, s"str$i"))
    )
  }

  test("insert into a temp view that does not point to an insertable data source") {
    import testImplicits._
    withTempView("t1", "t2") {
      sql(
        """
          |CREATE TEMPORARY VIEW t1
          |USING org.apache.spark.sql.sources.SimpleScanSource
          |OPTIONS (
          |  From '1',
          |  To '10')
        """.stripMargin)
      sparkContext.parallelize(1 to 10).toDF("a").createOrReplaceTempView("t2")

      checkError(
        exception = intercept[AnalysisException] {
          sql("INSERT INTO TABLE t1 SELECT a FROM t2")
        },
        condition = "UNSUPPORTED_INSERT.NOT_ALLOWED",
        parameters = Map("relationId" -> "`SimpleScan(1,10)`")
      )
    }
  }

  test("UNSUPPORTED_INSERT.RDD_BASED: Inserting into an RDD-based table is not allowed") {
    import testImplicits._
    withTempView("t1") {
      sparkContext.parallelize(1 to 10).toDF("a").createOrReplaceTempView("t1")
      checkError(
        exception = intercept[AnalysisException] {
          sql("INSERT INTO TABLE t1 SELECT a FROM t1")
        },
        condition = "UNSUPPORTED_INSERT.RDD_BASED",
        parameters = Map.empty
      )
    }
  }

  test("UNSUPPORTED_INSERT.READ_FROM: Cannot insert into table that is also being read from") {
    withTempView("t1") {
      sql(
        """
          |CREATE TEMPORARY VIEW t1
          |USING org.apache.spark.sql.sources.SimpleScanSource
          |OPTIONS (
          |  From '1',
          |  To '10')
        """.stripMargin)
      checkError(
        exception = intercept[AnalysisException] {
          sql("INSERT INTO TABLE t1 SELECT * FROM t1")
        },
        condition = "UNSUPPORTED_INSERT.READ_FROM",
        parameters = Map("relationId" -> "`SimpleScan(1,10)`")
      )
    }
  }

  test("PreInsert casting and renaming") {
    sql(
      s"""
        |INSERT OVERWRITE TABLE jsonTable SELECT a * 2, a * 4 FROM jt
      """.stripMargin)

    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      (1 to 10).map(i => Row(i * 2, s"${i * 4}"))
    )

    sql(
      s"""
        |INSERT OVERWRITE TABLE jsonTable SELECT a * 4 AS A, a * 6 as c FROM jt
      """.stripMargin)

    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      (1 to 10).map(i => Row(i * 4, s"${i * 6}"))
    )
  }

  test("INSERT OVERWRITE a JSONRelation multiple times") {
    sql(
      s"""
         |INSERT OVERWRITE TABLE jsonTable SELECT a, b FROM jt
    """.stripMargin)
    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      (1 to 10).map(i => Row(i, s"str$i"))
    )

    // Writing the table to less part files.
    val rdd1 = sparkContext.parallelize((1 to 10).map(i => s"""{"a":$i, "b":"str$i"}"""), 5)
    spark.read.json(rdd1.toDS()).createOrReplaceTempView("jt1")
    sql(
      s"""
         |INSERT OVERWRITE TABLE jsonTable SELECT a, b FROM jt1
    """.stripMargin)
    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      (1 to 10).map(i => Row(i, s"str$i"))
    )

    // Writing the table to more part files.
    val rdd2 = sparkContext.parallelize((1 to 10).map(i => s"""{"a":$i, "b":"str$i"}"""), 10)
    spark.read.json(rdd2.toDS()).createOrReplaceTempView("jt2")
    sql(
      s"""
         |INSERT OVERWRITE TABLE jsonTable SELECT a, b FROM jt2
    """.stripMargin)
    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      (1 to 10).map(i => Row(i, s"str$i"))
    )

    sql(
      s"""
         |INSERT OVERWRITE TABLE jsonTable SELECT a * 10, b FROM jt1
    """.stripMargin)
    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      (1 to 10).map(i => Row(i * 10, s"str$i"))
    )

    spark.catalog.dropTempView("jt1")
    spark.catalog.dropTempView("jt2")
  }

  test("INSERT INTO JSONRelation for now") {
    sql(
      s"""
      |INSERT OVERWRITE TABLE jsonTable SELECT a, b FROM jt
    """.stripMargin)
    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      sql("SELECT a, b FROM jt").collect()
    )

    sql(
      s"""
         |INSERT INTO TABLE jsonTable SELECT a, b FROM jt
    """.stripMargin)
    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      sql("SELECT a, b FROM jt UNION ALL SELECT a, b FROM jt").collect()
    )
  }

  test("INSERT INTO TABLE with Comment in columns") {
    val tabName = "tab1"
    withTable(tabName) {
      sql(
        s"""
           |CREATE TABLE $tabName(col1 int COMMENT 'a', col2 int)
           |USING parquet
         """.stripMargin)
      sql(s"INSERT INTO TABLE $tabName SELECT 1, 2")

      checkAnswer(
        sql(s"SELECT col1, col2 FROM $tabName"),
        Row(1, 2) :: Nil
      )
    }
  }

  test("INSERT INTO TABLE - complex type but different names") {
    val tab1 = "tab1"
    val tab2 = "tab2"
    withTable(tab1, tab2) {
      sql(
        s"""
           |CREATE TABLE $tab1 (s struct<a: string, b: string>)
           |USING parquet
         """.stripMargin)
      sql(s"INSERT INTO TABLE $tab1 SELECT named_struct('col1','1','col2','2')")

      sql(
        s"""
           |CREATE TABLE $tab2 (p struct<c: string, d: string>)
           |USING parquet
         """.stripMargin)
      sql(s"INSERT INTO TABLE $tab2 SELECT * FROM $tab1")

      checkAnswer(
        spark.table(tab1),
        spark.table(tab2)
      )
    }
  }

  test("it is not allowed to write to a table while querying it.") {
    checkErrorMatchPVals(
      exception = intercept[AnalysisException] {
        sql("INSERT OVERWRITE TABLE jsonTable SELECT a, b FROM jsonTable")
      },
      condition = "UNSUPPORTED_OVERWRITE.PATH",
      parameters = Map("path" -> ".*"))
  }

  test("SPARK-30112: it is allowed to write to a table while querying it for " +
    "dynamic partition overwrite.") {
    Seq(PartitionOverwriteMode.DYNAMIC.toString,
        PartitionOverwriteMode.STATIC.toString).foreach { mode =>
      withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> mode) {
        withTable("insertTable") {
          sql(
            """
              |CREATE TABLE insertTable(i int, part1 int, part2 int) USING PARQUET
              |PARTITIONED BY (part1, part2)
            """.stripMargin)

          sql("INSERT INTO TABLE insertTable PARTITION(part1=1, part2=1) SELECT 1")
          checkAnswer(spark.table("insertTable"), Row(1, 1, 1))
          sql("INSERT OVERWRITE TABLE insertTable PARTITION(part1=1, part2=2) SELECT 2")
          checkAnswer(spark.table("insertTable"), Row(1, 1, 1) :: Row(2, 1, 2) :: Nil)

          if (mode == PartitionOverwriteMode.DYNAMIC.toString) {
            sql(
              """
                |INSERT OVERWRITE TABLE insertTable PARTITION(part1=1, part2)
                |SELECT i + 1, part2 FROM insertTable
              """.stripMargin)
            checkAnswer(spark.table("insertTable"), Row(2, 1, 1) :: Row(3, 1, 2) :: Nil)

            sql(
              """
                |INSERT OVERWRITE TABLE insertTable PARTITION(part1=1, part2)
                |SELECT i + 1, part2 + 1 FROM insertTable
              """.stripMargin)
            checkAnswer(spark.table("insertTable"),
              Row(2, 1, 1) :: Row(3, 1, 2) :: Row(4, 1, 3) :: Nil)
          } else {
            checkError(
              exception = intercept[AnalysisException] {
                sql(
                  """
                    |INSERT OVERWRITE TABLE insertTable PARTITION(part1=1, part2)
                    |SELECT i + 1, part2 FROM insertTable
                  """.stripMargin)
              },
              condition = "UNSUPPORTED_OVERWRITE.TABLE",
              parameters = Map("table" -> "`spark_catalog`.`default`.`inserttable`"))
          }
        }
      }
    }
  }

  test("Caching")  {
    // write something to the jsonTable
    sql(
      s"""
         |INSERT OVERWRITE TABLE jsonTable SELECT a, b FROM jt
      """.stripMargin)
    // Cached Query Execution
    spark.catalog.cacheTable("jsonTable")
    assertCached(sql("SELECT * FROM jsonTable"))
    checkAnswer(
      sql("SELECT * FROM jsonTable"),
      (1 to 10).map(i => Row(i, s"str$i")))

    assertCached(sql("SELECT a FROM jsonTable"))
    checkAnswer(
      sql("SELECT a FROM jsonTable"),
      (1 to 10).map(Row(_)).toSeq)

    assertCached(sql("SELECT a FROM jsonTable WHERE a < 5"))
    checkAnswer(
      sql("SELECT a FROM jsonTable WHERE a < 5"),
      (1 to 4).map(Row(_)).toSeq)

    assertCached(sql("SELECT a * 2 FROM jsonTable"))
    checkAnswer(
      sql("SELECT a * 2 FROM jsonTable"),
      (1 to 10).map(i => Row(i * 2)).toSeq)

    assertCached(sql(
      "SELECT x.a, y.a FROM jsonTable x JOIN jsonTable y ON x.a = y.a + 1"), 2)
    checkAnswer(sql(
      "SELECT x.a, y.a FROM jsonTable x JOIN jsonTable y ON x.a = y.a + 1"),
      (2 to 10).map(i => Row(i, i - 1)).toSeq)

    // Insert overwrite and keep the same schema.
    sql(
      s"""
        |INSERT OVERWRITE TABLE jsonTable SELECT a * 2, b FROM jt
      """.stripMargin)
    // jsonTable should be recached.
    assertCached(sql("SELECT * FROM jsonTable"))

    // The cached data is the new data.
    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      sql("SELECT a * 2, b FROM jt").collect())

    // Verify uncaching
    spark.catalog.uncacheTable("jsonTable")
    assertCached(sql("SELECT * FROM jsonTable"), 0)
  }

  test("it's not allowed to insert into a relation that is not an InsertableRelation") {
    sql(
      """
        |CREATE TEMPORARY VIEW oneToTen
        |USING org.apache.spark.sql.sources.SimpleScanSource
        |OPTIONS (
        |  From '1',
        |  To '10'
        |)
      """.stripMargin)

    checkAnswer(
      sql("SELECT * FROM oneToTen"),
      (1 to 10).map(Row(_)).toSeq
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("INSERT OVERWRITE TABLE oneToTen SELECT CAST(a AS INT) FROM jt")
      },
      condition = "UNSUPPORTED_INSERT.NOT_ALLOWED",
      parameters = Map("relationId" -> "`SimpleScan(1,10)`"))

    spark.catalog.dropTempView("oneToTen")
  }

  test("SPARK-15824 - Execute an INSERT wrapped in a WITH statement immediately") {
    def test: Unit = withTable("target", "target2") {
      sql(s"CREATE TABLE target(a INT, b STRING) USING JSON")
      sql("WITH tbl AS (SELECT * FROM jt) INSERT OVERWRITE TABLE target SELECT a, b FROM tbl")
      checkAnswer(
        sql("SELECT a, b FROM target"),
        sql("SELECT a, b FROM jt")
      )

      sql(s"CREATE TABLE target2(a INT, b STRING) USING JSON")
      sql(
        """
          |WITH tbl AS (SELECT * FROM jt)
          |FROM tbl
          |INSERT INTO target2 SELECT a, b WHERE a <= 5
          |INSERT INTO target2 SELECT a, b WHERE a > 5
        """.stripMargin)
      checkAnswer(
        sql("SELECT a, b FROM target2"),
        sql("SELECT a, b FROM jt")
      )
    }
    withSQLConf(SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true") {
      test
    }
    withSQLConf(SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "false") {
      test
    }
  }

  test("SPARK-21203 wrong results of insertion of Array of Struct") {
    val tabName = "tab1"
    withTable(tabName) {
      spark.sql(
        """
          |CREATE TABLE `tab1`
          |(`custom_fields` ARRAY<STRUCT<`id`: BIGINT, `value`: STRING>>)
          |USING parquet
        """.stripMargin)
      spark.sql(
        """
          |INSERT INTO `tab1`
          |SELECT ARRAY(named_struct('id', 1, 'value', 'a'), named_struct('id', 2, 'value', 'b'))
        """.stripMargin)

      checkAnswer(
        spark.sql("SELECT custom_fields.id, custom_fields.value FROM tab1"),
        Row(Array(1, 2), Array("a", "b")))
    }
  }

  test("insert overwrite directory") {
    withTempDir { dir =>
      val path = dir.toURI.getPath

      val v1 =
        s"""
           | INSERT OVERWRITE DIRECTORY '$path'
           | USING json
           | OPTIONS (a 1, b 0.1, c TRUE)
           | SELECT 1 as a, 'c' as b
         """.stripMargin

      spark.sql(v1)

      checkAnswer(
        spark.read.json(dir.getCanonicalPath),
        sql("SELECT 1 as a, 'c' as b"))
    }
  }

  test("insert overwrite directory with path in options") {
    withTempDir { dir =>
      val path = dir.toURI.getPath

      val v1 =
        s"""
           | INSERT OVERWRITE DIRECTORY
           | USING json
           | OPTIONS ('path' '$path')
           | SELECT 1 as a, 'c' as b
         """.stripMargin

      spark.sql(v1)

      checkAnswer(
        spark.read.json(dir.getCanonicalPath),
        sql("SELECT 1 as a, 'c' as b"))
    }
  }

  test("Insert overwrite directory using Hive serde without turning on Hive support") {
    withTempDir { dir =>
      val path = dir.toURI.getPath
      checkError(
        exception = intercept[AnalysisException] {
          sql(
            s"""
               |INSERT OVERWRITE LOCAL DIRECTORY '$path'
               |STORED AS orc
               |SELECT 1, 2
             """.stripMargin)
        },
        condition = "NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT",
        parameters = Map("cmd" -> "INSERT OVERWRITE DIRECTORY with the Hive format")
      )
    }
  }

  test("insert overwrite directory to data source not providing FileFormat") {
    withTempDir { dir =>
      val path = dir.toURI.getPath

      val v1 =
        s"""
           | INSERT OVERWRITE DIRECTORY '$path'
           | USING JDBC
           | OPTIONS (a 1, b 0.1, c TRUE)
           | SELECT 1 as a, 'c' as b
         """.stripMargin
      checkError(
        exception = intercept[SparkException] {
          spark.sql(v1)
        },
        condition = "_LEGACY_ERROR_TEMP_2233",
        parameters = Map(
          "providingClass" -> ("class org.apache.spark.sql.execution.datasources." +
            "jdbc.JdbcRelationProvider"))
      )
    }
  }

  test("the PARTITION clause of an INSERT must specify every partition column") {
    withTable("t") {
      sql("CREATE TABLE t (x INT, a INT, b INT) USING parquet PARTITIONED BY (a, b)")
      Seq(
        "INSERT INTO t PARTITION (a = 1) SELECT 1, 2" -> "`b`",
        "INSERT OVERWRITE t PARTITION (b) SELECT 1, 2, 3" -> "`a`").foreach {
        case (insert, missingPartitionColumns) =>
          checkError(
            exception = intercept[AnalysisException](sql(insert)),
            condition = "INSERT_PARTITION_SPEC_INCOMPLETE",
            sqlState = "42601",
            parameters = Map(
              "tableName" -> "`spark_catalog`.`default`.`t`",
              "missingPartitionColumns" -> missingPartitionColumns))
      }
    }
  }

  test("new partitions should be added to catalog after writing to catalog table") {
    val table = "partitioned_catalog_table"
    val tempTable = "partitioned_catalog_temp_table"
    val numParts = 210
    withTable(table) {
      withTempView(tempTable) {
        val df = (1 to numParts).map(i => (i, i)).toDF("part", "col1")
        df.createOrReplaceTempView(tempTable)
        sql(s"CREATE TABLE $table (part Int, col1 Int) USING parquet PARTITIONED BY (part)")
        sql(s"INSERT INTO TABLE $table SELECT * from $tempTable")
        val partitions = spark.sessionState.catalog.listPartitionNames(TableIdentifier(table))
        assert(partitions.size == numParts)
      }
    }
  }

  test("SPARK-20236: dynamic partition overwrite without catalog table") {
    withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> PartitionOverwriteMode.DYNAMIC.toString) {
      withTempPath { path =>
        Seq((1, 1, 1)).toDF("i", "part1", "part2")
          .write.partitionBy("part1", "part2").parquet(path.getAbsolutePath)
        checkAnswer(spark.read.parquet(path.getAbsolutePath), Row(1, 1, 1))

        Seq((2, 1, 1)).toDF("i", "part1", "part2")
          .write.partitionBy("part1", "part2").mode("overwrite").parquet(path.getAbsolutePath)
        checkAnswer(spark.read.parquet(path.getAbsolutePath), Row(2, 1, 1))

        Seq((2, 2, 2)).toDF("i", "part1", "part2")
          .write.partitionBy("part1", "part2").mode("overwrite").parquet(path.getAbsolutePath)
        checkAnswer(spark.read.parquet(path.getAbsolutePath), Row(2, 1, 1) :: Row(2, 2, 2) :: Nil)
      }
    }
  }

  test("SPARK-20236: dynamic partition overwrite") {
    withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> PartitionOverwriteMode.DYNAMIC.toString) {
      withTable("t") {
        sql(
          """
            |create table t(i int, part1 int, part2 int) using parquet
            |partitioned by (part1, part2)
          """.stripMargin)

        sql("insert into t partition(part1=1, part2=1) select 1")
        checkAnswer(spark.table("t"), Row(1, 1, 1))

        sql("insert overwrite table t partition(part1=1, part2=1) select 2")
        checkAnswer(spark.table("t"), Row(2, 1, 1))

        sql("insert overwrite table t partition(part1=2, part2) select 2, 2")
        checkAnswer(spark.table("t"), Row(2, 1, 1) :: Row(2, 2, 2) :: Nil)

        sql("insert overwrite table t partition(part1=1, part2=2) select 3")
        checkAnswer(spark.table("t"), Row(2, 1, 1) :: Row(2, 2, 2) :: Row(3, 1, 2) :: Nil)

        sql("insert overwrite table t partition(part1=1, part2) select 4, 1")
        checkAnswer(spark.table("t"), Row(4, 1, 1) :: Row(2, 2, 2) :: Row(3, 1, 2) :: Nil)
      }
    }
  }

  test("SPARK-20236: dynamic partition overwrite with customer partition path") {
    withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> PartitionOverwriteMode.DYNAMIC.toString) {
      withTable("t") {
        sql(
          """
            |create table t(i int, part1 int, part2 int) using parquet
            |partitioned by (part1, part2)
          """.stripMargin)

        val path1 = Utils.createTempDir()
        sql(s"alter table t add partition(part1=1, part2=1) location '$path1'")
        sql(s"insert into t partition(part1=1, part2=1) select 1")
        checkAnswer(spark.table("t"), Row(1, 1, 1))

        sql("insert overwrite table t partition(part1=1, part2=1) select 2")
        checkAnswer(spark.table("t"), Row(2, 1, 1))

        sql("insert overwrite table t partition(part1=2, part2) select 2, 2")
        checkAnswer(spark.table("t"), Row(2, 1, 1) :: Row(2, 2, 2) :: Nil)

        val path2 = Utils.createTempDir()
        sql(s"alter table t add partition(part1=1, part2=2) location '$path2'")
        sql("insert overwrite table t partition(part1=1, part2=2) select 3")
        checkAnswer(spark.table("t"), Row(2, 1, 1) :: Row(2, 2, 2) :: Row(3, 1, 2) :: Nil)

        sql("insert overwrite table t partition(part1=1, part2) select 4, 1")
        checkAnswer(spark.table("t"), Row(4, 1, 1) :: Row(2, 2, 2) :: Row(3, 1, 2) :: Nil)
      }
    }
  }

  test("Throw exception on unsafe cast with strict casting policy") {
    withSQLConf(
      SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.STRICT.toString) {
      withTable("t") {
        sql("create table t(i int, d double) using parquet")
        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t select 1L, 2")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`i`",
            "srcType" -> "\"BIGINT\"",
            "targetType" -> "\"INT\"")
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t select 1, 2.0")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`d`",
            "srcType" -> "\"DECIMAL(2,1)\"",
            "targetType" -> "\"DOUBLE\"")
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t select 1, 2.0D, 3")
          },
          condition = "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "tableColumns" -> "`i`, `d`",
            "dataColumns" -> "`1`, `2.0`, `3`"))

        // Insert into table successfully.
        sql("insert into t select 1, 2.0D")
        checkAnswer(sql("select * from t"), Row(1, 2.0D))
      }
    }
  }

  test("Throw exception on unsafe cast with ANSI casting policy") {
    withSQLConf(
      SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString) {
      withTable("t") {
        sql("create table t(i int, d double) using parquet")
        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t values('a', 'b')")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`i`",
            "srcType" -> "\"STRING\"",
            "targetType" -> "\"INT\"")
        )
        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t values(now(), now())")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`i`",
            "srcType" -> "\"TIMESTAMP\"",
            "targetType" -> "\"INT\"")
        )
        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t values(true, false)")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`i`",
            "srcType" -> "\"BOOLEAN\"",
            "targetType" -> "\"INT\"")
        )
      }
    }
  }

  test("Allow on writing any numeric value to numeric type with ANSI policy") {
    withSQLConf(
      SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString) {
      withTable("t") {
        sql("create table t(i int, d float) using parquet")
        sql("insert into t values(1L, 2.0)")
        sql("insert into t values(3.0, 4)")
        sql("insert into t values(5.0, 6L)")
        checkAnswer(sql("select * from t"), Seq(Row(1, 2.0F), Row(3, 4.0F), Row(5, 6.0F)))
      }
    }
  }

  test("Allow on writing timestamp value to date type with ANSI policy") {
    withSQLConf(
      SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString) {
      withTable("t") {
        sql("create table t(i date) using parquet")
        sql("insert into t values(TIMESTAMP('2010-09-02 14:10:10'))")
        checkAnswer(sql("select * from t"), Seq(Row(Date.valueOf("2010-09-02"))))
      }
    }
  }

  test("Throw exceptions on inserting out-of-range int value with ANSI casting policy") {
    withSQLConf(
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString) {
      withTable("t") {
        sql("create table t(b int) using parquet")

        val outOfRangeValue1 = (Int.MaxValue + 1L).toString
        checkError(
          exception = intercept[SparkArithmeticException] {
            sql(s"insert into t values($outOfRangeValue1)")
          },
          condition = "CAST_OVERFLOW_IN_TABLE_INSERT",
          parameters = Map(
            "sourceType" -> "\"BIGINT\"",
            "targetType" -> "\"INT\"",
            "columnName" -> "`b`"))

        val outOfRangeValue2 = (Int.MinValue - 1L).toString
        checkError(
          exception = intercept[SparkArithmeticException] {
            sql(s"insert into t values($outOfRangeValue2)")
          },
          condition = "CAST_OVERFLOW_IN_TABLE_INSERT",
          parameters = Map(
            "sourceType" -> "\"BIGINT\"",
            "targetType" -> "\"INT\"",
            "columnName" -> "`b`"))
      }
    }
  }

  test("Throw exceptions on inserting out-of-range long value with ANSI casting policy") {
    withSQLConf(
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString) {
      withTable("t") {
        sql("create table t(b long) using parquet")

        val outOfRangeValue1 = Math.nextUp(Long.MaxValue)
        checkError(
          exception = intercept[SparkArithmeticException] {
            sql(s"insert into t values(${outOfRangeValue1}D)")
          },
          condition = "CAST_OVERFLOW_IN_TABLE_INSERT",
          parameters = Map(
            "sourceType" -> "\"DOUBLE\"",
            "targetType" -> "\"BIGINT\"",
            "columnName" -> "`b`"))

        val outOfRangeValue2 = Math.nextDown(Long.MinValue)
        checkError(
          exception = intercept[SparkArithmeticException] {
            sql(s"insert into t values(${outOfRangeValue2}D)")
          },
          condition = "CAST_OVERFLOW_IN_TABLE_INSERT",
          parameters = Map(
            "sourceType" -> "\"DOUBLE\"",
            "targetType" -> "\"BIGINT\"",
            "columnName" -> "`b`"))
      }
    }
  }

  test("Throw exceptions on inserting out-of-range decimal value with ANSI casting policy") {
    withSQLConf(
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString) {
      withTable("t") {
        sql("create table t(b decimal(3,2)) using parquet")
        val outOfRangeValue = "123.45"
        checkError(
          exception = intercept[SparkArithmeticException] {
            sql(s"insert into t values($outOfRangeValue)")
          },
          condition = "CAST_OVERFLOW_IN_TABLE_INSERT",
          parameters = Map(
            "sourceType" -> "\"DECIMAL(5,2)\"",
            "targetType" -> "\"DECIMAL(3,2)\"",
            "columnName" -> "`b`"))
      }
    }
  }

  test("SPARK-33354: Throw exceptions on inserting invalid cast with ANSI casting policy") {
    withSQLConf(
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString) {
      withTable("t") {
        sql("CREATE TABLE t(i int, t timestamp) USING parquet")
        checkError(
          exception = intercept[AnalysisException] {
            sql("INSERT INTO t VALUES (TIMESTAMP('2010-09-02 14:10:10'), 1)")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`i`",
            "srcType" -> "\"TIMESTAMP\"",
            "targetType" -> "\"INT\"")
        )
      }

      withTable("t") {
        sql("CREATE TABLE t(i int, d date) USING parquet")
        checkError(
          exception = intercept[AnalysisException] {
            sql("INSERT INTO t VALUES (date('2010-09-02'), 1)")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`i`",
            "srcType" -> "\"DATE\"",
            "targetType" -> "\"INT\"")
        )
      }

      withTable("t") {
        sql("CREATE TABLE t(b boolean, t timestamp) USING parquet")
        checkError(
          exception = intercept[AnalysisException] {
            sql("INSERT INTO t VALUES (TIMESTAMP('2010-09-02 14:10:10'), true)")
          },
            condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
            parameters = Map(
              "tableName" -> "`spark_catalog`.`default`.`t`",
              "colName" -> "`b`",
              "srcType" -> "\"TIMESTAMP\"",
              "targetType" -> "\"BOOLEAN\"")
        )
      }

      withTable("t") {
        sql("CREATE TABLE t(b boolean, d date) USING parquet")
        checkError(
          exception = intercept[AnalysisException] {
            sql("INSERT INTO t VALUES (date('2010-09-02'), true)")
          },
            condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
            parameters = Map(
              "tableName" -> "`spark_catalog`.`default`.`t`",
              "colName" -> "`b`",
              "srcType" -> "\"DATE\"",
              "targetType" -> "\"BOOLEAN\"")
        )
      }
    }
  }

  test("SPARK-24860: dynamic partition overwrite specified per source without catalog table") {
    withTempPath { path =>
      Seq((1, 1), (2, 2)).toDF("i", "part")
        .write.partitionBy("part")
        .parquet(path.getAbsolutePath)
      checkAnswer(spark.read.parquet(path.getAbsolutePath), Row(1, 1) :: Row(2, 2) :: Nil)

      Seq((1, 2), (1, 3)).toDF("i", "part")
        .write.partitionBy("part").mode("overwrite")
        .option(DataSourceUtils.PARTITION_OVERWRITE_MODE, PartitionOverwriteMode.DYNAMIC.toString)
        .parquet(path.getAbsolutePath)
      checkAnswer(spark.read.parquet(path.getAbsolutePath),
        Row(1, 1) :: Row(1, 2) :: Row(1, 3) :: Nil)

      Seq((1, 2), (1, 3)).toDF("i", "part")
        .write.partitionBy("part").mode("overwrite")
        .option(DataSourceUtils.PARTITION_OVERWRITE_MODE, PartitionOverwriteMode.STATIC.toString)
        .parquet(path.getAbsolutePath)
      checkAnswer(spark.read.parquet(path.getAbsolutePath), Row(1, 2) :: Row(1, 3) :: Nil)
    }
  }

  test("SPARK-24583 Wrong schema type in InsertIntoDataSourceCommand") {
    withTable("test_table") {
      val schema = new StructType()
        .add("i", LongType, false)
        .add("s", StringType, false)
      val newTable = CatalogTable(
        identifier = TableIdentifier("test_table", None),
        tableType = CatalogTableType.MANAGED,
        storage = CatalogStorageFormat(
          locationUri = None,
          inputFormat = None,
          outputFormat = None,
          serde = None,
          compressed = false,
          properties = Map.empty),
        schema = schema,
        provider = Some(classOf[SimpleInsertSource].getName))

      spark.sessionState.catalog.createTable(newTable, false)

      sql("INSERT INTO TABLE test_table SELECT 1, 'a'")
      val msg = intercept[SparkRuntimeException] {
        sql("INSERT INTO TABLE test_table SELECT 2, null")
      }
      assert(msg.getCondition == "NOT_NULL_ASSERT_VIOLATION")
    }
  }

  test("SPARK-54971: INSERT WITH SCHEMA EVOLUTION is currently unsupported") {
    withTable("test_table") {
      val schema = new StructType()
        .add("i", LongType, false)
        .add("s", StringType, false)
      val newTable = CatalogTable(
        identifier = TableIdentifier("test_table", None),
        tableType = CatalogTableType.MANAGED,
        storage = CatalogStorageFormat(
          locationUri = None,
          inputFormat = None,
          outputFormat = None,
          serde = None,
          compressed = false,
          properties = Map.empty),
        schema = schema,
        provider = Some(classOf[SimpleInsertSource].getName))

      spark.sessionState.catalog.createTable(newTable, false)

      sql("INSERT INTO TABLE test_table SELECT 1, 'a'")
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"INSERT WITH SCHEMA EVOLUTION INTO TABLE test_table SELECT 1, 'a'")
        },
        condition = "UNSUPPORTED_INSERT_WITH_SCHEMA_EVOLUTION"
      )

      checkError(
        exception = intercept[AnalysisException] {
          sql(s"INSERT WITH SCHEMA EVOLUTION INTO TABLE test_table SELECT 1, 'a', 2")
        },
        condition = "UNSUPPORTED_INSERT_WITH_SCHEMA_EVOLUTION"
      )
    }
  }

  for ((label, insertClause, operation) <- Seq(
      ("REPLACE WHERE", "REPLACE WHERE i = 1", "INSERT INTO ... REPLACE WHERE"),
      ("REPLACE ON", "AS t REPLACE ON t.i = 1", "INSERT INTO ... REPLACE ON/USING"),
      ("REPLACE USING", "AS t REPLACE USING (i)", "INSERT INTO ... REPLACE ON/USING"))) {
    test(s"INSERT INTO ... $label is unsupported for V1 tables") {
      withTable("test_table") {
        val schema = new StructType().add("i", "int").add("j", "string")
        val newTable = CatalogTable(
          identifier = TableIdentifier("test_table", Some("default")),
          tableType = CatalogTableType.MANAGED,
          storage = CatalogStorageFormat(
            locationUri = None,
            inputFormat = None,
            outputFormat = None,
            serdeName = None,
            serde = None,
            compressed = false,
            properties = Map.empty),
          schema = schema,
          provider = Some(classOf[SimpleInsertSource].getName))

        spark.sessionState.catalog.createTable(newTable, false)

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"INSERT INTO test_table $insertClause SELECT 1, 'a'")
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          sqlState = "0A000",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`test_table`",
            "operation" -> operation)
        )
      }
    }
  }

  test("Allow user to insert specified columns into insertable view") {
    sql("INSERT OVERWRITE TABLE jsonTable SELECT a, DEFAULT FROM jt")
    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      (1 to 10).map(i => Row(i, null))
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("INSERT OVERWRITE TABLE jsonTable SELECT a FROM jt")
      },
      condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
      parameters = Map(
        "tableName" -> "`unknown`",
        "tableColumns" -> "`a`, `b`",
        "dataColumns" -> "`a`"))

    sql("INSERT OVERWRITE TABLE jsonTable(a) SELECT a FROM jt")
    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      (1 to 10).map(i => Row(i, null))
    )

    sql("INSERT OVERWRITE TABLE jsonTable(b) SELECT b FROM jt")
    checkAnswer(
      sql("SELECT a, b FROM jsonTable"),
      (1 to 10).map(i => Row(null, s"str$i"))
    )

    withSQLConf(SQLConf.USE_NULLS_FOR_MISSING_DEFAULT_COLUMN_VALUES.key -> "false") {
      checkError(
        exception = intercept[AnalysisException] {
          sql("INSERT OVERWRITE TABLE jsonTable SELECT a FROM jt")
        },
        condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
        parameters = Map(
          "tableName" -> "`unknown`",
          "tableColumns" -> "`a`, `b`",
          "dataColumns" -> "`a`"))
    }
  }

  test("SPARK-38336 INSERT INTO statements with tables with default columns: positive tests") {
    // When the INSERT INTO statement provides fewer values than expected, NULL values are appended
    // in their place.
    withTable("t") {
      sql("create table t(i boolean, s bigint) using parquet")
      sql("insert into t(i) values(true)")
      checkAnswer(spark.table("t"), Row(true, null))
    }
    // The default value for the DEFAULT keyword is the NULL literal.
    withTable("t") {
      sql("create table t(i boolean, s bigint) using parquet")
      sql("insert into t values(true, default)")
      checkAnswer(spark.table("t"), Row(true, null))
    }
    // There is a complex expression in the default value.
    withTable("t") {
      sql("create table t(i boolean, s string default concat('abc', 'def')) using parquet")
      sql("insert into t values(true, default)")
      checkAnswer(spark.table("t"), Row(true, "abcdef"))
    }
    // The default value parses correctly and the provided value type is different but coercible.
    withTable("t") {
      sql("create table t(i boolean, s bigint default 42) using parquet")
      sql("insert into t(i) values(false)")
      checkAnswer(spark.table("t"), Row(false, 42L))
    }
    // There are two trailing default values referenced implicitly by the INSERT INTO statement.
    withTable("t") {
      sql("create table t(i int, s bigint default 42, x bigint default 43) using parquet")
      sql("insert into t(i) values(1)")
      checkAnswer(sql("select s + x from t where i = 1"), Seq(85L).map(i => Row(i)))
    }
    withTable("t") {
      sql("create table t(i int, s bigint default 42, x bigint) using parquet")
      sql("insert into t(i) values(1)")
      checkAnswer(spark.table("t"), Row(1, 42L, null))
    }
    // The table has a partitioning column and a default value is injected.
    withTable("t") {
      sql("create table t(i boolean, s bigint, q int default 42) using parquet partitioned by (i)")
      sql("insert into t partition(i='true') values(5, default)")
      checkAnswer(spark.table("t"), Row(5, 42, true))
    }
    // The table has a partitioning column and a default value is added per an explicit reference.
    withTable("t") {
      sql("create table t(i boolean, s bigint default 42) using parquet partitioned by (i)")
      sql("insert into t partition(i='true') (s) values(default)")
      checkAnswer(spark.table("t"), Row(42L, true))
    }
    // The default value parses correctly as a constant but non-literal expression.
    withTable("t") {
      sql("create table t(i boolean, s bigint default 41 + 1) using parquet")
      sql("insert into t values(false, default)")
      checkAnswer(spark.table("t"), Row(false, 42L))
    }
    // Explicit defaults may appear in different positions within the inline table provided as input
    // to the INSERT INTO statement.
    withTable("t") {
      sql("create table t(i boolean default false, s bigint default 42) using parquet")
      sql("insert into t(i, s) values(false, default), (default, 42)")
      checkAnswer(spark.table("t"), Seq(Row(false, 42L), Row(false, 42L)))
    }
    // There is an explicit default value provided in the INSERT INTO statement in the VALUES,
    // with an alias over the VALUES.
    withTable("t") {
      sql("create table t(i boolean, s bigint default 42) using parquet")
      sql("insert into t select * from values (false, default) as tab(col, other)")
      checkAnswer(spark.table("t"), Row(false, 42L))
    }
    // The explicit default value arrives first before the other value.
    withTable("t") {
      sql("create table t(i boolean default false, s bigint) using parquet")
      sql("insert into t values (default, 43)")
      checkAnswer(spark.table("t"), Row(false, 43L))
    }
    // The 'create table' statement provides the default parameter first.
    withTable("t") {
      sql("create table t(i boolean default false, s bigint) using parquet")
      sql("insert into t values (default, 43)")
      checkAnswer(spark.table("t"), Row(false, 43L))
    }
    // The explicit default value is provided in the wrong order (first instead of second), but
    // this is OK because the provided default value evaluates to literal NULL.
    withTable("t") {
      sql("create table t(i boolean, s bigint default 42) using parquet")
      sql("insert into t values (default, 43)")
      checkAnswer(spark.table("t"), Row(null, 43L))
    }
    // There is an explicit default value provided in the INSERT INTO statement as a SELECT.
    // This is supported.
    withTable("t") {
      sql("create table t(i boolean, s bigint default 42) using parquet")
      sql("insert into t select false, default")
      checkAnswer(spark.table("t"), Row(false, 42L))
    }
    // There is a default value that is a special column name 'current_timestamp'.
    withTable("t") {
      sql("create table t(i boolean, s timestamp default current_timestamp) using parquet")
      sql("insert into t(i) values(false)")
      val result = spark.table("t").collect()
      assert(result.length == 1)
      assert(!result(0).getBoolean(0))
      assert(result(0).getTimestamp(1) != null)
    }
    // There is a default value with special column name 'current_user' but in uppercase.
    withTable("t") {
      sql("create table t(i boolean, s string default CURRENT_USER) using parquet")
      sql("insert into t(i) values(false)")
      val result = spark.table("t").collect()
      assert(result.length == 1)
      assert(!result(0).getBoolean(0))
      assert(result(0).getString(1) != null)
    }
    // There is a default value with special column name same as current column name
    withTable("t") {
      sql("create table t(current_timestamp timestamp default current_timestamp, b boolean) " +
        "using parquet")
      sql("insert into t(b) values(false)")
      val result = spark.table("t").collect()
      assert(result.length == 1)
      assert(result(0).getTimestamp(0) != null)
      assert(!result(0).getBoolean(1))
    }
    // There is a default value with special column name same as another column name
    withTable("t") {
      sql("create table t(current_date boolean, s date default current_date) " +
        "using parquet")
      sql("insert into t(current_date) values(false)")
      val result = spark.table("t").collect()
      assert(result.length == 1)
      assert(!result(0).getBoolean(0))
      assert(result(0).getDate(1) != null)
    }
    // There is a complex query plan in the SELECT query in the INSERT INTO statement.
    withTable("t") {
      sql("create table t(i boolean default false, s bigint default 42) using parquet")
      sql("insert into t select col, count(*) from values (default, default) " +
        "as tab(col, other) group by 1")
      checkAnswer(spark.table("t"), Row(false, 1))
    }
    // The explicit default reference resolves successfully with nested table subqueries.
    withTable("t") {
      sql("create table t(i boolean default false, s bigint) using parquet")
      sql("insert into t select * from (select * from values(default, 42))")
      checkAnswer(spark.table("t"), Row(false, 42L))
    }
    // There are three column types exercising various combinations of implicit and explicit
    // default column value references in the 'insert into' statements. Note these tests depend on
    // enabling the configuration to use NULLs for missing DEFAULT column values.
    for (useDataFrames <- Seq(false, true)) {
      withTable("t1", "t2") {
        sql("create table t1(j int, s bigint default 42, x bigint default 43) using parquet")
        if (useDataFrames) {
          Seq((1, 42, 43)).toDF().write.insertInto("t1")
          Seq((2, 42, 43)).toDF().write.insertInto("t1")
          Seq((3, 42, 43)).toDF().write.insertInto("t1")
          Seq((4, 44, 43)).toDF().write.insertInto("t1")
          Seq((5, 44, 43)).toDF().write.insertInto("t1")
        } else {
          sql("insert into t1(j) values(1)")
          sql("insert into t1(j, s) values(2, default)")
          sql("insert into t1(j, s, x) values(3, default, default)")
          sql("insert into t1(j, s) values(4, 44)")
          sql("insert into t1(j, s, x) values(5, 44, 45)")
        }
        sql("create table t2(j int, s bigint default 42, x bigint default 43) using parquet")
        if (useDataFrames) {
          spark.table("t1").where("j = 1").write.insertInto("t2")
          spark.table("t1").where("j = 2").write.insertInto("t2")
          spark.table("t1").where("j = 3").write.insertInto("t2")
          spark.table("t1").where("j = 4").write.insertInto("t2")
          spark.table("t1").where("j = 5").write.insertInto("t2")
        } else {
          sql("insert into t2(j) select j from t1 where j = 1")
          sql("insert into t2(j, s) select j, default from t1 where j = 2")
          sql("insert into t2(j, s, x) select j, default, default from t1 where j = 3")
          sql("insert into t2(j, s) select j, s from t1 where j = 4")
          sql("insert into t2(j, s, x) select j, s, default from t1 where j = 5")
        }
        checkAnswer(
          spark.table("t2"),
          Row(1, 42L, 43L) ::
          Row(2, 42L, 43L) ::
          Row(3, 42L, 43L) ::
          Row(4, 44L, 43L) ::
          Row(5, 44L, 43L) :: Nil)
      }
    }
  }

  test("SPARK-47164: Make Default Value From Wider Type Narrow Literal pass v2") {
    withTable("t") {
      val v2Source = classOf[FakeV2ProviderWithCustomSchema].getName
      sql("CREATE TABLE t (" +
        "key int, " +
        s"d timestamp DEFAULT '2018-11-17 13:33:33') USING $v2Source")
    }
  }

  test("SPARK-38336 INSERT INTO statements with tables with default columns: negative tests") {
    // The default value references a non-existing column, which is not a constant.
    withTable("t") {
      checkError(
        exception = intercept[AnalysisException] {
          sql("create table t(i boolean, s bigint default badvalue) using parquet")
        },
        condition = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
        parameters = Map(
          "statement" -> "CREATE TABLE",
          "colName" -> "`s`",
          "defaultValue" -> "badvalue"))
    }
    try {
      // The default value references a session variable, which is not a constant.
      sql("DECLARE test_var INT")
      withTable("t") {
        checkError(
          exception = intercept[AnalysisException] {
            sql("create table t(i boolean, s int default test_var) using parquet")
          },
          condition = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
          parameters = Map(
            "statement" -> "CREATE TABLE",
            "colName" -> "`s`",
            "defaultValue" -> "test_var")
        )
        val v2Source = classOf[FakeV2Provider].getName
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"create table t(i int, j int default test_var) using $v2Source")
          },
          condition = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
          parameters = Map(
            "statement" -> "CREATE TABLE",
            "colName" -> "`j`",
            "defaultValue" -> "test_var")
        )
      }
    } finally {
      sql("DROP TEMPORARY VARIABLE test_var")
    }
    // The default value analyzes to a table not in the catalog.
    withTable("t") {
      checkError(
        exception = intercept[AnalysisException] {
          sql("create table t(i boolean, s bigint default (select min(x) from badtable)) " +
            "using parquet")
        },
        condition = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
        parameters = Map(
          "statement" -> "CREATE TABLE",
          "colName" -> "`s`",
          "defaultValue" -> "(select min(x) from badtable)"))
    }
    // The default value parses but refers to a table from the catalog.
    withTable("t", "other") {
      sql("create table other(x string) using parquet")
      checkError(
        exception = intercept[AnalysisException] {
          sql("create table t(i boolean, s bigint default (select min(x) from other)) " +
            "using parquet")
        },
        condition = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
        parameters = Map(
          "statement" -> "CREATE TABLE",
          "colName" -> "`s`",
          "defaultValue" -> "(select min(x) from other)"))
    }
    // The default value has an explicit alias. It fails to evaluate when inlined into the VALUES
    // list at the INSERT INTO time.
    withTable("t") {
      checkError(
        exception = intercept[AnalysisException] {
          sql("create table t(i boolean default (select false as alias), s bigint) using parquet")
        },
        condition = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
        parameters = Map(
          "statement" -> "CREATE TABLE",
          "colName" -> "`i`",
          "defaultValue" -> "(select false as alias)"))
    }
    // Explicit default values may not participate in complex expressions in the VALUES list.
    withTable("t") {
      sql("create table t(i boolean, s bigint default 42) using parquet")
      checkError(
        exception = intercept[AnalysisException] {
          sql("insert into t values(false, default + 1)")
        },
        condition = "DEFAULT_PLACEMENT_INVALID",
        parameters = Map.empty
      )
    }
    // Explicit default values may not participate in complex expressions in the SELECT query.
    withTable("t") {
      sql("create table t(i boolean, s bigint default 42) using parquet")
      checkError(
        exception = intercept[AnalysisException] {
          sql("insert into t select false, default + 1")
        },
        condition = "DEFAULT_PLACEMENT_INVALID",
        parameters = Map.empty
      )
    }
    // Explicit default values have a reasonable error path if the table is not found.
    withTable("t") {
      checkError(
        exception = intercept[AnalysisException] {
          sql("insert into t values(false, default)")
        },
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> "`t`"),
        context = ExpectedContext("t", 12, 12)
      )
    }
    // The default value parses but the type is not coercible.
    withTable("t") {
      checkError(
        exception = intercept[AnalysisException] {
          sql("create table t(i boolean, s bigint default false) using parquet")
        },
        condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
        parameters = Map(
          "statement" -> "CREATE TABLE",
          "colName" -> "`s`",
          "expectedType" -> "\"BIGINT\"",
          "defaultValue" -> "false",
          "actualType" -> "\"BOOLEAN\""))
    }
    // The number of columns in the INSERT INTO statement is greater than the number of columns in
    // the table.
    withTable("t") {
      sql("create table num_data(id int, val decimal(38,10)) using parquet")
      sql("create table t(id1 int, int2 int, result decimal(38,10)) using parquet")
      checkError(
        exception = intercept[AnalysisException] {
          sql("insert into t select t1.id, t2.id, t1.val, t2.val, t1.val * t2.val " +
            "from num_data t1, num_data t2")
        },
        condition = "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t`",
          "tableColumns" -> "`id1`, `int2`, `result`",
          "dataColumns" -> "`id`, `id`, `val`, `val`, `(val * val)`"))
    }
    // The default value is disabled per configuration.
    withTable("t") {
      withSQLConf(SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "false") {
        checkError(
          exception = intercept[ParseException] {
            sql("create table t(i boolean, s bigint default 42L) using parquet")
          },
          condition = "UNSUPPORTED_DEFAULT_VALUE.WITH_SUGGESTION",
          parameters = Map.empty,
          context = ExpectedContext("s bigint default 42L", 26, 45)
        )
      }
    }
    // The table has a partitioning column with a default value; this is not allowed.
    withTable("t") {
      sql("create table t(i boolean default true, s bigint, q int default 42) " +
        "using parquet partitioned by (i)")
      checkError(
        exception = intercept[ParseException] {
          sql("insert into t partition(i=default) values(5, default)")
        },
        condition = "REF_DEFAULT_VALUE_IS_NOT_ALLOWED_IN_PARTITION",
        parameters = Map.empty,
        context = ExpectedContext(
          fragment = "partition(i=default)",
          start = 14,
          stop = 33))
    }
    // The configuration option to append missing NULL values to the end of the INSERT INTO
    // statement is not enabled.
    withSQLConf(SQLConf.USE_NULLS_FOR_MISSING_DEFAULT_COLUMN_VALUES.key -> "false") {
      withTable("t") {
        sql("create table t(i boolean, s bigint) using parquet")
        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t values(true)")
          },
          condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "tableColumns" -> "`i`, `s`",
            "dataColumns" -> "`col1`"))
      }
    }
  }

  test("SPARK-38795 INSERT INTO with user specified columns and defaults: positive tests") {
    Seq(
      "insert into t (i, s) values (true, default)",
      "insert into t (s, i) values (default, true)",
      "insert into t (i) values (true)",
      "insert into t (i) values (default)",
      "insert into t (s) values (default)",
      "insert into t (s) select default from (select 1)",
      "insert into t (i) select true from (select 1)"
    ).foreach { insert =>
      withTable("t") {
        sql("create table t(i boolean default true, s bigint default 42) using parquet")
        sql(insert)
        checkAnswer(spark.table("t"), Row(true, 42L))
      }
    }
    // The table is partitioned and we insert default values with explicit column names.
    withTable("t") {
      sql("create table t(i boolean, s bigint default 4, q int default 42) using parquet " +
        "partitioned by (i)")
      sql("insert into t partition(i='true') (s) values(5)")
      sql("insert into t partition(i='false') (q) select 43")
      sql("insert into t partition(i='false') (q) select default")
      checkAnswer(spark.table("t"),
        Seq(Row(5, 42, true),
            Row(4, 43, false),
            Row(4, 42, false)))
    }
    // If no explicit DEFAULT value is available when the INSERT INTO statement provides fewer
    // values than expected, NULL values are appended in their place.
    withTable("t") {
      sql("create table t(i boolean, s bigint) using parquet")
      sql("insert into t (i) values (true)")
      checkAnswer(spark.table("t"), Row(true, null))
    }
    withTable("t") {
      sql("create table t(i boolean default true, s bigint) using parquet")
      sql("insert into t (i) values (default)")
      checkAnswer(spark.table("t"), Row(true, null))
    }
    withTable("t") {
      sql("create table t(i boolean, s bigint default 42) using parquet")
      sql("insert into t (s) values (default)")
      checkAnswer(spark.table("t"), Row(null, 42L))
    }
    withTable("t") {
      sql("create table t(i boolean, s bigint, q int) using parquet partitioned by (i)")
      sql("insert into t partition(i='true') (s) values(5)")
      sql("insert into t partition(i='false') (q) select 43")
      sql("insert into t partition(i='false') (q) select default")
      checkAnswer(spark.table("t"),
        Seq(Row(5, null, true),
          Row(null, 43, false),
          Row(null, null, false)))
    }
  }

  test("SPARK- 38795 INSERT INTO with user specified columns and defaults: negative tests") {
    // The missing columns in these INSERT INTO commands do not have explicit default values.
    withTable("t") {
      sql("create table t(i boolean, s bigint, q int default 43) using parquet")
      checkError(
        exception = intercept[AnalysisException] {
          sql("insert into t (i, q) select true from (select 1)")
        },
        condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t`",
          "tableColumns" -> "`i`, `q`",
          "dataColumns" -> "`true`"))
    }
    // When the USE_NULLS_FOR_MISSING_DEFAULT_COLUMN_VALUES configuration is disabled, and no
    // explicit DEFAULT value is available when the INSERT INTO statement provides fewer
    // values than expected, the INSERT INTO command fails to execute.
    withSQLConf(SQLConf.USE_NULLS_FOR_MISSING_DEFAULT_COLUMN_VALUES.key -> "false") {
      withTable("t") {
        sql("create table t(i boolean, s bigint) using parquet")
        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t (i) values (true)")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`s`"))
      }
      withTable("t") {
        sql("create table t(i boolean default true, s bigint) using parquet")
        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t (i) values (default)")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`s`"))
      }
      withTable("t") {
        sql("create table t(i boolean, s bigint default 42) using parquet")
        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t (s) values (default)")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`i`"))
      }
      withTable("t") {
        sql("create table t(i boolean, s bigint, q int) using parquet partitioned by (i)")
        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t partition(i='true') (s) values(5)")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`q`"))
      }
      withTable("t") {
        sql("create table t(i boolean, s bigint, q int) using parquet partitioned by (i)")
        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t partition(i='false') (q) select 43")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`s`"))
      }
      withTable("t") {
        sql("create table t(i boolean, s bigint, q int) using parquet partitioned by (i)")
        checkError(
          exception = intercept[AnalysisException] {
            sql("insert into t partition(i='false') (q) select default")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`s`"))
      }
    }
    // When the CASE_SENSITIVE configuration is enabled, then using different cases for the required
    // and provided column names results in an analysis error.
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withTable("t") {
        sql("create table t(i boolean default true, s bigint default 42) using parquet")
        checkError(
          exception =
            intercept[AnalysisException](sql("insert into t (I) select true from (select 1)")),
          condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          sqlState = None,
          parameters = Map("objectName" -> "`I`", "proposal" -> "`i`, `s`"),
          context = ExpectedContext(
            fragment = "insert into t (I)", start = 0, stop = 16))
      }
    }
  }

  test("SPARK-38811 INSERT INTO on columns added with ALTER TABLE ADD COLUMNS: Positive tests") {
    // There is a complex expression in the default value.
    val createTableBooleanCol = "create table t(i boolean) using parquet"
    val createTableIntCol = "create table t(i int) using parquet"
    withTable("t") {
      sql(createTableBooleanCol)
      sql("alter table t add column s string default concat('abc', 'def')")
      sql("insert into t values(true, default)")
      checkAnswer(spark.table("t"), Row(true, "abcdef"))
    }
    // There are two trailing default values referenced implicitly by the INSERT INTO statement.
    withTable("t") {
      sql(createTableIntCol)
      sql("alter table t add column s bigint default 42")
      sql("alter table t add column x bigint default 43")
      sql("insert into t(i) values(1)")
      checkAnswer(spark.table("t"), Row(1, 42, 43))
    }
    // There are two trailing default values referenced implicitly by the INSERT INTO statement.
    withTable("t") {
      sql(createTableIntCol)
      sql("alter table t add columns s bigint default 42, x bigint default 43")
      sql("insert into t(i) values(1)")
      checkAnswer(spark.table("t"), Row(1, 42, 43))
    }
    withTable("t") {
      sql(createTableIntCol)
      sql("alter table t add column s bigint default 42")
      sql("alter table t add column x bigint")
      sql("insert into t(i) values(1)")
      checkAnswer(spark.table("t"), Row(1, 42, null))
    }
    // The table has a partitioning column and a default value is injected.
    withTable("t") {
      sql("create table t(i boolean, s bigint) using parquet partitioned by (i)")
      sql("alter table t add column q int default 42")
      sql("insert into t partition(i='true') values(5, default)")
      checkAnswer(spark.table("t"), Row(5, 42, true))
    }
    // The default value parses correctly as a constant but non-literal expression.
    withTable("t") {
      sql(createTableBooleanCol)
      sql("alter table t add column s bigint default 41 + 1")
      sql("insert into t(i) values(default)")
      checkAnswer(spark.table("t"), Row(null, 42))
    }
    // Explicit defaults may appear in different positions within the inline table provided as input
    // to the INSERT INTO statement.
    withTable("t") {
      sql("create table t(i boolean default false) using parquet")
      sql("alter table t add column s bigint default 42")
      sql("insert into t values(false, default), (default, 42)")
      checkAnswer(spark.table("t"), Seq(Row(false, 42), Row(false, 42)))
    }
    // There is an explicit default value provided in the INSERT INTO statement in the VALUES,
    // with an alias over the VALUES.
    withTable("t") {
      sql(createTableBooleanCol)
      sql("alter table t add column s bigint default 42")
      sql("insert into t select * from values (false, default) as tab(col, other)")
      checkAnswer(spark.table("t"), Row(false, 42))
    }
    // The explicit default value is provided in the wrong order (first instead of second), but
    // this is OK because the provided default value evaluates to literal NULL.
    withTable("t") {
      sql(createTableBooleanCol)
      sql("alter table t add column s bigint default 42")
      sql("insert into t values (default, 43)")
      checkAnswer(spark.table("t"), Row(null, 43))
    }
    // There is an explicit default value provided in the INSERT INTO statement as a SELECT.
    // This is supported.
    withTable("t") {
      sql(createTableBooleanCol)
      sql("alter table t add column s bigint default 42")
      sql("insert into t select false, default")
      checkAnswer(spark.table("t"), Row(false, 42))
    }
    // There is a complex query plan in the SELECT query in the INSERT INTO statement.
    withTable("t") {
      sql("create table t(i boolean default false) using parquet")
      sql("alter table t add column s bigint default 42")
      sql("insert into t select col, count(*) from values (default, default) " +
        "as tab(col, other) group by 1")
      checkAnswer(spark.table("t"), Row(false, 1))
    }
    // There are three column types exercising various combinations of implicit and explicit
    // default column value references in the 'insert into' statements. Note these tests depend on
    // enabling the configuration to use NULLs for missing DEFAULT column values.
    withTable("t1", "t2") {
      sql("create table t1(j int) using parquet")
      sql("alter table t1 add column s bigint default 42")
      sql("alter table t1 add column x bigint default 43")
      sql("insert into t1(j) values(1)")
      sql("insert into t1(j, s) values(2, default)")
      sql("insert into t1(j, s, x) values(3, default, default)")
      sql("insert into t1(j, s) values(4, 44)")
      sql("insert into t1(j, s, x) values(5, 44, 45)")
      sql("create table t2(j int) using parquet")
      sql("alter table t2 add columns s bigint default 42, x bigint default 43")
      sql("insert into t2(j) select j from t1 where j = 1")
      sql("insert into t2(j, s) select j, default from t1 where j = 2")
      sql("insert into t2(j, s, x) select j, default, default from t1 where j = 3")
      sql("insert into t2(j, s) select j, s from t1 where j = 4")
      sql("insert into t2(j, s, x) select j, s, default from t1 where j = 5")
      checkAnswer(
        spark.table("t2"),
        Row(1, 42L, 43L) ::
        Row(2, 42L, 43L) ::
        Row(3, 42L, 43L) ::
        Row(4, 44L, 43L) ::
        Row(5, 44L, 43L) :: Nil)
    }
  }

  test("SPARK-38811 INSERT INTO on columns added with ALTER TABLE ADD COLUMNS: Negative tests") {
    // The default value references a non-existing column, which is not a constant.
    withTable("t") {
      sql("create table t(i boolean) using parquet")
      checkError(
        exception = intercept[AnalysisException] {
          sql("alter table t add column s bigint default badvalue")
        },
        condition = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
        parameters = Map(
          "statement" -> "ALTER TABLE ADD COLUMNS",
          "colName" -> "`s`",
          "defaultValue" -> "badvalue"))
    }
    // The default value analyzes to a table not in the catalog.
    withTable("t") {
      sql("create table t(i boolean) using parquet")
      checkError(
        exception = intercept[AnalysisException] {
          sql("alter table t add column s bigint default (select min(x) from badtable)")
        },
        condition = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
        parameters = Map(
          "statement" -> "ALTER TABLE ADD COLUMNS",
          "colName" -> "`s`",
          "defaultValue" -> "(select min(x) from badtable)"))
    }
    // The default value parses but refers to a table from the catalog.
    withTable("t", "other") {
      sql("create table other(x string) using parquet")
      sql("create table t(i boolean) using parquet")
      checkError(
        exception = intercept[AnalysisException] {
          sql("alter table t add column s bigint default (select min(x) from other)")
        },
        condition = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
        parameters = Map(
          "statement" -> "ALTER TABLE ADD COLUMNS",
          "colName" -> "`s`",
          "defaultValue" -> "(select min(x) from other)"))
    }
    // The default value parses but the type is not coercible.
    withTable("t") {
      sql("create table t(i boolean) using parquet")
      checkError(
        exception = intercept[AnalysisException] {
          sql("alter table t add column s bigint default false")
        },
        condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
        parameters = Map(
          "statement" -> "ALTER TABLE ADD COLUMNS",
          "colName" -> "`s`",
          "expectedType" -> "\"BIGINT\"",
          "defaultValue" -> "false",
          "actualType" -> "\"BOOLEAN\""))
    }
    // The default value is disabled per configuration.
    withTable("t") {
      withSQLConf(SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "false") {
        sql("create table t(i boolean) using parquet")
        checkError(
          exception = intercept[ParseException] {
            sql("alter table t add column s bigint default 42L")
          },
          condition = "UNSUPPORTED_DEFAULT_VALUE.WITH_SUGGESTION",
          parameters = Map.empty,
          context = ExpectedContext(
            fragment = "s bigint default 42L",
            start = 25,
            stop = 44)
        )
      }
    }
  }

  test("SPARK-38838 INSERT INTO with defaults set by ALTER TABLE ALTER COLUMN: positive tests") {
    withTable("t") {
      sql("create table t(i boolean, s string, k bigint) using parquet")
      // The default value for the DEFAULT keyword is the NULL literal.
      sql("insert into t values(true, default, default)")
      // There is a complex expression in the default value.
      sql("alter table t alter column s set default concat('abc', 'def')")
      sql("insert into t values(true, default, default)")
      // The default value parses correctly and the provided value type is different but coercible.
      sql("alter table t alter column k set default 42")
      sql("insert into t values(true, default, default)")
      // After dropping the default, inserting more values should add NULLs.
      sql("alter table t alter column k drop default")
      sql("insert into t values(true, default, default)")
      checkAnswer(spark.table("t"),
        Seq(
          Row(true, null, null),
          Row(true, "abcdef", null),
          Row(true, "abcdef", 42),
          Row(true, "abcdef", null)
        ))
    }
  }

  test("SPARK-38838 INSERT INTO with defaults set by ALTER TABLE ALTER COLUMN: negative tests") {
    val createTable = "create table t(i boolean, s bigint) using parquet"
    withTable("t") {
      sql(createTable)
      // The default value references a non-existing column, which is not a constant.
      checkError(
        exception = intercept[AnalysisException] {
          sql("alter table t alter column s set default badvalue")
        },
        condition = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
        parameters = Map(
          "statement" -> "ALTER TABLE ALTER COLUMN",
          "colName" -> "`s`",
          "defaultValue" -> "badvalue"))
      // The default value analyzes to a table not in the catalog.
      checkError(
        exception = intercept[AnalysisException] {
          sql("alter table t alter column s set default (select min(x) from badtable)")
        },
        condition = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
        parameters = Map(
          "statement" -> "ALTER TABLE ALTER COLUMN",
          "colName" -> "`s`",
          "defaultValue" -> "(select min(x) from badtable)"))
      // The default value has an explicit alias. It fails to evaluate when inlined into the VALUES
      // list at the INSERT INTO time.
      checkError(
        exception = intercept[AnalysisException] {
          sql("alter table t alter column s set default (select 42 as alias)")
        },
        condition = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
        parameters = Map(
          "statement" -> "ALTER TABLE ALTER COLUMN",
          "colName" -> "`s`",
          "defaultValue" -> "(select 42 as alias)"))
      // The default value parses but the type is not coercible.
      checkError(
        exception = intercept[AnalysisException] {
          sql("alter table t alter column s set default false")
        },
        condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
        parameters = Map(
          "statement" -> "ALTER TABLE ALTER COLUMN",
          "colName" -> "`s`",
          "expectedType" -> "\"BIGINT\"",
          "defaultValue" -> "false",
          "actualType" -> "\"BOOLEAN\""))
      // The default value is disabled per configuration.
      withSQLConf(SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "false") {
        val sqlText = "alter table t alter column s set default 41 + 1"
        checkError(
          exception = intercept[ParseException] {
            sql(sqlText)
          },
          condition = "UNSUPPORTED_DEFAULT_VALUE.WITH_SUGGESTION",
          parameters = Map.empty,
          context = ExpectedContext(
            fragment = sqlText,
            start = 0,
            stop = 46))
      }
    }
    // Attempting to set a default value for a partitioning column is not allowed.
    withTable("t") {
      sql("create table t(i boolean, s bigint, q int default 42) using parquet partitioned by (i)")
      checkError(
        exception = intercept[AnalysisException] {
          sql("alter table t alter column i set default false")
        },
        condition = "CANNOT_ALTER_PARTITION_COLUMN",
        parameters = Map("tableName" -> "`spark_catalog`.`default`.`t`", "columnName" -> "`i`")
      )
    }
  }

  test("INSERT rows, ALTER TABLE ADD COLUMNS with DEFAULTs, then SELECT them") {
    case class Config(
        sqlConf: Option[(String, String)],
        useDataFrames: Boolean = false)
    def runTest(dataSource: String, config: Config): Unit = {
      def insertIntoT(): Unit = {
        sql("insert into t(a, i) values('xyz', 42)")
      }
      def withTableT(f: => Unit): Unit = {
        sql(s"create table t(a string, i int) using $dataSource")
        insertIntoT()
        withTable("t") { f }
      }
      // Positive tests:
      // Adding a column with a valid default value into a table containing existing data works
      // successfully. Querying data from the altered table returns the new value.
      withTableT {
        sql("alter table t add column (s string default concat('abc', 'def'))")
        checkAnswer(spark.table("t"), Row("xyz", 42, "abcdef"))
        checkAnswer(sql("select i, s from t"), Row(42, "abcdef"))
        // Now alter the column to change the default value. This still returns the previous value,
        // not the new value, since the behavior semantics are the same as if the first command had
        // performed a backfill of the new default value in the existing rows.
        sql("alter table t alter column s set default concat('ghi', 'jkl')")
        checkAnswer(sql("select i, s from t"), Row(42, "abcdef"))
      }
      // Adding a column with a default value and then inserting explicit NULL values works.
      // Querying data back from the table differentiates between the explicit NULL values and
      // default values.
      withTableT {
        sql("alter table t add column (s string default concat('abc', 'def'))")
        if (config.useDataFrames) {
          Seq((null, null, null)).toDF().write.insertInto("t")
        } else {
          sql("insert into t values(null, null, null)")
        }
        sql("alter table t add column (x boolean default true)")
        val insertedSColumn = null
        checkAnswer(spark.table("t"),
          Seq(
            Row("xyz", 42, "abcdef", true),
            Row(null, null, insertedSColumn, true)))
        checkAnswer(sql("select i, s, x from t"),
          Seq(
            Row(42, "abcdef", true),
            Row(null, insertedSColumn, true)))
      }
      // Adding two columns where only the first has a valid default value works successfully.
      // Querying data from the altered table returns the default value as well as NULL for the
      // second column.
      withTableT {
        sql("alter table t add column (s string default concat('abc', 'def'))")
        sql("alter table t add column (x string)")
        checkAnswer(spark.table("t"), Row("xyz", 42, "abcdef", null))
        checkAnswer(sql("select i, s, x from t"), Row(42, "abcdef", null))
      }
      // Test other supported data types.
      withTableT {
        sql("alter table t add columns (" +
          "s boolean default true, " +
          "t byte default cast(null as byte), " +
          "u short default cast(42 as short), " +
          "v float default 0, " +
          "w double default 0, " +
          "x date default cast('2021-01-02' as date), " +
          "y timestamp default cast('2021-01-02 01:01:01' as timestamp), " +
          "z timestamp_ntz default cast('2021-01-02 01:01:01' as timestamp_ntz), " +
          "a1 timestamp_ltz default cast('2021-01-02 01:01:01' as timestamp_ltz), " +
          "a2 decimal(5, 2) default 123.45," +
          "a3 bigint default 43," +
          "a4 smallint default cast(5 as smallint)," +
          "a5 tinyint default cast(6 as tinyint))")
        insertIntoT()
        // Manually inspect the result row values rather than using the 'checkAnswer' helper method
        // in order to ensure the values' correctness while avoiding minor type incompatibilities.
        val result: Array[Row] =
          sql("select s, t, u, v, w, x, y, z, a1, a2, a3, a4, a5 from t").collect()
        for (row <- result) {
          assert(row.length == 13)
          assert(row(0) == true)
          assert(row(1) == null)
          assert(row(2) == 42)
          assert(row(3) == 0.0f)
          assert(row(4) == 0.0d)
          assert(row(5).toString == "2021-01-02")
          assert(row(6).toString == "2021-01-02 01:01:01.0")
          assert(row(7).toString.startsWith("2021-01-02"))
          assert(row(8).toString == "2021-01-02 01:01:01.0")
          assert(row(9).toString == "123.45")
          assert(row(10) == 43L)
          assert(row(11) == 5)
          assert(row(12) == 6)
        }
      }
    }

    // This represents one test configuration over a data source.
    case class TestCase(
        dataSource: String,
        configs: Seq[Config])
    // Run the test several times using each configuration.
    Seq(
      TestCase(
        dataSource = "csv",
        Seq(
          Config(
            None),
          Config(
            Some(SQLConf.CSV_PARSER_COLUMN_PRUNING.key -> "false")))),
      TestCase(
        dataSource = "json",
        Seq(
          Config(
            None),
          Config(
            Some(SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key -> "false")))),
      TestCase(
        dataSource = "orc",
        Seq(
          Config(
            None),
          Config(
            Some(SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> "false")))),
      TestCase(
        dataSource = "parquet",
        Seq(
          Config(
            None),
          Config(
            Some(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false"))))
    ).foreach { testCase: TestCase =>
      testCase.configs.foreach { config: Config =>
        // Run the test twice, once using SQL for the INSERT operations and again using DataFrames.
        for (useDataFrames <- Seq(false, true)) {
          config.sqlConf.map { kv: (String, String) =>
            withSQLConf(kv) {
              // Run the test with the pair of custom SQLConf values.
              runTest(testCase.dataSource, config.copy(useDataFrames = useDataFrames))
            }
          }.getOrElse {
            // Run the test with default settings.
            runTest(testCase.dataSource, config.copy(useDataFrames = useDataFrames))
          }
        }
      }
    }
  }

  // Creates a table in `format` with two old rows, then adds columns whose existence defaults
  // have a NULL field, a NULL array element, a NULL nested struct or a decimal whose unscaled
  // value overflows a long, at the top level or in a struct and array (s, a, n, ta, sa, d, e, f,
  // w); compact and wide decimals that fit in a long (i, l, c); a binary value (b); and maps,
  // with a NULL or an overflowing decimal value, in a struct, next to a NULL or an overflowing
  // decimal in a struct, and in an array next to a NULL element (m, md, sm, sn, sw, am).
  private def withNullFieldAndWideDecimalDefaults(format: String)(f: => Unit): Unit = {
    val wide = "99999999999999999999999999999999999999"
    withSQLConf(
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
      SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
      SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> "true",
      SQLConf.ORC_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true") {
      withTable("t") {
        sql(s"create table t(id int) using $format")
        sql("insert into t values (1), (2)")
        sql("alter table t add columns (" +
          "s struct<tier: int, nickname: string> " +
          "default named_struct('tier', 1, 'nickname', cast(null as string)), " +
          "a struct<tier: int, scores: array<int>> " +
          "default named_struct('tier', 1, 'scores', array(1, null, 3)), " +
          "n struct<x: int, inner: struct<y: int>> " +
          "default named_struct('x', 1, 'inner', cast(null as struct<y: int>)), " +
          "ta array<int> default array(1, null, 3), " +
          "sa array<struct<x: int>> " +
          "default array(named_struct('x', 1), cast(null as struct<x: int>)), " +
          s"d decimal(38, 0) default $wide, " +
          "e decimal(19, 0) default -9999999999999999999, " +
          "f decimal(38, 30) default 1.5, " +
          "i decimal(9, 2) default 1.25, " +
          "l decimal(18, 0) default 999999999999999999, " +
          "c decimal(38, 10) default 123.5, " +
          "w struct<v: decimal(38, 0), vs: array<decimal(38, 0)>> " +
          s"default named_struct('v', $wide, 'vs', array($wide)), " +
          "b binary default X'0102', " +
          "m map<string, int> default map('a', cast(null as int), 'b', 2), " +
          s"md map<string, decimal(38, 0)> default map('a', $wide), " +
          "sm struct<m: map<string, decimal(38, 0)>> " +
          s"default named_struct('m', map('a', $wide)), " +
          "sn struct<n: int, m: map<string, int>> " +
          "default named_struct('n', cast(null as int), 'm', map('a', 1, 'b', 2)), " +
          "sw struct<v: decimal(38, 0), m: map<string, int>> " +
          s"default named_struct('v', $wide, 'm', map('a', 1, 'b', 2)), " +
          "am array<map<string, int>> " +
          "default array(map('a', 1, 'b', 2), cast(null as map<string, int>)))")
        f
      }
    }
  }

  test("SPARK-62034: vectorized readers fill existence defaults with NULL fields, wide " +
    "decimals, binary values and maps") {
    val wide = BigDecimal("99999999999999999999999999999999999999")
    val columns = Seq("s", "a", "n", "ta", "sa", "d", "e", "f", "w", "i", "l", "c", "b", "m", "md",
      "sm", "sn", "sw", "am")
    val twoEntries = Map("a" -> 1, "b" -> 2)
    // checkAnswer does not convert decimals inside arrays or maps to Scala BigDecimal.
    val values = Seq(Row(1, null), Row(1, Seq(1, null, 3)), Row(1, null), Seq(1, null, 3),
      Seq(Row(1), null), wide, BigDecimal("-9999999999999999999"), BigDecimal("1.5"),
      Row(wide, Seq(wide.bigDecimal)),
      BigDecimal("1.25"), BigDecimal("999999999999999999"), BigDecimal("123.5"),
      Array[Byte](1, 2), Map("a" -> null, "b" -> 2), Map("a" -> wide.bigDecimal),
      Row(Map("a" -> wide.bigDecimal)), Row(null, twoEntries), Row(wide, twoEntries),
      Seq(twoEntries, null))
    Seq("parquet", "orc").foreach { format =>
      withNullFieldAndWideDecimalDefaults(format) {
        // The catalog table reads through the V1 file format. Its files, read by path with the
        // table schema (which carries the existence defaults) and no V1 fallback, read through
        // the V2 reader factories.
        val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
        Seq(true, false).foreach { useV1 =>
          withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> (if (useV1) "parquet,orc" else "")) {
            val clue = s"$format, useV1 = $useV1"
            val df = if (useV1) {
              sql(s"select id, ${columns.mkString(", ")} from t")
            } else {
              spark.read.schema(table.schema).format(format).load(table.location.toString)
                .select("id", columns: _*)
            }
            // The defaults are filled only by a columnar scan.
            val scan = df.queryExecution.executedPlan.collectFirst {
              case scan: FileSourceScanExec => scan
              case scan: BatchScanExec => scan
            }
            assert(scan.exists(_.isInstanceOf[FileSourceScanExec]) == useV1, clue)
            assert(scan.exists(_.supportsColumnar), clue)
            checkAnswer(df, Seq(Row(1 +: values: _*), Row(2 +: values: _*)))
          }
        }
      }
    }
  }

  test("Row-based Parquet reader fills existence defaults of columns the file lacks, " +
    "wherever they are in the schema") {
    withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
      withTempPath { dir =>
        Seq((1, "click", "app"), (2, "view", "store")).toDF("event_id", "kind", "channel")
          .write.parquet(dir.getCanonicalPath)
        withTable("t") {
          // `source` is missing from the files and comes before `kind` and `channel`, which the
          // files have; `channel` has a default but must read its stored values.
          sql("create table t (event_id int, source string default 'legacy', kind string, " +
            s"channel string default 'web') using parquet location '${dir.toURI}'")
          val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
          // Without schema pruning the requested Parquet schema keeps the fields the file lacks.
          for (useV1 <- Seq(true, false); pruning <- Seq(true, false)) {
            withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> (if (useV1) "parquet" else ""),
                SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> pruning.toString) {
              // The catalog table reads through the V1 file format; reading the files by path
              // with the table schema, which carries the existence defaults, goes through V2.
              def read(columns: String*): DataFrame = if (useV1) {
                spark.table("t").select(columns.head, columns.tail: _*)
              } else {
                spark.read.schema(table.schema).parquet(dir.getCanonicalPath)
                  .select(columns.head, columns.tail: _*)
              }
              val clue = s"useV1 = $useV1, pruning = $pruning"
              val all = read("event_id", "source", "kind", "channel")
              assert(!all.queryExecution.executedPlan.exists {
                case scan: FileSourceScanExec => scan.supportsColumnar
                case scan: BatchScanExec => scan.supportsColumnar
                case _ => false
              }, clue)
              checkAnswer(all, Seq(Row(1, "legacy", "click", "app"),
                Row(2, "legacy", "view", "store")))
              // Without `source`, every column the file lacks comes after the ones it has.
              checkAnswer(read("event_id", "channel"), Seq(Row(1, "app"), Row(2, "store")))
              checkAnswer(read("source", "event_id"), Seq(Row("legacy", 1), Row("legacy", 2)))
            }
          }
          // A column added after the ones the file has still reads its default.
          sql("alter table t add column (region string default 'us')")
          Seq(true, false).foreach { pruning =>
            withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> pruning.toString) {
              checkAnswer(spark.table("t"), Seq(Row(1, "legacy", "click", "app", "us"),
                Row(2, "legacy", "view", "store", "us")))
            }
          }
        }
      }
    }
  }

  test("Row-based Parquet reader keeps existence defaults off columns the file has " +
    "when the requested schema drops them") {
    withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.LEGACY_PARQUET_RETURN_NULL_STRUCT_IF_ALL_FIELDS_MISSING.key -> "true") {
      withTempPath { dir =>
        sql("select 1 as id, named_struct('x', 10) as s").write.parquet(dir.getCanonicalPath)
        withTable("t") {
          // The files have `s` but none of its fields in the table, so the requested Parquet
          // schema drops `s`. It must read as NULL, as with the vectorized reader.
          sql("create table t (id int, s struct<a: int> default named_struct('a', 5)) " +
            s"using parquet location '${dir.toURI}'")
          checkAnswer(spark.table("t"), Row(1, null))
          checkAnswer(spark.table("t").select("s", "id"), Row(null, 1))
        }
      }
    }
  }

  test("SPARK-39985 Enable implicit DEFAULT column values in inserts from DataFrames") {
    // Negative test: explicit column "default" references are not supported in write operations
    // from DataFrames: since the operators are resolved one-by-one, any .select referring to
    // "default" generates a "column not found" error before any following .insertInto.
    withTable("t") {
      sql(s"create table t(a string, i int default 42) using parquet")
      checkError(
        exception = intercept[AnalysisException] {
          Seq("xyz").toDF().select("value", "default").write.insertInto("t")
        },
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map("objectName" -> "`default`", "proposal" -> "`value`"),
        context =
          ExpectedContext(fragment = "select", callSitePattern = getCurrentClassCallSitePattern))
    }
  }

  test("SPARK-40001 JSON DEFAULT columns = JSON_GENERATOR_WRITE_NULL_IF_WITH_DEFAULT_VALUE off") {
    // Check that the JSON_GENERATOR_WRITE_NULL_IF_WITH_DEFAULT_VALUE config overrides the
    // JSON_GENERATOR_IGNORE_NULL_FIELDS config.
    withSQLConf(SQLConf.JSON_GENERATOR_WRITE_NULL_IF_WITH_DEFAULT_VALUE.key -> "true",
      SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key -> "true") {
      withTable("t") {
        sql("create table t (a int default 42, b int) using json")
        sql("insert into t values (null, null)")
        // nulls should be written for fields with defaults, but not for fields without defaults.
        checkAnswer(readTableAsText("t"), Row("{\"a\":null}"))
        // default value is not filled in for existing fields.
        checkAnswer(spark.table("t"), Row(null, null))
      }
    }
    withSQLConf(SQLConf.JSON_GENERATOR_WRITE_NULL_IF_WITH_DEFAULT_VALUE.key -> "false",
      SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key -> "true") {
      withTable("t") {
        sql("create table t (a int default 42, b int) using json")
        sql("insert into t(a,b) values (null, null)")
        // nulls should not be written for either field
        checkAnswer(readTableAsText("t"), Row("{}"))
        // default value is filled in for missing fields.
        checkAnswer(spark.table("t"), Row(42, null))
      }
    }
    // SPARK-52772 complex types get same null handling.
    withSQLConf(SQLConf.JSON_GENERATOR_WRITE_NULL_IF_WITH_DEFAULT_VALUE.key -> "true",
      SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key -> "true") {
      withTable("t") {
        sql("create table t (a struct<x: long> default struct(42), b int) using json")
        // The cast gets the TableOutputResolver to enter the Struct,Struct case.
        sql("insert into t values (cast(null as struct<x: int>), null)")
        // nulls should be written for fields with defaults, but not for fields without defaults.
        checkAnswer(readTableAsText("t"), Row("{\"a\":null}"))
        // default value is not filled in for existing fields.
        checkAnswer(spark.table("t"), Row(null, null))
      }
    }
    withSQLConf(SQLConf.JSON_GENERATOR_WRITE_NULL_IF_WITH_DEFAULT_VALUE.key -> "false",
      SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key -> "true") {
      withTable("t") {
        sql("""create table t (
              |    a struct<x: long> default struct(43),
              |    b int default 17,
              |    c struct<y: long>)
              | using json
              |""".stripMargin)
        sql("insert into t values (cast(null as struct<x: int>), null, struct(5 as z))")
        // nulls should not be written for a or b fields
        checkAnswer(readTableAsText("t"), Row("{\"c\":{\"y\":5}}"))
        // default value is filled in for missing fields.
        checkAnswer(spark.table("t"), Row(Row(43), 17, Row(5)))
      }
    }
    // SPARK-52772 Should not pick up JSON DEFAULT from source
    withSQLConf(SQLConf.JSON_GENERATOR_WRITE_NULL_IF_WITH_DEFAULT_VALUE.key -> "true",
      SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key -> "true") {
      withTable("t", "u") {
        sql("create table t (a int default 42, b int) using json")
        sql("create table u (a int, b int) using json") // NO DEFAULT
        sql("insert into t values (null, null)")
        sql("insert into u select a, b from t")
        // t.a gets explicit null
        checkAnswer(readTableAsText("t"), Row("{\"a\":null}"))
        // u.a has null ignored
        checkAnswer(readTableAsText("u"), Row("{}"))
        // t.a reads explicit null
        checkAnswer(spark.table("t"), Row(null, null))
        // u.a reads implicit null
        checkAnswer(spark.table("u"), Row(null, null))
      }
    }
    withSQLConf(SQLConf.JSON_GENERATOR_WRITE_NULL_IF_WITH_DEFAULT_VALUE.key -> "false",
      SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key -> "true") {
      withTable("t", "u") {
        sql("create table t (a int default null, b int) using json")
        sql("create table u (a int, b int) using json") // NO DEFAULT
        sql("insert into t values (null, null)")
        sql("insert into u select a, b from t")
        // t.a gets explicit null
        checkAnswer(readTableAsText("t"), Row("{}"))
        // u.a has null ignored
        checkAnswer(readTableAsText("u"), Row("{}"))
        // t.a missing key becomes default value.
        checkAnswer(spark.table("t"), Row(null, null))
        // u.a reads implicit null
        checkAnswer(spark.table("u"), Row(null, null))
      }
    }
    // SPARK-52772 Should not pick up JSON DEFAULT from source, even after rewrites
    withSQLConf(SQLConf.JSON_GENERATOR_WRITE_NULL_IF_WITH_DEFAULT_VALUE.key -> "true",
      SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key -> "true") {
      withTable("t", "u") {
        sql("create table t (a int default 42, b int) using json")
        sql("create table u (a int, b int) using json") // NO DEFAULT
        sql("insert into t values (null, null)")
        sql("insert into u select cast(a as int), b from t")
        // t.a gets explicit null
        checkAnswer(readTableAsText("t"), Row("{\"a\":null}"))
        // u.a has null ignored
        checkAnswer(readTableAsText("u"), Row("{}"))
        // t.a reads explicit null
        checkAnswer(spark.table("t"), Row(null, null))
        // u.a reads implicit null
        checkAnswer(spark.table("u"), Row(null, null))
      }
    }
  }

  private def readTableAsText(tableName: String): DataFrame = {
    val meta = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
    val path = meta.location.toString
    spark.read.text(path)
  }

  test("SPARK-39557 INSERT INTO statements with tables with array defaults") {
    // Positive tests: array types are supported as default values.
    case class Config(
        dataSource: String,
        useDataFrames: Boolean = false)
    Seq(
      Config(
        "parquet"),
      Config(
        "parquet",
        useDataFrames = true),
      Config(
        "json"),
      Config(
        "json",
        useDataFrames = true),
      Config(
        "orc"),
      Config(
        "orc",
        useDataFrames = true)).foreach { config =>
      withTable("t") {
        sql(s"create table t(i boolean) using ${config.dataSource}")
        if (config.useDataFrames) {
          Seq(false).toDF().write.insertInto("t")
        } else {
          sql("insert into t select false")
        }
        sql("alter table t add column s array<int> default array(1, 2)")
        checkAnswer(spark.table("t"), Row(false, Seq(1, 2)))
      }
    }
    // Negative tests: provided array element types must match their corresponding DEFAULT
    // declarations, if applicable.
    Seq(
      Config(
        "parquet"),
      Config(
        "parquet",
        true)).foreach { config =>
      withTable("t") {
        sql(s"create table t(i boolean) using ${config.dataSource}")
        if (config.useDataFrames) {
          Seq((false)).toDF().write.insertInto("t")
        } else {
          sql("insert into t select false")
        }
        checkError(
          exception = intercept[AnalysisException] {
            sql("alter table t add column s array<int> default array('abc', 'def')")
          },
          condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
          parameters = Map(
            "statement" -> "ALTER TABLE ADD COLUMNS",
            "colName" -> "`s`",
            "expectedType" -> "\"ARRAY<INT>\"",
            "defaultValue" -> "array('abc', 'def')",
            "actualType" -> "\"ARRAY<STRING>\""))
      }
    }
  }

  test("SPARK-39557 INSERT INTO statements with tables with struct defaults") {
    // Positive tests: struct types are supported as default values.
    case class Config(
        dataSource: String,
        useDataFrames: Boolean = false)
    Seq(
      Config(
        "parquet"),
      Config(
        "parquet",
        useDataFrames = true),
      Config(
        "json"),
      Config(
        "json",
        useDataFrames = true),
      Config(
        "orc"),
      Config(
        "orc",
        useDataFrames = true)).foreach { config =>
      withTable("t") {
        sql(s"create table t(i boolean) using ${config.dataSource}")
        if (config.useDataFrames) {
          Seq((false)).toDF().write.insertInto("t")
        } else {
          sql("insert into t select false")
        }
        sql("alter table t add column s struct<x boolean, y string> default struct(true, 'abc')")
        checkAnswer(spark.table("t"), Row(false, Row(true, "abc")))
      }
    }

    // Negative tests: provided map element types must match their corresponding DEFAULT
    // declarations, if applicable.
    Seq(
      Config(
        "parquet"),
      Config(
        "parquet",
        true)).foreach { config =>
      withTable("t") {
        sql(s"create table t(i boolean) using ${config.dataSource}")
        if (config.useDataFrames) {
          Seq((false)).toDF().write.insertInto("t")
        } else {
          sql("insert into t select false")
        }
        checkError(
          exception = intercept[AnalysisException] {
            sql("alter table t add column s struct<x boolean, y string> default struct(42, 56)")
          },
          condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
          parameters = Map(
            "statement" -> "ALTER TABLE ADD COLUMNS",
            "colName" -> "`s`",
            "expectedType" -> "\"STRUCT<x: BOOLEAN, y: STRING>\"",
            "defaultValue" -> "struct(42, 56)",
            "actualType" -> "\"STRUCT<col1: INT NOT NULL, col2: INT NOT NULL>\""))
      }
    }
  }

  test("SPARK-39557 INSERT INTO statements with tables with map defaults") {
    // Positive tests: map types are supported as default values.
    case class Config(
        dataSource: String,
        useDataFrames: Boolean = false)
    Seq(
      Config(
        "parquet"),
      Config(
        "parquet",
        useDataFrames = true),
      Config(
        "json"),
      Config(
        "json",
        useDataFrames = true),
      Config(
        "orc"),
      Config(
        "orc",
        useDataFrames = true)).foreach { config =>
      withTable("t") {
        sql(s"create table t(i boolean) using ${config.dataSource}")
        if (config.useDataFrames) {
          Seq((false)).toDF().write.insertInto("t")
        } else {
          sql("insert into t select false")
        }
        sql("alter table t add column s map<string, boolean> default map('abc', true)")
        checkAnswer(spark.table("t"), Row(false, Map("abc" -> true)))
      }
      withTable("t") {
        sql(
          s"""
            create table t(
              i int,
              s struct<
                x array<
                  struct<a int, b int>>,
                y array<
                  map<string, boolean>>>
              default struct(
                array(
                  struct(1, 2)),
                array(
                  map('def', false, 'jkl', true))))
              using ${config.dataSource}""")
        sql("insert into t select 1, default")
        sql("alter table t alter column s drop default")
        if (config.useDataFrames) {
          Seq((2, null)).toDF().write.insertInto("t")
        } else {
          sql("insert into t select 2, default")
        }
        sql(
          """
            alter table t alter column s
            set default struct(
              array(
                struct(3, 4)),
              array(
                map('mno', false, 'pqr', true)))""")
        sql("insert into t select 3, default")
        sql(
          """
            alter table t
            add column t array<
              map<string, boolean>>
            default array(
              map('xyz', true))""")
        sql("insert into t(i, s) select 4, default")
        checkAnswer(spark.table("t"),
          Seq(
            Row(1,
              Row(Seq(Row(1, 2)), Seq(Map("def" -> false, "jkl" -> true))),
              Seq(Map("xyz" -> true))),
            Row(2,
              null,
              Seq(Map("xyz" -> true))),
            Row(3,
              Row(Seq(Row(3, 4)), Seq(Map("mno" -> false, "pqr" -> true))),
              Seq(Map("xyz" -> true))),
            Row(4,
              Row(Seq(Row(3, 4)), Seq(Map("mno" -> false, "pqr" -> true))),
              Seq(Map("xyz" -> true)))))
      }
    }
    // Negative tests: provided map element types must match their corresponding DEFAULT
    // declarations, if applicable.
    Seq(
      Config(
        "parquet"),
      Config(
        "parquet",
        true)).foreach { config =>
      withTable("t") {
        sql(s"create table t(i boolean) using ${config.dataSource}")
        if (config.useDataFrames) {
          Seq((false)).toDF().write.insertInto("t")
        } else {
          sql("insert into t select false")
        }
        checkError(
          exception = intercept[AnalysisException] {
            sql("alter table t add column s map<boolean, string> default map(42, 56)")
          },
          condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
          parameters = Map(
            "statement" -> "ALTER TABLE ADD COLUMNS",
            "colName" -> "`s`",
            "expectedType" -> "\"MAP<BOOLEAN, STRING>\"",
            "defaultValue" -> "map(42, 56)",
            "actualType" -> "\"MAP<INT, INT>\""))
      }
    }
  }

  test("SPARK-39643 Prohibit subquery expressions in DEFAULT values") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("create table t(a string default (select 'abc')) using parquet")
      },
      condition = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
      parameters = Map(
        "statement" -> "CREATE TABLE",
        "colName" -> "`a`",
        "defaultValue" -> "(select 'abc')"))
    checkError(
      exception = intercept[AnalysisException] {
        sql("create table t(a string default exists(select 42 where true)) using parquet")
      },
      condition = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
      parameters = Map(
        "statement" -> "CREATE TABLE",
        "colName" -> "`a`",
        "defaultValue" -> "exists(select 42 where true)"))
    checkError(
      exception = intercept[AnalysisException] {
        sql("create table t(a string default 1 in (select 1 union all select 2)) using parquet")
      },
      condition = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
      parameters = Map(
        "statement" -> "CREATE TABLE",
        "colName" -> "`a`",
        "defaultValue" -> "1 in (select 1 union all select 2)"))
  }

  test("SPARK-39844 Restrict adding DEFAULT columns for existing tables to certain sources") {
    Seq("csv", "json", "orc", "parquet").foreach { provider =>
      withTable("t1") {
        // Set the allowlist of table providers to include the new table type for all SQL commands.
        withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> provider) {
          // It is OK to create a new table with a column DEFAULT value assigned if the table
          // provider is in the allowlist.
          sql(s"create table t1(a int default 42) using $provider")
          // It is OK to add a new column to the table with a DEFAULT value to the existing table
          // since this table provider is not yet present in the
          // 'ADD_DEFAULT_COLUMN_EXISTING_TABLE_BANNED_PROVIDERS' denylist.
          sql(s"alter table t1 add column (b string default 'abc')")
          // Insert a row into the table and check that the assigned DEFAULT value is correct.
          sql(s"insert into t1 values (42, default)")
          checkAnswer(spark.table("t1"), Row(42, "abc"))
        }
        // Now update the allowlist of table providers to prohibit ALTER TABLE ADD COLUMN commands
        // from assigning DEFAULT values.
        withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> s"$provider*") {
          checkError(
            exception = intercept[AnalysisException] {
              // Try to add another column to the existing table again. This fails because the table
              // provider is now in the denylist.
              sql(s"alter table t1 add column (b string default 'abc')")
            },
            condition = "ADD_DEFAULT_UNSUPPORTED",
            parameters = Map(
              "statementType" -> "ALTER TABLE ADD COLUMNS",
              "dataSource" -> provider))
          withTable("t2") {
            // It is still OK to create a new table with a column DEFAULT value assigned, even if
            // the table provider is in the above denylist.
            sql(s"create table t2(a int default 42) using $provider")
            // Insert a row into the table and check that the assigned DEFAULT value is correct.
            sql(s"insert into t2 values (default)")
            checkAnswer(spark.table("t2"), Row(42))
          }
        }
      }
    }
  }

  test("SPARK-43071: INSERT INTO from queries whose final operators are not projections") {
    def runTest(insert: String, expected: Seq[Row]): Unit = {
      withTable("t1", "t2") {
        sql("create table t1(i boolean, s bigint default 42) using parquet")
        sql("insert into t1 values (true, 41), (false, default)")
        sql("create table t2(i boolean default true, s bigint default 42, " +
          "t string default 'abc') using parquet")
        sql(insert)
        checkAnswer(spark.table("t2"), expected)
      }
    }
    def expectFail(insert: String): Unit = {
      withTable("t1", "t2") {
        sql("create table t1(i boolean, s bigint default 42) using parquet")
        sql("insert into t1 values (true, 41), (false, default)")
        sql("create table t2(i boolean default true, s bigint default 42, " +
          "t string default 'abc') using parquet")
        assert(intercept[AnalysisException](sql(insert)).errorClass.get.startsWith(
          "UNRESOLVED_COLUMN"))
      }
    }
    // The DEFAULT references in these query patterns are detected and replaced.
    runTest("insert into t2 (i, s) select default, s from t1 order by s limit 1",
      Seq(Row(true, 41L, "abc")))
    runTest("insert into t2 (i, s) select default, s from t1 order by s limit 1 offset 1",
      Seq(Row(true, 42L, "abc")))
    runTest("insert into t2 (i, s) select default, default from t1 inner join t1 using (i, s)",
      Seq(Row(true, 42L, "abc"),
        Row(true, 42L, "abc")))
    // The DEFAULT references in these query patterns are not detected.
    expectFail("insert into t2 (i, s) select default, 41L union all select default, 42L")
    expectFail("insert into t2 (i, s) select default, min(s) from t1 group by i")
  }

  test("Stop task set if FileAlreadyExistsException was thrown") {
    val tableName = "t"
    Seq(true, false).foreach { fastFail =>
      withSQLConf("fs.file.impl" -> classOf[FileExistingTestFileSystem].getName,
        "fs.file.impl.disable.cache" -> "true",
        SQLConf.FASTFAIL_ON_FILEFORMAT_OUTPUT.key -> fastFail.toString) {
        withTable(tableName) {
          sql(
            s"""
              |CREATE TABLE $tableName(i INT, part1 INT) USING PARQUET
              |PARTITIONED BY (part1)
          """.stripMargin)

          val df = Seq((1, 1)).toDF("i", "part1")
          val err = intercept[SparkException] {
            df.write.mode("overwrite").format("parquet").insertInto(tableName)
          }

          if (fastFail) {
            assert(err.getMessage.contains("can not write to output file: " +
              "org.apache.hadoop.fs.FileAlreadyExistsException"))
          } else {
            checkError(
              exception = err,
              condition = "TASK_WRITE_FAILED",
              parameters = Map("path" -> s".*$tableName"),
              matchPVals = true
            )
          }
        }
      }
    }
  }

  test("SPARK-29174 Support LOCAL in INSERT OVERWRITE DIRECTORY to data source") {
    withTempPath { dir =>
      val path = dir.toURI.getPath
      sql(s"""create table tab1 ( a int) using parquet location '$path'""")
      sql("insert into tab1 values(1)")
      checkAnswer(sql("select * from tab1"), Seq(1).map(i => Row(i)))
      sql("create table tab2 ( a int) using parquet")
      sql("insert into tab2 values(2)")
      checkAnswer(sql("select * from tab2"), Seq(2).map(i => Row(i)))
      sql(s"""insert overwrite local directory '$path' using parquet select * from tab2""")
      sql("refresh table tab1")
      checkAnswer(sql("select * from tab1"), Seq(2).map(i => Row(i)))
    }
  }

  test("SPARK-29174 fail LOCAL in INSERT OVERWRITE DIRECT remote path") {
    checkError(
      exception = intercept[ParseException] {
        sql("insert overwrite local directory 'hdfs:/abcd' using parquet select 1")
      },
      condition = "LOCAL_MUST_WITH_SCHEMA_FILE",
      parameters = Map("actualSchema" -> "hdfs"),
      context = ExpectedContext(
        fragment = "insert overwrite local directory 'hdfs:/abcd' using parquet",
        start = 0,
        stop = 58))
  }

  test("SPARK-32508 " +
    "Disallow empty part col values in partition spec before static partition writing") {
    withTable("insertTable") {
      sql(
        """
          |CREATE TABLE insertTable(i int, part1 string, part2 string) USING PARQUET
          |PARTITIONED BY (part1, part2)
            """.stripMargin)
      checkError(
        exception = intercept[AnalysisException] {
          sql("INSERT INTO TABLE insertTable PARTITION(part1=1, part2='') SELECT 1")
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> ("The spec ([part1=Some(1), part2=Some()]) " +
            "contains an empty partition column value"))
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql("INSERT INTO TABLE insertTable PARTITION(part1='', part2) SELECT 1 ,'' AS part2")
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> ("The spec ([part1=Some(), part2=None]) " +
            "contains an empty partition column value"))
      )

      sql("INSERT INTO TABLE insertTable PARTITION(part1='1', part2='2') SELECT 1")
      sql("INSERT INTO TABLE insertTable PARTITION(part1='1', part2) SELECT 1 ,'2' AS part2")
      sql("INSERT INTO TABLE insertTable PARTITION(part1='1', part2) SELECT 1 ,'' AS part2")
    }
  }

  test("SPARK-33294: Add query resolved check before analyze InsertIntoDir") {
    withTempPath { path =>
      val insert = s"INSERT OVERWRITE DIRECTORY '${path.getAbsolutePath}' USING PARQUET"
      checkError(
        exception = intercept[AnalysisException] {
          sql(
            s"""
              |$insert
              |SELECT * FROM (
              | SELECT c3 FROM (
              |  SELECT c1, c2 from values(1,2) t(c1, c2)
              |  )
              |)
            """.stripMargin)
        },
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        sqlState = "42703",
        parameters = Map(
          "objectName" -> "`c3`",
          "proposal" -> "`c1`, `c2`"),
        context = ExpectedContext(
          fragment = "c3",
          start = insert.length + 26,
          stop = insert.length + 27))
    }
  }

  test("SPARK-34926: PartitioningUtils.getPathFragment() should respect partition value is null") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1(id INT) USING PARQUET")
      sql(
        """
          |CREATE TABLE t2 (c1 INT, part STRING)
          |  USING parquet
          |PARTITIONED BY (part)
          |""".stripMargin)
      sql(
        """
          |INSERT INTO TABLE t2 PARTITION (part = null)
          |SELECT * FROM t1 where 1=0""".stripMargin)
      checkAnswer(spark.table("t2"), Nil)
    }
  }

  test("SPARK-35106: insert overwrite with custom partition path") {
    withTempPath { path =>
      withTable("t") {
      sql(
        """
          |create table t(i int, part1 int, part2 int) using parquet
          |partitioned by (part1, part2)
        """.stripMargin)

        sql(s"alter table t add partition(part1=1, part2=1) location '${path.getAbsolutePath}'")
        sql(s"insert into t partition(part1=1, part2=1) select 1")
        checkAnswer(spark.table("t"), Row(1, 1, 1))

        sql("insert overwrite table t partition(part1=1, part2=1) select 2")
        checkAnswer(spark.table("t"), Row(2, 1, 1))

        sql("insert overwrite table t partition(part1=2, part2) select 2, 2")
        checkAnswer(spark.table("t"), Row(2, 1, 1) :: Row(2, 2, 2) :: Nil)

        sql("insert overwrite table t partition(part1=1, part2=2) select 3")
        checkAnswer(spark.table("t"), Row(2, 1, 1) :: Row(2, 2, 2) :: Row(3, 1, 2) :: Nil)

        sql("insert overwrite table t partition(part1=1, part2) select 4, 1")
        checkAnswer(spark.table("t"), Row(4, 1, 1) :: Row(2, 2, 2) :: Nil)
      }
    }
  }

  test("SPARK-35106: dynamic partition overwrite with custom partition path") {
    withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> PartitionOverwriteMode.DYNAMIC.toString) {
      withTempPath { path =>
        withTable("t") {
          sql(
            """
              |create table t(i int, part1 int, part2 int) using parquet
              |partitioned by (part1, part2)
            """.stripMargin)

          sql(s"insert into t partition(part1=1, part2=1) select 1")
          checkAnswer(spark.table("t"), Row(1, 1, 1))

          sql(s"alter table t add partition(part1=1, part2=2) location '${path.getAbsolutePath}'")

          // dynamic partition overwrite to empty custom partition
          sql(s"insert overwrite table t partition(part1=1, part2=2) select 1")
          checkAnswer(spark.table("t"), Row(1, 1, 1) :: Row(1, 1, 2) :: Nil)

          // dynamic partition overwrite to non-empty custom partition
          sql("insert overwrite table t partition(part1=1, part2=2) select 2")
          checkAnswer(spark.table("t"), Row(1, 1, 1) :: Row(2, 1, 2) :: Nil)
        }
      }
    }
  }

  test("SPARK-35106: Throw exception when rename custom partition paths returns false") {
    withSQLConf(
      "fs.file.impl" -> classOf[RenameFromSparkStagingToFinalDirAlwaysTurnsFalseFilesystem].getName,
      "fs.file.impl.disable.cache" -> "true") {
      withTempPath { path =>
        withTable("t") {
          sql(
            """
              |create table t(i int, part1 int, part2 int) using parquet
              |partitioned by (part1, part2)
            """.stripMargin)

          sql(s"alter table t add partition(part1=1, part2=1) location '${path.getAbsolutePath}'")

          val e = intercept[IOException] {
            sql(s"insert into t partition(part1=1, part2=1) select 1")
          }
          assert(e.getMessage.contains("Failed to rename"))
          assert(e.getMessage.contains("when committing files staged for absolute location"))
        }
      }
    }
  }

  test("SPARK-35106: Throw exception when rename dynamic partition paths returns false") {
    withSQLConf(
      "fs.file.impl" -> classOf[RenameFromSparkStagingToFinalDirAlwaysTurnsFalseFilesystem].getName,
      "fs.file.impl.disable.cache" -> "true",
      SQLConf.PARTITION_OVERWRITE_MODE.key -> PartitionOverwriteMode.DYNAMIC.toString) {

      withTable("t") {
        sql(
          """
            |create table t(i int, part1 int, part2 int) using parquet
            |partitioned by (part1, part2)
          """.stripMargin)

        val e = intercept[IOException] {
          sql(s"insert overwrite table t partition(part1, part2) values (1, 1, 1)")
        }
        assert(e.getMessage.contains("Failed to rename"))
        assert(e.getMessage.contains(
          "when committing files staged for overwriting dynamic partitions"))
      }
    }
  }

  test("SPARK-36980: Insert support query with CTE") {
    withTable("t") {
      sql("CREATE TABLE t(i int, part1 int, part2 int) using parquet")
      sql("INSERT INTO t WITH v1(c1) as (values (1)) select 1, 2, 3 from v1")
      checkAnswer(spark.table("t"), Row(1, 2, 3))
    }
  }

  test("SELECT clause with star wildcard") {
    withTable("t1") {
      sql("CREATE TABLE t1(c1 int, c2 string) using parquet")
      sql("INSERT INTO TABLE t1 select * from jt where a=1")
      checkAnswer(spark.table("t1"), Row(1, "str1"))
    }

    withTable("t1") {
      sql("CREATE TABLE t1(c1 int, c2 string, c3 int) using parquet")
      sql("INSERT INTO TABLE t1(c1, c2) select * from jt where a=1")
      checkAnswer(spark.table("t1"), Row(1, "str1", null))
      sql("INSERT INTO TABLE t1 select *, 2 from jt where a=2")
      checkAnswer(spark.table("t1"), Seq(Row(1, "str1", null), Row(2, "str2", 2)))
    }
  }

  test("SPARK-37294: insert ANSI intervals into a table partitioned by the interval columns") {
    val tbl = "interval_table"
    Seq(PartitionOverwriteMode.DYNAMIC, PartitionOverwriteMode.STATIC).foreach { mode =>
      withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> mode.toString) {
        withTable(tbl) {
          sql(
            s"""
              |CREATE TABLE $tbl (i INT, part1 INTERVAL YEAR, part2 INTERVAL DAY) USING PARQUET
              |PARTITIONED BY (part1, part2)
              """.stripMargin)

          sql(
            s"""ALTER TABLE $tbl ADD PARTITION (
               |part1 = INTERVAL '2' YEAR,
               |part2 = INTERVAL '3' DAY)""".stripMargin)
          sql(s"INSERT OVERWRITE TABLE $tbl SELECT 1, INTERVAL '2' YEAR, INTERVAL '3' DAY")
          sql(s"INSERT INTO TABLE $tbl SELECT 4, INTERVAL '5' YEAR, INTERVAL '6' DAY")
          sql(
            s"""
               |INSERT INTO $tbl
               | PARTITION (part1 = INTERVAL '8' YEAR, part2 = INTERVAL '9' DAY)
               |SELECT 7""".stripMargin)

          checkAnswer(
            spark.table(tbl),
            Seq(Row(1, Period.ofYears(2), Duration.ofDays(3)),
              Row(4, Period.ofYears(5), Duration.ofDays(6)),
              Row(7, Period.ofYears(8), Duration.ofDays(9))))
        }
      }
    }
  }

  test("SPARK-42286: Insert into a table select from case when with cast, positive test") {
    withTable("t1", "t2") {
      sql("create table t1 (x int) using parquet")
      sql("insert into t1 values (1), (2)")
      sql("create table t2 (x Decimal(9, 0)) using parquet")
      sql("insert into t2 select 0 - (case when x = 1 then 1 else x end) from t1 where x = 1")
      checkAnswer(spark.table("t2"), Row(-1))
    }
  }

  test("SPARK-46370: Querying a table should not invalidate the column defaults") {
    withTable("t") {
      // Create a table and insert some rows into it, changing the default value of a column
      // throughout.
      spark.sql("CREATE TABLE t(i INT, s STRING DEFAULT 'def') USING CSV")
      spark.sql("INSERT INTO t SELECT 1, DEFAULT")
      spark.sql("ALTER TABLE t ALTER COLUMN s DROP DEFAULT")
      spark.sql("INSERT INTO t SELECT 2, DEFAULT")
      // Run a query to trigger the table relation cache.
      val results = spark.table("t").collect()
      assert(results.length == 2)
      // Change the column default value and insert another row. Then query the table's contents
      // and the results should be correct.
      spark.sql("ALTER TABLE t ALTER COLUMN s SET DEFAULT 'mno'")
      spark.sql("INSERT INTO t SELECT 3, DEFAULT").collect()
      checkAnswer(
        spark.table("t"),
        Seq(
          Row(1, "def"),
          Row(2, null),
          Row(3, "mno")))
    }
  }

  test("UNSUPPORTED_OVERWRITE.TABLE: Can't overwrite a table that is also being read from") {
    val tableName = "t1"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (a STRING, b INT) USING parquet")
      checkError(
        exception = intercept[AnalysisException] {
          spark.table(tableName).write.mode(SaveMode.Overwrite).saveAsTable(tableName)
        },
        condition = "UNSUPPORTED_OVERWRITE.TABLE",
        parameters = Map("table" -> s"`spark_catalog`.`default`.`$tableName`")
      )
    }
  }

  test("SPARK-55716: V1 INSERT rejects null into NOT NULL column for file sources") {
    Seq("parquet", "orc", "json").foreach { format =>
      withSQLConf(SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "true") {
        withTable("t") {
          sql(s"CREATE TABLE t(i INT NOT NULL, s STRING NOT NULL) USING $format")
          // V1 DataSource writes now enforce NOT NULL constraints via AssertNotNull
          val e1 = intercept[SparkRuntimeException] {
            sql("INSERT INTO t VALUES(null, 'a')")
          }
          assert(e1.getCondition === "NOT_NULL_ASSERT_VIOLATION")
          val e2 = intercept[SparkRuntimeException] {
            sql("INSERT INTO t VALUES(1, null)")
          }
          assert(e2.getCondition === "NOT_NULL_ASSERT_VIOLATION")
          // Valid insert should succeed
          sql("INSERT INTO t VALUES(1, 'a')")
          checkAnswer(spark.table("t"), Seq(Row(1, "a")))
        }
      }
    }
  }

  test("SPARK-55716: V1 INSERT NOT NULL enforcement respects storeAssignmentPolicy") {
    Seq("parquet", "orc").foreach { format =>
      // ANSI mode (default): rejects null
      withSQLConf(
        SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "true",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString) {
        withTable("t") {
          sql(s"CREATE TABLE t(i INT NOT NULL) USING $format")
          val e = intercept[SparkRuntimeException] {
            sql("INSERT INTO t VALUES(null)")
          }
          assert(e.getCondition === "NOT_NULL_ASSERT_VIOLATION")
        }
      }
      // STRICT mode: also rejects null (fails at analysis with type mismatch)
      withSQLConf(
        SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "true",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.STRICT.toString) {
        withTable("t") {
          sql(s"CREATE TABLE t(i INT NOT NULL) USING $format")
          intercept[AnalysisException] {
            sql("INSERT INTO t VALUES(null)")
          }
        }
      }
      // LEGACY mode: allows null (no AssertNotNull injected)
      withSQLConf(
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.LEGACY.toString) {
        withTable("t") {
          sql(s"CREATE TABLE t(i INT NOT NULL) USING $format")
          sql("INSERT INTO t VALUES(null)")
          checkAnswer(spark.table("t"), Seq(Row(null)))
        }
      }
      // Legacy config: allows null even in ANSI mode
      withSQLConf(
        SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "false") {
        withTable("t") {
          sql(s"CREATE TABLE t(i INT NOT NULL) USING $format")
          sql("INSERT INTO t VALUES(null)")
          checkAnswer(spark.table("t"), Seq(Row(null)))
        }
      }
    }
  }

  test("SPARK-55716: V1 INSERT rejects null with V2 file source path") {
    Seq("parquet", "orc").foreach { format =>
      withSQLConf(
        SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "") {
        withTable("t") {
          sql(s"CREATE TABLE t(i INT NOT NULL, s STRING NOT NULL) USING $format")
          val e = intercept[SparkRuntimeException] {
            sql("INSERT INTO t VALUES(null, 'a')")
          }
          assert(e.getCondition === "NOT_NULL_ASSERT_VIOLATION")
        }
      }
    }
  }

  test("SPARK-55716: V1 INSERT rejects null array element for NOT NULL element type") {
    Seq("parquet", "orc").foreach { format =>
      withSQLConf(SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "true") {
      withTable("t") {
        val schema = new StructType()
          .add("a", ArrayType(IntegerType, containsNull = false))
        spark.sessionState.catalog.createTable(
          CatalogTable(
            identifier = TableIdentifier("t"),
            tableType = CatalogTableType.MANAGED,
            storage = CatalogStorageFormat.empty,
            schema = schema,
            provider = Some(format)),
          ignoreIfExists = false)
        val e = intercept[SparkRuntimeException] {
          sql("INSERT INTO t SELECT array(1, null, 3)")
        }
        assert(e.getCondition === "NOT_NULL_ASSERT_VIOLATION")
        // Valid insert should succeed
        sql("INSERT INTO t SELECT array(1, 2, 3)")
        checkAnswer(spark.table("t"), Seq(Row(Seq(1, 2, 3))))
      }
      }
    }
  }

  test("SPARK-55716: V1 INSERT rejects null struct field for NOT NULL field") {
    Seq("parquet", "orc").foreach { format =>
      withSQLConf(SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "true") {
      withTable("t") {
        val schema = new StructType()
          .add("s", new StructType()
            .add("x", IntegerType, nullable = false)
            .add("y", StringType, nullable = false))
        spark.sessionState.catalog.createTable(
          CatalogTable(
            identifier = TableIdentifier("t"),
            tableType = CatalogTableType.MANAGED,
            storage = CatalogStorageFormat.empty,
            schema = schema,
            provider = Some(format)),
          ignoreIfExists = false)
        val e = intercept[SparkRuntimeException] {
          sql("INSERT INTO t SELECT named_struct('x', null, 'y', 'hello')")
        }
        assert(e.getCondition === "NOT_NULL_ASSERT_VIOLATION")
        // Valid insert should succeed
        sql("INSERT INTO t SELECT named_struct('x', 1, 'y', 'hello')")
        checkAnswer(spark.table("t"), Seq(Row(Row(1, "hello"))))
      }
      }
    }
  }

  test("SPARK-55716: V1 INSERT rejects null map value for NOT NULL value type") {
    Seq("parquet", "orc").foreach { format =>
      withSQLConf(SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "true") {
      withTable("t") {
        val schema = new StructType()
          .add("m", MapType(StringType, IntegerType, valueContainsNull = false))
        spark.sessionState.catalog.createTable(
          CatalogTable(
            identifier = TableIdentifier("t"),
            tableType = CatalogTableType.MANAGED,
            storage = CatalogStorageFormat.empty,
            schema = schema,
            provider = Some(format)),
          ignoreIfExists = false)
        val e = intercept[SparkRuntimeException] {
          sql("INSERT INTO t SELECT map('a', 1, 'b', null)")
        }
        assert(e.getCondition === "NOT_NULL_ASSERT_VIOLATION")
        // Valid insert should succeed
        sql("INSERT INTO t SELECT map('a', 1, 'b', 2)")
        checkAnswer(spark.table("t"), Seq(Row(Map("a" -> 1, "b" -> 2))))
      }
      }
    }
  }

  test("SPARK-55716: V1 DataFrame write ignores NOT NULL schema constraint") {
    Seq("parquet", "orc").foreach { format =>
      withTempPath { path =>
        val data = Seq(Row(null, "hello", 1.0), Row(1, null, 2.0), Row(2, "world", null))
        val df = spark.createDataFrame(
          spark.sparkContext.parallelize(data),
          new StructType()
            .add("id", IntegerType, nullable = true)
            .add("name", StringType, nullable = true)
            .add("value", DoubleType, nullable = true))
        // V1 DataSource writes do not enforce NOT NULL constraints
        df.write.mode(SaveMode.Overwrite).format(format).save(path.getCanonicalPath)
        val result = spark.read.format(format).load(path.getCanonicalPath)
        checkAnswer(result, data)
      }
    }
  }

  test("SPARK-62738: V1 INSERT rejects a NULL static partition value for a NOT NULL " +
      "partition column") {
    withTable("t") {
      sql("CREATE TABLE t(i INT, p INT NOT NULL) USING parquet PARTITIONED BY (p)")
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.ANSI.toString) {
        checkError(
          exception = intercept[SparkRuntimeException] {
            sql("INSERT INTO t PARTITION (p = NULL) SELECT 1")
          },
          condition = "NOT_NULL_ASSERT_VIOLATION",
          parameters = Map("walkedTypePath" -> "\np\n"))
      }
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.LEGACY.toString) {
        sql("INSERT INTO t PARTITION (p = NULL) SELECT 1")
      }
      checkAnswer(sql("SHOW PARTITIONS t"), Row("p=__HIVE_DEFAULT_PARTITION__"))
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.ANSI.toString) {
        checkError(
          exception = intercept[SparkRuntimeException] {
            sql("INSERT OVERWRITE t PARTITION (p = NULL) SELECT 2")
          },
          condition = "NOT_NULL_ASSERT_VIOLATION",
          parameters = Map("walkedTypePath" -> "\np\n"))
      }
      checkAnswer(sql("SELECT i FROM t"), Row(1))
    }
  }

  test("SPARK-62801: V1 INSERT rejects an empty dynamic partition value for a NOT NULL " +
      "partition column") {
    withTable("t") {
      sql("CREATE TABLE t(i INT, p STRING NOT NULL, q STRING, b BINARY NOT NULL) USING parquet " +
        "PARTITIONED BY (p, q, b)")
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.ANSI.toString) {
        Seq("SELECT 1, '', 'a', X'01'" -> "p", "SELECT 1, 'a', 'a', X''" -> "b").foreach {
          case (query, column) =>
            checkError(
              exception = intercept[SparkRuntimeException] {
                sql(s"INSERT INTO t $query")
              },
              condition = "INVALID_NOT_NULL_PARTITION_VALUE",
              parameters = Map("columnName" -> s"`$column`"))
        }
        sql("INSERT INTO t SELECT 1, 'a', '', X'01'")
      }
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.LEGACY.toString) {
        sql("INSERT INTO t SELECT 2, '', 'a', X''")
      }
      checkAnswer(sql("SELECT i, q FROM t"), Seq(Row(1, null), Row(2, "a")))
    }
  }

  test("SPARK-62801: V1 INSERT rejects an empty static partition value for a NOT NULL " +
      "partition column of a table whose partitions are not tracked in the catalog") {
    withSQLConf(SQLConf.HIVE_MANAGE_FILESOURCE_PARTITIONS.key -> "false") {
      withTable("t") {
        sql("CREATE TABLE t(i INT, p STRING NOT NULL, q STRING) USING parquet " +
          "PARTITIONED BY (p, q)")
        withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.ANSI.toString) {
          checkError(
            exception = intercept[SparkRuntimeException] {
              sql("INSERT INTO t PARTITION (p = '', q = 'a') SELECT 1")
            },
            condition = "INVALID_NOT_NULL_PARTITION_VALUE",
            parameters = Map("columnName" -> "`p`"))
          sql("INSERT INTO t PARTITION (p = 'a', q = '') SELECT 1")
        }
        checkAnswer(sql("SELECT i, q FROM t"), Row(1, null))
      }
    }
  }

  test("SPARK-62801: V1 INSERT accepts an empty string for a NOT NULL data column") {
    withSQLConf(
      SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "true",
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.ANSI.toString) {
      withTable("t") {
        sql("CREATE TABLE t(s STRING NOT NULL) USING parquet")
        sql("INSERT INTO t SELECT ''")
        checkAnswer(spark.table("t"), Row(""))
      }
    }
  }

  test("SPARK-62801: V1 saveAsTable append rejects an empty partition value for a NOT NULL " +
      "partition column of a file source table") {
    withTable("t", "s") {
      sql("CREATE TABLE t(i INT, p STRING NOT NULL) USING parquet PARTITIONED BY (p)")
      sql(s"CREATE TABLE s(i INT, p STRING NOT NULL) USING ${classOf[SimpleSaveSource].getName} " +
        "PARTITIONED BY (p)")
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.ANSI.toString) {
        val df = Seq((1, "")).toDF("i", "p")
        checkError(
          exception = intercept[SparkRuntimeException] {
            df.write.mode(SaveMode.Append).format("parquet").partitionBy("p").saveAsTable("t")
          },
          condition = "INVALID_NOT_NULL_PARTITION_VALUE",
          parameters = Map("columnName" -> "`p`"))
        df.write.mode(SaveMode.Append).format(classOf[SimpleSaveSource].getName)
          .partitionBy("p").saveAsTable("s")
      }
    }
  }

  test("SPARK-62801: V1 INSERT rejects the default partition name as a value of a NOT NULL " +
      "partition column") {
    withTable("t") {
      sql("CREATE TABLE t(i INT, p STRING NOT NULL) USING parquet PARTITIONED BY (p)")
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.ANSI.toString) {
        Seq(
          "INSERT INTO t PARTITION (p = '__HIVE_DEFAULT_PARTITION__') SELECT 1",
          "INSERT INTO t SELECT 1, '__HIVE_DEFAULT_PARTITION__'").foreach { query =>
          checkError(
            exception = intercept[SparkRuntimeException] {
              sql(query)
            },
            condition = "INVALID_NOT_NULL_PARTITION_VALUE",
            parameters = Map("columnName" -> "`p`"))
        }
      }
    }
  }

  test("SPARK-62920: V1 read returns NULL for a NULL value of a NOT NULL partition column " +
      "when its partition columns are read as nullable") {
    Seq(("INT", "1", 1), ("STRING", "'x'", "x")).foreach { case (tpe, literal, value) =>
      withTable("t") {
        sql(s"CREATE TABLE t(i INT, p $tpe NOT NULL) USING parquet PARTITIONED BY (p)")
        withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.LEGACY.toString) {
          sql(s"INSERT INTO t VALUES (0, NULL), (1, $literal)")
        }
        withSQLConf(SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE.key -> "true") {
          Seq("true", "false").foreach { vectorized =>
            withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized) {
              checkAnswer(sql("SELECT i, p FROM t"), Seq(Row(0, null), Row(1, value)))
            }
          }
          withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.ANSI.toString) {
            withTempView("v") {
              spark.table("t").createOrReplaceTempView("v")
              Seq("t", "v").foreach { name =>
                checkError(
                  exception = intercept[SparkRuntimeException] {
                    sql(s"INSERT INTO $name VALUES (2, NULL)")
                  },
                  condition = "NOT_NULL_ASSERT_VIOLATION",
                  parameters = Map("walkedTypePath" -> "\np\n"))
              }
            }
          }
        }
        withSQLConf(SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE.key -> "false") {
          assert(!spark.table("t").schema("p").nullable)
        }
      }
    }
  }

  test("SPARK-62920: DROP PARTITION, UNCACHE TABLE and RENAME reach a table cached with its " +
      "partition columns read with the other nullability") {
    val key = SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE.key
    Seq(("true", "false"), ("false", "true")).foreach { case (cacheConf, commandConf) =>
      withTable("t", "t2") {
        sql("CREATE TABLE t(i INT, p INT NOT NULL) USING parquet PARTITIONED BY (p)")
        sql("INSERT INTO t VALUES (0, 1), (1, 2)")
        withSQLConf(key -> cacheConf) {
          sql("CACHE TABLE t")
        }
        withSQLConf(key -> commandConf) {
          sql("ALTER TABLE t DROP PARTITION (p = 1)")
        }
        withSQLConf(key -> cacheConf) {
          assert(spark.catalog.isCached("t"))
          checkAnswer(spark.table("t"), Row(1, 2))
        }
        withSQLConf(key -> commandConf) {
          sql("UNCACHE TABLE t")
        }
        withSQLConf(key -> cacheConf) {
          assert(!spark.catalog.isCached("t"))
          sql("CACHE TABLE t")
        }
        withSQLConf(key -> commandConf) {
          sql("ALTER TABLE t RENAME TO t2")
        }
        sql("CREATE TABLE t(i INT, p INT NOT NULL) USING parquet PARTITIONED BY (p)")
        withSQLConf(key -> cacheConf) {
          checkAnswer(spark.table("t"), Seq.empty)
        }
      }
    }
  }

  test("SPARK-62920: RENAME keeps the storage level of the table cached with the same " +
      "nullability of its partition columns") {
    val key = SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE.key
    withTable("t", "t2") {
      sql("CREATE TABLE t(i INT, p INT NOT NULL) USING parquet PARTITIONED BY (p)")
      withSQLConf(key -> "false") {
        sql("CACHE TABLE t OPTIONS ('storageLevel' 'DISK_ONLY')")
      }
      withSQLConf(key -> "true") {
        sql("CACHE TABLE t OPTIONS ('storageLevel' 'MEMORY_ONLY')")
      }
      withSQLConf(key -> "false") {
        sql("ALTER TABLE t RENAME TO t2")
        assert(spark.table("t2").storageLevel == StorageLevel.DISK_ONLY)
      }
    }
  }

  test("SPARK-62920: INSERT and cache invalidation work for a partitioned table with an empty " +
      "catalog schema") {
    withTempPath { path =>
      Seq((1, 2)).toDF("i", "p").write.partitionBy("p").parquet(path.getCanonicalPath)
      withTable("t", "u") {
        spark.sessionState.catalog.createTable(CatalogTable(
          identifier = TableIdentifier("t"),
          tableType = CatalogTableType.EXTERNAL,
          storage = CatalogStorageFormat.empty.copy(locationUri = Some(path.toURI)),
          schema = new StructType(),
          provider = Some("parquet"),
          partitionColumnNames = Seq("p")), ignoreIfExists = false)
        sql("CREATE TABLE u(i INT) USING parquet")
        sql("INSERT INTO t VALUES (5, 3)")
        sql("CACHE TABLE t")
        sql("CACHE TABLE u")
        sql("REFRESH TABLE u")
        sql("REFRESH TABLE t")
        checkAnswer(spark.table("t"), Seq(Row(1, 2), Row(5, 3)))
      }
    }
  }

  test("SPARK-62920: saveAsTable rejects overwriting a table that the query reads with the " +
      "other nullability of its partition columns") {
    val key = SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE.key
    Seq(("true", "false"), ("false", "true")).foreach { case (readConf, writeConf) =>
      withTable("t") {
        sql("CREATE TABLE t(i INT, p INT NOT NULL) USING parquet PARTITIONED BY (p)")
        sql("INSERT INTO t VALUES (0, 1)")
        val df = withSQLConf(key -> readConf)(spark.table("t"))
        withSQLConf(key -> writeConf) {
          checkError(
            exception = intercept[AnalysisException] {
              df.write.mode(SaveMode.Overwrite).saveAsTable("t")
            },
            condition = "UNSUPPORTED_OVERWRITE.TABLE",
            parameters = Map("table" -> "`spark_catalog`.`default`.`t`"))
        }
        checkAnswer(spark.table("t"), Row(0, 1))
      }
    }
  }

  test("SPARK-62920: ADD PARTITION rejects a NULL value of a NOT NULL partition column when " +
      "its partition columns are read as nullable") {
    withTable("t") {
      sql("CREATE TABLE t(i INT, p INT NOT NULL) USING parquet PARTITIONED BY (p)")
      withSQLConf(
          SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE.key -> "true",
          SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.ANSI.toString) {
        checkError(
          exception = intercept[SparkRuntimeException] {
            sql("ALTER TABLE t ADD PARTITION (p = NULL)")
          },
          condition = "NOT_NULL_ASSERT_VIOLATION",
          parameters = Map("walkedTypePath" -> "\np\n"))
      }
    }
  }

  test("SPARK-62920: a query reads a table both directly and through a view that reads its " +
      "partition columns as nullable") {
    withTable("t") {
      withView("v") {
        sql("CREATE TABLE t(i INT, p INT NOT NULL) USING parquet PARTITIONED BY (p)")
        withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.LEGACY.toString) {
          sql("INSERT INTO t VALUES (0, NULL), (1, 1)")
        }
        withSQLConf(SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE.key -> "true") {
          sql("CREATE VIEW v AS SELECT i, p FROM t")
        }
        val tentative = SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key
        Seq(
          Seq(tentative -> "true"),
          Seq(tentative -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true")
        ).foreach { confs =>
          withSQLConf(confs: _*) {
            checkAnswer(
              sql("SELECT i, p FROM v WHERE p IS NULL UNION ALL SELECT i, p FROM t WHERE p = 1"),
              Seq(Row(0, null), Row(1, 1)))
          }
        }
      }
    }
  }

  test("SPARK-62920: REFRESH TABLE and UNCACHE TABLE reach a view cached with the other " +
      "nullability of the partition column that it reads") {
    val key = SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE.key
    withTable("t") {
      sql("CREATE TABLE t(i INT, p INT NOT NULL) USING parquet PARTITIONED BY (p)")
      sql("INSERT INTO t VALUES (0, 1)")
      val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
      val partition = new File(new File(table.location), "p=1")
      val file = partition.listFiles().filter(_.getName.endsWith(".parquet")).head
      Seq("VIEW", "TEMPORARY VIEW").foreach { kind =>
        withView("v") {
          withSQLConf(key -> "true") {
            sql(s"CREATE $kind v AS SELECT i, transform(array(p), x -> x + 1)[0] AS a FROM t")
            sql("CACHE TABLE v")
          }
          val rows = spark.table("v").count()
          Files.copy(file.toPath, new File(partition, s"copy-$rows.parquet").toPath)
          withSQLConf(key -> "false") {
            sql("REFRESH TABLE v")
          }
          withSQLConf(key -> "true") {
            assert(spark.catalog.isCached("v"))
            assert(spark.table("v").count() == rows + 1)
          }
          withSQLConf(key -> "false") {
            sql("UNCACHE TABLE v")
          }
          withSQLConf(key -> "true") {
            assert(!spark.catalog.isCached("v"))
          }
        }
      }
    }
  }

  test("SPARK-62920: INSERT refreshes a cached query on a view that casts a nested type") {
    val key = SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE.key
    withTable("t") {
      withView("v") {
        sql("CREATE TABLE t(i INT, p INT NOT NULL) USING parquet PARTITIONED BY (p)")
        sql("INSERT INTO t VALUES (0, 1)")
        sql("CREATE VIEW v AS SELECT p, split('a,b', ',') AS a FROM t")
        val query = "SELECT p, a[0] FROM v"
        withSQLConf(key -> "true") {
          sql(query).cache().count()
        }
        withSQLConf(key -> "false") {
          sql("INSERT INTO t VALUES (1, 2)")
        }
        withSQLConf(key -> "true") {
          checkAnswer(sql(query), Seq(Row(1, "a"), Row(2, "a")))
        }
      }
    }
  }

  test("SPARK-62920: a failed build of a cache entry keeps the entry with the other nullability " +
      "of the partition columns") {
    val key = SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE.key
    withTable("t") {
      sql("CREATE TABLE t(i INT, p STRING NOT NULL) USING parquet PARTITIONED BY (p)")
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.LEGACY.toString) {
        sql("INSERT INTO t VALUES (0, NULL)")
      }
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
        val query = "SELECT p, count(*) FROM t GROUP BY p"
        withSQLConf(key -> "true") {
          sql("CACHE TABLE t")
          sql(query).cache().collect()
        }
        withSQLConf(key -> "false") {
          intercept[SparkException](sql("CACHE TABLE t"))
          intercept[SparkException](sql(query).cache().collect())
        }
        withSQLConf(key -> "true") {
          Seq(spark.table("t"), sql(query)).foreach { df =>
            val entry = spark.sharedState.cacheManager.lookupCachedData(df)
            assert(entry.exists(_.cachedRepresentation.cacheBuilder.isCachedColumnBuffersLoaded))
          }
        }
      }
    }
  }

  test("SPARK-62920: a query does not store the nullability that its session reads partition " +
      "columns with in a view WITH SCHEMA EVOLUTION") {
    val key = SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE.key
    Seq(("true", "false"), ("false", "true")).foreach { case (createConf, readConf) =>
      withTable("t") {
        withView("v") {
          sql("CREATE TABLE t(i INT, p INT NOT NULL) USING parquet PARTITIONED BY (p)")
          withSQLConf(key -> createConf) {
            sql("CREATE VIEW v WITH SCHEMA EVOLUTION AS SELECT *, array(p) AS a FROM t")
          }
          def schema: StructType =
            spark.sessionState.catalog.getTableMetadata(TableIdentifier("v")).schema
          val created = schema
          withSQLConf(key -> readConf) {
            assert(sql("SELECT * FROM v").schema != created)
          }
          assert(schema == created)
          sql("ALTER TABLE t ADD COLUMN c INT")
          withSQLConf(key -> readConf) {
            assert(sql("SELECT * FROM v").columns === Seq("i", "c", "p", "a"))
          }
          assert(schema.names === Array("i", "c", "p", "a"))
          assert(schema(Set("p", "a")) == created(Set("p", "a")))
        }
      }
    }
  }

  test("SPARK-62920: INSERT rejects a value that a NOT NULL partition column reads as NULL into " +
      "a table that a streaming query writes to") {
    withTable("t") {
      withTempDir { checkpointDir =>
        sql("CREATE TABLE t(i INT, p STRING NOT NULL) USING parquet PARTITIONED BY (p)")
        val input = MemoryStream[(Int, String)](spark)
        val query = input.toDF().toDF("i", "p").writeStream.format("parquet").partitionBy("p")
          .option("checkpointLocation", checkpointDir.getCanonicalPath).toTable("t")
        try {
          input.addData((0, "x"))
          query.processAllAvailable()
        } finally {
          query.stop()
        }
        withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.ANSI.toString) {
          assert(spark.table("t").schema("p").nullable)
          checkError(
            exception = intercept[SparkRuntimeException] {
              sql("INSERT INTO t VALUES (1, NULL)")
            },
            condition = "NOT_NULL_ASSERT_VIOLATION",
            parameters = Map("walkedTypePath" -> "\np\n"))
          checkError(
            exception = intercept[SparkRuntimeException] {
              sql("INSERT INTO t VALUES (1, '')")
            },
            condition = "INVALID_NOT_NULL_PARTITION_VALUE",
            parameters = Map("columnName" -> "`p`"))
        }
      }
    }
  }

  test("UNSUPPORTED_OVERWRITE.PATH: Can't overwrite a path that is also being read from") {
    val tableName = "t1"
    withTable(tableName) {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        sql(s"CREATE TABLE $tableName(i int) USING parquet LOCATION '$path'")
        val insertDirSql =
          s"""
             |INSERT OVERWRITE LOCAL DIRECTORY '$path'
             |USING parquet
             |SELECT i from $tableName""".stripMargin
        checkError(
          exception = intercept[AnalysisException] {
            sql(insertDirSql)
          },
          condition = "UNSUPPORTED_OVERWRITE.PATH",
          parameters = Map("path" -> ("file:" + path)))
      }
    }
  }

  test("SPARK-56919: INSERT OVERWRITE should not lose table path when AQE fails") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true",
      SQLConf.PLANNED_WRITE_ENABLED.key -> "false") {
      withTempPath { path =>
        val tablePath = path.getAbsolutePath
        spark.range(10).toDF("id")
          .write.mode("overwrite").parquet(tablePath)
        assert(new java.io.File(tablePath).exists())

        spark.udf.register("fail_udf", (i: Long) => {
          throw new RuntimeException("SPARK-56919")
          i
        })

        // The repartition forces a shuffle stage. With planned write disabled,
        // materializeAdaptiveSparkPlan runs the stage, which fails via the UDF.
        intercept[Exception] {
          spark.sql(s"SELECT fail_udf(id) as id FROM parquet.`$tablePath`")
            .repartition(2)
            .write.mode("overwrite").parquet(tablePath)
        }

        // The table path must survive a failed overwrite.
        assert(new java.io.File(tablePath).exists(),
          "Table path should not be permanently lost after a failed INSERT OVERWRITE")
      }
    }
  }

  Seq(
    // Rejected by the data schema check of FileFormatWriter.
    ("an unsupported data type", "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
      (dir: String) => Seq(1 -> Map("a" -> 1)).toDF("id", "m").write.mode("overwrite").csv(dir)),
    // Rejected by the write option check of ParquetFileFormat.prepareWrite.
    ("an invalid write option", "CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION",
      (dir: String) =>
        spark.range(5).write.mode("overwrite").option("compression", "bogus").parquet(dir)),
    ("an invalid INSERT OVERWRITE DIRECTORY option",
      "CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION",
      (dir: String) => sql(s"INSERT OVERWRITE DIRECTORY '$dir' USING parquet " +
        "OPTIONS (compression 'bogus') SELECT 5L AS id")),
    // Rejected by BinaryFileFormat.prepareWrite, as the format does not support writes.
    ("a format that does not support writes", "UNSUPPORTED_FEATURE.WRITE_FOR_BINARY_SOURCE",
      (dir: String) => spark.range(5).write.mode("overwrite").format("binaryFile").save(dir))
  ).foreach { case (reason, condition, overwrite) =>
    test(s"SPARK-60360: overwrite keeps the existing data when it fails on $reason") {
      withTempPath { path =>
        val dir = path.getCanonicalPath
        spark.range(3).write.parquet(dir)
        assert(intercept[SparkThrowable](overwrite(dir)).getCondition === condition)
        checkAnswer(spark.read.parquet(dir), spark.range(3).toDF())
      }
    }
  }

  test("SPARK-60360: INSERT OVERWRITE keeps the existing partitions when it fails on " +
      "an invalid write option") {
    withTable("t") {
      sql("CREATE TABLE t (i INT, p INT) USING parquet PARTITIONED BY (p)")
      sql("INSERT INTO t VALUES (1, 1), (2, 2)")
      Seq(PartitionOverwriteMode.STATIC, PartitionOverwriteMode.DYNAMIC).foreach { mode =>
        withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> mode.toString) {
          Seq(
            "INSERT OVERWRITE t WITH ('compression' = 'bogus') PARTITION (p = 1) SELECT 3",
            "INSERT OVERWRITE t WITH ('compression' = 'bogus') SELECT 3, 1"
          ).foreach { insert =>
            assert(intercept[SparkThrowable](sql(insert)).getCondition ===
              "CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION")
            checkAnswer(spark.table("t"), Seq(Row(1, 1), Row(2, 2)))
          }
        }
      }
    }
  }

  test("SPARK-51830: dynamic partition insert into a table with a non-numeric partition value") {
    // `spark.sql.legacy.skipTypeValidationOnAlterPartition` lets us register a partition whose
    // value does not match the numeric type of the partition column
    withSQLConf(SQLConf.SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t(c1 int, p1 int) USING parquet PARTITIONED BY (p1)")
        sql("ALTER TABLE t ADD PARTITION (p1 = 'legacy_value')")
        val legacyLocation = new File(spark.sessionState.catalog
          .getPartition(TableIdentifier("t"), Map("p1" -> "legacy_value")).location)
        assert(legacyLocation.getName === "p1=legacy_value")

        // A dynamic partition insert lists all the partitions of the table to collect the custom
        // partition locations, which computes the default path of every existing partition.
        intercept[NumberFormatException] {
          sql("INSERT INTO t VALUES (1, 1)")
        }

        withSQLConf(SQLConf.VALIDATE_PARTITION_COLUMNS.key -> "false") {
          sql("INSERT INTO t VALUES (1, 1)")
        }
        val newLocation = new File(spark.sessionState.catalog
          .getPartition(TableIdentifier("t"), Map("p1" -> "1")).location)
        assert(newLocation.getParentFile === legacyLocation.getParentFile)
        checkAnswer(spark.read.parquet(newLocation.getCanonicalPath), Row(1))
      }
    }
  }

  test("static partition after a dynamic partition is rejected") {
    withTable("t") {
      sql("CREATE TABLE t (a INT, b INT, c INT) USING parquet PARTITIONED BY (b, c)")
      checkError(
        exception = intercept[AnalysisException] {
          sql("INSERT INTO t PARTITION (b, c=1) SELECT 1, 2")
        },
        condition = "STATIC_PARTITION_AFTER_DYNAMIC_PARTITION",
        parameters = Map("staticPartitionColumn" -> "`c`", "dynamicPartitionColumn" -> "`b`"),
        sqlState = "42000")
    }
  }

  test("SPARK-51830: static partition insert with a non-numeric partition value") {
    // The LEGACY store assignment policy keeps the non-numeric static partition value out of an
    // ANSI cast, so the insert reaches the partition metadata refresh of the write command.
    withSQLConf(
      SQLConf.SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION.key -> "true",
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> StoreAssignmentPolicy.LEGACY.toString) {
      withTable("t") {
        sql("CREATE TABLE t(c1 int, p1 int) USING parquet PARTITIONED BY (p1)")

        // Inserting no rows into a fully specified static partition registers the partition
        // from its path fragment, which is computed from the static partition value.
        intercept[NumberFormatException] {
          sql("INSERT INTO t PARTITION (p1 = 'legacy_value') SELECT c1 FROM VALUES (1) t(c1)" +
            " WHERE false")
        }

        withSQLConf(SQLConf.VALIDATE_PARTITION_COLUMNS.key -> "false") {
          sql("INSERT INTO t PARTITION (p1 = 'legacy_value') SELECT c1 FROM VALUES (1) t(c1)" +
            " WHERE false")
        }
        assert(spark.sessionState.catalog.listPartitions(TableIdentifier("t")).map(_.spec) ===
          Seq(Map("p1" -> "legacy_value")))
      }
    }
  }
}

class FileExistingTestFileSystem extends RawLocalFileSystem {
  override def create(
      f: Path,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long): FSDataOutputStream = {
    throw new FileAlreadyExistsException(s"${f.toString} already exists")
  }
}

class RenameFromSparkStagingToFinalDirAlwaysTurnsFalseFilesystem extends RawLocalFileSystem {
  override def rename(src: Path, dst: Path): Boolean = {
    (!isSparkStagingDir(src) || isSparkStagingDir(dst)) && super.rename(src, dst)
  }

  private def isSparkStagingDir(path: Path): Boolean = {
    path.toString.contains(".spark-staging-")
  }
}
