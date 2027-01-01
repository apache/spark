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

import java.io.File
import java.net.URI
import java.nio.file.{Files, StandardCopyOption}
import java.time.{LocalDateTime, LocalTime}
import java.util.Locale

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.parquet.format.converter.ParquetMetadataConverter.NO_FILTER
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.json4s.{JBool, JString}
import org.json4s.jackson.JsonMethods.parse
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{spy, times, verify}

import org.apache.spark.{SparkException, SparkUnsupportedOperationException}
import org.apache.spark.sql.{AnalysisException, QueryTest, Row, SaveMode}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException
import org.apache.spark.sql.catalyst.catalog._
import org.apache.spark.sql.catalyst.parser.{CatalystSqlParser, ParseException}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.connector.catalog.{CatalogManager, CatalogV2Util, Identifier, TableChange, TableInfo}
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.connector.catalog.SupportsNamespaces.PROP_OWNER
import org.apache.spark.sql.execution.command.{DDLSuite, DDLUtils}
import org.apache.spark.sql.execution.datasources.orc.OrcCompressionCodec
import org.apache.spark.sql.execution.datasources.parquet.{ParquetCompressionCodec, ParquetFooterReader}
import org.apache.spark.sql.execution.datasources.v2.V2SessionCatalog
import org.apache.spark.sql.hive.{HiveExternalCatalog, HiveUtils}
import org.apache.spark.sql.hive.HiveUtils.{CONVERT_METASTORE_ORC, CONVERT_METASTORE_PARQUET}
import org.apache.spark.sql.hive.orc.OrcFileOperator
import org.apache.spark.sql.hive.test.{TestHive, TestHiveSingleton, TestUDTFJar}
import org.apache.spark.sql.internal.{HiveSerDe, SQLConf}
import org.apache.spark.sql.internal.SQLConf.ORC_IMPLEMENTATION
import org.apache.spark.sql.internal.StaticSQLConf.CATALOG_IMPLEMENTATION
import org.apache.spark.sql.types._
import org.apache.spark.tags.SlowHiveTest
import org.apache.spark.util.Utils

@SlowHiveTest
class HiveDDLSuite
  extends DDLSuite with QueryTest with TestHiveSingleton {
  import testImplicits._
  val hiveFormats = Seq("PARQUET", "ORC", "TEXTFILE", "SEQUENCEFILE", "RCFILE", "AVRO")

  override def afterEach(): Unit = {
    try {
      // drop all databases, tables and functions after each test
      spark.sessionState.catalog.reset()
    } finally {
      super.afterEach()
    }
  }

  protected override def generateTable(
      catalog: SessionCatalog,
      name: TableIdentifier,
      isDataSource: Boolean,
      partitionCols: Seq[String] = Seq("a", "b")): CatalogTable = {
    val storage =
      if (isDataSource) {
        val serde = HiveSerDe.sourceToSerDe("parquet")
        assert(serde.isDefined, "The default format is not Hive compatible")
        CatalogStorageFormat(
          locationUri = Some(catalog.defaultTablePath(name)),
          inputFormat = serde.get.inputFormat,
          outputFormat = serde.get.outputFormat,
          serde = serde.get.serde,
          compressed = false,
          properties = Map.empty)
      } else {
        CatalogStorageFormat(
          locationUri = Some(catalog.defaultTablePath(name)),
          inputFormat = Some("org.apache.hadoop.mapred.SequenceFileInputFormat"),
          outputFormat = Some("org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat"),
          serde = Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"),
          compressed = false,
          properties = Map("serialization.format" -> "1"))
      }
    val metadata = new MetadataBuilder()
      .putString("key", "value")
      .build()
    val schema = new StructType()
      .add("col1", "int", nullable = true, metadata = metadata)
      .add("col2", "string")
    CatalogTable(
      identifier = name,
      tableType = CatalogTableType.EXTERNAL,
      storage = storage,
      schema = schema.copy(
        fields = schema.fields ++ partitionCols.map(StructField(_, IntegerType))),
      provider = if (isDataSource) Some("parquet") else Some("hive"),
      partitionColumnNames = partitionCols,
      createTime = 0L,
      createVersion = org.apache.spark.SPARK_VERSION,
      tracksPartitionsInCatalog = true)
  }

  protected override def normalizeCatalogTable(table: CatalogTable): CatalogTable = {
    val nondeterministicProps = Set(
      "CreateTime",
      "transient_lastDdlTime",
      "grantTime",
      "lastUpdateTime",
      "last_modified_by",
      "last_modified_time",
      "Owner:",
      "COLUMN_STATS_ACCURATE",
      // The following are hive specific schema parameters which we do not need to match exactly.
      "numFiles",
      "numRows",
      "rawDataSize",
      "totalSize",
      "totalNumberFiles",
      "maxFileSize",
      "minFileSize"
    )

    table.copy(
      createTime = 0L,
      lastAccessTime = 0L,
      owner = "",
      properties = table.properties.filter { case (k, _) => !nondeterministicProps.contains(k) },
      // View texts are checked separately
      viewText = None
    )
  }

  // check if the directory for recording the data of the table exists.
  private def tableDirectoryExists(
      tableIdentifier: TableIdentifier,
      dbPath: Option[String] = None): Boolean = {
    val expectedTablePath =
      if (dbPath.isEmpty) {
        hiveContext.sessionState.catalog.defaultTablePath(tableIdentifier)
      } else {
        new Path(new Path(dbPath.get), tableIdentifier.table).toUri
      }
    val filesystemPath = new Path(expectedTablePath.toString)
    val fs = filesystemPath.getFileSystem(spark.sessionState.newHadoopConf())
    fs.exists(filesystemPath)
  }

  test("alter table: change column") {
    testChangeColumn(isDatasourceTable = false)
  }

  test("alter datasource table add columns - orc") {
    testAddColumn("orc")
  }

  test("alter datasource table add columns - partitioned - orc") {
    testAddColumnPartitioned("orc")
  }

  test("SPARK-46934: quote element name before parsing struct") {
    withTable("t") {
      sql("CREATE TABLE t USING hive AS SELECT STRUCT('a' AS `$a`, 1 AS b) q")
      assert(spark.table("t").schema === CatalystSqlParser.parseTableSchema(
        "q STRUCT<`$a`: STRING, b: INT>"))
    }

    withTable("t") {
      sql("CREATE TABLE t(q STRUCT<`$a`:INT, col2:STRING>, i1 INT) USING hive")
      assert(spark.table("t").schema === CatalystSqlParser.parseTableSchema(
        "q STRUCT<`$a`:INT, col2:STRING>, i1 INT"))
    }

    withView("v") {
      spark.sql("CREATE VIEW v AS SELECT STRUCT('a' AS `a`, 1 AS b) q")
      checkAnswer(sql("SELECT q.`a`, q.b FROM v"), Row("a", 1) :: Nil)
    }
  }

  test("SPARK-22431: table with nested type") {
    withTable("t", "x") {
      spark.sql("CREATE TABLE t(q STRUCT<`$a`:INT, col2:STRING>, i1 INT) USING PARQUET")
      checkAnswer(spark.table("t"), Nil)
      spark.sql("CREATE TABLE x (q STRUCT<col1:INT, col2:STRING>, i1 INT)")
      checkAnswer(spark.table("x"), Nil)
    }
  }

  test("SPARK-22431: view with nested type") {
    withView("v") {
      spark.sql("CREATE VIEW v AS SELECT STRUCT('a' AS `a`, 1 AS b) q")
      checkAnswer(spark.table("v"), Row(Row("a", 1)) :: Nil)

      spark.sql("ALTER VIEW v AS SELECT STRUCT('a' AS `b`, 1 AS b) q1")
      val df = spark.table("v")
      assert("q1".equals(df.schema.fields(0).name))
      checkAnswer(df, Row(Row("a", 1)) :: Nil)
    }
  }

  test("SPARK-22431: alter table tests with nested types") {
    withTable("t1", "t2", "t3") {
      spark.sql("CREATE TABLE t1 (q STRUCT<col1:INT, col2:STRING>, i1 INT) USING HIVE")
      spark.sql("ALTER TABLE t1 ADD COLUMNS (newcol1 STRUCT<`col1`:STRING, col2:Int>)")
      val newcol = spark.sql("SELECT * FROM t1").schema.fields(2).name
      assert("newcol1".equals(newcol))

      spark.sql("CREATE TABLE t2(q STRUCT<`a`:INT, col2:STRING>, i1 INT) USING PARQUET")
      spark.sql("ALTER TABLE t2 ADD COLUMNS (newcol1 STRUCT<`$col1`:STRING, col2:Int>)")
      spark.sql("ALTER TABLE t2 ADD COLUMNS (newcol2 STRUCT<`col1`:STRING, col2:Int>)")

      val df2 = spark.table("t2")
      checkAnswer(df2, Nil)
      assert("newcol1".equals(df2.schema.fields(2).name))
      assert("newcol2".equals(df2.schema.fields(3).name))

      spark.sql("CREATE TABLE t3(q STRUCT<`$a`:INT, col2:STRING>, i1 INT) USING PARQUET")
      spark.sql("ALTER TABLE t3 ADD COLUMNS (newcol1 STRUCT<`$col1`:STRING, col2:Int>)")
      spark.sql("ALTER TABLE t3 ADD COLUMNS (newcol2 STRUCT<`col1`:STRING, col2:Int>)")

      val df3 = spark.table("t3")
      checkAnswer(df3, Nil)
      assert("newcol1".equals(df3.schema.fields(2).name))
      assert("newcol2".equals(df3.schema.fields(3).name))
    }
  }

  test("SPARK-46934: alter table tests with nested types") {
    withTable("t1") {
      sql("CREATE TABLE t1 (q STRUCT<col1:INT, col2:STRING>, i1 INT) USING hive")
      sql("ALTER TABLE t1 ADD COLUMNS (newcol1 STRUCT<`$col1`:STRING, col2:Int>)")
      assert(spark.table("t1").schema == CatalystSqlParser.parseTableSchema(
        "q STRUCT<col1:INT, col2:STRING>, i1 INT,newcol1 STRUCT<`$col1`:STRING, col2:Int>"))
    }
  }

  test("SPARK-26630: table with old input format and without partitioned will use HadoopRDD") {
    withTable("table_old", "table_ctas_old") {
      sql(
        """
          |CREATE TABLE table_old (col1 LONG, col2 STRING, col3 DOUBLE, col4 BOOLEAN)
          |STORED AS
          |INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'
          |OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
        """.stripMargin)
      sql(
        """
          |INSERT INTO table_old
          |VALUES (2147483648, 'AAA', 3.14, false), (2147483649, 'BBB', 3.142, true)
        """.stripMargin)
      checkAnswer(
        sql("SELECT col1, col2, col3, col4 FROM table_old"),
        Row(2147483648L, "AAA", 3.14, false) :: Row(2147483649L, "BBB", 3.142, true) :: Nil)

      sql("CREATE TABLE table_ctas_old AS SELECT col1, col2, col3, col4 FROM table_old")
      checkAnswer(
        sql("SELECT col1, col2, col3, col4 from table_ctas_old"),
        Row(2147483648L, "AAA", 3.14, false) :: Row(2147483649L, "BBB", 3.142, true) :: Nil)
    }
  }

  test("SPARK-26630: table with old input format and partitioned will use HadoopRDD") {
    withTable("table_pt_old", "table_ctas_pt_old") {
      sql(
        """
          |CREATE TABLE table_pt_old (col1 LONG, col2 STRING, col3 DOUBLE, col4 BOOLEAN)
          |PARTITIONED BY (pt INT)
          |STORED AS
          |INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'
          |OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
        """.stripMargin)
      sql(
        """
          |INSERT INTO table_pt_old PARTITION (pt = 1)
          |VALUES (2147483648, 'AAA', 3.14, false), (2147483649, 'BBB', 3.142, true)
        """.stripMargin)
      checkAnswer(
        sql("SELECT col1, col2, col3, col4 FROM table_pt_old WHERE pt = 1"),
        Row(2147483648L, "AAA", 3.14, false) :: Row(2147483649L, "BBB", 3.142, true) :: Nil)

      sql("CREATE TABLE table_ctas_pt_old AS SELECT col1, col2, col3, col4 FROM table_pt_old")
      checkAnswer(
        sql("SELECT col1, col2, col3, col4 from table_ctas_pt_old"),
        Row(2147483648L, "AAA", 3.14, false) :: Row(2147483649L, "BBB", 3.142, true) :: Nil)
    }
  }

  test("SPARK-26630: table with new input format and without partitioned will use NewHadoopRDD") {
    withTable("table_new", "table_ctas_new") {
      sql(
        """
          |CREATE TABLE table_new (col1 LONG, col2 STRING, col3 DOUBLE, col4 BOOLEAN)
          |STORED AS
          |INPUTFORMAT 'org.apache.hadoop.mapreduce.lib.input.TextInputFormat'
          |OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
        """.stripMargin)
      sql(
        """
          |INSERT INTO table_new
          |VALUES (2147483648, 'AAA', 3.14, false), (2147483649, 'BBB', 3.142, true)
        """.stripMargin)
      checkAnswer(
        sql("SELECT col1, col2, col3, col4 FROM table_new"),
        Row(2147483648L, "AAA", 3.14, false) :: Row(2147483649L, "BBB", 3.142, true) :: Nil)

      sql("CREATE TABLE table_ctas_new AS SELECT col1, col2, col3, col4 FROM table_new")
      checkAnswer(
        sql("SELECT col1, col2, col3, col4 from table_ctas_new"),
        Row(2147483648L, "AAA", 3.14, false) :: Row(2147483649L, "BBB", 3.142, true) :: Nil)
    }
  }

  test("SPARK-26630: table with new input format and partitioned will use NewHadoopRDD") {
    withTable("table_pt_new", "table_ctas_pt_new") {
      sql(
        """
          |CREATE TABLE table_pt_new (col1 LONG, col2 STRING, col3 DOUBLE, col4 BOOLEAN)
          |PARTITIONED BY (pt INT)
          |STORED AS
          |INPUTFORMAT 'org.apache.hadoop.mapreduce.lib.input.TextInputFormat'
          |OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
        """.stripMargin)
      sql(
        """
          |INSERT INTO table_pt_new PARTITION (pt = 1)
          |VALUES (2147483648, 'AAA', 3.14, false), (2147483649, 'BBB', 3.142, true)
        """.stripMargin)
      checkAnswer(
        sql("SELECT col1, col2, col3, col4 FROM table_pt_new WHERE pt = 1"),
        Row(2147483648L, "AAA", 3.14, false) :: Row(2147483649L, "BBB", 3.142, true) :: Nil)

      sql("CREATE TABLE table_ctas_pt_new AS SELECT col1, col2, col3, col4 FROM table_pt_new")
      checkAnswer(
        sql("SELECT col1, col2, col3, col4 from table_ctas_pt_new"),
        Row(2147483648L, "AAA", 3.14, false) :: Row(2147483649L, "BBB", 3.142, true) :: Nil)
    }
  }

  test("Create Table LIKE USING Hive built-in ORC in Hive catalog") {
    val catalog = spark.sessionState.catalog
    withTable("s", "t") {
      sql("CREATE TABLE s(a INT, b INT) USING parquet")
      val source = catalog.getTableMetadata(TableIdentifier("s"))
      assert(source.provider == Some("parquet"))
      sql("CREATE TABLE t LIKE s USING org.apache.spark.sql.hive.orc")
      val table = catalog.getTableMetadata(TableIdentifier("t"))
      assert(table.provider == Some("org.apache.spark.sql.hive.orc"))
    }
  }

  test("Database Ownership") {
    val catalog = spark.sessionState.catalog
    try {
      val db = "spark_29425_1"
      sql(s"CREATE DATABASE $db")
      assert(sql(s"DESCRIBE DATABASE EXTENDED $db")
        .where("info_name='Owner'")
        .collect().head.getString(1) === Utils.getCurrentUserName())
      sql(s"ALTER DATABASE $db SET DBPROPERTIES('abc'='xyz')")
      assert(sql(s"DESCRIBE DATABASE EXTENDED $db")
        .where("info_name='Owner'")
        .collect().head.getString(1) === Utils.getCurrentUserName())
    } finally {
      catalog.reset()
    }
  }

  test("drop tables") {
    withTable("tab1") {
      val tabName = "tab1"

      assert(!tableDirectoryExists(TableIdentifier(tabName)))
      sql(s"CREATE TABLE $tabName(c1 int)")

      assert(tableDirectoryExists(TableIdentifier(tabName)))
      sql(s"DROP TABLE $tabName")

      assert(!tableDirectoryExists(TableIdentifier(tabName)))
      sql(s"DROP TABLE IF EXISTS $tabName")
      sql(s"DROP VIEW IF EXISTS $tabName")
    }
  }

  test("create a hive table without schema") {
    import testImplicits._
    withTempPath { tempDir =>
      withTable("tab1", "tab2") {
        (("a", "b") :: Nil).toDF().write.json(tempDir.getCanonicalPath)

        checkError(
          exception = intercept[AnalysisException] {
            sql("CREATE TABLE tab1 USING hive")
          },
          condition = "_LEGACY_ERROR_TEMP_3083",
          parameters = Map("tableName" -> "`spark_catalog`.`default`.`tab1`")
        )
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"CREATE TABLE tab2 USING hive location '${tempDir.getCanonicalPath}'")
          },
          condition = "_LEGACY_ERROR_TEMP_3083",
          parameters = Map("tableName" -> "`spark_catalog`.`default`.`tab2`")
        )
      }
    }
  }

  test("drop external tables in default database") {
    withTempDir { tmpDir =>
      val tabName = "tab1"
      withTable(tabName) {
        assert(tmpDir.listFiles.isEmpty)
        sql(
          s"""
             |create table $tabName
             |stored as parquet
             |location '${tmpDir.toURI}'
             |as select 1, '3'
          """.stripMargin)

        val hiveTable =
          spark.sessionState.catalog.getTableMetadata(TableIdentifier(tabName, Some("default")))
        assert(hiveTable.tableType == CatalogTableType.EXTERNAL)

        assert(tmpDir.listFiles.nonEmpty)
        sql(s"DROP TABLE $tabName")
        assert(tmpDir.listFiles.nonEmpty)
      }
    }
  }

  test("drop external data source table in default database") {
    withTempDir { tmpDir =>
      val tabName = "tab1"
      withTable(tabName) {
        assert(tmpDir.listFiles.isEmpty)

        withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> "true") {
          Seq(1 -> "a").toDF("i", "j")
            .write
            .mode(SaveMode.Overwrite)
            .format("parquet")
            .option("path", tmpDir.toString)
            .saveAsTable(tabName)
        }

        val hiveTable =
          spark.sessionState.catalog.getTableMetadata(TableIdentifier(tabName, Some("default")))
        // This data source table is external table
        assert(hiveTable.tableType == CatalogTableType.EXTERNAL)

        assert(tmpDir.listFiles.nonEmpty)
        sql(s"DROP TABLE $tabName")
        // The data are not deleted since the table type is EXTERNAL
        assert(tmpDir.listFiles.nonEmpty)
      }
    }
  }

  test("create table and view with comment") {
    val catalog = spark.sessionState.catalog
    val tabName = "tab1"
    withTable(tabName) {
      sql(s"CREATE TABLE $tabName(c1 int) COMMENT 'BLABLA'")
      val viewName = "view1"
      withView(viewName) {
        sql(s"CREATE VIEW $viewName COMMENT 'no comment' AS SELECT * FROM $tabName")
        val tableMetadata = catalog.getTableMetadata(TableIdentifier(tabName, Some("default")))
        val viewMetadata = catalog.getTableMetadata(TableIdentifier(viewName, Some("default")))
        assert(tableMetadata.comment == Option("BLABLA"))
        assert(viewMetadata.comment == Option("no comment"))
        // Ensure that `comment` is removed from the table property
        assert(tableMetadata.properties.get("comment").isEmpty)
        assert(viewMetadata.properties.get("comment").isEmpty)
      }
    }
  }

  test("create Hive-serde table and view with unicode columns and comment") {
    val catalog = spark.sessionState.catalog
    val tabName = "tab1"
    val viewName = "view1"
    // scalastyle:off
    // non ascii characters are not allowed in the source code, so we disable the scalastyle.
    val colName1 = "和"
    val colName2 = "尼"
    val comment = "庙"
    // scalastyle:on
    withTable(tabName) {
      sql(s"""
             |CREATE TABLE $tabName(`$colName1` int COMMENT '$comment')
             |COMMENT '$comment'
             |PARTITIONED BY (`$colName2` int)
           """.stripMargin)
      sql(s"INSERT OVERWRITE TABLE $tabName partition (`$colName2`=2) SELECT 1")
      withView(viewName) {
        sql(
          s"""
             |CREATE VIEW $viewName(`$colName1` COMMENT '$comment', `$colName2`)
             |COMMENT '$comment'
             |AS SELECT `$colName1`, `$colName2` FROM $tabName
           """.stripMargin)
        val tableMetadata = catalog.getTableMetadata(TableIdentifier(tabName, Some("default")))
        val viewMetadata = catalog.getTableMetadata(TableIdentifier(viewName, Some("default")))
        assert(tableMetadata.comment == Option(comment))
        assert(viewMetadata.comment == Option(comment))

        assert(tableMetadata.schema.fields.length == 2 && viewMetadata.schema.fields.length == 2)
        val column1InTable = tableMetadata.schema.fields.head
        val column1InView = viewMetadata.schema.fields.head
        assert(column1InTable.name == colName1 && column1InView.name == colName1)
        assert(column1InTable.getComment() == Option(comment))
        assert(column1InView.getComment() == Option(comment))

        assert(tableMetadata.schema.fields(1).name == colName2 &&
          viewMetadata.schema.fields(1).name == colName2)

        checkAnswer(sql(s"SELECT `$colName1`, `$colName2` FROM $tabName"), Row(1, 2) :: Nil)
        checkAnswer(sql(s"SELECT `$colName1`, `$colName2` FROM $viewName"), Row(1, 2) :: Nil)
      }
    }
  }

  test("create table: partition column names exist in table definition") {
    assertAnalysisErrorCondition(
      "CREATE TABLE tbl(a int) PARTITIONED BY (a string)",
      "COLUMN_ALREADY_EXISTS",
      Map("columnName" -> "`a`"))
  }

  test("create partitioned table without specifying data type for the partition columns") {
    val sql1 = "CREATE TABLE tbl(a int) PARTITIONED BY (b) STORED AS parquet"
    checkError(
      exception = intercept[AnalysisException] {
        sql(sql1)
      },
      condition = "COLUMN_NOT_DEFINED_IN_TABLE",
      parameters = Map(
        "colType" -> "partition",
        "colName" -> "`b`",
        "tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`tbl`",
        "tableCols" -> "`a`")
    )
  }

  test("add/drop partition with location - managed table") {
    val tab = "tab_with_partitions"
    withTempDir { tmpDir =>
      val basePath = new File(tmpDir.getCanonicalPath)
      val part1Path = new File(new File(basePath, "part10"), "part11")
      val part2Path = new File(new File(basePath, "part20"), "part21")
      val dirSet = part1Path :: part2Path :: Nil

      // Before data insertion, all the directory are empty
      assert(dirSet.forall(dir => dir.listFiles == null || dir.listFiles.isEmpty))

      withTable(tab) {
        sql(
          s"""
             |CREATE TABLE $tab (key INT, value STRING)
             |PARTITIONED BY (ds STRING, hr STRING)
           """.stripMargin)
        sql(
          s"""
             |ALTER TABLE $tab ADD
             |PARTITION (ds='2008-04-08', hr=11) LOCATION '${part1Path.toURI}'
             |PARTITION (ds='2008-04-08', hr=12) LOCATION '${part2Path.toURI}'
           """.stripMargin)
        assert(dirSet.forall(dir => dir.listFiles == null || dir.listFiles.isEmpty))

        sql(s"INSERT OVERWRITE TABLE $tab partition (ds='2008-04-08', hr=11) SELECT 1, 'a'")
        sql(s"INSERT OVERWRITE TABLE $tab partition (ds='2008-04-08', hr=12) SELECT 2, 'b'")
        // add partition will not delete the data
        assert(dirSet.forall(dir => dir.listFiles.nonEmpty))
        checkAnswer(
          spark.table(tab),
          Row(1, "a", "2008-04-08", "11") :: Row(2, "b", "2008-04-08", "12") :: Nil
        )

        sql(s"ALTER TABLE $tab DROP PARTITION (ds='2008-04-08', hr=11)")
        // drop partition will delete the data
        assert(part1Path.listFiles == null || part1Path.listFiles.isEmpty)
        assert(part2Path.listFiles.nonEmpty)

        sql(s"DROP TABLE $tab")
        // drop table will delete the data of the managed table
        assert(dirSet.forall(dir => dir.listFiles == null || dir.listFiles.isEmpty))
      }
    }
  }

  test("SPARK-19129: drop partition with a empty string will drop the whole table") {
    val df = spark.createDataFrame(Seq(("0", "a"), ("1", "b"))).toDF("partCol1", "name")
    df.write.mode("overwrite").partitionBy("partCol1").saveAsTable("partitionedTable")
    val sql1 = "alter table partitionedTable drop partition(partCol1='')"
    checkError(
      exception = intercept[AnalysisException] {
        sql(sql1)
      },
      condition = "INVALID_PARTITION_SPEC",
      parameters = Map(
        "details" -> "The spec ([partCol1=]) contains an empty partition column value")
    )
  }

  test("SPARK-51840: Restore Partition columns in HiveExternalCatalog#alterTable") {
    withTable("t") {
      sql(
        """
          |CREATE TABLE t USING json
          |  PARTITIONED BY (A) AS
          |    SELECT 'APACHE' A, TIMESTAMP_NTZ '2018-11-17 13:33:33' B
          |""".stripMargin)
      sql("MSCK REPAIR TABLE t")
      checkAnswer(spark.table("t"), Row(LocalDateTime.of(2018, 11, 17, 13, 33, 33), "APACHE"))
    }
  }

  test("SPARK-60492: Keep Hive incompatible partition columns in alterTable and renameTable") {
    Seq(
      ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ '2018-11-17 13:33:33'",
        LocalDateTime.of(2018, 11, 17, 13, 33, 33)),
      ("TIME", "TIME '12:34:56'", LocalTime.of(12, 34, 56))
    ).foreach { case (dataType, literal, value) =>
      def checkTable(partitionColumnNames: Seq[String], expected: Row): Unit = {
        val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t2"))
        assert(table.properties.get("k").contains("v"))
        assert(table.partitionColumnNames == partitionColumnNames)
        checkAnswer(spark.table("t2"), expected)
      }
      withTable("t", "t2") {
        sql(s"CREATE TABLE t (i INT, pt $dataType) USING PARQUET PARTITIONED BY (pt)")
        // This stores the data columns in Hive metastore as they are Hive compatible.
        sql("ALTER TABLE t ADD COLUMNS (c STRING)")
        sql("ALTER TABLE t SET TBLPROPERTIES ('k' = 'v')")
        sql(s"INSERT INTO t SELECT 1, 'a', $literal")
        sql("MSCK REPAIR TABLE t")
        sql("ALTER TABLE t RENAME TO t2")
        checkTable(Seq("pt"), Row(1, "a", value))
      }
      withTable("t", "t2") {
        sql(s"CREATE TABLE t (i INT, P1 STRING, P2 $dataType) USING PARQUET " +
          "PARTITIONED BY (P1, P2)")
        sql("ALTER TABLE t SET TBLPROPERTIES ('k' = 'v')")
        sql(s"INSERT INTO t SELECT 1, 'a', $literal")
        sql("MSCK REPAIR TABLE t")
        sql("ALTER TABLE t RENAME TO t2")
        checkTable(Seq("P1", "P2"), Row(1, "a", value))
      }
      withTable("t", "t2") {
        sql(s"CREATE TABLE t (i INT, P1 STRING, P2 $dataType) USING PARQUET " +
          "PARTITIONED BY (P2, P1)")
        sql("ALTER TABLE t SET TBLPROPERTIES ('k' = 'v')")
        sql(s"INSERT INTO t SELECT 1, $literal, 'a'")
        sql("MSCK REPAIR TABLE t")
        sql("ALTER TABLE t RENAME TO t2")
        checkTable(Seq("P2", "P1"), Row(1, value, "a"))
      }
    }
  }

  test("SPARK-60492: alterTable and renameTable of a partitioned table created by Spark 2.0") {
    // Spark 2.0 or prior stores the partition columns of a data source table only in the table
    // properties, not in Hive metastore.
    withTable("t", "t2") {
      val schema = new StructType().add("i", "int").add("p", "int")
      hiveClient.createTable(CatalogTable(
        identifier = TableIdentifier("t", Some("default")),
        tableType = CatalogTableType.MANAGED,
        storage = CatalogStorageFormat.empty.copy(properties = Map(
          "path" -> spark.sessionState.catalog.defaultTablePath(TableIdentifier("t")).toString)),
        schema = HiveExternalCatalog.EMPTY_DATA_SCHEMA,
        provider = Some("json"),
        properties = Map(
          "spark.sql.sources.provider" -> "json",
          "spark.sql.sources.schema.numParts" -> "1",
          "spark.sql.sources.schema.part.0" -> schema.json,
          "spark.sql.sources.schema.numPartCols" -> "1",
          "spark.sql.sources.schema.partCol.0" -> "p")), ignoreIfExists = false)
      sql("ALTER TABLE t SET TBLPROPERTIES ('k' = 'v')")
      sql("ALTER TABLE t RENAME TO t2")
      val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t2"))
      assert(table.properties.get("k").contains("v"))
      assert(table.schema == schema)
      assert(table.partitionColumnNames == Seq("p"))
    }
  }

  test("add/drop partitions - external table") {
    val catalog = spark.sessionState.catalog
    withTempDir { tmpDir =>
      val basePath = tmpDir.getCanonicalPath
      val partitionPath_1stCol_part1 = new File(basePath + "/ds=2008-04-08")
      val partitionPath_1stCol_part2 = new File(basePath + "/ds=2008-04-09")
      val partitionPath_part1 = new File(basePath + "/ds=2008-04-08/hr=11")
      val partitionPath_part2 = new File(basePath + "/ds=2008-04-09/hr=11")
      val partitionPath_part3 = new File(basePath + "/ds=2008-04-08/hr=12")
      val partitionPath_part4 = new File(basePath + "/ds=2008-04-09/hr=12")
      val dirSet =
        tmpDir :: partitionPath_1stCol_part1 :: partitionPath_1stCol_part2 ::
          partitionPath_part1 :: partitionPath_part2 :: partitionPath_part3 ::
          partitionPath_part4 :: Nil

      val externalTab = "extTable_with_partitions"
      withTable(externalTab) {
        assert(tmpDir.listFiles.isEmpty)
        sql(
          s"""
             |CREATE EXTERNAL TABLE $externalTab (key INT, value STRING)
             |PARTITIONED BY (ds STRING, hr STRING)
             |LOCATION '${tmpDir.toURI}'
          """.stripMargin)

        // Before data insertion, all the directory are empty
        assert(dirSet.forall(dir => dir.listFiles == null || dir.listFiles.isEmpty))

        for (ds <- Seq("2008-04-08", "2008-04-09"); hr <- Seq("11", "12")) {
          sql(
            s"""
               |INSERT OVERWRITE TABLE $externalTab
               |partition (ds='$ds',hr='$hr')
               |SELECT 1, 'a'
             """.stripMargin)
        }

        val hiveTable = catalog.getTableMetadata(TableIdentifier(externalTab, Some("default")))
        assert(hiveTable.tableType == CatalogTableType.EXTERNAL)
        // After data insertion, all the directory are not empty
        assert(dirSet.forall(dir => dir.listFiles.nonEmpty))

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $externalTab DROP PARTITION (ds='2008-04-09', unknownCol='12')")
          },
          condition = "PARTITIONS_NOT_FOUND",
          parameters = Map(
            "partitionList" -> "`unknownCol`",
            "tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`exttable_with_partitions`")
        )

        sql(
          s"""
             |ALTER TABLE $externalTab DROP PARTITION (ds='2008-04-08'),
             |PARTITION (hr='12')
          """.stripMargin)
        assert(catalog.listPartitions(TableIdentifier(externalTab)).map(_.spec).toSet ==
          Set(Map("ds" -> "2008-04-09", "hr" -> "11")))
        // drop partition will not delete the data of external table
        assert(dirSet.forall(dir => dir.listFiles.nonEmpty))

        sql(
          s"""
             |ALTER TABLE $externalTab ADD PARTITION (ds='2008-04-08', hr='12')
             |PARTITION (ds='2008-04-08', hr=11)
          """.stripMargin)
        assert(catalog.listPartitions(TableIdentifier(externalTab)).map(_.spec).toSet ==
          Set(Map("ds" -> "2008-04-08", "hr" -> "11"),
            Map("ds" -> "2008-04-08", "hr" -> "12"),
            Map("ds" -> "2008-04-09", "hr" -> "11")))
        // add partition will not delete the data
        assert(dirSet.forall(dir => dir.listFiles.nonEmpty))

        sql(s"DROP TABLE $externalTab")
        // drop table will not delete the data of external table
        assert(dirSet.forall(dir => dir.listFiles.nonEmpty))
      }
    }
  }

  test("drop views") {
    withTable("tab1") {
      val tabName = "tab1"
      spark.range(10).write.saveAsTable("tab1")
      withView("view1") {
        val viewName = "view1"

        assert(tableDirectoryExists(TableIdentifier(tabName)))
        assert(!tableDirectoryExists(TableIdentifier(viewName)))
        sql(s"CREATE VIEW $viewName AS SELECT * FROM tab1")

        assert(tableDirectoryExists(TableIdentifier(tabName)))
        assert(!tableDirectoryExists(TableIdentifier(viewName)))
        sql(s"DROP VIEW $viewName")

        assert(tableDirectoryExists(TableIdentifier(tabName)))
        sql(s"DROP VIEW IF EXISTS $viewName")
      }
    }
  }

  test("alter views - rename") {
    val tabName = "tab1"
    withTable(tabName) {
      spark.range(10).write.saveAsTable(tabName)
      val oldViewName = "view1"
      val newViewName = "view2"
      withView(oldViewName, newViewName) {
        val catalog = spark.sessionState.catalog
        sql(s"CREATE VIEW $oldViewName AS SELECT * FROM $tabName")

        assert(catalog.tableExists(TableIdentifier(oldViewName)))
        assert(!catalog.tableExists(TableIdentifier(newViewName)))
        sql(s"ALTER VIEW $oldViewName RENAME TO $newViewName")
        assert(!catalog.tableExists(TableIdentifier(oldViewName)))
        assert(catalog.tableExists(TableIdentifier(newViewName)))
      }
    }
  }

  test("alter views - set/unset tblproperties") {
    val tabName = "tab1"
    withTable(tabName) {
      spark.range(10).write.saveAsTable(tabName)
      val viewName = "view1"
      withView(viewName) {
        def checkProperties(expected: Map[String, String]): Boolean = {
          val properties = spark.sessionState.catalog.getTableMetadata(TableIdentifier(viewName))
            .properties
          properties.filterNot { case (key, value) =>
            Seq("transient_lastDdlTime", CatalogTable.VIEW_DEFAULT_DATABASE).contains(key) ||
              key.startsWith(CatalogTable.VIEW_QUERY_OUTPUT_PREFIX)
          } == expected
        }
        sql(s"CREATE VIEW $viewName AS SELECT * FROM $tabName")

        checkProperties(Map())
        sql(s"ALTER VIEW $viewName SET TBLPROPERTIES ('p' = 'an')")
        checkProperties(Map("p" -> "an"))

        // no exception or message will be issued if we set it again
        sql(s"ALTER VIEW $viewName SET TBLPROPERTIES ('p' = 'an')")
        checkProperties(Map("p" -> "an"))

        // the value will be updated if we set the same key to a different value
        sql(s"ALTER VIEW $viewName SET TBLPROPERTIES ('p' = 'b')")
        checkProperties(Map("p" -> "b"))

        sql(s"ALTER VIEW $viewName UNSET TBLPROPERTIES ('p')")
        checkProperties(Map())

        // unset non-existent properties
        sql(s"ALTER VIEW $viewName UNSET TBLPROPERTIES ('p')")
        checkProperties(Map())
      }
    }
  }

  private def assertAnalysisErrorCondition(
      sqlText: String,
      condition: String,
      parameters: Map[String, String]): Unit = {
    val e = intercept[AnalysisException](sql(sqlText))
    checkError(e, condition = condition, parameters = parameters)
  }

  test("create table - SET TBLPROPERTIES EXTERNAL to TRUE") {
    val tabName = "tab1"
    withTable(tabName) {
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"CREATE TABLE $tabName (height INT, length INT) " +
            s"TBLPROPERTIES('EXTERNAL'='TRUE')")
        },
        condition = "_LEGACY_ERROR_TEMP_3087",
        parameters = Map.empty
      )
    }
  }

  test("alter table - SET TBLPROPERTIES EXTERNAL to TRUE") {
    val tabName = "tab1"
    withTable(tabName) {
      val catalog = spark.sessionState.catalog
      sql(s"CREATE TABLE $tabName (height INT, length INT)")
      assert(
        catalog.getTableMetadata(TableIdentifier(tabName)).tableType == CatalogTableType.MANAGED)
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $tabName SET TBLPROPERTIES ('EXTERNAL' = 'TRUE')")
        },
        condition = "_LEGACY_ERROR_TEMP_3087",
        parameters = Map.empty
      )
      // The table type is not changed to external
      assert(
        catalog.getTableMetadata(TableIdentifier(tabName)).tableType == CatalogTableType.MANAGED)
      // The table property is case sensitive. Thus, external is allowed
      sql(s"ALTER TABLE $tabName SET TBLPROPERTIES ('External' = 'TRUE')")
      // The table type is not changed to external
      assert(
        catalog.getTableMetadata(TableIdentifier(tabName)).tableType == CatalogTableType.MANAGED)
    }
  }

  test("alter views and alter table - misuse") {
    val tabName = "tab1"
    withTable(tabName) {
      spark.range(10).write.saveAsTable(tabName)
      val oldViewName = "view1"
      val newViewName = "view2"
      withView(oldViewName, newViewName) {
        val catalog = spark.sessionState.catalog
        sql(s"CREATE VIEW $oldViewName AS SELECT * FROM $tabName")

        assert(catalog.tableExists(TableIdentifier(tabName)))
        assert(catalog.tableExists(TableIdentifier(oldViewName)))
        assert(!catalog.tableExists(TableIdentifier(newViewName)))

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER VIEW $tabName RENAME TO $newViewName")
          },
          condition = "EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE",
          parameters = Map("operation" -> "ALTER VIEW", "tableName" -> "`tab1`")
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $oldViewName RENAME TO $newViewName")
          },
          condition = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
          parameters = Map("operation" -> "ALTER TABLE", "viewName" -> "`view1`")
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER VIEW $tabName SET TBLPROPERTIES ('p' = 'an')")
          },
          condition = "EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE",
          parameters = Map(
            "tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$tabName`",
            "operation" -> "ALTER VIEW ... SET TBLPROPERTIES"),
          context = ExpectedContext(fragment = tabName, start = 11, stop = 14)
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $oldViewName SET TBLPROPERTIES ('p' = 'an')")
          },
          condition = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$oldViewName`",
            "operation" -> "ALTER TABLE ... SET TBLPROPERTIES"),
          context = ExpectedContext(fragment = oldViewName, start = 12, stop = 16)
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER VIEW $tabName UNSET TBLPROPERTIES ('p')")
          },
          condition = "EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE",
          parameters = Map(
            "tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$tabName`",
            "operation" -> "ALTER VIEW ... UNSET TBLPROPERTIES"),
          context = ExpectedContext(fragment = tabName, start = 11, stop = 14)
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $oldViewName UNSET TBLPROPERTIES ('p')")
          },
          condition = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$oldViewName`",
            "operation" -> "ALTER TABLE ... UNSET TBLPROPERTIES"),
          context = ExpectedContext(fragment = oldViewName, start = 12, stop = 16)
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $oldViewName SET LOCATION '/path/to/home'")
          },
          condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$oldViewName`",
            "operation" -> "ALTER TABLE ... SET LOCATION ..."),
          context = ExpectedContext(fragment = oldViewName, start = 12, stop = 16)
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $oldViewName SET SERDE 'whatever'")
          },
          condition = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$oldViewName`",
            "operation" -> "ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]"),
          context = ExpectedContext(fragment = oldViewName, start = 12, stop = 16)
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $oldViewName SET SERDEPROPERTIES ('x' = 'y')")
          },
          condition = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$oldViewName`",
            "operation" -> "ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]"),
          context = ExpectedContext(fragment = oldViewName, start = 12, stop = 16)
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $oldViewName PARTITION (a=1, b=2) SET SERDEPROPERTIES ('x' = 'y')")
          },
          condition = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$oldViewName`",
            "operation" -> "ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]"),
          context = ExpectedContext(fragment = oldViewName, start = 12, stop = 16)
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $oldViewName RECOVER PARTITIONS")
          },
          condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$oldViewName`",
            "operation" -> "ALTER TABLE ... RECOVER PARTITIONS"),
          context = ExpectedContext(fragment = oldViewName, start = 12, stop = 16)
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $oldViewName PARTITION (a='1') RENAME TO PARTITION (a='100')")
          },
          condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$oldViewName`",
            "operation" -> "ALTER TABLE ... RENAME TO PARTITION"),
          context = ExpectedContext(fragment = oldViewName, start = 12, stop = 16)
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $oldViewName ADD IF NOT EXISTS PARTITION (a='4', b='8')")
          },
          condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$oldViewName`",
            "operation" -> "ALTER TABLE ... ADD PARTITION ..."),
          context = ExpectedContext(fragment = oldViewName, start = 12, stop = 16)
        )

        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $oldViewName DROP IF EXISTS PARTITION (a='2')")
          },
          condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$oldViewName`",
            "operation" -> "ALTER TABLE ... DROP PARTITION ..."),
          context = ExpectedContext(fragment = oldViewName, start = 12, stop = 16)
        )

        assert(catalog.tableExists(TableIdentifier(tabName)))
        assert(catalog.tableExists(TableIdentifier(oldViewName)))
        assert(!catalog.tableExists(TableIdentifier(newViewName)))
      }
    }
  }

  test("Insert overwrite Hive table should output correct schema") {
    withSQLConf(CONVERT_METASTORE_PARQUET.key -> "false") {
      withTable("tbl", "tbl2") {
        withView("view1") {
          spark.sql("CREATE TABLE tbl(id long)")
          spark.sql("INSERT OVERWRITE TABLE tbl VALUES 4")
          spark.sql("CREATE VIEW view1 AS SELECT id FROM tbl")
          withTempPath { path =>
            sql(
              s"""
                |CREATE TABLE tbl2(ID long) USING hive
                |OPTIONS(fileFormat 'parquet')
                |LOCATION '${path.toURI}'
              """.stripMargin)
            spark.sql("INSERT OVERWRITE TABLE tbl2 SELECT ID FROM view1")
            val expectedSchema = StructType(Seq(StructField("ID", LongType, true)))
            assert(spark.read.parquet(path.toString).schema == expectedSchema)
            checkAnswer(spark.table("tbl2"), Seq(Row(4)))
          }
        }
      }
    }
  }

  test("Create Hive table as select should output correct schema") {
    withSQLConf(CONVERT_METASTORE_PARQUET.key -> "false") {
      withTable("tbl", "tbl2") {
        withView("view1") {
          spark.sql("CREATE TABLE tbl(id long)")
          spark.sql("INSERT OVERWRITE TABLE tbl VALUES 4")
          spark.sql("CREATE VIEW view1 AS SELECT id FROM tbl")
          withTempPath { path =>
            sql(
              s"""
                |CREATE TABLE tbl2 USING hive
                |OPTIONS(fileFormat 'parquet')
                |LOCATION '${path.toURI}'
                |AS SELECT ID FROM view1
              """.stripMargin)
            val expectedSchema = StructType(Seq(StructField("ID", LongType, true)))
            assert(spark.read.parquet(path.toString).schema == expectedSchema)
            checkAnswer(spark.table("tbl2"), Seq(Row(4)))
          }
        }
      }
    }
  }

  test("SPARK-25313 Insert overwrite directory should output correct schema") {
    withSQLConf(CONVERT_METASTORE_PARQUET.key -> "false") {
      withTable("tbl") {
        withView("view1") {
          spark.sql("CREATE TABLE tbl(id long)")
          spark.sql("INSERT OVERWRITE TABLE tbl VALUES 4")
          spark.sql("CREATE VIEW view1 AS SELECT id FROM tbl")
          withTempPath { path =>
            spark.sql(s"INSERT OVERWRITE LOCAL DIRECTORY '${path.getCanonicalPath}' " +
              "STORED AS PARQUET SELECT ID FROM view1")
            val expectedSchema = StructType(Seq(StructField("ID", LongType, true)))
            assert(spark.read.parquet(path.toString).schema == expectedSchema)
            checkAnswer(spark.read.parquet(path.toString), Seq(Row(4)))
          }
        }
      }
    }
  }

  test("alter table partition - storage information") {
    sql("CREATE TABLE boxes (height INT, length INT) STORED AS textfile PARTITIONED BY (width INT)")
    sql("INSERT OVERWRITE TABLE boxes PARTITION (width=4) SELECT 4, 4")
    val catalog = spark.sessionState.catalog
    val expectedSerde = "com.sparkbricks.serde.ColumnarSerDe"
    val expectedSerdeProps = Map("compress" -> "true")
    val expectedSerdePropsString =
      expectedSerdeProps.map { case (k, v) => s"'$k'='$v'" }.mkString(", ")
    val oldPart = catalog.getPartition(TableIdentifier("boxes"), Map("width" -> "4"))
    assert(oldPart.storage.serde != Some(expectedSerde), "bad test: serde was already set")
    assert(oldPart.storage.properties.filter { case (k, _) => expectedSerdeProps.contains(k) } !=
      expectedSerdeProps, "bad test: serde properties were already set")
    sql(s"""ALTER TABLE boxes PARTITION (width=4)
      |    SET SERDE '$expectedSerde'
      |    WITH SERDEPROPERTIES ($expectedSerdePropsString)
      |""".stripMargin)
    val newPart = catalog.getPartition(TableIdentifier("boxes"), Map("width" -> "4"))
    assert(newPart.storage.serde == Some(expectedSerde))
    assert(newPart.storage.properties.filter { case (k, _) => expectedSerdeProps.contains(k) } ==
      expectedSerdeProps)
  }

  test("MSCK REPAIR RABLE") {
    val catalog = spark.sessionState.catalog
    val tableIdent = TableIdentifier("tab1")
    sql("CREATE TABLE tab1 (height INT, length INT) PARTITIONED BY (a INT, b INT)")
    val part1 = Map("a" -> "1", "b" -> "5")
    val part2 = Map("a" -> "2", "b" -> "6")
    val root = new Path(catalog.getTableMetadata(tableIdent).location)
    val fs = root.getFileSystem(spark.sessionState.newHadoopConf())
    // valid
    fs.mkdirs(new Path(new Path(root, "a=1"), "b=5"))
    fs.createNewFile(new Path(new Path(root, "a=1/b=5"), "a.csv"))  // file
    fs.createNewFile(new Path(new Path(root, "a=1/b=5"), "_SUCCESS"))  // file
    fs.mkdirs(new Path(new Path(root, "A=2"), "B=6"))
    fs.createNewFile(new Path(new Path(root, "A=2/B=6"), "b.csv"))  // file
    fs.createNewFile(new Path(new Path(root, "A=2/B=6"), "c.csv"))  // file
    fs.createNewFile(new Path(new Path(root, "A=2/B=6"), ".hiddenFile"))  // file
    fs.mkdirs(new Path(new Path(root, "A=2/B=6"), "_temporary"))

    // invalid
    fs.mkdirs(new Path(new Path(root, "a"), "b"))  // bad name
    fs.mkdirs(new Path(new Path(root, "b=1"), "a=1"))  // wrong order
    fs.mkdirs(new Path(root, "a=4")) // not enough columns
    fs.createNewFile(new Path(new Path(root, "a=1"), "b=4"))  // file
    fs.createNewFile(new Path(new Path(root, "a=1"), "_SUCCESS"))  // _SUCCESS
    fs.mkdirs(new Path(new Path(root, "a=1"), "_temporary"))  // _temporary
    fs.mkdirs(new Path(new Path(root, "a=1"), ".b=4"))  // start with .

    try {
      sql("MSCK REPAIR TABLE tab1")
      assert(catalog.listPartitions(tableIdent).map(_.spec).toSet ==
        Set(part1, part2))
      assert(catalog.getPartition(tableIdent, part1).parameters("numFiles") == "1")
      assert(catalog.getPartition(tableIdent, part2).parameters("numFiles") == "2")
    } finally {
      fs.delete(root, true)
    }
  }

  test("drop table using drop view") {
    withTable("tab1") {
      sql("CREATE TABLE tab1(c1 int)")
      assertAnalysisErrorCondition(
        sqlText = "DROP VIEW tab1",
        condition = "WRONG_COMMAND_FOR_OBJECT_TYPE",
        parameters = Map(
          "alternative" -> "DROP TABLE",
          "operation" -> "DROP VIEW",
          "foundType" -> "MANAGED",
          "requiredType" -> "VIEW or METRIC_VIEW",
          "objectName" -> s"$SESSION_CATALOG_NAME.default.tab1"
        )
      )
    }
  }

  test("drop view using drop table") {
    withTable("tab1") {
      spark.range(10).write.saveAsTable("tab1")
      withView("view1") {
        sql("CREATE VIEW view1 AS SELECT * FROM tab1")
        // Dropping a VIEW using DROP TABLE is allowed.
        sql("DROP TABLE view1")
        // Verify that the VIEW has been dropped.
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"SELECT * FROM view1")
          },
          condition = "TABLE_OR_VIEW_NOT_FOUND",
          parameters = Map("relationName" -> s"`view1`"),
          ExpectedContext("view1", 14, 18))
      }
    }
  }

  test("create view with mismatched schema") {
    withTable("tab1") {
      spark.range(10).write.saveAsTable("tab1")
      withView("view1") {
        checkError(
          exception = intercept[AnalysisException] {
            sql("CREATE VIEW view1 (col1, col3) AS SELECT * FROM tab1")
          },
          condition = "CREATE_VIEW_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`view1`",
            "viewColumns" -> "`col1`, `col3`",
            "dataColumns" -> "`id`"
          )
        )
      }
    }
    withTable("tab2") {
      Seq((1, 2, 3)).toDF("col1", "col2", "col3").write.saveAsTable("tab2")
      withView("view2") {
        checkError(
          exception = intercept[AnalysisException] {
            sql("CREATE VIEW view2 (col1, col3) AS SELECT * FROM tab2")
          },
          condition = "CREATE_VIEW_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`view2`",
            "viewColumns" -> "`col1`, `col3`",
            "dataColumns" -> "`col1`, `col2`, `col3`"
          )
        )
      }
    }
  }

  test("create view with specified schema") {
    withView("view1") {
      sql("CREATE VIEW view1 (col1, col2) AS SELECT 1, 2")
      checkAnswer(
        sql("SELECT * FROM view1"),
        Row(1, 2) :: Nil
      )
    }
  }

  test("desc table for Hive table - partitioned table") {
    withTable("tbl") {
      sql("CREATE TABLE tbl(a int) PARTITIONED BY (b int)")

      assert(sql("DESC tbl").collect().containsSlice(
        Seq(
          Row("a", "int", null),
          Row("b", "int", null),
          Row("# Partition Information", "", ""),
          Row("# col_name", "data_type", "comment"),
          Row("b", "int", null)
        )
      ))
    }
  }

  test("desc table for Hive table - bucketed + sorted table") {
    withTable("tbl") {
      sql(
        s"""
          |CREATE TABLE tbl (id int, name string)
          |CLUSTERED BY(id)
          |SORTED BY(id, name) INTO 1024 BUCKETS
          |PARTITIONED BY (ds string)
        """.stripMargin)

      val x = sql("DESC FORMATTED tbl").collect()
      assert(x.containsSlice(
        Seq(
          Row("Num Buckets", "1024", ""),
          Row("Bucket Columns", "[`id`]", ""),
          Row("Sort Columns", "[`id`, `name`]", "")
        )
      ))
    }
  }

  test("desc table for data source table using Hive Metastore") {
    assume(spark.sparkContext.conf.get(CATALOG_IMPLEMENTATION) == "hive")
    val tabName = "tab1"
    withTable(tabName) {
      sql(s"CREATE TABLE $tabName(a int comment 'test') USING parquet ")

      checkAnswer(
        sql(s"DESC $tabName").select("col_name", "data_type", "comment"),
        Row("a", "int", "test") :: Nil
      )
    }
  }

  private def createDatabaseWithLocation(tmpDir: File, dirExists: Boolean): Unit = {
    val catalog = spark.sessionState.catalog
    val dbName = "db1"
    val tabName = "tab1"
    val fs = new Path(tmpDir.toString).getFileSystem(spark.sessionState.newHadoopConf())
    withTable(tabName) {
      if (dirExists) {
        assert(tmpDir.listFiles.isEmpty)
      } else {
        assert(!fs.exists(new Path(tmpDir.toString)))
      }
      sql(s"CREATE DATABASE $dbName Location '${tmpDir.toURI.getPath.stripSuffix("/")}'")
      val db1 = catalog.getDatabaseMetadata(dbName)
      val dbPath = new URI(tmpDir.toURI.toString.stripSuffix("/"))
      assert(db1.copy(properties = db1.properties -- Seq(PROP_OWNER)) ===
        CatalogDatabase(dbName, "", dbPath, Map.empty))
      sql("USE db1")

      sql(s"CREATE TABLE $tabName as SELECT 1")
      assert(tableDirectoryExists(TableIdentifier(tabName), Option(tmpDir.toString)))

      assert(tmpDir.listFiles.nonEmpty)
      sql(s"DROP TABLE $tabName")

      assert(tmpDir.listFiles.isEmpty)
      sql("USE default")
      sql(s"DROP DATABASE $dbName")
      assert(!fs.exists(new Path(tmpDir.toString)))
    }
  }

  test("create/drop database - location without pre-created directory") {
     withTempPath { tmpDir =>
       createDatabaseWithLocation(tmpDir, dirExists = false)
    }
  }

  test("create/drop database - location with pre-created directory") {
    withTempDir { tmpDir =>
      createDatabaseWithLocation(tmpDir, dirExists = true)
    }
  }

  private def dropDatabase(cascade: Boolean, tableExists: Boolean): Unit = {
    val dbName = "db1"
    val dbPath = new Path(spark.sessionState.conf.warehousePath)
    val fs = dbPath.getFileSystem(spark.sessionState.newHadoopConf())

    sql(s"CREATE DATABASE $dbName")
    val catalog = spark.sessionState.catalog
    val expectedDBLocation = s"file:${dbPath.toUri.getPath.stripSuffix("/")}/$dbName.db"
    val expectedDBUri = CatalogUtils.stringToURI(expectedDBLocation)
    val db1 = catalog.getDatabaseMetadata(dbName)
    assert(db1.copy(properties = db1.properties -- Seq(PROP_OWNER)) ==
      CatalogDatabase(
      dbName,
      "",
      expectedDBUri,
      Map.empty))
    // the database directory was created
    assert(fs.exists(dbPath) && fs.getFileStatus(dbPath).isDirectory)
    sql(s"USE $dbName")

    val tabName = "tab1"
    assert(!tableDirectoryExists(TableIdentifier(tabName), Option(expectedDBLocation)))
    sql(s"CREATE TABLE $tabName as SELECT 1")
    assert(tableDirectoryExists(TableIdentifier(tabName), Option(expectedDBLocation)))

    if (!tableExists) {
      sql(s"DROP TABLE $tabName")
      assert(!tableDirectoryExists(TableIdentifier(tabName), Option(expectedDBLocation)))
    }

    sql(s"USE default")
    val sqlDropDatabase = s"DROP DATABASE $dbName ${if (cascade) "CASCADE" else "RESTRICT"}"
    if (tableExists && !cascade) {
      assertAnalysisErrorCondition(
        sqlDropDatabase,
        "SCHEMA_NOT_EMPTY",
        Map("schemaName" -> s"`$dbName`"))
      // the database directory was not removed
      assert(fs.exists(new Path(expectedDBLocation)))
    } else {
      sql(sqlDropDatabase)
      // the database directory was removed and the inclusive table directories are also removed
      assert(!fs.exists(new Path(expectedDBLocation)))
    }
  }

  test("drop database containing tables - CASCADE") {
    dropDatabase(cascade = true, tableExists = true)
  }

  test("drop an empty database - CASCADE") {
    dropDatabase(cascade = true, tableExists = false)
  }

  test("drop database containing tables - RESTRICT") {
    dropDatabase(cascade = false, tableExists = true)
  }

  test("drop an empty database - RESTRICT") {
    dropDatabase(cascade = false, tableExists = false)
  }

  test("drop default database") {
    Seq("true", "false").foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
        checkError(
          exception = intercept[AnalysisException] {
            sql("DROP DATABASE default")
          },
          condition = "UNSUPPORTED_FEATURE.DROP_DATABASE",
          parameters = Map("database" -> "`spark_catalog`.`default`")
        )

        // SQLConf.CASE_SENSITIVE does not affect the result
        // because the Hive metastore is not case sensitive.
        checkError(
          exception = intercept[AnalysisException] {
            sql("DROP DATABASE DeFault")
          },
          condition = caseSensitive match {
            case "false" => "UNSUPPORTED_FEATURE.DROP_DATABASE"
            case _ => "_LEGACY_ERROR_TEMP_3065"
          },
          parameters = caseSensitive match {
            case "false" => Map("database" -> "`spark_catalog`.`default`")
            case _ => Map(
              "clazz" -> "org.apache.hadoop.hive.ql.metadata.HiveException",
              "msg" -> "MetaException(message:Can not drop default database)")
          }
        )
      }
    }
  }

  test("Create Cataloged Table As Select - Drop Table After Runtime Exception") {
    withTable("tab") {
      intercept[SparkException] {
        sql(
          """
            |CREATE TABLE tab
            |STORED AS TEXTFILE
            |SELECT 1 AS a, (SELECT a FROM (SELECT 1 AS a UNION ALL SELECT 2 AS a) t) AS b
          """.stripMargin)
      }
      // After hitting runtime exception, we should drop the created table.
      assert(!spark.sessionState.catalog.tableExists(TableIdentifier("tab")))
    }
  }

  test("CREATE TABLE LIKE a temporary view") {
    Seq(None, Some("parquet"), Some("orc"), Some("hive")) foreach { provider =>
      // CREATE TABLE LIKE a temporary view.
      withCreateTableLikeTempView(location = None, provider)

      // CREATE TABLE LIKE a temporary view location ...
      withTempDir { tmpDir =>
        withCreateTableLikeTempView(Some(tmpDir.toURI.toString), provider)
      }
    }
  }

  private def withCreateTableLikeTempView(
      location : Option[String], provider: Option[String]): Unit = {
    val sourceViewName = "tab1"
    val targetTabName = "tab2"
    val tableType = if (location.isDefined) CatalogTableType.EXTERNAL else CatalogTableType.MANAGED
    withTempView(sourceViewName) {
      withTable(targetTabName) {
        spark.range(10).select($"id" as "a", $"id" as "b", $"id" as "c", $"id" as "d")
          .createTempView(sourceViewName)

        val locationClause = if (location.nonEmpty) s"LOCATION '${location.getOrElse("")}'" else ""
        val providerClause = if (provider.nonEmpty) s"USING ${provider.get}" else ""
        sql(s"CREATE TABLE $targetTabName LIKE $sourceViewName $providerClause $locationClause")

        val sourceTable = spark.sessionState.catalog.getTempViewOrPermanentTableMetadata(
          TableIdentifier(sourceViewName))
        val targetTable = spark.sessionState.catalog.getTableMetadata(
          TableIdentifier(targetTabName, Some("default")))
        checkCreateTableLike(sourceTable, targetTable, tableType, provider)
      }
    }
  }

  test("CREATE TABLE LIKE a data source table") {
    Seq(None, Some("parquet"), Some("orc"), Some("hive")) foreach { provider =>
      // CREATE TABLE LIKE a data source table.
      withCreateTableLikeDSTable(location = None, provider)

      // CREATE TABLE LIKE a data source table location ...
      withTempDir { tmpDir =>
        withCreateTableLikeDSTable(Some(tmpDir.toURI.toString), provider)
      }
    }
  }

  private def withCreateTableLikeDSTable(
      location : Option[String], provider: Option[String]): Unit = {
    val sourceTabName = "tab1"
    val targetTabName = "tab2"
    val tableType = if (location.isDefined) CatalogTableType.EXTERNAL else CatalogTableType.MANAGED
    withTable(sourceTabName, targetTabName) {
      spark.range(10).select($"id" as "a", $"id" as "b", $"id" as "c", $"id" as "d")
        .write.format("json").saveAsTable(sourceTabName)

      val locationClause = if (location.nonEmpty) s"LOCATION '${location.getOrElse("")}'" else ""
      val providerClause = if (provider.nonEmpty) s"USING ${provider.get}" else ""
      sql(s"CREATE TABLE $targetTabName LIKE $sourceTabName $providerClause $locationClause")

      val sourceTable =
        spark.sessionState.catalog.getTableMetadata(
          TableIdentifier(sourceTabName, Some("default")))
      val targetTable =
        spark.sessionState.catalog.getTableMetadata(
          TableIdentifier(targetTabName, Some("default")))
      // The table type of the source table should be a Hive-managed data source table
      assert(DDLUtils.isDatasourceTable(sourceTable))
      assert(sourceTable.tableType == CatalogTableType.MANAGED)
      checkCreateTableLike(sourceTable, targetTable, tableType, provider)
    }
  }

  test("CREATE TABLE LIKE an external data source table") {
    Seq(None, Some("parquet"), Some("orc"), Some("hive")) foreach { provider =>
      // CREATE TABLE LIKE an external data source table.
      withCreateTableLikeExtDSTable(location = None, provider)

      // CREATE TABLE LIKE an external data source table location ...
      withTempDir { tmpDir =>
        withCreateTableLikeExtDSTable(Some(tmpDir.toURI.toString), provider)
      }
    }
  }

  private def withCreateTableLikeExtDSTable(
      location : Option[String], provider: Option[String]): Unit = {
    val sourceTabName = "tab1"
    val targetTabName = "tab2"
    val tableType = if (location.isDefined) CatalogTableType.EXTERNAL else CatalogTableType.MANAGED
    withTable(sourceTabName, targetTabName) {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.range(10).select($"id" as "a", $"id" as "b", $"id" as "c", $"id" as "d")
          .write.format("parquet").save(path)
        sql(s"CREATE TABLE $sourceTabName USING parquet OPTIONS (PATH '${dir.toURI}')")

        val locationClause = if (location.nonEmpty) s"LOCATION '${location.getOrElse("")}'" else ""
        val providerClause = if (provider.nonEmpty) s"USING ${provider.get}" else ""
        sql(s"CREATE TABLE $targetTabName LIKE $sourceTabName $providerClause $locationClause")

        // The source table should be an external data source table
        val sourceTable = spark.sessionState.catalog.getTableMetadata(
          TableIdentifier(sourceTabName, Some("default")))
        val targetTable = spark.sessionState.catalog.getTableMetadata(
          TableIdentifier(targetTabName, Some("default")))
        // The table type of the source table should be an external data source table
        assert(DDLUtils.isDatasourceTable(sourceTable))
        assert(sourceTable.tableType == CatalogTableType.EXTERNAL)
        checkCreateTableLike(sourceTable, targetTable, tableType, provider)
      }
    }
  }

  test("CREATE TABLE LIKE a managed Hive serde table") {
    Seq(None, Some("parquet"), Some("orc"), Some("hive")) foreach { provider =>
      // CREATE TABLE LIKE a managed Hive serde table.
      withCreateTableLikeManagedHiveTable(location = None, provider)

      // CREATE TABLE LIKE a managed Hive serde table location ...
      withTempDir { tmpDir =>
        withCreateTableLikeManagedHiveTable(Some(tmpDir.toURI.toString), provider)
      }
    }
  }

  private def withCreateTableLikeManagedHiveTable(
      location : Option[String], provider: Option[String]): Unit = {
    val sourceTabName = "tab1"
    val targetTabName = "tab2"
    val tableType = if (location.isDefined) CatalogTableType.EXTERNAL else CatalogTableType.MANAGED
    val catalog = spark.sessionState.catalog
    withTable(sourceTabName, targetTabName) {
      sql(s"CREATE TABLE $sourceTabName TBLPROPERTIES('prop1'='value1') AS SELECT 1 key, 'a'")

      val locationClause = if (location.nonEmpty) s"LOCATION '${location.getOrElse("")}'" else ""
      val providerClause = if (provider.nonEmpty) s"USING ${provider.get}" else ""
      sql(s"CREATE TABLE $targetTabName LIKE $sourceTabName $providerClause $locationClause")

      val sourceTable = catalog.getTableMetadata(
        TableIdentifier(sourceTabName, Some("default")))
      assert(sourceTable.tableType == CatalogTableType.MANAGED)
      assert(sourceTable.properties.get("prop1").nonEmpty)
      val targetTable = catalog.getTableMetadata(
        TableIdentifier(targetTabName, Some("default")))
      checkCreateTableLike(sourceTable, targetTable, tableType, provider)
    }
  }

  test("CREATE TABLE LIKE an external Hive serde table") {
    Seq(None, Some("parquet"), Some("orc"), Some("hive")) foreach { provider =>
      // CREATE TABLE LIKE an external Hive serde table.
      withCreateTableLikeExtHiveTable(location = None, provider)

      // CREATE TABLE LIKE an external Hive serde table location ...
      withTempDir { tmpDir =>
        withCreateTableLikeExtHiveTable(Some(tmpDir.toURI.toString), provider)
      }
    }
  }

  private def withCreateTableLikeExtHiveTable(
      location : Option[String], provider: Option[String]): Unit = {
    val catalog = spark.sessionState.catalog
    val tableType = if (location.isDefined) CatalogTableType.EXTERNAL else CatalogTableType.MANAGED
    withTempDir { tmpDir =>
      val basePath = tmpDir.toURI
      val sourceTabName = "tab1"
      val targetTabName = "tab2"
      withTable(sourceTabName, targetTabName) {
        assert(tmpDir.listFiles.isEmpty)
        sql(
          s"""
             |CREATE EXTERNAL TABLE $sourceTabName (key INT comment 'test', value STRING)
             |COMMENT 'Apache Spark'
             |PARTITIONED BY (ds STRING, hr STRING)
             |LOCATION '$basePath'
           """.stripMargin)
        for (ds <- Seq("2008-04-08", "2008-04-09"); hr <- Seq("11", "12")) {
          sql(
            s"""
               |INSERT OVERWRITE TABLE $sourceTabName
               |partition (ds='$ds',hr='$hr')
               |SELECT 1, 'a'
             """.stripMargin)
        }

        val locationClause = if (location.nonEmpty) s"LOCATION '${location.getOrElse("")}'" else ""
        val providerClause = if (provider.nonEmpty) s"USING ${provider.get}" else ""
        sql(s"CREATE TABLE $targetTabName LIKE $sourceTabName $providerClause $locationClause")

        val sourceTable = catalog.getTableMetadata(
          TableIdentifier(sourceTabName, Some("default")))
        assert(sourceTable.tableType == CatalogTableType.EXTERNAL)
        assert(sourceTable.comment == Option("Apache Spark"))
        val targetTable = catalog.getTableMetadata(
          TableIdentifier(targetTabName, Some("default")))
        checkCreateTableLike(sourceTable, targetTable, tableType, provider)
      }
    }
  }

  test("CREATE TABLE LIKE a view") {
    Seq(None, Some("parquet"), Some("orc"), Some("hive")) foreach { provider =>
      // CREATE TABLE LIKE a view.
      withCreateTableLikeView(location = None, provider)

      // CREATE TABLE LIKE a view location ...
      withTempDir { tmpDir =>
        withCreateTableLikeView(Some(tmpDir.toURI.toString), provider)
      }
    }
  }

  private def withCreateTableLikeView(
      location : Option[String], provider: Option[String]): Unit = {
    val sourceTabName = "tab1"
    val sourceViewName = "view"
    val targetTabName = "tab2"
    val tableType = if (location.isDefined) CatalogTableType.EXTERNAL else CatalogTableType.MANAGED
    withTable(sourceTabName, targetTabName) {
      withView(sourceViewName) {
        spark.range(10).select($"id" as "a", $"id" as "b", $"id" as "c", $"id" as "d")
          .write.format("json").saveAsTable(sourceTabName)
        sql(s"CREATE VIEW $sourceViewName AS SELECT * FROM $sourceTabName")

        val locationClause = if (location.nonEmpty) s"LOCATION '${location.getOrElse("")}'" else ""
        val providerClause = if (provider.nonEmpty) s"USING ${provider.get}" else ""
        sql(s"CREATE TABLE $targetTabName LIKE $sourceViewName $providerClause $locationClause")

        val sourceView = spark.sessionState.catalog.getTableMetadata(
          TableIdentifier(sourceViewName, Some("default")))
        // The original source should be a VIEW with an empty path
        assert(sourceView.tableType == CatalogTableType.VIEW)
        assert(sourceView.viewText.nonEmpty)
        assert(sourceView.viewCatalogAndNamespace ==
          Seq(CatalogManager.SESSION_CATALOG_NAME, "default"))
        assert(sourceView.viewQueryColumnNames == Seq("a", "b", "c", "d"))
        val targetTable = spark.sessionState.catalog.getTableMetadata(
          TableIdentifier(targetTabName, Some("default")))
        checkCreateTableLike(sourceView, targetTable, tableType, provider)
      }
    }
  }

  private def checkCreateTableLike(
      sourceTable: CatalogTable,
      targetTable: CatalogTable,
      tableType: CatalogTableType,
      provider: Option[String]): Unit = {
    // The created table should be a MANAGED table or EXTERNAL table with empty view text
    // and original text.
    assert(targetTable.tableType == tableType,
      s"the created table must be a/an ${tableType.name} table")
    assert(targetTable.viewText.isEmpty,
      "the view text in the created table must be empty")
    assert(targetTable.viewCatalogAndNamespace.isEmpty,
      "the view catalog and namespace in the created table must be empty")
    assert(targetTable.viewQueryColumnNames.isEmpty,
      "the view query output columns in the created table must be empty")
    assert(targetTable.comment.isEmpty,
      "the comment in the created table must be empty")
    assert(targetTable.unsupportedFeatures.isEmpty,
      "the unsupportedFeatures in the create table must be empty")

    val metastoreGeneratedProperties = Seq(
      "CreateTime",
      "transient_lastDdlTime",
      "grantTime",
      "lastUpdateTime",
      "last_modified_by",
      "last_modified_time",
      "Owner:",
      "totalNumberFiles",
      "maxFileSize",
      "minFileSize"
    )
    assert(
      targetTable.properties.forall { case (k, _) => metastoreGeneratedProperties.contains(k) },
      "the table properties of source tables should not be copied in the created table")

    provider match {
      case Some(_) =>
        assert(targetTable.provider == provider)
        if (DDLUtils.isHiveTable(provider)) {
          assert(DDLUtils.isHiveTable(targetTable),
            "the target table should be a hive table if provider is hive")
        }
      case None =>
        if (sourceTable.tableType == CatalogTableType.VIEW) {
          // Source table is a temporary/permanent view, which does not have a provider.
          // The created target table uses the default data source format
          assert(targetTable.provider == Option(spark.sessionState.conf.defaultDataSourceName))
        } else {
          assert(targetTable.provider == sourceTable.provider)
        }
        if (DDLUtils.isDatasourceTable(sourceTable) ||
            sourceTable.tableType == CatalogTableType.VIEW) {
          assert(DDLUtils.isDatasourceTable(targetTable),
            "the target table should be a data source table")
        } else {
          assert(!DDLUtils.isDatasourceTable(targetTable),
            "the target table should be a Hive serde table")
        }
    }

    assert(targetTable.storage.locationUri.nonEmpty, "target table path should not be empty")

    // User-specified location and sourceTable's location can be same or different,
    // when we creating an external table. So we don't need to do this check
    if (tableType != CatalogTableType.EXTERNAL) {
      assert(sourceTable.storage.locationUri != targetTable.storage.locationUri,
        "source table/view path should be different from target table path")
    }

    if (DDLUtils.isHiveTable(targetTable)) {
      assert(targetTable.tracksPartitionsInCatalog)
    } else {
      assert(targetTable.tracksPartitionsInCatalog == sourceTable.tracksPartitionsInCatalog)
    }

    // The source table contents should not been seen in the target table.
    assert(spark.table(sourceTable.identifier).count() != 0, "the source table should be nonempty")
    assert(spark.table(targetTable.identifier).count() == 0, "the target table should be empty")

    // Their schema should be identical
    checkAnswer(
      sql(s"DESC ${sourceTable.identifier}"),
      sql(s"DESC ${targetTable.identifier}"))

    withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
      // Check whether the new table can be inserted using the data from the original table
      sql(s"INSERT INTO TABLE ${targetTable.identifier} SELECT * FROM ${sourceTable.identifier}")
    }

    // After insertion, the data should be identical
    checkAnswer(
      sql(s"SELECT * FROM ${sourceTable.identifier}"),
      sql(s"SELECT * FROM ${targetTable.identifier}"))
  }

  test("create table with the same name as an index table") {
    val tabName = "tab1"
    val indexName = tabName + "_index"
    withTable(tabName) {
      // Spark SQL does not support creating index. Thus, we have to use Hive client.
      val client =
        spark.sharedState.externalCatalog.unwrapped.asInstanceOf[HiveExternalCatalog].client
      sql(s"CREATE TABLE $tabName(a int)")

      try {
        client.runSqlHive(
          s"CREATE INDEX $indexName ON TABLE $tabName (a) AS 'COMPACT' WITH DEFERRED REBUILD")
        val indexTabName =
          spark.sessionState.catalog.listTables("default", s"*$indexName*").head.table

        // Even if index tables exist, listTables APIs should still work
        checkAnswer(
          spark.catalog.listTables().toDF(),
          Row(indexTabName, "spark_catalog", Array("default"), null, null, false) ::
            Row(tabName, "spark_catalog", Array("default"), null, "MANAGED", false) :: Nil)

        checkError(
          exception = intercept[AnalysisException] {
            spark.catalog.getTable("default", indexTabName)
          },
          condition = "UNSUPPORTED_FEATURE.HIVE_TABLE_TYPE",
          parameters = Map(
            "tableName" -> s"`$indexTabName`",
            "tableType" -> "index table")
        )

        checkError(
          exception = intercept[TableAlreadyExistsException] {
            sql(s"CREATE TABLE $indexTabName(b int) USING hive")
          },
          condition = "TABLE_OR_VIEW_ALREADY_EXISTS",
          parameters = Map("relationName" -> s"`default`.`$indexTabName`")
        )

        checkError(
          exception = intercept[TableAlreadyExistsException] {
            sql(s"ALTER TABLE $tabName RENAME TO $indexTabName")
          },
          condition = "TABLE_OR_VIEW_ALREADY_EXISTS",
          parameters = Map("relationName" -> s"`default`.`$indexTabName`")
        )

        // When tableExists is not invoked, we still can get an AnalysisException
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"DESCRIBE $indexTabName")
          },
          condition = "UNSUPPORTED_FEATURE.HIVE_TABLE_TYPE",
          parameters = Map(
            "tableName" -> s"`$indexTabName`",
            "tableType" -> "index table")
        )
      } finally {
        client.runSqlHive(s"DROP INDEX IF EXISTS $indexName ON $tabName")
      }
    }
  }

  test("insert skewed table") {
    val tabName = "tab1"
    withTable(tabName) {
      // Spark SQL does not support creating skewed table. Thus, we have to use Hive client.
      val client =
        spark.sharedState.externalCatalog.unwrapped.asInstanceOf[HiveExternalCatalog].client
      client.runSqlHive(
        s"""
           |CREATE Table $tabName(col1 int, col2 int)
           |PARTITIONED BY (part1 string, part2 string)
           |SKEWED BY (col1) ON (3, 4) STORED AS DIRECTORIES
         """.stripMargin)
      val hiveTable =
        spark.sessionState.catalog.getTableMetadata(TableIdentifier(tabName, Some("default")))

      assert(hiveTable.unsupportedFeatures.contains("skewed columns"))

      // Call loadDynamicPartitions against a skewed table with enabling list bucketing
      sql(
        s"""
           |INSERT OVERWRITE TABLE $tabName
           |PARTITION (part1='a', part2)
           |SELECT 3, 4, 'b'
         """.stripMargin)

      // Call loadPartitions against a skewed table with enabling list bucketing
      sql(
        s"""
           |INSERT INTO TABLE $tabName
           |PARTITION (part1='a', part2='b')
           |SELECT 1, 2
         """.stripMargin)

      checkAnswer(
        sql(s"SELECT * from $tabName"),
        Row(3, 4, "a", "b") :: Row(1, 2, "a", "b") :: Nil)
    }
  }

  test("desc table for data source table - no user-defined schema") {
    Seq("parquet", "json", "orc").foreach { fileFormat =>
      withTable("t1") {
        withTempPath { dir =>
          val path = dir.toURI.toString
          spark.range(1).write.format(fileFormat).save(path)
          sql(s"CREATE TABLE t1 USING $fileFormat OPTIONS (PATH '$path')")

          val desc = sql("DESC FORMATTED t1").collect().toSeq

          assert(desc.contains(Row("id", "bigint", null)))
        }
      }
    }
  }

  test("datasource and statistics table property keys are not allowed") {
    import org.apache.spark.sql.hive.HiveExternalCatalog.DATASOURCE_PREFIX
    import org.apache.spark.sql.hive.HiveExternalCatalog.STATISTICS_PREFIX

    withTable("tbl") {
      sql("CREATE TABLE tbl(a INT) STORED AS parquet")

      Seq(DATASOURCE_PREFIX, STATISTICS_PREFIX).foreach { forbiddenPrefix =>
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE tbl SET TBLPROPERTIES ('${forbiddenPrefix}foo' = 'loser')")
          },
          condition = "_LEGACY_ERROR_TEMP_3086",
          parameters = Map(
            "tableName" -> "spark_catalog.default.tbl",
            "invalidKeys" -> s"[${forbiddenPrefix}foo]")
        )
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"CREATE TABLE tbl2 (a INT) TBLPROPERTIES ('${forbiddenPrefix}foo'='anything')")
          },
          condition = "_LEGACY_ERROR_TEMP_3086",
          parameters = Map(
            "tableName" -> "spark_catalog.default.tbl2",
            "invalidKeys" -> s"[${forbiddenPrefix}foo]")
        )
      }
    }
  }

  test("create hive serde table with new syntax") {
    withTable("t", "t2", "t3") {
      withTempPath { path =>
        sql(
          s"""
            |CREATE TABLE t(id int) USING hive
            |OPTIONS(fileFormat 'orc', compression 'Zlib')
            |LOCATION '${path.toURI}'
          """.stripMargin)
        val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
        assert(DDLUtils.isHiveTable(table))
        assert(table.storage.serde == Some("org.apache.hadoop.hive.ql.io.orc.OrcSerde"))
        assert(table.storage.properties.get("compression") == Some("Zlib"))
        assert(spark.table("t").collect().isEmpty)

        sql("INSERT INTO t SELECT 1")
        checkAnswer(spark.table("t"), Row(1))
        // Check if this is compressed as ZLIB.
        val maybeOrcFile = path.listFiles().find(_.getName.startsWith("part"))
        assertCompression(maybeOrcFile, "orc", OrcCompressionCodec.ZLIB.name())

        sql("CREATE TABLE t2 USING HIVE AS SELECT 1 AS c1, 'a' AS c2")
        val table2 = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t2"))
        assert(DDLUtils.isHiveTable(table2))
        assert(table2.storage.serde == Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"))
        checkAnswer(spark.table("t2"), Row(1, "a"))

        sql("CREATE TABLE t3(a int, p int) USING hive PARTITIONED BY (p)")
        sql("INSERT INTO t3 PARTITION(p=1) SELECT 0")
        checkAnswer(spark.table("t3"), Row(0, 1))
      }
    }
  }

  test("create hive serde table with Catalog") {
    withTable("t") {
      withTempDir { dir =>
        val df = spark.catalog.createTable(
          "t",
          "hive",
          new StructType().add("i", "int"),
          Map("path" -> dir.getCanonicalPath, "fileFormat" -> "parquet"))
        assert(df.collect().isEmpty)

        val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
        assert(DDLUtils.isHiveTable(table))
        assert(table.storage.inputFormat ==
          Some("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"))
        assert(table.storage.outputFormat ==
          Some("org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"))
        assert(table.storage.serde ==
          Some("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"))

        sql("INSERT INTO t SELECT 1")
        checkAnswer(spark.table("t"), Row(1))
      }
    }
  }

  test("create hive serde table with DataFrameWriter.saveAsTable") {
    withTable("t", "t1") {
      Seq(1 -> "a").toDF("i", "j")
        .write.format("hive").option("fileFormat", "avro").saveAsTable("t")
      checkAnswer(spark.table("t"), Row(1, "a"))

      Seq("c" -> 1).toDF("i", "j").write.format("hive")
        .mode(SaveMode.Overwrite).option("fileFormat", "parquet").saveAsTable("t")
      checkAnswer(spark.table("t"), Row("c", 1))

      var table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
      assert(DDLUtils.isHiveTable(table))
      assert(table.storage.inputFormat ==
        Some("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"))
      assert(table.storage.outputFormat ==
        Some("org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"))
      assert(table.storage.serde ==
        Some("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"))

      Seq(9 -> "x").toDF("i", "j")
        .write.format("hive").mode(SaveMode.Overwrite).option("fileFormat", "avro").saveAsTable("t")
      checkAnswer(spark.table("t"), Row(9, "x"))

      table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
      assert(DDLUtils.isHiveTable(table))
      assert(table.storage.inputFormat ==
        Some("org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat"))
      assert(table.storage.outputFormat ==
        Some("org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat"))
      assert(table.storage.serde ==
        Some("org.apache.hadoop.hive.serde2.avro.AvroSerDe"))

      val e2 = intercept[AnalysisException] {
        Seq(1 -> "a").toDF("i", "j").write.format("hive").bucketBy(4, "i").saveAsTable("t1")
      }
      assert(e2.message.contains("Creating bucketed Hive serde table is not supported yet"))

      checkError(
        exception = intercept[AnalysisException] {
          spark.table("t").write.format("hive").mode("overwrite").saveAsTable("t")
        },
        condition = "UNSUPPORTED_OVERWRITE.TABLE",
        parameters = Map("table" -> s"`$SESSION_CATALOG_NAME`.`default`.`t`"))
    }
  }

  test("SPARK-34370: support Avro schema evolution (add column with avro.schema.url)") {
    checkAvroSchemaEvolutionAddColumn(
      s"'avro.schema.url'='${TestHive.getHiveFile("schemaWithOneField.avsc").toURI}'",
      s"'avro.schema.url'='${TestHive.getHiveFile("schemaWithTwoFields.avsc").toURI}'")
  }

  test("SPARK-26836: support Avro schema evolution (add column with avro.schema.literal)") {
    val originalSchema =
      """
        |{
        |  "namespace": "test",
        |  "name": "some_schema",
        |  "type": "record",
        |  "fields": [
        |    {
        |      "name": "col2",
        |      "type": "string"
        |    }
        |  ]
        |}
      """.stripMargin
    val evolvedSchema =
      """
        |{
        |  "namespace": "test",
        |  "name": "some_schema",
        |  "type": "record",
        |  "fields": [
        |    {
        |      "name": "col1",
        |      "type": "string",
        |      "default": "col1_default"
        |    },
        |    {
        |      "name": "col2",
        |      "type": "string"
        |    }
        |  ]
        |}
      """.stripMargin
    checkAvroSchemaEvolutionAddColumn(
      s"'avro.schema.literal'='$originalSchema'",
      s"'avro.schema.literal'='$evolvedSchema'")
  }

  private def checkAvroSchemaEvolutionAddColumn(
    originalSerdeProperties: String,
    evolvedSerdeProperties: String) = {
    withTable("t") {
      sql(
        s"""
          |CREATE TABLE t PARTITIONED BY (ds string)
          |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.avro.AvroSerDe'
          |WITH SERDEPROPERTIES ($originalSerdeProperties)
          |STORED AS
          |INPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat'
          |OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat'
        """.stripMargin)
      sql("INSERT INTO t partition (ds='1981-01-07') VALUES ('col2_value')")
      sql(s"ALTER TABLE t SET SERDEPROPERTIES ($evolvedSerdeProperties)")
      sql("INSERT INTO t partition (ds='1983-04-27') VALUES ('col1_value', 'col2_value')")
      checkAnswer(spark.table("t"), Row("col1_default", "col2_value", "1981-01-07")
        :: Row("col1_value", "col2_value", "1983-04-27") :: Nil)
    }
  }

  test("SPARK-34370: support Avro schema evolution (remove column with avro.schema.url)") {
    checkAvroSchemaEvolutionRemoveColumn(
      s"'avro.schema.url'='${TestHive.getHiveFile("schemaWithTwoFields.avsc").toURI}'",
      s"'avro.schema.url'='${TestHive.getHiveFile("schemaWithOneField.avsc").toURI}'")
  }

  test("SPARK-26836: support Avro schema evolution (remove column with avro.schema.literal)") {
    val originalSchema =
      """
        |{
        |  "namespace": "test",
        |  "name": "some_schema",
        |  "type": "record",
        |  "fields": [
        |    {
        |      "name": "col1",
        |      "type": "string",
        |      "default": "col1_default"
        |    },
        |    {
        |      "name": "col2",
        |      "type": "string"
        |    }
        |  ]
        |}
      """.stripMargin
    val evolvedSchema =
      """
        |{
        |  "namespace": "test",
        |  "name": "some_schema",
        |  "type": "record",
        |  "fields": [
        |    {
        |      "name": "col2",
        |      "type": "string"
        |    }
        |  ]
        |}
      """.stripMargin
    checkAvroSchemaEvolutionRemoveColumn(
      s"'avro.schema.literal'='$originalSchema'",
      s"'avro.schema.literal'='$evolvedSchema'")
  }

  private def checkAvroSchemaEvolutionRemoveColumn(
    originalSerdeProperties: String,
    evolvedSerdeProperties: String) = {
    withTable("t") {
      sql(
        s"""
          |CREATE TABLE t PARTITIONED BY (ds string)
          |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.avro.AvroSerDe'
          |WITH SERDEPROPERTIES ($originalSerdeProperties)
          |STORED AS
          |INPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat'
          |OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat'
        """.stripMargin)
      sql("INSERT INTO t partition (ds='1983-04-27') VALUES ('col1_value', 'col2_value')")
      sql(s"ALTER TABLE t SET SERDEPROPERTIES ($evolvedSerdeProperties)")
      sql("INSERT INTO t partition (ds='1981-01-07') VALUES ('col2_value')")
      checkAnswer(spark.table("t"), Row("col2_value", "1981-01-07")
        :: Row("col2_value", "1983-04-27") :: Nil)
    }
  }

  test("append data to hive serde table") {
    withTable("t", "t1") {
      Seq(1 -> "a").toDF("i", "j")
        .write.format("hive").option("fileFormat", "avro").saveAsTable("t")
      checkAnswer(spark.table("t"), Row(1, "a"))

      sql("INSERT INTO t SELECT 2, 'b'")
      checkAnswer(spark.table("t"), Row(1, "a") :: Row(2, "b") :: Nil)

      Seq(3 -> "c").toDF("i", "j")
        .write.format("hive").mode("append").saveAsTable("t")
      checkAnswer(spark.table("t"), Row(1, "a") :: Row(2, "b") :: Row(3, "c") :: Nil)

      Seq(3.5 -> 3).toDF("i", "j")
        .write.format("hive").mode("append").saveAsTable("t")
      checkAnswer(spark.table("t"), Row(1, "a") :: Row(2, "b") :: Row(3, "c")
        :: Row(3, "3") :: Nil)

      Seq(4 -> "d").toDF("i", "j").write.saveAsTable("t1")

      checkError(
        exception = intercept[AnalysisException] {
          Seq(5 -> "e").toDF("i", "j")
            .write.format("hive").mode("append").saveAsTable("t1")
        },
        condition = "TABLE_FORMAT_MISMATCH",
        sqlState = "42KD7",
        parameters = Map(
          "tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`t1`",
          "specifiedFormat" -> "'hive'",
          "existingFormat" -> s"'${spark.sessionState.conf.defaultDataSourceName}'"))
    }
  }

  test("create partitioned hive serde table as select") {
    withTable("t", "t1") {
      withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
        Seq(10 -> "y").toDF("i", "j").write.format("hive").partitionBy("i").saveAsTable("t")
        checkAnswer(spark.table("t"), Row("y", 10) :: Nil)

        Seq((1, 2, 3)).toDF("i", "j", "k").write.mode("overwrite").format("hive")
          .partitionBy("j", "k").saveAsTable("t")
        checkAnswer(spark.table("t"), Row(1, 2, 3) :: Nil)

        spark.sql("create table t1 using hive partitioned by (i) as select 1 as i, 'a' as j")
        checkAnswer(spark.table("t1"), Row("a", 1) :: Nil)
      }
    }
  }

  test("read/write files with hive data source is not allowed") {
    withTempDir { dir =>
      def checkHiveDataSourceFilesError(operation: String)(f: => Any): Unit = {
        checkError(
          exception = intercept[AnalysisException](f),
          condition = "UNSUPPORTED_FEATURE.HIVE_DATA_SOURCE_FILES",
          sqlState = "0A000",
          parameters = Map("operation" -> operation))
      }

      checkHiveDataSourceFilesError("read") {
        spark.read.format("hive").load(dir.getAbsolutePath)
      }
      checkHiveDataSourceFilesError("write") {
        Seq(1 -> "a").toDF("i", "j").write.format("hive").save(dir.getAbsolutePath)
      }
      checkHiveDataSourceFilesError("read") {
        spark.readStream.format("hive").load(dir.getAbsolutePath)
      }
      checkHiveDataSourceFilesError("write") {
        spark.readStream.schema(new StructType()).parquet(dir.getAbsolutePath)
          .writeStream.format("hive").start(dir.getAbsolutePath)
      }
    }
  }

  test("partitioned table should always put partition columns at the end of table schema") {
    def getTableColumns(tblName: String): Seq[String] = {
      spark.sessionState.catalog.getTableMetadata(TableIdentifier(tblName)).schema.map(_.name)
    }

    val provider = spark.sessionState.conf.defaultDataSourceName
    withTable("t", "t1", "t2", "t3", "t4", "t5", "t6") {
      sql(s"CREATE TABLE t(a int, b int, c int, d int) USING $provider PARTITIONED BY (d, b)")
      assert(getTableColumns("t") == Seq("a", "c", "d", "b"))

      sql(s"CREATE TABLE t1 USING $provider PARTITIONED BY (d, b) AS SELECT 1 a, 1 b, 1 c, 1 d")
      assert(getTableColumns("t1") == Seq("a", "c", "d", "b"))

      Seq((1, 1, 1, 1)).toDF("a", "b", "c", "d").write.partitionBy("d", "b").saveAsTable("t2")
      assert(getTableColumns("t2") == Seq("a", "c", "d", "b"))

      withTempPath { path =>
        val dataPath = new File(new File(path, "d=1"), "b=1").getCanonicalPath
        Seq(1 -> 1).toDF("a", "c").write.save(dataPath)

        sql(s"CREATE TABLE t3 USING $provider LOCATION '${path.toURI}'")
        assert(getTableColumns("t3") == Seq("a", "c", "d", "b"))
      }

      sql("CREATE TABLE t4(a int, b int, c int, d int) USING hive PARTITIONED BY (d, b)")
      assert(getTableColumns("t4") == Seq("a", "c", "d", "b"))

      withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
        sql("CREATE TABLE t5 USING hive PARTITIONED BY (d, b) AS SELECT 1 a, 1 b, 1 c, 1 d")
        assert(getTableColumns("t5") == Seq("a", "c", "d", "b"))

        Seq((1, 1, 1, 1)).toDF("a", "b", "c", "d").write.format("hive")
          .partitionBy("d", "b").saveAsTable("t6")
        assert(getTableColumns("t6") == Seq("a", "c", "d", "b"))
      }
    }
  }

  test("create hive table with a non-existing location") {
    withTable("t", "t1") {
      withTempPath { dir =>
        spark.sql(s"CREATE TABLE t(a int, b int) USING hive LOCATION '${dir.toURI}'")

        val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
        assert(table.location == makeQualifiedPath(dir.getAbsolutePath))

        spark.sql("INSERT INTO TABLE t SELECT 1, 2")
        assert(dir.exists())

        checkAnswer(spark.table("t"), Row(1, 2))
      }
      // partition table
      withTempPath { dir =>
        spark.sql(
          s"""
             |CREATE TABLE t1(a int, b int)
             |USING hive
             |PARTITIONED BY(a)
             |LOCATION '${dir.toURI}'
           """.stripMargin)

        val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t1"))
        assert(table.location == makeQualifiedPath(dir.getAbsolutePath))

        spark.sql("INSERT INTO TABLE t1 PARTITION(a=1) SELECT 2")

        val partDir = new File(dir, "a=1")
        assert(partDir.exists())

        checkAnswer(spark.table("t1"), Row(2, 1))
      }
    }
  }

  Seq(true, false).foreach { shouldDelete =>
    val tcName = if (shouldDelete) "non-existing" else "existed"

    test(s"CTAS for external hive table with a $tcName location") {
      withTable("t", "t1") {
        withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
          withTempDir { dir =>
            if (shouldDelete) dir.delete()
            spark.sql(
              s"""
                 |CREATE TABLE t
                 |USING hive
                 |LOCATION '${dir.toURI}'
                 |AS SELECT 3 as a, 4 as b, 1 as c, 2 as d
               """.stripMargin)
            val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
            assert(table.location == makeQualifiedPath(dir.getAbsolutePath))

            checkAnswer(spark.table("t"), Row(3, 4, 1, 2))
          }
          // partition table
          withTempDir { dir =>
            if (shouldDelete) dir.delete()
            spark.sql(
              s"""
                 |CREATE TABLE t1
                 |USING hive
                 |PARTITIONED BY(a, b)
                 |LOCATION '${dir.toURI}'
                 |AS SELECT 3 as a, 4 as b, 1 as c, 2 as d
               """.stripMargin)
            val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t1"))
            assert(table.location == makeQualifiedPath(dir.getAbsolutePath))

            val partDir = new File(dir, "a=3")
            assert(partDir.exists())

            checkAnswer(spark.table("t1"), Row(1, 2, 3, 4))
          }
        }
      }
    }
  }

  Seq("parquet", "hive").foreach { datasource =>
    Seq("a b", "a:b", "a%b", "a,b").foreach { specialChars =>
      test(s"partition column name of $datasource table containing $specialChars") {
        withTable("t") {
          withTempDir { dir =>
            spark.sql(
              s"""
                 |CREATE TABLE t(a string, `$specialChars` string)
                 |USING $datasource
                 |PARTITIONED BY(`$specialChars`)
                 |LOCATION '${dir.toURI}'
               """.stripMargin)

            assert(dir.listFiles().isEmpty)
            spark.sql(s"INSERT INTO TABLE t PARTITION(`$specialChars`=2) SELECT 1")
            val partEscaped = s"${ExternalCatalogUtils.escapePathName(specialChars)}=2"
            val partFile = new File(dir, partEscaped)
            assert(partFile.listFiles().nonEmpty)
            checkAnswer(spark.table("t"), Row("1", "2") :: Nil)

            withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
              spark.sql(s"INSERT INTO TABLE t PARTITION(`$specialChars`) SELECT 3, 4")
              val partEscaped1 = s"${ExternalCatalogUtils.escapePathName(specialChars)}=4"
              val partFile1 = new File(dir, partEscaped1)
              assert(partFile1.listFiles().nonEmpty)
              checkAnswer(spark.table("t"), Row("1", "2") :: Row("3", "4") :: Nil)
            }
          }
        }
      }
    }
  }

  Seq("a b", "a:b", "a%b").foreach { specialChars =>
    test(s"hive table: location uri contains $specialChars") {
      // On Windows, it looks colon in the file name is illegal by default. See
      // https://support.microsoft.com/en-us/help/289627
      assume(!Utils.isWindows || specialChars != "a:b")

      withTable("t") {
        withTempDir { dir =>
          val loc = new File(dir, specialChars)
          loc.mkdir()
          // The parser does not recognize the backslashes on Windows as they are.
          // These currently should be escaped.
          val escapedLoc = loc.getAbsolutePath.replace("\\", "\\\\")
          spark.sql(
            s"""
               |CREATE TABLE t(a string)
               |USING hive
               |LOCATION '$escapedLoc'
             """.stripMargin)

          val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
          assert(table.location == makeQualifiedPath(loc.getAbsolutePath))
          assert(new Path(table.location).toString.contains(specialChars))

          assert(loc.listFiles().isEmpty)
          if (specialChars != "a:b") {
            spark.sql("INSERT INTO TABLE t SELECT 1")
            assert(loc.listFiles().length >= 1)
            checkAnswer(spark.table("t"), Row("1") :: Nil)
          } else {
            checkError(
               exception = intercept[AnalysisException] {
                sql("INSERT INTO TABLE t SELECT 1")
              },
              condition = "_LEGACY_ERROR_TEMP_3065",
              parameters = Map(
                "clazz" -> "java.lang.IllegalArgumentException",
                "msg" -> "java.net.URISyntaxException: Relative path in absolute URI: a:b")
            )
          }
        }

        withTempDir { dir =>
          val loc = new File(dir, specialChars)
          loc.mkdir()
          val escapedLoc = loc.getAbsolutePath.replace("\\", "\\\\")
          spark.sql(
            s"""
               |CREATE TABLE t1(a string, b string)
               |USING hive
               |PARTITIONED BY(b)
               |LOCATION '$escapedLoc'
             """.stripMargin)

          val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t1"))
          assert(table.location == makeQualifiedPath(loc.getAbsolutePath))
          assert(new Path(table.location).toString.contains(specialChars))

          assert(loc.listFiles().isEmpty)
          if (specialChars != "a:b") {
            spark.sql("INSERT INTO TABLE t1 PARTITION(b=2) SELECT 1")
            val partFile = new File(loc, "b=2")
            assert(partFile.listFiles().nonEmpty)
            checkAnswer(spark.table("t1"), Row("1", "2") :: Nil)

            spark.sql("INSERT INTO TABLE t1 PARTITION(b='2017-03-03 12:13%3A14') SELECT 1")
            val partFile1 = new File(loc, "b=2017-03-03 12:13%3A14")
            assert(!partFile1.exists())

            if (!Utils.isWindows) {
              // Actual path becomes "b=2017-03-03%2012%3A13%253A14" on Windows.
              val partFile2 = new File(loc, "b=2017-03-03 12%3A13%253A14")
              assert(partFile2.listFiles().nonEmpty)
              checkAnswer(spark.table("t1"),
                Row("1", "2") :: Row("1", "2017-03-03 12:13%3A14") :: Nil)
            }
          } else {
            checkError(
               exception = intercept[AnalysisException] {
                sql("INSERT INTO TABLE t1 PARTITION(b=2) SELECT 1")
              },
              condition = "_LEGACY_ERROR_TEMP_3065",
              parameters = Map(
                "clazz" -> "java.lang.IllegalArgumentException",
                "msg" -> "java.net.URISyntaxException: Relative path in absolute URI: a:b")
            )

            checkError(
               exception = intercept[AnalysisException] {
                sql("INSERT INTO TABLE t1 PARTITION(b='2017-03-03 12:13%3A14') SELECT 1")
              },
              condition = "_LEGACY_ERROR_TEMP_3065",
              parameters = Map(
                "clazz" -> "java.lang.IllegalArgumentException",
                "msg" -> "java.net.URISyntaxException: Relative path in absolute URI: a:b")
            )
          }
        }
      }
    }
  }

  test("SPARK-19905: Hive SerDe table input paths") {
    withTable("spark_19905") {
      withTempView("spark_19905_view") {
        spark.range(10).createOrReplaceTempView("spark_19905_view")
        sql("CREATE TABLE spark_19905 STORED AS RCFILE AS SELECT * FROM spark_19905_view")
        assert(spark.table("spark_19905").inputFiles.nonEmpty)
        assert(sql("SELECT input_file_name() FROM spark_19905").count() > 0)
      }
    }
  }

  hiveFormats.foreach { tableType =>
    test(s"alter hive serde table add columns -- partitioned - $tableType") {
      withTable("tab") {
        sql(
          s"""
             |CREATE TABLE tab (c1 int, c2 int)
             |PARTITIONED BY (c3 int) STORED AS $tableType
          """.stripMargin)

        sql("INSERT INTO tab PARTITION (c3=1) VALUES (1, 2)")
        sql("ALTER TABLE tab ADD COLUMNS (c4 int)")

        checkAnswer(
          sql("SELECT * FROM tab WHERE c3 = 1"),
          Seq(Row(1, 2, null, 1))
        )
        assert(spark.table("tab").schema
          .contains(StructField("c4", IntegerType)))
        sql("INSERT INTO tab PARTITION (c3=2) VALUES (2, 3, 4)")
        checkAnswer(
          spark.table("tab"),
          Seq(Row(1, 2, null, 1), Row(2, 3, 4, 2))
        )
        checkAnswer(
          sql("SELECT * FROM tab WHERE c3 = 2 AND c4 IS NOT NULL"),
          Seq(Row(2, 3, 4, 2))
        )

        sql("ALTER TABLE tab ADD COLUMNS (c5 char(10))")
        assert(spark.sharedState.externalCatalog.getTable("default", "tab")
          .schema.find(_.name == "c5").get.dataType == CharType(10))
      }
    }
  }

  hiveFormats.foreach { tableType =>
    test(s"alter hive serde table add columns -- with predicate - $tableType ") {
      withTable("tab") {
        sql(s"CREATE TABLE tab (c1 int, c2 int) STORED AS $tableType")
        sql("INSERT INTO tab VALUES (1, 2)")
        sql("ALTER TABLE tab ADD COLUMNS (c4 int)")
        checkAnswer(
          sql("SELECT * FROM tab WHERE c4 IS NULL"),
          Seq(Row(1, 2, null))
        )
        assert(spark.table("tab").schema
          .contains(StructField("c4", IntegerType)))
        sql("INSERT INTO tab VALUES (2, 3, 4)")
        checkAnswer(
          sql("SELECT * FROM tab WHERE c4 = 4 "),
          Seq(Row(2, 3, 4))
        )
        checkAnswer(
          spark.table("tab"),
          Seq(Row(1, 2, null), Row(2, 3, 4))
        )
      }
    }
  }

  Seq(true, false).foreach { caseSensitive =>
    test(s"alter add columns with existing column name - caseSensitive $caseSensitive") {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> s"$caseSensitive") {
        withTable("tab") {
          sql("CREATE TABLE tab (c1 int) PARTITIONED BY (c2 int) STORED AS PARQUET")
          if (!caseSensitive) {
            // duplicating partitioning column name
            assertAnalysisErrorCondition(
              "ALTER TABLE tab ADD COLUMNS (C2 string)",
              "COLUMN_ALREADY_EXISTS",
              Map("columnName" -> "`c2`"))

            // duplicating data column name
            assertAnalysisErrorCondition(
              "ALTER TABLE tab ADD COLUMNS (C1 string)",
              "COLUMN_ALREADY_EXISTS",
              Map("columnName" -> "`c1`"))
          } else {
            // hive catalog will still complains that c1 is duplicate column name because hive
            // identifiers are case insensitive.
            checkError(
              exception = intercept[AnalysisException] {
                sql("ALTER TABLE tab ADD COLUMNS (C2 string)")
              },
              condition = "_LEGACY_ERROR_TEMP_3065",
              parameters = Map(
                "clazz" -> "org.apache.hadoop.hive.ql.metadata.HiveException",
                "msg" -> "Partition column name c2 conflicts with table columns.")
            )

            // hive catalog will still complains that c1 is duplicate column name because hive
            // identifiers are case insensitive.
            checkError(
              exception = intercept[AnalysisException] {
                sql("ALTER TABLE tab ADD COLUMNS (C1 string)")
              },
              condition = "_LEGACY_ERROR_TEMP_3065",
              parameters = Map(
                "clazz" -> "org.apache.hadoop.hive.ql.metadata.HiveException",
                "msg" -> "Duplicate column name c1 in the table definition.")
            )
          }
        }
      }
    }
  }

  test("SPARK-36241: support creating tables with void datatype") {
    // CTAS with void type
    withTable("t1", "t2", "t3") {
      sql("CREATE TABLE t1 USING PARQUET AS SELECT NULL AS null_col")
      checkAnswer(sql("SELECT * FROM t1"), Row(null))

      checkError(
        exception = intercept[AnalysisException] {
          sql("CREATE TABLE t2 STORED AS PARQUET AS SELECT null as null_col")
        },
        condition = "_LEGACY_ERROR_TEMP_3065",
        parameters = Map(
          "clazz" -> "org.apache.hadoop.hive.ql.metadata.HiveException",
          "msg" -> "java.lang.UnsupportedOperationException: Unknown field type: void")
      )

      sql("CREATE TABLE t3 USING HIVE AS SELECT NULL AS null_col")
      checkAnswer(sql("SELECT * FROM t3"), Row(null))
    }

    // Create table with void type
    withTable("t1", "t2", "t3", "t4") {
      sql("CREATE TABLE t1 (v VOID) USING PARQUET")
      checkAnswer(sql("SELECT * FROM t1"), Seq.empty)

      checkError(
        exception = intercept[AnalysisException] {
          sql("CREATE TABLE t2 (v VOID) STORED AS PARQUET")
        },
        condition = "_LEGACY_ERROR_TEMP_3065",
        parameters = Map(
          "clazz" -> "org.apache.hadoop.hive.ql.metadata.HiveException",
          "msg" -> "java.lang.UnsupportedOperationException: Unknown field type: void")
      )

      sql("CREATE TABLE t3 (v VOID) USING hive")
      checkAnswer(sql("SELECT * FROM t3"), Seq.empty)
    }

    // Create table with void type using spark.catalog.createTable
    withTable("t") {
      val schema = new StructType().add("c", NullType)
      spark.catalog.createTable(
        tableName = "t",
        source = "json",
        schema = schema,
        options = Map.empty[String, String])
      checkAnswer(sql("SELECT * FROM t"), Seq.empty)
    }
  }

  test("SPARK-21216: join with a streaming DataFrame") {
    import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
    import testImplicits._

    implicit val sparkSession: SparkSession = spark

    withTempView("t1") {
      Seq((1, "one"), (2, "two"), (4, "four")).toDF("number", "word").createOrReplaceTempView("t1")
      // Make a table and ensure it will be broadcast.
      sql("""CREATE TABLE smallTable(word string, number int)
            |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
            |STORED AS TEXTFILE
          """.stripMargin)

      sql(
        """INSERT INTO smallTable
          |SELECT word, number from t1
        """.stripMargin)

      val inputData = MemoryStream[Int](spark)
      val joined = inputData.toDS().toDF()
        .join(spark.table("smallTable"), $"value" === $"number")

      val sq = joined.writeStream
        .format("memory")
        .queryName("t2")
        .start()
      try {
        inputData.addData(1, 2)

        sq.processAllAvailable()

        checkAnswer(
          spark.table("t2"),
          Seq(Row(1, "one", 1), Row(2, "two", 2))
        )
      } finally {
        sq.stop()
      }
    }
  }

  test("table name with schema") {
    // regression test for SPARK-11778
    withDatabase("usrdb") {
      spark.sql("create schema usrdb")
      withTable("usrdb.test") {
        spark.sql("create table usrdb.test(c int)")
        spark.read.table("usrdb.test")
      }
    }
  }

  private def assertCompression(maybeFile: Option[File], format: String, compression: String) = {
    assert(maybeFile.isDefined)

    val actualCompression = format match {
      case "orc" =>
        OrcFileOperator.getFileReader(maybeFile.get.toPath.toString).get.getCompression.name

      case "parquet" =>
        val hadoopConf = sparkContext.hadoopConfiguration
        val footer = ParquetFooterReader.readFooter(
          HadoopInputFile.fromPath(new Path(maybeFile.get.getPath), hadoopConf), NO_FILTER)
        footer.getBlocks.get(0).getColumns.get(0).getCodec.toString
    }

    assert(compression === actualCompression)
  }

  Seq(
    ("orc", OrcCompressionCodec.ZLIB.name()),
    ("parquet", ParquetCompressionCodec.GZIP.name)).foreach { case (fileFormat, compression) =>
    test(s"SPARK-22158 convertMetastore should not ignore table property - $fileFormat") {
      withSQLConf(CONVERT_METASTORE_ORC.key -> "true", CONVERT_METASTORE_PARQUET.key -> "true") {
        withTable("t") {
          withTempPath { path =>
            sql(
              s"""
                |CREATE TABLE t(id int) USING hive
                |OPTIONS(fileFormat '$fileFormat', compression '$compression')
                |LOCATION '${path.toURI}'
              """.stripMargin)
            val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
            assert(DDLUtils.isHiveTable(table))
            assert(table.storage.serde.get.contains(fileFormat))
            assert(table.storage.properties.get("compression") == Some(compression))
            assert(spark.table("t").collect().isEmpty)

            sql("INSERT INTO t SELECT 1")
            checkAnswer(spark.table("t"), Row(1))
            val maybeFile = path.listFiles().find(_.getName.startsWith("part"))
            assertCompression(maybeFile, fileFormat, compression)
          }
        }
      }
    }
  }

  private def getReader(path: String): org.apache.orc.Reader = {
    val conf = spark.sessionState.newHadoopConf()
    val files = org.apache.spark.sql.execution.datasources.orc.OrcUtils.listOrcFiles(path, conf)
    assert(files.length == 1)
    val file = files.head
    val fs = file.getFileSystem(conf)
    val readerOptions = org.apache.orc.OrcFile.readerOptions(conf).filesystem(fs)
    org.apache.orc.OrcFile.createReader(file, readerOptions)
  }

  test("SPARK-23355 convertMetastoreOrc should not ignore table properties - STORED AS") {
    Seq("native", "hive").foreach { orcImpl =>
      withSQLConf(ORC_IMPLEMENTATION.key -> orcImpl, CONVERT_METASTORE_ORC.key -> "true") {
        withTable("t") {
          withTempPath { path =>
            sql(
              s"""
                |CREATE TABLE t(id int) STORED AS ORC
                |TBLPROPERTIES (
                |  orc.compress 'ZLIB',
                |  orc.compress.size '1001',
                |  orc.row.index.stride '2002',
                |  hive.exec.orc.default.block.size '3003',
                |  hive.exec.orc.compression.strategy 'COMPRESSION')
                |LOCATION '${path.toURI}'
              """.stripMargin)
            val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
            assert(DDLUtils.isHiveTable(table))
            assert(table.storage.serde.get.contains("orc"))
            val properties = table.properties
            assert(properties.get("orc.compress") == Some(OrcCompressionCodec.ZLIB.name()))
            assert(properties.get("orc.compress.size") == Some("1001"))
            assert(properties.get("orc.row.index.stride") == Some("2002"))
            assert(properties.get("hive.exec.orc.default.block.size") == Some("3003"))
            assert(properties.get("hive.exec.orc.compression.strategy") == Some("COMPRESSION"))
            assert(spark.table("t").collect().isEmpty)

            sql("INSERT INTO t SELECT 1")
            checkAnswer(spark.table("t"), Row(1))
            val maybeFile = path.listFiles().find(_.getName.startsWith("part"))

            Utils.tryWithResource(getReader(maybeFile.head.getCanonicalPath)) { reader =>
              assert(reader.getCompressionKind.name === OrcCompressionCodec.ZLIB.name())
              assert(reader.getCompressionSize == 1001)
              assert(reader.getRowIndexStride == 2002)
            }
          }
        }
      }
    }
  }

  test("SPARK-23355 convertMetastoreParquet should not ignore table properties - STORED AS") {
    withSQLConf(CONVERT_METASTORE_PARQUET.key -> "true") {
      withTable("t") {
        withTempPath { path =>
          sql(
            s"""
               |CREATE TABLE t(id int) STORED AS PARQUET
               |TBLPROPERTIES (
               |  parquet.compression 'GZIP'
               |)
               |LOCATION '${path.toURI}'
            """.stripMargin)
          val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
          assert(DDLUtils.isHiveTable(table))
          assert(table.storage.serde.get.contains("parquet"))
          val properties = table.properties
          assert(properties.get("parquet.compression") == Some(ParquetCompressionCodec.GZIP.name))
          assert(spark.table("t").collect().isEmpty)

          sql("INSERT INTO t SELECT 1")
          checkAnswer(spark.table("t"), Row(1))
          val maybeFile = path.listFiles().find(_.getName.startsWith("part"))

          assertCompression(maybeFile, "parquet", ParquetCompressionCodec.GZIP.name)
        }
      }
    }
  }

  test("load command for non local invalid path validation") {
    withTable("tbl") {
      sql("CREATE TABLE tbl(i INT, j STRING) USING hive")
      checkError(
        exception = intercept[AnalysisException] {
          sql("load data inpath '/doesnotexist.csv' into table tbl")
        },
        condition = "LOAD_DATA_PATH_NOT_EXISTS",
        parameters = Map("path" -> "/doesnotexist.csv")
      )
    }
  }

  test("SPARK-22252: FileFormatWriter should respect the input query schema in HIVE") {
    withTable("t1", "t2", "t3", "t4") {
      spark.range(1).select($"id" as "col1", $"id" as "col2").write.saveAsTable("t1")
      spark.sql("select COL1, COL2 from t1").write.format("hive").saveAsTable("t2")
      checkAnswer(spark.table("t2"), Row(0, 0))

      // Test picking part of the columns when writing.
      spark.range(1).select($"id", $"id" as "col1", $"id" as "col2").write.saveAsTable("t3")
      spark.sql("select COL1, COL2 from t3").write.format("hive").saveAsTable("t4")
      checkAnswer(spark.table("t4"), Row(0, 0))
    }
  }

  test("SPARK-24812: desc formatted table for last access verification") {
    withTable("t1") {
      sql(
        "CREATE TABLE IF NOT EXISTS t1 (c1_int INT, c2_string STRING, c3_float FLOAT)")
      val desc = sql("DESC FORMATTED t1").filter($"col_name".startsWith("Last Access"))
        .select("data_type")
      // check if the last access time doesn't have the default date of year
      // 1970 as its a wrong access time
      assert((desc.first().toString.contains("UNKNOWN")))
    }
  }

  test("SPARK-47101 checks if nested column names do not include invalid characters") {
    Seq(",", ":", ";", "^", "\\", "/", "%").foreach { c =>
      val typ = s"array<struct<`abc${c}xyz`:int>>"
      val e = intercept[AnalysisException] {
        sql(s"CREATE TABLE t (a $typ) USING hive")
      }
      withTable("t") {
        checkError(
          exception = e,
          condition = "_LEGACY_ERROR_TEMP_3065",
          parameters = Map(
            "clazz" -> e.getCause.getClass.getName,
            "msg" -> e.getCause.getMessage)
        )
      }
    }
  }

  test("desc formatted table should also show viewOriginalText for views") {
    withView("v1", "v2") {
      sql("CREATE VIEW v1 AS SELECT 1 AS value")
      assert(sql("DESC FORMATTED v1").collect().containsSlice(
        Seq(
          Row("Type", "VIEW", ""),
          Row("View Text", "SELECT 1 AS value", ""),
          Row("View Original Text", "SELECT 1 AS value", "")
        )
      ))

      hiveClient.runSqlHive("CREATE VIEW v2 AS SELECT * FROM (SELECT 1) T")
      assert(sql("DESC FORMATTED v2").collect().containsSlice(
        Seq(
          Row("Type", "VIEW", ""),
          Row("View Text", "SELECT `t`.`_c0` FROM (SELECT 1) `T`", ""),
          Row("View Original Text", "SELECT * FROM (SELECT 1) T", "")
        )
      ))
    }
  }

  test("parse_sql carries a Hive serde CTAS with a computed target without creating it") {
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val target = "IDENTIFIER('default.parse_sql_' || 'serde_ctas')"
      val name = "default.parse_sql_serde_ctas"
      val batch =
        s"""CREATE TABLE $target STORED AS TEXTFILE AS SELECT array(1) AS items;
           |CREATE TABLE IF NOT EXISTS $target STORED AS TEXTFILE AS SELECT 2 AS other;
           |SELECT items FROM $name""".stripMargin
      val json = spark.sql("SELECT parse_sql(:batch, 'ANALYZE')", Map("batch" -> batch))
        .head().getString(0)
      val statements = parse(json).children
      assert(statements.map(_ \ "analyze_success") == List.fill(3)(JBool(true)), json)
      assert(statements.head \ "select_list" == statements.last \ "select_list", json)
      val dataType = (statements.last \ "select_list")(0) \ "type"
      assert(dataType \ "element_type" \ "name" == JString("int"))
      assert(dataType \ "element_nullable" == JBool(false))
      assert(!spark.catalog.tableExists(name))
    }
  }

  test("Hive CTAS can't create partitioned table by specifying schema") {
    val sql1 =
      s"""CREATE TABLE t (a int)
         |PARTITIONED BY (b string)
         |STORED AS parquet
         |AS SELECT 1 as a, "a" as b""".stripMargin
    checkError(
      exception = intercept[ParseException](sql(sql1)),
      condition = "_LEGACY_ERROR_TEMP_0035",
      parameters = Map(
        "message" -> "Schema may not be specified in a Create Table As Select (CTAS) statement"),
      context = ExpectedContext(sql1, 0, 92))

    val sql2 =
      s"""CREATE TABLE t
         |PARTITIONED BY (b string)
         |STORED AS parquet
         |AS SELECT 1 as a, "a" as b""".stripMargin
    checkError(
      exception = intercept[ParseException](sql(sql2)),
      condition = "_LEGACY_ERROR_TEMP_0035",
      parameters = Map(
        "message" ->
          "Partition column types may not be specified in Create Table As Select (CTAS)"),
      context = ExpectedContext(sql2, 0, 84))
  }

  test("Hive CTAS with dynamic partition") {
    Seq("orc", "parquet").foreach { format =>
      withTable("t") {
        withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
          spark.sql(
            s"""
               |CREATE TABLE t
               |PARTITIONED BY (b)
               |STORED AS $format
               |AS SELECT 1 as a, "a" as b
               """.stripMargin)
          checkAnswer(spark.table("t"), Row(1, "a"))

          assert(spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
            .partitionColumnNames === Seq("b"))
        }
      }
    }
  }

  test("Create Table LIKE STORED AS Hive Format") {
    val catalog = spark.sessionState.catalog
    withTable("s") {
      sql("CREATE TABLE s(a INT, b INT) STORED AS ORC")
      hiveFormats.foreach { tableType =>
        val expectedSerde = HiveSerDe.sourceToSerDe(tableType)
        withTable("t") {
          sql(s"CREATE TABLE t LIKE s STORED AS $tableType")
          val table = catalog.getTableMetadata(TableIdentifier("t"))
          assert(table.provider == Some("hive"))
          assert(table.storage.serde == expectedSerde.get.serde)
          assert(table.storage.inputFormat == expectedSerde.get.inputFormat)
          assert(table.storage.outputFormat == expectedSerde.get.outputFormat)
        }
      }
    }
  }

  test("Create Table LIKE VIEW STORED AS Hive Format") {
    val catalog = spark.sessionState.catalog
    withView("v") {
      sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS A, 1 AS B;")
      hiveFormats.foreach { tableType =>
        val expectedSerde = HiveSerDe.sourceToSerDe(tableType)
        withTable("t") {
          sql(s"CREATE TABLE t LIKE v STORED AS $tableType")
          val table = catalog.getTableMetadata(TableIdentifier("t"))
          assert(table.provider == Some("hive"))
          assert(table.storage.serde == expectedSerde.get.serde)
          assert(table.storage.inputFormat == expectedSerde.get.inputFormat)
          assert(table.storage.outputFormat == expectedSerde.get.outputFormat)
        }
      }
    }
  }

  test("Create Table LIKE with specified TBLPROPERTIES") {
    val catalog = spark.sessionState.catalog
    withTable("s", "t") {
      sql("CREATE TABLE s(a INT, b INT) USING hive TBLPROPERTIES('a'='apple')")
      val source = catalog.getTableMetadata(TableIdentifier("s"))
      assert(source.properties("a") == "apple")
      sql("CREATE TABLE t LIKE s STORED AS parquet TBLPROPERTIES('f'='foo', 'b'='bar')")
      val table = catalog.getTableMetadata(TableIdentifier("t"))
      assert(table.properties.get("a") === None)
      assert(table.properties("f") == "foo")
      assert(table.properties("b") == "bar")
    }
  }

  test("Create Table LIKE with row format") {
    val catalog = spark.sessionState.catalog
    withTable("sourceHiveTable", "sourceDsTable") {
      sql("CREATE TABLE sourceHiveTable(a INT, b INT) STORED AS PARQUET")
      sql("CREATE TABLE sourceDsTable(a INT, b INT) USING PARQUET")

      // row format doesn't work in create targetDsTable
      val sql1 =
        """CREATE TABLE targetDsTable LIKE sourceHiveTable USING PARQUET
          |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'""".stripMargin
      checkError(
        exception = intercept[ParseException] {
          sql(sql1)
        },
        condition = "INVALID_STATEMENT_OR_CLAUSE",
        parameters = Map(
          "operation" -> ("CREATE TABLE LIKE ... USING ... ROW FORMAT SERDE " +
            "ORG.APACHE.HADOOP.HIVE.SERDE2.LAZY.LAZYSIMPLESERDE")),
        context = ExpectedContext(fragment = sql1, start = 0, stop = 130)
      )

      // row format doesn't work with provider hive
      val sql2 =
        """CREATE TABLE targetHiveTable LIKE sourceHiveTable USING hive
          |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
          |WITH SERDEPROPERTIES ('test' = 'test')""".stripMargin
      checkError(
        exception = intercept[ParseException] {
          sql(sql2)
        },
        condition = "INVALID_STATEMENT_OR_CLAUSE",
        parameters = Map(
          "operation" -> ("CREATE TABLE LIKE ... USING ... ROW FORMAT SERDE " +
            "ORG.APACHE.HADOOP.HIVE.SERDE2.LAZY.LAZYSIMPLESERDE")),
        context = ExpectedContext(fragment = sql2, start = 0, stop = 168)
      )

      // row format doesn't work without 'STORED AS'
      val sql3 =
        """CREATE TABLE targetDsTable LIKE sourceDsTable
          |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
          |WITH SERDEPROPERTIES ('test' = 'test')""".stripMargin
      checkError(
        exception = intercept[ParseException] {
          sql(sql3)
        },
        condition = "INVALID_SQL_SYNTAX.ROW_FORMAT_SERDE_WITHOUT_STORED_AS",
        sqlState = "42000",
        parameters = Map.empty,
        context = ExpectedContext(fragment = sql3, start = 0, stop = 153)
      )

      // 'INPUTFORMAT' and 'OUTPUTFORMAT' conflict with 'USING'
      val sql4 =
        """CREATE TABLE targetDsTable LIKE sourceDsTable USING format
          |STORED AS INPUTFORMAT 'inFormat' OUTPUTFORMAT 'outFormat'
          |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'""".stripMargin
      checkError(
        exception = intercept[ParseException] {
          sql(sql4)
        },
        condition = "INVALID_STATEMENT_OR_CLAUSE",
        parameters = Map(
          "operation" -> ("CREATE TABLE LIKE ... USING ... STORED AS " +
            "INPUTFORMAT INFORMAT OUTPUTFORMAT OUTFORMAT ROW FORMAT " +
            "SERDE ORG.APACHE.HADOOP.HIVE.SERDE2.LAZY.LAZYSIMPLESERDE")),
        context = ExpectedContext(fragment = sql4, start = 0, stop = 185)
      )
    }
  }

  test("SPARK-30785: create table like a partitioned table") {
    val catalog = spark.sessionState.catalog
    withTable("sc_part", "ta_part") {
      sql("CREATE TABLE sc_part (key string, ts int) USING parquet PARTITIONED BY (ts)")
      sql("CREATE TABLE ta_part like sc_part")
      val sourceTable = catalog.getTableMetadata(TableIdentifier("sc_part", Some("default")))
      val targetTable = catalog.getTableMetadata(TableIdentifier("ta_part", Some("default")))
      assert(sourceTable.tracksPartitionsInCatalog)
      assert(targetTable.tracksPartitionsInCatalog)
      assert(targetTable.partitionColumnNames == Seq("ts"))
      sql("ALTER TABLE ta_part ADD PARTITION (ts=10)") // no exception
      checkAnswer(sql("SHOW PARTITIONS ta_part"), Row("ts=10") :: Nil)
    }
  }

  test("SPARK-31904: Fix case sensitive problem of char and varchar partition columns") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1(a STRING, B VARCHAR(10), C CHAR(10)) STORED AS parquet")
      sql("CREATE TABLE t2 USING parquet PARTITIONED BY (b, c) AS SELECT * FROM t1")
      // make sure there is no exception
      assert(sql("SELECT * FROM t2 WHERE b = 'A'").collect().isEmpty)
      assert(sql("SELECT * FROM t2 WHERE c = 'A'").collect().isEmpty)
    }
  }

  test("SPARK-33546: CREATE TABLE LIKE should validate row format & file format") {
    val catalog = spark.sessionState.catalog
    withTable("sourceHiveTable", "sourceDsTable") {
      sql("CREATE TABLE sourceHiveTable(a INT, b INT) STORED AS PARQUET")
      sql("CREATE TABLE sourceDsTable(a INT, b INT) USING PARQUET")

      // ROW FORMAT SERDE ... STORED AS [SEQUENCEFILE | RCFILE | TEXTFILE]
      val allowSerdeFileFormats = Seq("TEXTFILE", "SEQUENCEFILE", "RCFILE")
      Seq("sourceHiveTable", "sourceDsTable").foreach { sourceTable =>
        allowSerdeFileFormats.foreach { format =>
          withTable("targetTable") {
            spark.sql(
              s"""
                 |CREATE TABLE targetTable LIKE $sourceTable
                 |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
                 |STORED AS $format
             """.stripMargin)

            val expectedSerde = HiveSerDe.sourceToSerDe(format)
            val table = catalog.getTableMetadata(TableIdentifier("targetTable", Some("default")))
            assert(table.provider === Some("hive"))
            assert(table.storage.inputFormat === Some(expectedSerde.get.inputFormat.get))
            assert(table.storage.outputFormat === Some(expectedSerde.get.outputFormat.get))
            assert(table.storage.serde ===
              Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"))
          }
        }

        // negative case
        hiveFormats.filterNot(allowSerdeFileFormats.contains(_)).foreach { format =>
          withTable("targetTable") {
            val sql1 =
              s"""CREATE TABLE targetTable LIKE $sourceTable
                 |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
                 |STORED AS $format""".stripMargin
            checkError(
              exception = intercept[ParseException] {
                sql(sql1)
              },
              condition = "_LEGACY_ERROR_TEMP_0035",
              parameters = Map(
                "message" -> (s"ROW FORMAT SERDE is incompatible with format " +
                  s"'${format.toLowerCase(Locale.ROOT)}', which also specifies a serde")),
              context = ExpectedContext(
                fragment = sql1,
                start = 0,
                stop = 110 + sourceTable.length + format.length)
            )
          }
        }
      }

      // ROW FORMAT DELIMITED ... STORED AS TEXTFILE
      Seq("sourceHiveTable", "sourceDsTable").foreach { sourceTable =>
        withTable("targetTable") {
          spark.sql(
            s"""
               |CREATE TABLE targetTable LIKE $sourceTable
               |ROW FORMAT DELIMITED
               |STORED AS TEXTFILE
             """.stripMargin)

          val expectedSerde = HiveSerDe.sourceToSerDe("TEXTFILE")
          val table = catalog.getTableMetadata(TableIdentifier("targetTable", Some("default")))
          assert(table.provider === Some("hive"))
          assert(table.storage.inputFormat === Some(expectedSerde.get.inputFormat.get))
          assert(table.storage.outputFormat === Some(expectedSerde.get.outputFormat.get))
          assert(table.storage.serde === Some(expectedSerde.get.serde.get))

          // negative case
          val sql1 =
            s"""CREATE TABLE targetTable LIKE $sourceTable
               |ROW FORMAT DELIMITED
               |STORED AS PARQUET""".stripMargin
          checkError(
            exception = intercept[ParseException] {
              sql(sql1)
            },
            condition = "_LEGACY_ERROR_TEMP_0035",
            parameters = Map(
              "message" -> ("ROW FORMAT DELIMITED is only compatible " +
                "with 'textfile', not 'parquet'")),
            context = ExpectedContext(
              fragment = sql1,
              start = 0,
              stop = 68 + sourceTable.length)
          )
        }
      }

      // ROW FORMAT ... STORED AS INPUTFORMAT ... OUTPUTFORMAT ...
      hiveFormats.foreach { tableType =>
        val expectedSerde = HiveSerDe.sourceToSerDe(tableType)
        Seq("sourceHiveTable", "sourceDsTable").foreach { sourceTable =>
          withTable("targetTable") {
            spark.sql(
              s"""
                 |CREATE TABLE targetTable LIKE $sourceTable
                 |ROW FORMAT SERDE '${expectedSerde.get.serde.get}'
                 |STORED AS INPUTFORMAT '${expectedSerde.get.inputFormat.get}'
                 |OUTPUTFORMAT '${expectedSerde.get.outputFormat.get}'
               """.stripMargin)

            val table = catalog.getTableMetadata(TableIdentifier("targetTable", Some("default")))
            assert(table.provider === Some("hive"))
            assert(table.storage.inputFormat === Some(expectedSerde.get.inputFormat.get))
            assert(table.storage.outputFormat === Some(expectedSerde.get.outputFormat.get))
            assert(table.storage.serde === Some(expectedSerde.get.serde.get))
          }
        }
      }
    }
  }

  test("SPARK-33844, 37969: Insert overwrite directory should check schema too") {
    withSQLConf(HiveUtils.CONVERT_METASTORE_INSERT_DIR.key -> "false") {
      withView("v") {
        spark.range(1).createTempView("v")
        withTempPath { path =>
          Seq("PARQUET", "ORC").foreach { format =>
            checkError(
              exception = intercept[SparkException] {
                spark.sql(s"INSERT OVERWRITE LOCAL DIRECTORY '${path.getCanonicalPath}' " +
                  s"STORED AS $format SELECT ID, if(1=1, 1, 0), abs(id), '^-' FROM v")
              }.getCause.asInstanceOf[AnalysisException],
              condition = "INVALID_COLUMN_NAME_AS_PATH",
              parameters = Map(
                "datasource" -> "HiveFileFormat",
                "columnName" -> "`(IF((1 = 1), 1, 0))`"
              )
            )
          }
        }
      }
    }
  }

  test("SPARK-36201: Add check for inner field of parquet/orc schema") {
    withSQLConf(HiveUtils.CONVERT_METASTORE_INSERT_DIR.key -> "false") {
      withView("v") {
        spark.range(1).createTempView("v")
        withTempPath { path =>
          checkError(
            exception = intercept[SparkException] {
              spark.sql(
                s"""
                   |INSERT OVERWRITE LOCAL DIRECTORY '${path.getCanonicalPath}'
                   |STORED AS PARQUET
                   |SELECT
                   |NAMED_STRUCT('ID', ID, 'IF(ID=1,ID,0)', IF(ID=1,ID,0), 'B', ABS(ID)) AS col1
                   |FROM v
               """.stripMargin)
            }.getCause.asInstanceOf[AnalysisException],
            condition = "INVALID_COLUMN_NAME_AS_PATH",
            parameters = Map("datasource" -> "HiveFileFormat", "columnName" -> "`IF(ID=1,ID,0)`")
          )
        }
      }
    }
  }

  test("SPARK-34261: Avoid side effect if create exists temporary function") {
    withUserDefinedFunction("f1" -> true) {
      sql("CREATE TEMPORARY FUNCTION f1 AS 'org.apache.hadoop.hive.ql.udf.UDFUUID'")

      // A copy unique to this test cannot be registered by an earlier test.
      val udtfJar = File.createTempFile("SPARK-34261-", ".jar", Utils.createTempDir())
      Files.copy(TestUDTFJar.jar.toPath, udtfJar.toPath, StandardCopyOption.REPLACE_EXISTING)
      val jarName = udtfJar.getName
      val jar = udtfJar.toURI.toString
      assert(!spark.sparkContext.listJars().exists(_.contains(jarName)))
      val e = intercept[AnalysisException] {
        sql("CREATE TEMPORARY FUNCTION f1 AS " +
          s"'org.apache.hadoop.hive.ql.udf.UDFUUID' USING JAR '$jar'")
      }
      checkError(e,
        condition = "ROUTINE_ALREADY_EXISTS",
        parameters = Map("routineName" -> "`f1`",
          "newRoutineType" -> "routine",
          "existingRoutineType" -> "routine"))
      assert(!spark.sparkContext.listJars().exists(_.contains(jarName)))

      sql("CREATE OR REPLACE TEMPORARY FUNCTION f1 AS " +
        s"'org.apache.hadoop.hive.ql.udf.UDFUUID' USING JAR '$jar'")
      assert(spark.sparkContext.listJars().exists(_.contains(jarName)))
    }
  }

  test("SPARK-36949: Disallow tables with ANSI intervals when the provider is Hive") {
    val tbl = "tbl_with_ansi_intervals"
    withTable(tbl) {
      Seq(
        s"""
           |CREATE TABLE $tbl
           |STORED AS ORC
           |AS SELECT
           |  INTERVAL '1-1' YEAR TO MONTH AS YM,
           |  INTERVAL '1 02:03:04.123456' DAY TO SECOND AS DT
           |""".stripMargin,
        s"CREATE TABLE $tbl (dt INTERVAL HOUR TO MINUTE) USING HIVE"
      ).foreach { sqlCmd =>
        checkError(
          exception = intercept[SparkUnsupportedOperationException] {
            sql(sqlCmd)
          },
          condition = "UNSUPPORTED_FEATURE.HIVE_WITH_ANSI_INTERVALS",
          parameters = Map("tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$tbl`")
        )
      }
    }
  }

  test("SPARK-60545: Disallow TIMESTAMP_NTZ columns when the provider is Hive") {
    val tbl = "tbl_with_timestamp_ntz"
    def checkUnsupported(columnType: String)(createTable: => Unit): Unit = {
      checkError(
        exception = intercept[AnalysisException](createTable),
        condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
        parameters = Map(
          "columnName" -> "`c`",
          "columnType" -> s""""$columnType"""",
          "format" -> "Hive"))
      assert(!spark.catalog.tableExists(tbl))
    }
    withTable(tbl, "src") {
      withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_NTZ") {
        checkUnsupported("TIMESTAMP_NTZ") {
          sql(s"CREATE TABLE $tbl (c TIMESTAMP) STORED AS PARQUET")
        }
        checkUnsupported("TIMESTAMP_NTZ") {
          sql(s"CREATE TABLE $tbl STORED AS ORC AS SELECT TIMESTAMP'2026-01-01 00:00:00' AS c")
        }
      }
      Seq(
        "TIMESTAMP_NTZ",
        "STRUCT<a: TIMESTAMP_NTZ>",
        "ARRAY<TIMESTAMP_NTZ>",
        "MAP<STRING, TIMESTAMP_NTZ>").foreach { dataType =>
        checkUnsupported(dataType) {
          sql(s"CREATE TABLE $tbl (c $dataType) STORED AS TEXTFILE")
        }
        checkUnsupported(dataType) {
          sql(s"CREATE TABLE $tbl (pt INT, c $dataType) USING HIVE PARTITIONED BY (pt)")
        }
        checkUnsupported(dataType) {
          sql(s"CREATE TABLE $tbl STORED AS PARQUET AS SELECT CAST(NULL AS $dataType) AS c")
        }
        checkUnsupported(dataType) {
          sql(s"SELECT CAST(NULL AS $dataType) AS c").write.format("hive").saveAsTable(tbl)
        }
        sql(s"CREATE TABLE src (c $dataType) USING PARQUET")
        checkUnsupported(dataType) {
          sql(s"CREATE TABLE $tbl LIKE src STORED AS ORC")
        }
        sql("DROP TABLE src")
      }
    }
  }

  test("SPARK-60545: CREATE TABLE IF NOT EXISTS with TIMESTAMP_NTZ columns is a no-op for " +
      "an existing Hive serde table") {
    val tbl = "tbl_with_timestamp_ntz"
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl (c TIMESTAMP) STORED AS PARQUET")
      sql(s"INSERT INTO $tbl VALUES (TIMESTAMP'2026-01-01 00:00:00')")
      withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_NTZ") {
        sql(s"CREATE TABLE IF NOT EXISTS $tbl (c TIMESTAMP) STORED AS PARQUET")
        sql(s"CREATE TABLE IF NOT EXISTS $tbl STORED AS PARQUET " +
          "AS SELECT TIMESTAMP'2026-01-01 00:00:00' AS c")
      }
      sql(s"CREATE TABLE IF NOT EXISTS $tbl (c TIMESTAMP_NTZ) STORED AS PARQUET")
      assert(spark.table(tbl).schema === new StructType().add("c", TimestampType))
      assert(spark.table(tbl).count() === 1)
    }
  }

  test("SPARK-60545: saveAsTable with mode Overwrite keeps the existing table when the new " +
      "Hive serde table has a TIMESTAMP_NTZ column") {
    val tbl = "tbl_with_timestamp_ntz"
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl (c INT) STORED AS PARQUET")
      sql(s"INSERT INTO $tbl VALUES (1)")
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT TIMESTAMP_NTZ'2026-01-01 00:00:00' AS c")
            .write.format("hive").mode(SaveMode.Overwrite).saveAsTable(tbl)
        },
        condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
        parameters = Map(
          "columnName" -> "`c`",
          "columnType" -> "\"TIMESTAMP_NTZ\"",
          "format" -> "Hive"))
      checkAnswer(spark.table(tbl), Row(1))
    }
  }

  test("SPARK-37046: Alter view should preserve column case with view definition change") {
    withView("v") {
      // Changing view definition should preserve column case
      spark.sql("CREATE VIEW v AS SELECT 1 AS A, 1 AS B")
      val df = spark.table("v")
      assert(df.schema.names.toSeq == Seq("A", "B"))

      spark.sql("ALTER VIEW v AS SELECT 1 AS C, 1 AS D")
      val df1 = spark.table("v")
      assert(df1.schema.names.toSeq == Seq("C", "D"))
    }
  }

  test("SPARK-37046: Alter view should preserve column case with view name change") {
    withView("v") {
      // Renaming view should preserve column case
      spark.sql("CREATE VIEW v AS SELECT 1 AS A, 1 AS B")
      val df = spark.table("v")
      assert(df.schema.names.toSeq == Seq("A", "B"))

      sql("ALTER VIEW v RENAME TO vRenamed")
      val df1 = spark.table("vRenamed")
      assert(df1.schema.names.toSeq == Seq("A", "B"))
    }
  }

  test("SPARK-37046: Alter view should preserve column case with tbl properties change") {
    withView("v") {
      // Setting table properties should preserve column case
      spark.sql("CREATE VIEW v AS SELECT 1 AS A, 1 AS B")
      val df = spark.table("v")
      assert(df.schema.names.toSeq == Seq("A", "B"))

      sql("ALTER VIEW v SET TBLPROPERTIES('testkey' = 'testval')")
      val df1 = spark.table("v")
      assert(df1.schema.names.toSeq == Seq("A", "B"))
    }
  }

  test("SPARK-38216: Fail early if all the columns are partitioned columns") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("CREATE TABLE tab (c1 int) PARTITIONED BY (c1) STORED AS PARQUET")
      },
      condition = "ALL_PARTITION_COLUMNS_NOT_ALLOWED",
      parameters = Map.empty
    )
  }

  test("SPARK-43359: Delete table not allowed") {
    val tbl = "t1"
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl(c1 INT)")
      val e = intercept[AnalysisException] {
        sql(s"DELETE FROM $tbl WHERE c1 = 1")
      }
      checkError(e,
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        parameters = Map(
          "tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`$tbl`",
          "operation" -> "DELETE")
      )
    }
  }

  test("SPARK-47101: comma is allowed in column name") {
    // Single-pass does not yet apply Hive Parquet metastore conversion; pin to the fixed-point
    // analyzer.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      val tbl = "t1"
      withTable(tbl) {
        sql("CREATE TABLE t1 STORED AS parquet SELECT id as `a,b` FROM range(1)")
        checkAnswer(sql("SELECT * FROM t1"), Row(0))
      }
    }
  }

  test("create table - partition column duplicates EMPTY_DATA_SCHEMA") {
    withTable("t") {
      val e = intercept[AnalysisException] {
        sql("CREATE TABLE t (col int, b TIMESTAMP_NTZ) USING PARQUET PARTITIONED BY (col)")
      }
      checkError(
        exception = e,
        condition = "CONFLICTING_PARTITION_COLUMN_NAME_WITH_RESERVED",
        parameters = Map(
          "tableName" -> "spark_catalog.default.t",
          "partitionColumnName" -> "col")
      )
    }
  }

  test("SPARK-62609: UUID is not Hive compatible, including in nested types") {
    // Hive can reject the first CREATE VIEW and trigger a fallback, masking a bad classification.
    Seq(UuidType, ArrayType(UuidType), MapType(UuidType, StringType),
      MapType(StringType, UuidType), new StructType().add("id", UuidType)).foreach { dt =>
      assert(!HiveExternalCatalog.isHiveCompatibleDataType(dt), dt.sql)
    }
    val compatible = MapType(StringType, ArrayType(IntegerType))
    assert(HiveExternalCatalog.isHiveCompatibleDataType(compatible))
  }

  private def checkUnsupportedHiveUuid(columnType: String)(operation: => Unit): Unit = {
    checkError(
      exception = intercept[AnalysisException](operation),
      condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
      sqlState = "0A000",
      parameters = Map(
        "columnName" -> "`u`",
        "columnType" -> s""""$columnType"""",
        "format" -> "Hive"))
  }

  gridTest("SPARK-62609: Hive SerDe tables reject UUID data columns")(
      Seq("UUID", "ARRAY<UUID>", "STRUCT<ids: MAP<STRING, UUID>>")) { columnType =>
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("t_uuid") {
        Seq(
          s"CREATE TABLE t_uuid (u $columnType) STORED AS TEXTFILE",
          s"CREATE TABLE t_uuid (u $columnType) PARTITIONED BY (p INT) STORED AS TEXTFILE",
          s"CREATE TABLE t_uuid STORED AS TEXTFILE AS SELECT CAST(NULL AS $columnType) AS u"
        ).foreach { statement =>
          checkUnsupportedHiveUuid(columnType) { sql(statement) }
          assert(!spark.catalog.tableExists("t_uuid"))
        }
      }
    }
  }

  test("SPARK-62609: adding or overwriting with UUID leaves a Hive SerDe table intact") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("t_uuid") {
        sql("CREATE TABLE t_uuid (i INT) STORED AS TEXTFILE")
        sql("INSERT INTO t_uuid VALUES (7)")
        checkUnsupportedHiveUuid("ARRAY<UUID>") {
          sql("ALTER TABLE t_uuid ADD COLUMNS (u ARRAY<UUID>)")
        }
        assert(spark.table("t_uuid").schema === new StructType().add("i", IntegerType))
        checkUnsupportedHiveUuid("UUID") {
          sql("SELECT CAST(NULL AS UUID) AS u")
            .write.format("hive").mode(SaveMode.Overwrite).saveAsTable("t_uuid")
        }
        checkAnswer(spark.table("t_uuid"), Row(7))
      }
    }
  }

  test("SPARK-62609: Hive SerDe validation checks the storage type of a UDT for UUIDs") {
    def verify(storage: DataType): Unit = {
      val udt = new PythonUserDefinedType(storage, "example.Id", "x")
      HiveExternalCatalog.verifyHiveSerdeDataColumnTypes(CatalogTable(
        identifier = TableIdentifier("t_uuid"),
        tableType = CatalogTableType.MANAGED,
        storage = CatalogStorageFormat.empty,
        schema = new StructType().add("u", udt)))
    }
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      verify(ArrayType(StringType))
      checkError(
        exception = intercept[AnalysisException](verify(ArrayType(UuidType))),
        condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
        sqlState = "0A000",
        parameters = Map(
          "columnName" -> "`u`",
          "columnType" -> "UDT(\"ARRAY<UUID>\")",
          "format" -> "Hive"))
    }
  }

  test("SPARK-62609: Hive views preserve UUID metadata with the preview disabled") {
    val catalog = spark.sharedState.externalCatalog.unwrapped.asInstanceOf[HiveExternalCatalog]
    def rawSchema: StructType = catalog.getRawTable("default", "v_uuid").schema
    withView("v_uuid") {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        sql("CREATE VIEW v_uuid AS SELECT CAST(NULL AS UUID) AS u")
        assert(rawSchema == HiveExternalCatalog.EMPTY_DATA_SCHEMA)
        sql("ALTER VIEW v_uuid AS SELECT CAST(NULL AS UUID) AS u, 1 AS i")
        assert(rawSchema == HiveExternalCatalog.EMPTY_DATA_SCHEMA)
      }
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        val columns = sql("DESCRIBE TABLE v_uuid").collect()
          .map(r => r.getString(0) -> r.getString(1)).toMap
        assert(columns("u") == "uuid")
        assert(columns("i") == "int")
        sql("DROP VIEW v_uuid")
        assert(!spark.sessionState.catalog.tableExists(TableIdentifier("v_uuid")))
      }
    }
  }

  test("SPARK-62155: OBJECT is not Hive compatible, including in nested types") {
    val obj = SqlObjectType(Array(StructField("a", IntegerType)))
    Seq(obj, ArrayType(obj), MapType(obj, StringType),
      MapType(StringType, obj), new StructType().add("o", obj)).foreach { dt =>
      assert(!HiveExternalCatalog.isHiveCompatibleDataType(dt), dt.sql)
    }
    val compatible = MapType(StringType, ArrayType(IntegerType))
    assert(HiveExternalCatalog.isHiveCompatibleDataType(compatible))
  }

  test("SPARK-62155: Hive views preserve nested OBJECT metadata with the flag disabled") {
    val catalog = spark.sharedState.externalCatalog.unwrapped.asInstanceOf[HiveExternalCatalog]
    def rawSchema: StructType = catalog.getRawTable("default", "v_object").schema
    withView("v_object") {
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
        sql(
          """CREATE VIEW v_object AS
            |SELECT CAST(NULL AS STRUCT<o: OBJECT<a: INT>>) AS s,
            |       CAST(NULL AS ARRAY<OBJECT<a: INT>>) AS a""".stripMargin)
        assert(rawSchema == HiveExternalCatalog.EMPTY_DATA_SCHEMA)
        sql(
          """ALTER VIEW v_object AS
            |SELECT CAST(NULL AS STRUCT<o: OBJECT<a: INT>>) AS s,
            |       CAST(NULL AS ARRAY<OBJECT<a: INT>>) AS a,
            |       1 AS i""".stripMargin)
        assert(rawSchema == HiveExternalCatalog.EMPTY_DATA_SCHEMA)
      }
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
        val columns = sql("DESCRIBE TABLE v_object").collect()
          .map(r => r.getString(0) -> r.getString(1)).toMap
        assert(columns("s") == "struct<o:object<a:int>>")
        assert(columns("a") == "array<object<a:int>>")
        assert(columns("i") == "int")
        sql("DROP VIEW v_object")
        assert(!spark.sessionState.catalog.tableExists(TableIdentifier("v_object")))
      }
    }
  }

  test("SPARK-62156: Hive views with case-sensitive OBJECT attributes stay accessible") {
    withView("v_object_case") {
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "true") {
        sql(
          """CREATE VIEW v_object_case AS
            |SELECT CAST(NULL AS STRUCT<o: OBJECT<a: INT, A: INT>>) AS s""".stripMargin)
      }
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "false") {
        val columns = sql("DESCRIBE TABLE v_object_case").collect()
          .map(r => r.getString(0) -> r.getString(1)).toMap
        assert(columns("s") == "struct<o:object<a:int,A:int>>")
        // The view body is analyzed with the case sensitivity captured when it was created.
        checkAnswer(sql("SELECT s IS NULL FROM v_object_case"), Row(true))
        sql("DROP VIEW v_object_case")
        assert(!spark.sessionState.catalog.tableExists(TableIdentifier("v_object_case")))
      }
    }
  }

  test("SPARK-62156: Hive views with case-sensitive OBJECT and CHAR attributes stay accessible") {
    val query = "SELECT CAST(NULL AS OBJECT<a: CHAR(3), A: INT>) AS o"
    Seq("true", "false").foreach { preserve =>
      withView("v_object_char") {
        withSQLConf(
            SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
            SQLConf.CASE_SENSITIVE.key -> "true",
            SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> preserve) {
          sql(s"CREATE VIEW v_object_char AS $query")
        }
        withSQLConf(
            SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
            SQLConf.CASE_SENSITIVE.key -> "false") {
          checkAnswer(sql("SELECT o IS NULL FROM v_object_char"), Row(true))
          withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
            val columns = sql("DESCRIBE TABLE v_object_char").collect()
              .map(r => r.getString(0) -> r.getString(1)).toMap
            // As for a STRUCT, a cast to CHAR is one to STRING if the type is not preserved.
            val charType = if (preserve.toBoolean) "char(3)" else "string"
            assert(columns("o") == s"object<a:$charType,A:int>")
          }
          sql("DROP VIEW v_object_char")
          assert(!spark.sessionState.catalog.tableExists(TableIdentifier("v_object_char")))
          // A new view is still checked.
          val e = intercept[AnalysisException](sql(s"CREATE VIEW v_object_char AS $query"))
          assert(e.getCondition == "OBJECT_DUPLICATE_ATTRIBUTE")
        }
      }
    }
  }

  test("SPARK-63483: Hive views with CHAR and VARCHAR attributes in each schema mode") {
    Seq("", "WITH SCHEMA BINDING", "WITH SCHEMA COMPENSATION", "WITH SCHEMA TYPE EVOLUTION",
        "WITH SCHEMA EVOLUTION").foreach { mode =>
      Seq("true", "false").foreach { preserve =>
        withClue(s"mode: $mode, preserve: $preserve") {
          withView("v_object_char") {
            // The reads don't use CHAR and VARCHAR as first-class types.
            withSQLConf(
                SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
                SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
                SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
              withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> preserve) {
                sql(s"CREATE VIEW v_object_char $mode AS SELECT " +
                  "CAST(object('c', 'a', 'v', 'b') AS OBJECT<c: CHAR(3), v: VARCHAR(3)>) AS o, " +
                  "CAST(named_struct('c', 'a', 'v', 'b') " +
                  "AS STRUCT<c: CHAR(3), v: VARCHAR(3)>) AS s")
              }
              // An OBJECT has the same values as a STRUCT.
              Seq("o", "s").foreach { col =>
                val query = s"SELECT $col.c, $col.v FROM v_object_char"
                if (preserve.toBoolean && mode.endsWith("EVOLUTION")) {
                  // The types of the query are used, and they are not supported in a result.
                  val e = intercept[AnalysisException](sql(query).collect())
                  assert(e.getCondition === "UNSUPPORTED_DATA_TYPE_FOR_ENCODER")
                } else {
                  checkAnswer(sql(query), Row(if (preserve.toBoolean) "a  " else "a", "b"))
                }
              }
            }
          }
        }
      }
    }
  }

  // The Hive catalog returns only the text of a default. The in-memory catalog also keeps the
  // parsed expression, so it would not parse the text again.
  test("SPARK-62156: column defaults with case-sensitive OBJECT attributes stay usable") {
    def create(table: String): String =
      s"CREATE TABLE $table (id INT, b BOOLEAN DEFAULT " +
        "(CAST(NULL AS OBJECT<a: INT, A: INT>) IS NULL)) USING parquet"
    withTable("t_object_default", "t_object_default2") {
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "true") {
        sql(create("t_object_default"))
      }
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "false") {
        sql("INSERT INTO t_object_default (id) VALUES (1)")
        sql("INSERT INTO t_object_default VALUES (2, DEFAULT)")
        checkAnswer(sql("SELECT * FROM t_object_default"), Seq(Row(1, true), Row(2, true)))
        // The default of a new table is still checked.
        val e = intercept[AnalysisException](sql(create("t_object_default2")))
        assert(e.getCondition == "OBJECT_DUPLICATE_ATTRIBUTE")
      }
    }
  }

  test("SPARK-62609: UUID partitions work in file tables but Hive serde tables reject them") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("t_uuid", "hive_uuid") {
        val id = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
        sql("CREATE TABLE t_uuid (i INT, p UUID) USING parquet PARTITIONED BY (p)")
        sql(s"INSERT INTO t_uuid VALUES (1, UUID '$id')")
        checkAnswer(sql("SELECT * FROM t_uuid"), Row(1, id))

        // Spark can restore the partition type from its own metadata. Hive cannot.
        Seq(
          "CREATE TABLE hive_uuid (i INT) PARTITIONED BY (p UUID) STORED AS PARQUET",
          "CREATE TABLE hive_uuid (i INT, p UUID) USING HIVE PARTITIONED BY (p)",
          "CREATE TABLE hive_uuid PARTITIONED BY (p) STORED AS PARQUET " +
            "AS SELECT i, p FROM t_uuid").foreach { statement =>
          checkError(
            exception = intercept[AnalysisException](sql(statement)),
            condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
            parameters = Map("columnName" -> "`p`", "columnType" -> "\"UUID\"", "format" -> "Hive"))
          assert(!spark.catalog.tableExists("hive_uuid"))
        }
      }
    }
  }

  test("SPARK-60493: Disallow Hive incompatible partition column types in Hive serde tables") {
    val tbl = "tbl_with_incompatible_partition"
    def checkUnsupported(columnType: String)(createTable: => Unit): Unit = {
      checkError(
        exception = intercept[AnalysisException](createTable),
        condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
        parameters = Map(
          "columnName" -> "`pt`",
          "columnType" -> s""""$columnType"""",
          "format" -> "Hive"))
      assert(!spark.catalog.tableExists(tbl))
    }
    withTable(tbl, "src") {
      Seq(
        "TIMESTAMP_NTZ",
        "INTERVAL YEAR",
        "INTERVAL DAY TO SECOND",
        "TIMESTAMP_NTZ(9)",
        "TIMESTAMP_LTZ(9)",
        "TIME(6)").foreach { dataType =>
        checkUnsupported(dataType) {
          sql(s"CREATE TABLE $tbl (i INT) PARTITIONED BY (pt $dataType) STORED AS PARQUET")
        }
        checkUnsupported(dataType) {
          sql(s"CREATE TABLE $tbl (i INT, pt $dataType) USING HIVE PARTITIONED BY (pt)")
        }
        checkUnsupported(dataType) {
          sql(s"CREATE TABLE $tbl PARTITIONED BY (pt) STORED AS TEXTFILE " +
            s"AS SELECT 1 AS i, CAST(NULL AS $dataType) AS pt")
        }
        checkUnsupported(dataType) {
          sql(s"SELECT 1 AS i, CAST(NULL AS $dataType) AS pt")
            .write.format("hive").partitionBy("pt").saveAsTable(tbl)
        }
        sql(s"CREATE TABLE src (i INT, pt $dataType) USING PARQUET PARTITIONED BY (pt)")
        checkUnsupported(dataType) {
          sql(s"CREATE TABLE $tbl LIKE src STORED AS ORC")
        }
        sql("DROP TABLE src")
      }
      withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_NTZ") {
        checkUnsupported("TIMESTAMP_NTZ") {
          sql(s"CREATE TABLE $tbl (i INT) PARTITIONED BY (pt TIMESTAMP) STORED AS AVRO")
        }
      }
    }
  }

  test("SPARK-60493: saveAsTable with mode Overwrite keeps the existing table when the new " +
      "Hive serde table has a Hive incompatible partition column type") {
    val tbl = "tbl_with_incompatible_partition"
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl (i INT, pt INT) USING HIVE PARTITIONED BY (pt)")
      sql(s"INSERT INTO $tbl PARTITION (pt = 2) VALUES (1)")
      Seq("TIMESTAMP_NTZ", "INTERVAL YEAR", "TIMESTAMP_NTZ(9)", "TIME(6)").foreach { dataType =>
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"SELECT 1 AS i, CAST(NULL AS $dataType) AS pt")
              .write.format("hive").mode(SaveMode.Overwrite).partitionBy("pt").saveAsTable(tbl)
          },
          condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
          parameters = Map(
            "columnName" -> "`pt`",
            "columnType" -> s""""$dataType"""",
            "format" -> "Hive"))
        checkAnswer(spark.table(tbl), Row(1, 2))
      }
    }
  }

  test("SPARK-52272: V2SessionCatalog does not alter schema on Hive Catalog") {
    val spyCatalog = spy(spark.sessionState.catalog.externalCatalog)
    val v1SessionCatalog = new SessionCatalog(spyCatalog)
    val v2SessionCatalog = new V2SessionCatalog(v1SessionCatalog)
    withTable("t1") {
      val identifier = Identifier.of(Array("default"), "t1")
      val outputSchema = new StructType().add("a", IntegerType, true, "comment1")
      v2SessionCatalog.createTable(
        identifier,
        new TableInfo.Builder()
          .withProperties(Map.empty.asJava)
          .withColumns(CatalogV2Util.structTypeToV2Columns(outputSchema))
          .withPartitions(Array.empty)
          .build()
      )
      v2SessionCatalog.alterTable(identifier, TableChange.setProperty("foo", "bar"))
      val loaded = v2SessionCatalog.loadTable(identifier)
      assert(loaded.properties().get("foo") == "bar")

      verify(spyCatalog, times(1)).alterTable(any[CatalogTable])
      verify(spyCatalog, times(0)).alterTableSchema(
        any[String], any[String], any[StructType])

      v2SessionCatalog.alterTable(identifier,
        TableChange.updateColumnComment(Array("a"), "comment2"))
      val loaded2 = v2SessionCatalog.loadTable(identifier)
      assert(loaded2.columns().length == 1)
      assert(loaded2.columns.head.comment() == "comment2")

      verify(spyCatalog, times(1)).alterTable(any[CatalogTable])
      verify(spyCatalog, times(1)).alterTableSchema(
        any[String], any[String], any[StructType])
    }
  }

  test("SPARK-57835: read persisted nanos-typed tables when the preview flag is off") {
    withTable("nanos_ddl_tbl") {
      // Create the table with the preview flag on (the test default via Utils.isTesting).
      sql(
        """CREATE TABLE nanos_ddl_tbl (id INT, ntz TIMESTAMP_NTZ(9), ltz TIMESTAMP_LTZ(7))
          |USING parquet""".stripMargin)

      withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
        // Read-through policy (SPARK-57835): metadata reads succeed and render the nanos columns
        // with their precision, even though the preview flag is off. Before this change these
        // commands failed at getTable time with FEATURE_NOT_ENABLED.
        val describeRows = sql("DESCRIBE TABLE nanos_ddl_tbl").collect()
          .map(r => r.getString(0) -> r.getString(1)).toMap
        assert(describeRows("ntz") === "timestamp_ntz(9)")
        assert(describeRows("ltz") === "timestamp_ltz(7)")

        val showCreate = sql("SHOW CREATE TABLE nanos_ddl_tbl").head().getString(0)
        assert(showCreate.contains("TIMESTAMP_NTZ(9)"))
        assert(showCreate.contains("TIMESTAMP_LTZ(7)"))

        // But actually reading the data still fails with an actionable, feature-flag error.
        checkError(
          exception = intercept[SparkException] {
            sql("SELECT * FROM nanos_ddl_tbl").collect()
          },
          condition = "FEATURE_NOT_ENABLED",
          parameters = Map(
            "featureName" -> "Nanosecond-precision timestamp types",
            "configKey" -> "spark.sql.timestampNanosTypes.enabled",
            "configValue" -> "true"))

        // The table remains droppable with the flag off (a key reason for read-through: a table
        // written with the flag on must never become un-manageable once it is off).
        sql("DROP TABLE nanos_ddl_tbl")
        assert(!spark.sessionState.catalog.tableExists(TableIdentifier("nanos_ddl_tbl")))
      }
    }
  }

  test("SPARK-57835: read a persisted view over a nanos column when the preview flag is off") {
    withTable("nanos_view_base") {
      withView("nanos_view") {
        sql("CREATE TABLE nanos_view_base (id INT, ntz TIMESTAMP_NTZ(9)) USING parquet")
        // The view persists its analyzed output schema (which includes the nanos column) into
        // table properties; this is created with the flag on.
        sql("CREATE VIEW nanos_view AS SELECT id, ntz FROM nanos_view_base")

        withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
          // Restoring the view schema from properties (DataType.fromJson) succeeds, so DESCRIBE
          // renders the nanos column.
          val describeRows = sql("DESCRIBE TABLE nanos_view").collect()
            .map(r => r.getString(0) -> r.getString(1)).toMap
          assert(describeRows("ntz") === "timestamp_ntz(9)")

          // The view can still be dropped with the flag off.
          sql("DROP VIEW nanos_view")
          assert(!spark.sessionState.catalog.tableExists(TableIdentifier("nanos_view")))
        }
      }
    }
  }

  test("SPARK-56822: DESCRIBE TABLE and SHOW CREATE TABLE render nanos columns with the flag on") {
    withTable("nanos_basic_render", "nanos_basic_render_rt") {
      // The preview flag is on by default in tests (via Utils.isTesting), so this exercises the
      // normal happy path: create a table with nanos columns and introspect it with the flag on.
      // SPARK-57835 covers the flag-off read-through path; this covers the basic flag-on case.
      sql(
        """CREATE TABLE nanos_basic_render (id INT, ntz TIMESTAMP_NTZ(9), ltz TIMESTAMP_LTZ(7))
          |USING parquet""".stripMargin)

      // DESCRIBE TABLE renders each column's type name (lowercase, with precision).
      val describeRows = sql("DESCRIBE TABLE nanos_basic_render").collect()
        .map(r => r.getString(0) -> r.getString(1)).toMap
      assert(describeRows("ntz") === "timestamp_ntz(9)")
      assert(describeRows("ltz") === "timestamp_ltz(7)")

      // SHOW CREATE TABLE renders the parseable, uppercased DDL type for each column.
      val showCreate = sql("SHOW CREATE TABLE nanos_basic_render").head().getString(0)
      assert(showCreate.contains("TIMESTAMP_NTZ(9)"))
      assert(showCreate.contains("TIMESTAMP_LTZ(7)"))

      // Round-trip: the emitted DDL re-parses and re-creates an identical nanos schema.
      sql(showCreate.replace("nanos_basic_render", "nanos_basic_render_rt"))
      val rtSchema = spark.table("nanos_basic_render_rt").schema
      assert(rtSchema("ntz").dataType === TimestampNTZNanosType(9))
      assert(rtSchema("ltz").dataType === TimestampLTZNanosType(7))
    }
  }
}
