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

package org.apache.spark.sql.execution.command.v1

import java.util.Locale

import org.json4s._
import org.json4s.jackson.JsonMethods.parse

import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.execution.command
import org.apache.spark.sql.execution.command.{DescribeTableJson, Field, SqlPathEntry, TableColumn, Type}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StringType, StructType}

/**
 * This base suite contains unified tests for the `DESCRIBE TABLE` command that checks V1
 * table catalogs. The tests that cannot run for all V1 catalogs are located in more
 * specific test suites:
 *
 *   - V1 In-Memory catalog: `org.apache.spark.sql.execution.command.v1.DescribeTableSuite`
 *   - V1 Hive External catalog:
 *     `org.apache.spark.sql.hive.execution.command.DescribeTableSuite`
 */
trait DescribeTableSuiteBase extends command.DescribeTableSuiteBase
  with command.TestsV1AndV2Commands {
  implicit val formats: org.json4s.DefaultFormats.type = org.json4s.DefaultFormats

  def getProvider(): String = defaultUsing.stripPrefix("USING").trim.toLowerCase(Locale.ROOT)

  val iso8601Regex = raw"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$$".r

  test("Describing of a non-existent partition") {
    withNamespaceAndTable("ns", "table") { tbl =>
      spark.sql(s"CREATE TABLE $tbl (id bigint, data string) $defaultUsing " +
        "PARTITIONED BY (id)")
      val e = intercept[AnalysisException] {
        sql(s"DESCRIBE TABLE $tbl PARTITION (id = 1)")
      }
      checkError(e,
        condition = "PARTITIONS_NOT_FOUND",
        parameters = Map("partitionList" -> "PARTITION (`id` = 1)",
          "tableName" -> "`ns`.`table`"))
    }
  }

  test("describe a non-existent column") {
    withNamespaceAndTable("ns", "tbl") { tbl =>
      sql(s"""
        |CREATE TABLE $tbl
        |(key int COMMENT 'column_comment', col struct<x:int, y:string>)
        |$defaultUsing""".stripMargin)
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"DESC $tbl key1").collect()
        },
        condition = "COLUMN_NOT_FOUND",
        parameters = Map(
          "colName" -> "`key1`",
          "caseSensitiveConfig" -> "\"spark.sql.caseSensitive\""
        )
      )
    }
  }

  test("describe a nested column of a view") {
    withTempView("temp_view") {
      withView("perm_view") {
        sql("CREATE TEMPORARY VIEW temp_view AS SELECT named_struct('x', 1, 'y.z', 2) AS col")
        sql("CREATE VIEW perm_view AS SELECT named_struct('x', 1) AS col")
        Seq(
          "temp_view col.x" -> "`col`.`x`",
          "temp_view col.`y.z`" -> "`col`.`y.z`",
          "perm_view col.x" -> "`col`.`x`").foreach { case (viewAndColumn, columnName) =>
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"DESCRIBE TABLE $viewAndColumn")
            },
            condition = "UNSUPPORTED_FEATURE.DESC_TABLE_NESTED_COLUMN",
            sqlState = "0A000",
            parameters = Map("columnName" -> columnName))
        }
      }
    }
  }

  test("describe a non-existent table") {
    val tbl = "undefined"
    val statements = Seq(
      s"DESCRIBE $tbl",
      s"DESCRIBE EXTENDED $tbl",
      s"DESCRIBE FORMATTED $tbl",
      s"DESCRIBE EXTENDED $tbl AS JSON",
      s"DESCRIBE FORMATTED $tbl AS JSON"
    )

    statements.foreach { sqlStatement =>
      val startPos = sqlStatement.indexOf(tbl)
      val error = intercept[AnalysisException] {
        spark.sql(sqlStatement)
      }

      checkError(
        exception = error,
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> s"`$tbl`"),
        context = ExpectedContext(tbl, startPos, startPos + tbl.length - 1)
      )
    }
  }

  test("describe a column in case insensitivity") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      withNamespaceAndTable("ns", "tbl") { tbl =>
        sql(s"CREATE TABLE $tbl (key int COMMENT 'comment1') $defaultUsing")
        QueryTest.checkAnswer(
          sql(s"DESC $tbl KEY"),
          Seq(Row("col_name", "KEY"), Row("data_type", "int"), Row("comment", "comment1")))
      }
    }

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withNamespaceAndTable("ns", "tbl") { tbl =>
        sql(s"CREATE TABLE $tbl (key int COMMENT 'comment1') $defaultUsing")
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"DESC $tbl KEY").collect()
          },
          condition = "COLUMN_NOT_FOUND",
          parameters = Map(
            "colName" -> "`KEY`",
            "caseSensitiveConfig" -> "\"spark.sql.caseSensitive\""
          )
        )
      }
    }
  }

  test("describe extended (formatted) a column") {
    withNamespaceAndTable("ns", "tbl") { tbl =>
      sql(s"""
        |CREATE TABLE $tbl
        |(key INT COMMENT 'column_comment', col STRING)
        |$defaultUsing""".stripMargin)
      sql(s"INSERT INTO $tbl SELECT 1, 'a'")
      sql(s"INSERT INTO $tbl SELECT 2, 'b'")
      sql(s"INSERT INTO $tbl SELECT 3, 'c'")
      sql(s"INSERT INTO $tbl SELECT null, 'd'")

      val descriptionDf = sql(s"DESCRIBE TABLE EXTENDED $tbl key")
      assert(descriptionDf.schema.map(field => (field.name, field.dataType)) === Seq(
        ("info_name", StringType),
        ("info_value", StringType)))
      QueryTest.checkAnswer(
        descriptionDf,
        Seq(
          Row("col_name", "key"),
          Row("data_type", "int"),
          Row("comment", "column_comment"),
          Row("min", "NULL"),
          Row("max", "NULL"),
          Row("num_nulls", "NULL"),
          Row("distinct_count", "NULL"),
          Row("avg_col_len", "NULL"),
          Row("max_col_len", "NULL"),
          Row("histogram", "NULL")))
      sql(s"ANALYZE TABLE $tbl COMPUTE STATISTICS FOR COLUMNS key")

      Seq("EXTENDED", "FORMATTED").foreach { extended =>
        val descriptionDf2 = sql(s"DESCRIBE TABLE $extended $tbl key")
        QueryTest.checkAnswer(
          descriptionDf2,
          Seq(
            Row("col_name", "key"),
            Row("data_type", "int"),
            Row("comment", "column_comment"),
            Row("min", "1"),
            Row("max", "3"),
            Row("num_nulls", "1"),
            Row("distinct_count", "3"),
            Row("avg_col_len", "4"),
            Row("max_col_len", "4"),
            Row("histogram", "NULL")))
      }
    }
  }

  test("describe a column with histogram statistics") {
    withSQLConf(
      SQLConf.HISTOGRAM_ENABLED.key -> "true",
      SQLConf.HISTOGRAM_NUM_BINS.key -> "2") {
      withNamespaceAndTable("ns", "tbl") { tbl =>
        sql(s"""
          |CREATE TABLE $tbl
          |(key INT COMMENT 'column_comment', col STRING)
          |$defaultUsing""".stripMargin)
        sql(s"INSERT INTO $tbl SELECT 1, 'a'")
        sql(s"INSERT INTO $tbl SELECT 2, 'b'")
        sql(s"INSERT INTO $tbl SELECT 3, 'c'")
        sql(s"INSERT INTO $tbl SELECT null, 'd'")
        sql(s"ANALYZE TABLE $tbl COMPUTE STATISTICS FOR COLUMNS key")

        val descriptionDf = sql(s"DESCRIBE TABLE EXTENDED $tbl key")
        QueryTest.checkAnswer(
          descriptionDf,
          Seq(
            Row("col_name", "key"),
            Row("data_type", "int"),
            Row("comment", "column_comment"),
            Row("min", "1"),
            Row("max", "3"),
            Row("num_nulls", "1"),
            Row("distinct_count", "3"),
            Row("avg_col_len", "4"),
            Row("max_col_len", "4"),
            Row("histogram", "height: 1.5, num_of_bins: 2"),
            Row("bin_0", "lower_bound: 1.0, upper_bound: 2.0, distinct_count: 2"),
            Row("bin_1", "lower_bound: 2.0, upper_bound: 3.0, distinct_count: 1")))
      }
    }
  }

  test("describe a column with a default value") {
    withTable("t") {
      sql(s"create table t(a int default 42) $defaultUsing")
      val descriptionDf = sql("describe table extended t a")
      QueryTest.checkAnswer(
        descriptionDf,
        Seq(
          Row("col_name", "a"),
          Row("data_type", "int"),
          Row("comment", "NULL"),
          Row("default", "42"),
          Row("min", "NULL"),
          Row("max", "NULL"),
          Row("num_nulls", "NULL"),
          Row("distinct_count", "NULL"),
          Row("max_col_len", "NULL"),
          Row("avg_col_len", "NULL"),
          Row("histogram", "NULL")))
    }
  }

  test("DESCRIBE AS JSON partitions, clusters, buckets") {
    withNamespaceAndTable("ns", "table") { t =>
      val tableCreationStr =
        s"""
           |CREATE TABLE $t (
           |  employee_id INT,
           |  employee_name STRING,
           |  department STRING,
           |  hire_date DATE
           |) USING parquet
           |OPTIONS ('compression' = 'snappy', 'max_records' = '1000')
           |PARTITIONED BY (department, hire_date)
           |CLUSTERED BY (employee_id) SORTED BY (employee_name ASC) INTO 4 BUCKETS
           |COMMENT 'Employee data table for testing partitions and buckets'
           |TBLPROPERTIES ('version' = '1.0')
           |""".stripMargin
      spark.sql(tableCreationStr)
      val descriptionDf = spark.sql(s"DESCRIBE EXTENDED $t AS JSON")
      val firstRow = descriptionDf.select("json_metadata").head()
      val jsonValue = firstRow.getString(0)
      val parsedOutput = parse(jsonValue).extract[DescribeTableJson]

      val expectedOutput = DescribeTableJson(
        table_name = Some("table"),
        catalog_name = Some(SESSION_CATALOG_NAME),
        namespace = Some(List("ns")),
        schema_name = Some("ns"),
        columns = Some(List(
          TableColumn("employee_id", Type("int"), true),
          TableColumn("employee_name", Type("string", collation = Some("UTF8_BINARY")), true),
          TableColumn("department", Type("string", collation = Some("UTF8_BINARY")), true),
          TableColumn("hire_date", Type("date"), true)
        )),
        last_access = Some("UNKNOWN"),
        created_by = Some(s"Spark $SPARK_VERSION"),
        `type` = Some("MANAGED"),
        collation = Some("UTF8_BINARY"),
        provider = Some("parquet"),
        bucket_columns = Some(List("employee_id")),
        sort_columns = Some(List("employee_name")),
        comment = Some("Employee data table for testing partitions and buckets"),
        table_properties = Some(Map(
          "version" -> "1.0"
        )),
        serde_library = if (getProvider() == "hive") {
          Some("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe")
        } else {
          None
        },
        storage_properties = Some(Map(
          "compression" -> "snappy",
          "max_records" -> "1000"
        )),
        partition_provider = Some("Catalog"),
        partition_columns = Some(List("department", "hire_date")),
        clustering_columns = None // no cluster spec for "CLUSTERED BY"
      )

      assert(parsedOutput.location.isDefined)
      assert(iso8601Regex.matches(parsedOutput.created_time.get))
      assert(expectedOutput == parsedOutput.copy(location = None, created_time = None))
    }
  }

  test("DESCRIBE AS JSON partition spec and statistics") {
    withNamespaceAndTable("ns", "table") { t =>
      val tableCreationStr =
        s"""
           |CREATE TABLE $t (
           |  id INT,
           |  name STRING,
           |  region STRING,
           |  category STRING
           |) USING parquet
           |PARTITIONED BY (region, category)
           |COMMENT 'test partition spec'
           |TBLPROPERTIES ('t' = 'test')
           |""".stripMargin
      spark.sql(tableCreationStr)
      spark.sql(s"ALTER TABLE $t ADD PARTITION (region='USA', category='tech')")
      spark.sql(s"ANALYZE TABLE $t COMPUTE STATISTICS FOR ALL COLUMNS")

      val descriptionDf =
        spark.sql(s"DESCRIBE FORMATTED $t PARTITION (region='USA', category='tech') AS JSON")
      val firstRow = descriptionDf.select("json_metadata").head()
      val jsonValue = firstRow.getString(0)
      val parsedOutput = parse(jsonValue).extract[DescribeTableJson]

      val expectedOutput = DescribeTableJson(
        table_name = Some("table"),
        catalog_name = Some("spark_catalog"),
        namespace = Some(List("ns")),
        schema_name = Some("ns"),
        columns = Some(List(
          TableColumn("id", Type("int"), true),
          TableColumn("name", Type("string", collation = Some("UTF8_BINARY")), true),
          TableColumn("region", Type("string", collation = Some("UTF8_BINARY")), true),
          TableColumn("category", Type("string", collation = Some("UTF8_BINARY")), true)
        )),
        last_access = Some("UNKNOWN"),
        created_by = Some(s"Spark $SPARK_VERSION"),
        `type` = Some("MANAGED"),
        collation = Some("UTF8_BINARY"),
        provider = Some("parquet"),
        bucket_columns = Some(Nil),
        sort_columns = Some(Nil),
        comment = Some("test partition spec"),
        table_properties = Some(Map(
          "t" -> "test"
        )),
        serde_library = if (getProvider() == "hive") {
          Some("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe")
        } else {
          None
        },
        partition_provider = Some("Catalog"),
        partition_columns = Some(List("region", "category")),
        partition_values = Some(Map("region" -> "USA", "category" -> "tech")),
        statistics = Some(Map(
          "size_in_bytes" -> 0,
          "num_rows" -> 0
        ))
      )

      assert(parsedOutput.location.isDefined)
      assert(iso8601Regex.matches(parsedOutput.created_time.get))
      assert(expectedOutput == parsedOutput.copy(
        location = None, created_time = None, storage_properties = None))
    }
  }

  test("DESCRIBE AS JSON cluster spec") {
    withNamespaceAndTable("ns", "table") { t =>
      val tableCreationStr =
        s"""
           |CREATE TABLE $t (
           |  id INT,
           |  name STRING,
           |  region STRING,
           |  category STRING
           |) USING parquet
           |COMMENT 'test cluster spec'
           |CLUSTER BY (id, name)
           |TBLPROPERTIES ('t' = 'test')
           |""".stripMargin
      spark.sql(tableCreationStr)

      val descriptionDf =
        spark.sql(s"DESCRIBE FORMATTED $t AS JSON")
      val firstRow = descriptionDf.select("json_metadata").head()
      val jsonValue = firstRow.getString(0)
      val parsedOutput = parse(jsonValue).extract[DescribeTableJson]

      val expectedOutput = DescribeTableJson(
        table_name = Some("table"),
        catalog_name = Some("spark_catalog"),
        namespace = Some(List("ns")),
        schema_name = Some("ns"),
        columns = Some(List(
          TableColumn("id", Type("int"), true),
          TableColumn("name", Type("string", collation = Some("UTF8_BINARY")), true),
          TableColumn("region", Type("string", collation = Some("UTF8_BINARY")), true),
          TableColumn("category", Type("string", collation = Some("UTF8_BINARY")), true)
        )),
        last_access = Some("UNKNOWN"),
        created_by = Some(s"Spark $SPARK_VERSION"),
        `type` = Some("MANAGED"),
        collation = Some("UTF8_BINARY"),
        provider = Some("parquet"),
        bucket_columns = Some(Nil),
        sort_columns = Some(Nil),
        comment = Some("test cluster spec"),
        table_properties = Some(Map(
          "t" -> "test",
          "clusteringColumns" -> "[[\"id\"],[\"name\"]]"
        )),
        serde_library = if (getProvider() == "hive") {
          Some("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe")
        } else {
          None
        },
        clustering_columns = Some(List("id", "name"))
      )

      assert(parsedOutput.location.isDefined)
      assert(iso8601Regex.matches(parsedOutput.created_time.get))
      assert(expectedOutput == parsedOutput.copy(
        location = None, created_time = None, storage_properties = None))
    }
  }

  test("DESCRIBE AS JSON collation") {
    withNamespaceAndTable("ns", "table") { t =>
      val tableCreationStr =
        s"""
           |CREATE TABLE $t (
           |  c1 STRING COLLATE UNICODE_CI,
           |  c2 STRING COLLATE UNICODE_RTRIM,
           |  c3 STRING COLLATE FR,
           |  c4 STRING,
           |  id INT
           |)
           |USING parquet COMMENT 'table_comment'
           |DEFAULT COLLATION DE
           |""".stripMargin
      spark.sql(tableCreationStr)

      val descriptionDf = spark.sql(s"DESC EXTENDED $t AS JSON")
      val firstRow = descriptionDf.select("json_metadata").head()
      val jsonValue = firstRow.getString(0)
      val parsedOutput = parse(jsonValue).extract[DescribeTableJson]

      val expectedOutput = DescribeTableJson(
        table_name = Some("table"),
        catalog_name = Some("spark_catalog"),
        namespace = Some(List("ns")),
        schema_name = Some("ns"),
        columns = Some(List(
          TableColumn("c1", Type("string", collation = Some("UNICODE_CI"))),
          TableColumn("c2", Type("string", collation = Some("UNICODE_RTRIM"))),
          TableColumn("c3", Type("string", collation = Some("fr"))),
          TableColumn("c4", Type("string", collation = Some("de"))),
          TableColumn("id", Type("int")))),
        last_access = Some("UNKNOWN"),
        created_by = Some(s"Spark $SPARK_VERSION"),
        `type` = Some("MANAGED"),
        collation = Some("de"),
        storage_properties = None,
        provider = Some("parquet"),
        bucket_columns = Some(Nil),
        sort_columns = Some(Nil),
        comment = Some("table_comment"),
        serde_library = if (getProvider() == "hive") {
          Some("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe")
        } else {
          None
        },
        // table_properties should not include collation
        table_properties = None
      )
      assert(parsedOutput.location.isDefined)
      assert(iso8601Regex.matches(parsedOutput.created_time.get))
      assert(expectedOutput == parsedOutput.copy(location = None, created_time = None))
    }
  }

  test("DESCRIBE AS JSON default values") {
    withNamespaceAndTable("ns", "table") { t =>
      val tableCreationStr =
        s"""
           |CREATE TABLE $t (
           |  id INT DEFAULT 1,
           |  name STRING DEFAULT 'unknown',
           |  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
           |  is_active BOOLEAN DEFAULT true
           |)
           |USING parquet COMMENT 'table_comment'
           |""".stripMargin
      spark.sql(tableCreationStr)

      val descriptionDf = spark.sql(s"DESC EXTENDED $t AS JSON")
      val firstRow = descriptionDf.select("json_metadata").head()
      val jsonValue = firstRow.getString(0)
      val parsedOutput = parse(jsonValue).extract[DescribeTableJson]

      val expectedOutput = DescribeTableJson(
        table_name = Some("table"),
        catalog_name = Some("spark_catalog"),
        namespace = Some(List("ns")),
        schema_name = Some("ns"),
        columns = Some(List(
          TableColumn("id", Type("int"), default = Some("1")),
          TableColumn("name", Type("string", collation = Some("UTF8_BINARY")),
            default = Some("'unknown'")),
          TableColumn("created_at", Type("timestamp_ltz"), default = Some("CURRENT_TIMESTAMP")),
          TableColumn("is_active", Type("boolean"), default = Some("true"))
        )),
        last_access = Some("UNKNOWN"),
        created_by = Some(s"Spark $SPARK_VERSION"),
        `type` = Some("MANAGED"),
        collation = Some("UTF8_BINARY"),
        storage_properties = None,
        provider = Some("parquet"),
        bucket_columns = Some(Nil),
        sort_columns = Some(Nil),
        comment = Some("table_comment"),
        serde_library = if (getProvider() == "hive") {
          Some("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe")
        } else {
          None
        },
        table_properties = None
      )
      assert(parsedOutput.location.isDefined)
      assert(iso8601Regex.matches(parsedOutput.created_time.get))
      assert(expectedOutput == parsedOutput.copy(location = None, created_time = None))
    }
  }

  test("DESCRIBE AS JSON view") {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "false",
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
      SQLConf.FILE_COMPRESSION_FACTOR.key -> "2.0") {
        Seq(true, false).foreach { isTemp =>
          withNamespaceAndTable("ns", "table") { t =>
            withView("view") {
              val tableCreationStr =
                s"""
                   |CREATE TABLE $t (id INT, name STRING, created_at TIMESTAMP)
                   |  USING parquet
                   |  OPTIONS ('compression' 'snappy')
                   |  CLUSTERED BY (id, name) SORTED BY (created_at) INTO 4 BUCKETS
                   |  COMMENT 'test temp view'
                   |  TBLPROPERTIES ('parquet.encryption' = 'true')
                   |""".stripMargin
              spark.sql(tableCreationStr)
              val viewType = if (isTemp) "TEMP VIEW" else "VIEW"
              spark.sql(s"CREATE $viewType view AS SELECT * FROM $t")
              val descriptionDf = spark.sql(s"DESCRIBE EXTENDED view AS JSON")
              val firstRow = descriptionDf.select("json_metadata").head()
              val jsonValue = firstRow.getString(0)
              val parsedOutput = parse(jsonValue).extract[DescribeTableJson]

          val expectedOutput = DescribeTableJson(
            table_name = Some("view"),
            catalog_name = if (isTemp) Some("system") else Some("spark_catalog"),
            namespace = if (isTemp) Some(List("session")) else Some(List("default")),
            schema_name = if (isTemp) Some("session") else Some("default"),
            columns = Some(List(
              TableColumn("id", Type("int")),
              TableColumn("name", Type("string", collation = Some("UTF8_BINARY"))),
              TableColumn("created_at", Type("timestamp_ltz"))
            )),
            last_access = Some("UNKNOWN"),
            created_by = Some(s"Spark $SPARK_VERSION"),
            `type` = Some("VIEW"),
            collation = Some("UTF8_BINARY"),
            view_text = Some("SELECT * FROM spark_catalog.ns.table"),
            view_original_text = if (isTemp) None else Some("SELECT * FROM spark_catalog.ns.table"),
            // TODO: this is unexpected and temp view should also use COMPENSATION mode.
            view_schema_mode = if (isTemp) Some("BINDING") else Some("COMPENSATION"),
            view_catalog_and_namespace = Some("spark_catalog.default"),
            view_query_output_columns = Some(List("id", "name", "created_at"))
          )

              assert(iso8601Regex.matches(parsedOutput.created_time.get))
              assert(expectedOutput == parsedOutput.copy(
                created_time = None,
                table_properties = None,
                storage_properties = None,
                serde_library = None,
                view_creation_spark_configuration = None
              ))
              // assert output contains Spark confs set at view creation
              if (!isTemp) {
                assert(parsedOutput.view_creation_spark_configuration
                  .get("spark.sql.ansi.enabled") == "false")
                assert(parsedOutput.view_creation_spark_configuration
                  .get("spark.sql.parquet.enableVectorizedReader") == "true")
                assert(parsedOutput.view_creation_spark_configuration
                  .get("spark.sql.sources.fileCompressionFactor") == "2.0")
              }
            }
          }
        }
      }
  }

  test("DESCRIBE EXTENDED AS JSON for view shows SQL Path when PATH is enabled") {
    withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
      withNamespaceAndTable("ns", "table") { t =>
        withView("path_view") {
          spark.sql(s"CREATE TABLE $t (id INT) USING parquet")
          spark.sql("SET PATH = spark_catalog.default, system.builtin")
          spark.sql(s"CREATE VIEW path_view AS SELECT * FROM $t")

          // AS JSON
          val jsonDf = spark.sql("DESCRIBE EXTENDED path_view AS JSON")
          val jsonStr = jsonDf.select("json_metadata").head().getString(0)
          val parsed = parse(jsonStr).extract[DescribeTableJson]
          assert(parsed.sql_path.isDefined, s"sql_path should be present, got: $jsonStr")
          assert(parsed.sql_path.get == List(
            SqlPathEntry("spark_catalog", List("default")),
            SqlPathEntry("system", List("builtin"))),
            s"sql_path entries should match exactly, got: ${parsed.sql_path.get}")

          // Regular DESCRIBE EXTENDED
          val extDf = spark.sql("DESCRIBE EXTENDED path_view")
          val rows = extDf.collect().map(r =>
            (0 until r.length).map(r.getString).mkString("\t"))
          assert(rows.exists(_.contains(
            "spark_catalog.default, system.builtin")),
            s"DESCRIBE EXTENDED should show exact SQL Path, got:\n${rows.mkString("\n")}")
        }
      }
    }
  }

  test("DESCRIBE AS JSON for column throws Analysis Exception") {
    withNamespaceAndTable("ns", "table") { t =>
      val tableCreationStr =
        s"""
           |CREATE TABLE ns.table(
           |        cust_id INT,
           |        state VARCHAR(20),
           |        name STRING COMMENT "Short name"
           |    )
           |    USING parquet
           |    PARTITIONED BY (state)
           |""".stripMargin
      spark.sql(tableCreationStr)
      spark.sql("INSERT INTO ns.table PARTITION (state = \"CA\") VALUES (100, \"Jane\")")
      val error = intercept[AnalysisException] {
        spark.sql("DESCRIBE FORMATTED ns.table ns.table.name AS JSON")
      }

      checkError(
        exception = error,
        condition = "UNSUPPORTED_FEATURE.DESC_TABLE_COLUMN_JSON")
    }
  }

  test("SPARK-62159: DESCRIBE AS JSON shows the fields of an OBJECT") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withTempView("v") {
        spark.sql("CREATE TEMP VIEW v AS SELECT object('a', 1, 'n', object('b', 2)) AS o")
        val json = spark.sql("DESCRIBE EXTENDED v AS JSON").head().getString(0)
        val expected = parse(
          """{"name": "object", "fields": [
            |  {"name": "a", "type": {"name": "int"}, "nullable": false},
            |  {"name": "n", "type": {"name": "object", "fields": [
            |    {"name": "b", "type": {"name": "int"}, "nullable": false}]}, "nullable": false}
            |]}""".stripMargin)
        assert((parse(json) \ "columns")(0) \ "type" === expected)
      }
    }
  }

  test("SPARK-62159: DESCRIBE a view with quoted OBJECT attributes and a CHAR attribute") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      withView("v") {
        spark.sql("CREATE VIEW v AS SELECT CAST(NULL AS OBJECT<`a b`: CHAR(3)>) AS o")
        checkAnswer(spark.sql("DESCRIBE v"), Row("o", "object<a b:char(3)>", null))
      }
    }
  }

  test("DESCRIBE AS JSON complex types") {
    withNamespaceAndTable("ns", "table") { t =>
      val tableCreationStr =
        s"""
           |CREATE TABLE $t (
           |  id STRING,
           |  logs VARIANT,
           |  nested_struct STRUCT<
           |    name: STRING,
           |    age: INT,
           |    contact: STRUCT<
           |      email: STRING,
           |      phone_numbers: ARRAY<STRING>,
           |      addresses: ARRAY<STRUCT<
           |        street: STRING,
           |        city: STRING,
           |        zip: INT
           |      >>
           |    >
           |  >,
           |  preferences MAP<STRING, ARRAY<STRING>>
           |) USING parquet
           |  OPTIONS (option1 'value1', option2 'value2')
           |  PARTITIONED BY (id)
           |  COMMENT 'A table with nested complex types'
           |  TBLPROPERTIES ('property1' = 'value1', 'password' = 'password')
        """.stripMargin
      spark.sql(tableCreationStr)
      val descriptionDf = spark.sql(s"DESCRIBE EXTENDED $t AS JSON")
      val firstRow = descriptionDf.select("json_metadata").head()
      val jsonValue = firstRow.getString(0)
      val parsedOutput = parse(jsonValue).extract[DescribeTableJson]

      val expectedOutput = DescribeTableJson(
        table_name = Some("table"),
        catalog_name = Some("spark_catalog"),
        namespace = Some(List("ns")),
        schema_name = Some("ns"),
        columns = Some(List(
          TableColumn(
            name = "logs",
            `type` = Type("variant"),
            default = None
          ),
          TableColumn(
            name = "nested_struct",
            `type` = Type(
              name = "struct",
              fields = Some(List(
                Field(
                  name = "name",
                  `type` = Type("string", collation = Some("UTF8_BINARY"))
                ),
                Field(
                  name = "age",
                  `type` = Type("int")
                ),
                Field(
                  name = "contact",
                  `type` = Type(
                    name = "struct",
                    fields = Some(List(
                      Field(
                        name = "email",
                        `type` = Type("string", collation = Some("UTF8_BINARY"))
                      ),
                      Field(
                        name = "phone_numbers",
                        `type` = Type(
                          name = "array",
                          element_type = Some(Type("string", collation = Some("UTF8_BINARY"))),
                          element_nullable = Some(true)
                        )
                      ),
                      Field(
                        name = "addresses",
                        `type` = Type(
                          name = "array",
                          element_type = Some(Type(
                            name = "struct",
                            fields = Some(List(
                              Field(
                                name = "street",
                                `type` = Type("string", collation = Some("UTF8_BINARY"))
                              ),
                              Field(
                                name = "city",
                                `type` = Type("string", collation = Some("UTF8_BINARY"))
                              ),
                              Field(
                                name = "zip",
                                `type` = Type("int")
                              )
                            ))
                          )),
                          element_nullable = Some(true)
                        )
                      )
                    ))
                  )
                )
              ))
            ),
            default = None
          ),
          TableColumn(
            name = "preferences",
            `type` = Type(
              name = "map",
              key_type = Some(Type("string", collation = Some("UTF8_BINARY"))),
              value_type = Some(Type(
                name = "array",
                element_type = Some(Type("string", collation = Some("UTF8_BINARY"))),
                element_nullable = Some(true)
              )),
              value_nullable = Some(true)
            ),
            default = None
          ),
          TableColumn(
            name = "id",
            `type` = Type("string", collation = Some("UTF8_BINARY")),
            default = None
          )
        )),
        serde_library = if (getProvider() == "hive") {
          Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")
        } else {
          None
        },
        storage_properties = Some(Map(
          "option1" -> "value1",
          "option2" -> "value2"
        )),
        last_access = Some("UNKNOWN"),
        created_by = Some(s"Spark $SPARK_VERSION"),
        `type` = Some("MANAGED"),
        collation = Some("UTF8_BINARY"),
        provider = Some("parquet"),
        comment = Some("A table with nested complex types"),
        table_properties = Some(Map(
          "password" -> "*********(redacted)",
          "property1" -> "value1"
        )),
        partition_provider = Some("Catalog"),
        partition_columns = Some(List("id"))
      )

      assert(parsedOutput.location.isDefined)
      assert(iso8601Regex.matches(parsedOutput.created_time.get))
      assert(expectedOutput == parsedOutput.copy(location = None, created_time = None))
    }
  }
}

/**
 * The class contains tests for the `DESCRIBE TABLE` command to check V1 In-Memory
 * table catalog.
 */
class DescribeTableSuite extends DescribeTableSuiteBase with CommandSuiteBase {
  override def commandVersion: String = super[DescribeTableSuiteBase].commandVersion

  test("DESCRIBE TABLE EXTENDED of a partitioned table") {
    withNamespaceAndTable("ns", "table") { tbl =>
      spark.sql(s"CREATE TABLE $tbl (id bigint, data string) $defaultUsing" +
        " PARTITIONED BY (id)" +
        " TBLPROPERTIES ('bar'='baz')" +
        " COMMENT 'this is a test table'" +
        " DEFAULT COLLATION unicode" +
        " LOCATION 'file:/tmp/testcat/table_name'")
      val descriptionDf = spark.sql(s"DESCRIBE TABLE EXTENDED $tbl")
      assert(descriptionDf.schema.map(field => (field.name, field.dataType)) === Seq(
        ("col_name", StringType),
        ("data_type", StringType),
        ("comment", StringType)))
      QueryTest.checkAnswer(
        descriptionDf.filter("!(col_name in ('Created Time', 'Created By'))"),
        Seq(
          Row("data", "string collate UNICODE", null),
          Row("id", "bigint", null),
          Row("# Partition Information", "", ""),
          Row("# col_name", "data_type", "comment"),
          Row("id", "bigint", null),
          Row("", "", ""),
          Row("# Detailed Table Information", "", ""),
          Row("Catalog", SESSION_CATALOG_NAME, ""),
          Row("Database", "ns", ""),
          Row("Table", "table", ""),
          Row("Last Access", "UNKNOWN", ""),
          Row("Type", "EXTERNAL", ""),
          Row("Provider", getProvider(), ""),
          Row("Comment", "this is a test table", ""),
          Row("Collation", "UNICODE", ""),
          Row("Table Properties", "[bar=baz]", ""),
          Row("Location", "file:/tmp/testcat/table_name", ""),
          Row("Partition Provider", "Catalog", "")))

      // example date format: Mon Nov 01 12:00:00 UTC 2021
      val dayOfWeek = raw"[A-Z][a-z]{2}"
      val month = raw"[A-Z][a-z]{2}"
      val day = raw"\s?[0-9]{1,2}"
      val time = raw"[0-9]{2}:[0-9]{2}:[0-9]{2}"
      val timezone = raw"[A-Z]{3,4}"
      val year = raw"[0-9]{4}"

      val timeRegex = raw"""$dayOfWeek $month $day $time $timezone $year""".r

      val createdTimeValue = descriptionDf.filter("col_name = 'Created Time'")
        .collect().head.getString(1).trim

      assert(timeRegex.matches(createdTimeValue))
    }
  }

  test("DESCRIBE TABLE is resilient to corrupt partition metadata") {
    withNamespaceAndTable("ns", "table") { tbl =>
      // Simulate corrupt metadata where the declared partition column does not match the
      // last field in the table schema.
      val table = CatalogTable(
        identifier = TableIdentifier("table", Some("ns")),
        tableType = CatalogTableType.MANAGED,
        storage = CatalogStorageFormat.empty,
        schema = new StructType()
          .add("id", IntegerType)
          .add("actual_part", StringType),
        provider = Some(getProvider()),
        partitionColumnNames = Seq("declared_part"))
      spark.sessionState.catalog.createTable(table, ignoreIfExists = false)

      val expectedInvalidInfo = Seq(
        Row("# Invalid Partition Information", "", ""),
        Row("Declared Partition Columns", "[declared_part]", ""),
        Row("Last Columns in Table Schema", "[actual_part]", ""))

      Seq("DESCRIBE TABLE", "DESCRIBE TABLE EXTENDED").foreach { command =>
        val description = spark.sql(s"$command $tbl").collect().toSeq
        assert(description.contains(Row("id", "int", null)))
        assert(description.contains(Row("actual_part", "string", null)))
        assert(description.containsSlice(expectedInvalidInfo))
        assert(!description.exists(_.getString(0) == "# Partition Information"))
      }

      val jsonValue = spark.sql(s"DESCRIBE TABLE EXTENDED $tbl AS JSON").head().getString(0)
      val parsedOutput = parse(jsonValue).extract[DescribeTableJson]
      assert(parsedOutput.partition_columns === Some(List("declared_part")))
    }
  }

  test("DESCRIBE TABLE EXTENDED of a table with a default column value") {
    withTable("t") {
      spark.sql(s"CREATE TABLE t (id bigint default 42) $defaultUsing")
      val descriptionDf = spark.sql(s"DESCRIBE TABLE EXTENDED t")
      assert(descriptionDf.schema.map { field =>
        (field.name, field.dataType)
      } === Seq(
        ("col_name", StringType),
        ("data_type", StringType),
        ("comment", StringType)))
      QueryTest.checkAnswer(
        descriptionDf.filter(
          "!(col_name in ('Created Time', 'Created By', 'Database', 'Location', " +
            "'Provider', 'Type'))"),
        Seq(
          Row("id", "bigint", null),
          Row("", "", ""),
          Row("# Detailed Table Information", "", ""),
          Row("Catalog", SESSION_CATALOG_NAME, ""),
          Row("Table", "t", ""),
          Row("Last Access", "UNKNOWN", ""),
          Row("", "", ""),
          Row("# Column Default Values", "", ""),
          Row("id", "bigint", "42")
        ))
    }
  }
}
