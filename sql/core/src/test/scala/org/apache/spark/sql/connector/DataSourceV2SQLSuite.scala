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

package org.apache.spark.sql.connector

import java.sql.Timestamp
import java.time.{Duration, LocalDate, Period}
import java.util
import java.util.{Locale, TimeZone}

import scala.concurrent.duration.MICROSECONDS
import scala.jdk.CollectionConverters._
import scala.util.matching.Regex

import org.apache.spark.{SparkConf, SparkException, SparkRuntimeException, SparkUnsupportedOperationException}
import org.apache.spark.sql._
import org.apache.spark.sql.IntegratedUDFTestUtils.{registerTestUDF, shouldTestPythonUDFs, TestPythonUDF}
import org.apache.spark.sql.catalyst.{InternalRow, QualifiedTableName, TableIdentifier}
import org.apache.spark.sql.catalyst.CurrentUserContext.CURRENT_USER
import org.apache.spark.sql.catalyst.analysis.{CannotReplaceMissingTableException, NoSuchNamespaceException, RelationTimeTravel, TableAlreadyExistsException, UnresolvedRelation, UnresolvedStar}
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType, CatalogUtils}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, DynamicPruning, Exists, GetStructField, ScalarSubquery}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.{AlterColumns, ColumnStat, CTERelationRef, Filter, LogicalPlan, OneRowRelation, OverwriteByExpression, OverwritePartitionsDynamic, Project}
import org.apache.spark.sql.catalyst.statsEstimation.StatsEstimationTestBase
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.connector.catalog.{Column => ColumnV2, _}
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.connector.catalog.CatalogV2Util.withDefaultOwnership
import org.apache.spark.sql.connector.catalog.constraints.Constraint
import org.apache.spark.sql.connector.distributions.Distribution
import org.apache.spark.sql.connector.expressions.{Cast => V2Cast, Extract => V2Extract, LiteralValue, SortOrder, Transform}
import org.apache.spark.sql.errors.QueryErrorsBase
import org.apache.spark.sql.execution.{CommandExecutionMode, FilterExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelationWithTable}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2ScanRelation}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.internal.SQLConf.{PARTITION_OVERWRITE_MODE, PartitionOverwriteMode, V2_SESSION_CATALOG_IMPLEMENTATION}
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig
import org.apache.spark.sql.sources.SimpleScanSource
import org.apache.spark.sql.types.{ArrayType, CharType, IntegerType, LongType, StringType, StructField, StructType, TimestampType, VarcharType}
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

abstract class DataSourceV2SQLSuite
  extends InsertIntoTests(supportsDynamicOverwrite = true, includeSQLOnlyTests = true)
  with DeleteFromTests with DatasourceV2SQLBase with StatsEstimationTestBase
  with AdaptiveSparkPlanHelper with InsertIntoSchemaEvolutionTests {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.ANSI_ENABLED, true)

  protected val v2Source = classOf[FakeV2ProviderWithCustomSchema].getName
  override protected val v2Format = v2Source

  protected def doInsert(tableName: String, insert: DataFrame, mode: SaveMode): Unit = {
    val tmpView = "tmp_view"
    withTempView(tmpView) {
      insert.createOrReplaceTempView(tmpView)
      val overwrite = if (mode == SaveMode.Overwrite) "OVERWRITE" else "INTO"
      sql(s"INSERT $overwrite TABLE $tableName SELECT * FROM $tmpView")
    }
  }

  protected def doInsertWithSchemaEvolution(
      tableName: String,
      insert: DataFrame,
      mode: SaveMode = SaveMode.Append,
      byName: Boolean = false,
      replaceWhere: Option[String] = None): Unit = {
    val tmpView = "tmp_view"
    withTempView(tmpView) {
      insert.createOrReplaceTempView(tmpView)
      val byNameClause = if (byName) " BY NAME" else ""
      replaceWhere match {
        case Some(predicate) =>
          sql(s"INSERT WITH SCHEMA EVOLUTION INTO TABLE $tableName$byNameClause" +
            s" REPLACE WHERE $predicate SELECT * FROM $tmpView")
        case None =>
          val overwrite = if (mode == SaveMode.Overwrite) "OVERWRITE" else "INTO"
          sql(s"INSERT WITH SCHEMA EVOLUTION $overwrite TABLE $tableName$byNameClause" +
            s" SELECT * FROM $tmpView")
      }
    }
  }

  override def verifyTable(tableName: String, expected: DataFrame): Unit = {
    checkAnswer(spark.table(tableName), expected)
  }

  protected def analysisException(sqlText: String): AnalysisException = {
    intercept[AnalysisException](sql(sqlText))
  }

  test("EXPLAIN") {
    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(s"CREATE TABLE $t (id int, data string)")
      checkExplain(
        query = s"SELECT * FROM $t",
        relationPattern = raw".*RelationV2\[[^]]*]\s$t$$".r)
    }
  }

  test("EXPLAIN with time travel (version)") {
    val t = "testcat.tbl"
    val version = "snapshot1"
    val tWithVersion = t + version
    withTable(tWithVersion) {
      spark.sql(s"CREATE TABLE $tWithVersion (id int, data string)")
      val tableWithVersionPattern = raw"$t\sVERSION\sAS\sOF\s'$version'"
      val relationPattern = raw".*RelationV2\[[^]]*]\s$tableWithVersionPattern$$".r
      checkExplain(s"SELECT * FROM $t VERSION AS OF '$version'", relationPattern)
    }
  }

  test("EXPLAIN with time travel (timestamp)") {
    val t = "testcat.tbl"
    val ts = DateTimeUtils.stringToTimestampAnsi(
      UTF8String.fromString("2019-01-29 00:37:58"),
      DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
    val tWithTs = t + ts
    withTable(tWithTs) {
      spark.sql(s"CREATE TABLE $tWithTs (id int, data string)")
      val tableWithTsPattern = raw"$t\s+TIMESTAMP\s+AS\s+OF\s+$ts"
      val relationPattern = raw".*RelationV2\[[^]]*]\s$tableWithTsPattern$$".r
      checkExplain(s"SELECT * FROM $t TIMESTAMP AS OF '2019-01-29 00:37:58'", relationPattern)
    }
  }

  test("nested partition source column receives a DPP runtime filter") {
    val fact = s"${catalogAndNamespace}fact_nested_runtime_filter"
    val dim = s"${catalogAndNamespace}dim_nested_runtime_filter"
    withTable(fact, dim) {
      sql(s"CREATE TABLE $fact " +
        "(id INT, derives STRUCT<toStr: STRING, other: STRING>) USING " +
        s"$v2Format PARTITIONED BY (derives.toStr)")
      sql(s"INSERT INTO $fact VALUES " +
        "(1, named_struct('toStr', 'AA', 'other', 'a')), " +
        "(2, named_struct('toStr', 'BB', 'other', 'b')), " +
        "(3, named_struct('toStr', 'CC', 'other', 'c'))")
      sql(s"CREATE TABLE $dim (value STRING, selected INT) USING $v2Format")
      sql(s"INSERT INTO $dim VALUES ('AA', 0), ('BB', 1)")

      withSQLConf(
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
        SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10") {
        val df = sql(
          s"""SELECT f.id FROM $fact f JOIN $dim d
             |ON f.derives.toStr = d.value WHERE d.selected = 1""".stripMargin)
        checkAnswer(df, Row(2))

        val batchScans = collect(df.queryExecution.executedPlan) {
          case b: BatchScanExec if b.runtimeFilters.nonEmpty => b
        }
        assert(batchScans.nonEmpty,
          s"expected a scan with runtime filters, got ${df.queryExecution}")
        val batchScan = batchScans.head
        assert(batchScan.runtimeFilters.exists(_.exists(_.isInstanceOf[GetStructField])),
          s"expected a runtime filter on derives.toStr, got ${batchScan.runtimeFilters}")
        assert(batchScan.partitions.size === 3)
        assert(batchScan.filteredPartitions.flatten.size === 1,
          s"expected 1 partition after pruning, got ${batchScan.filteredPartitions.flatten.size}")
      }
    }
  }

  test("transformed nested partition source does not receive a DPP runtime filter") {
    val fact = s"${catalogAndNamespace}fact_transformed_nested_runtime_filter"
    val dim = s"${catalogAndNamespace}dim_transformed_nested_runtime_filter"
    withTable(fact, dim) {
      sql(s"CREATE TABLE $fact " +
        "(id INT, derives STRUCT<toStr: STRING, other: STRING>) USING " +
        s"$v2Format PARTITIONED BY (truncate(derives.toStr, 1))")
      sql(s"INSERT INTO $fact VALUES " +
        "(1, named_struct('toStr', 'AA', 'other', 'a')), " +
        "(2, named_struct('toStr', 'BB', 'other', 'b')), " +
        "(3, named_struct('toStr', 'CC', 'other', 'c'))")
      sql(s"CREATE TABLE $dim (value STRING, selected INT) USING $v2Format")
      sql(s"INSERT INTO $dim VALUES ('AA', 0), ('BB', 1)")

      withSQLConf(
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
        SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10") {
        val df = sql(
          s"""SELECT f.id FROM $fact f JOIN $dim d
             |ON f.derives.toStr = d.value WHERE d.selected = 1""".stripMargin)
        checkAnswer(df, Row(2))

        val factScan = collect(df.queryExecution.executedPlan) {
          case b: BatchScanExec if b.output.exists(_.name == "derives") => b
        }.head
        assert(factScan.runtimeFilters.isEmpty,
          s"expected no runtime filters on a transform source, got ${factScan.runtimeFilters}")
        assert(factScan.partitions.size === 3)
        assert(factScan.filteredPartitions.flatten.size === 3)
      }
    }
  }

  test("filter on transformed partition source remains post-scan") {
    val table = s"${catalogAndNamespace}transformed_source_filter"
    withTable(table) {
      sql(s"CREATE TABLE $table (id INT, part DATE) USING $v2Format " +
        "PARTITIONED BY (days(part))")
      sql(s"INSERT INTO $table VALUES " +
        "(1, DATE '2026-08-01'), (2, DATE '2026-08-02'), (3, DATE '2026-08-03')")

      val df = sql(s"SELECT * FROM $table WHERE " +
        "part IN (DATE '2026-08-01', DATE '2026-08-03')")
      checkAnswer(df, Seq(
        Row(1, java.sql.Date.valueOf("2026-08-01")),
        Row(3, java.sql.Date.valueOf("2026-08-03"))))

      val scan = collect(df.queryExecution.executedPlan) { case b: BatchScanExec => b }.head
      assert(scan.partitions.size === 3)
      assert(scan.filteredPartitions.flatten.size === 3)
    }
  }

  test("SPARK-61512: REPLACE WHERE with a condition on a CHAR column") {
    val t = s"${catalogAndNamespace}tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, dep char(8)) USING foo PARTITIONED BY (dep)")
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"INSERT INTO $t VALUES (1L, 'hr')")
      }
      // a read pads the values stored without padding, so the source must not delete them by
      // comparing the stored values with the padded literal, which would not match
      checkError(
        exception = intercept[SparkException] {
          sql(s"INSERT INTO $t REPLACE WHERE dep = 'hr' VALUES (2L, 'hr')")
        },
        condition = "_LEGACY_ERROR_TEMP_2245",
        parameters = Map("table" -> ".*"),
        matchPVals = true)
      checkAnswer(spark.table(t), Row(1L, "hr      "))
    }
  }

  test("SPARK-61512: REPLACE WHERE with a CHAR condition under the legacy config") {
    val t = s"${catalogAndNamespace}tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, dep char(8)) USING foo PARTITIONED BY (dep)")
      sql(s"INSERT INTO $t VALUES (1L, 'hr')")
      // the source accepts neither the padding nor, with V1 filters, the IN that replaces it,
      // even if the values are stored with padding
      checkError(
        exception = intercept[SparkException] {
          sql(s"INSERT INTO $t REPLACE WHERE dep = 'hr' VALUES (2L, 'hr')")
        },
        condition = "_LEGACY_ERROR_TEMP_2245",
        parameters = Map("table" -> ".*"),
        matchPVals = true)
      // the source compares the stored values with the padded literal, as before
      withSQLConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_OVERWRITE_CONDITION.key -> "true") {
        sql(s"INSERT INTO $t REPLACE WHERE dep = 'hr' VALUES (2L, 'hr')")
      }
      checkAnswer(spark.table(t), Row(2L, "hr      "))
    }
  }

  test("SPARK-61512: static partition overwrite on a CHAR column under standard semantics") {
    val t = s"${catalogAndNamespace}tbl"
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withTable(t) {
        sql(s"CREATE TABLE $t (id bigint, dep char(8)) USING foo PARTITIONED BY (dep)")
        sql(s"INSERT INTO $t VALUES (1L, 'hr')")
        // the read-side check of the column has no source filter, so it is not applied
        sql(s"INSERT OVERWRITE $t PARTITION (dep = 'hr') VALUES (2L)")
        checkAnswer(spark.table(t), Row(2L, "hr      "))
      }
    }
  }

  test("a pruned nested struct inside an array or a map is read by its position in the read " +
    "schema") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      // `s` is the second field of the element. With nested schema pruning on, the `explode(arr)`
      // and subscript queries read `s` alone, so it comes first in the element they read. Nested
      // pruning does not push through an explode of a map, so the `explode(m)` query reads the
      // whole value.
      sql(s"CREATE TABLE $t (arr ARRAY<STRUCT<a: INT, s: STRUCT<x: INT, y: INT>>>, " +
        "m MAP<STRING, STRUCT<a: INT, s: STRUCT<x: INT, y: INT>>>)")
      sql(s"INSERT INTO $t SELECT " +
        "array(named_struct('a', 1, 's', named_struct('x', 2, 'y', 3))), " +
        "map('k', named_struct('a', 4, 's', named_struct('x', 5, 'y', 6)))")
      Seq("true", "false").foreach { pruning =>
        withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> pruning) {
          checkAnswer(sql(s"SELECT d.s.x FROM $t LATERAL VIEW explode(arr) e AS d"), Row(2))
          checkAnswer(sql(s"SELECT v.s.y FROM $t LATERAL VIEW explode(m) e AS k, v"), Row(6))
          checkAnswer(sql(s"SELECT arr[0].s.x, m['k'].s.y FROM $t"), Row(2, 6))
        }
      }
    }
  }

  private def checkExplain(query: String, relationPattern: Regex): Unit = {
    val explain = spark.sql(s"EXPLAIN EXTENDED $query").head().getString(0)
    val relations = explain.split("\n").filter(_.contains("RelationV2"))
    assert(relations.nonEmpty && relations.forall(line => relationPattern.matches(line.trim)))
  }
}

@DataSourceV2Test
class DataSourceV2SQLSuiteV1Filter
  extends DataSourceV2SQLSuite
  with AlterTableTests
  with QueryErrorsBase {

  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  override protected val catalogAndNamespace = "testcat.ns1.ns2."
  override def getTableMetadata(tableName: String): Table = {
    val nameParts = spark.sessionState.sqlParser.parseMultipartIdentifier(tableName)
    val v2Catalog = catalog(nameParts.head).asTableCatalog
    val namespace = nameParts.drop(1).init.toArray
    v2Catalog.loadTable(Identifier.of(namespace, nameParts.last))
  }

  private def assertCurrentCatalog(expectedName: String): Unit = {
    assert(spark.sessionState.catalogManager.currentCatalog.name() == expectedName)
  }

  private def checkSetCatalogNotFoundError(catalogName: String, identifierStr: String): Unit =
  checkError(
    exception = intercept[CatalogNotFoundException] {
      sql(s"SET CATALOG $identifierStr")
    },
    condition = "CATALOG_NOT_FOUND",
    parameters = Map(
      "catalogName" -> s"`${catalogName}`",
      "config" -> s""""spark.sql.catalog.${catalogName}""""))

  test("CreateTable: use v2 plan because catalog is set") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint NOT NULL, data string) USING foo")

    val testCatalog = catalog("testcat").asTableCatalog
    val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name == "testcat.table_name")
    assert(table.partitioning.isEmpty)
    assert(table.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
    assert(table.columns sameElements Array(
      ColumnV2.create("id", LongType, false),
      ColumnV2.create("data", StringType)))

    val rdd = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
    checkAnswer(spark.internalCreateDataFrame(rdd,
      CatalogV2Util.v2ColumnsToStructType(table.columns)),
      Seq.empty)
  }

  test("Describe column for v2 catalog") {
    val t = "testcat.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string COMMENT 'hello') USING foo")
      val df1 = sql(s"DESCRIBE $t id")
      assert(df1.schema.map(field => (field.name, field.dataType))
        === Seq(("info_name", StringType), ("info_value", StringType)))
      assert(df1.collect() === Seq(
        Row("col_name", "id"),
        Row("data_type", "bigint"),
        Row("comment", "NULL")))
      val df2 = sql(s"DESCRIBE $t data")
      assert(df2.schema.map(field => (field.name, field.dataType))
        === Seq(("info_name", StringType), ("info_value", StringType)))
      assert(df2.collect() === Seq(
        Row("col_name", "data"),
        Row("data_type", "string"),
        Row("comment", "hello")))

      checkError(
        exception = analysisException(s"DESCRIBE $t invalid_col"),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map(
          "objectName" -> "`invalid_col`",
          "proposal" -> "`id`, `data`"),
        context = ExpectedContext(
          fragment = "DESCRIBE testcat.tbl invalid_col",
          start = 0,
          stop = 31))
    }
  }

  test("Describe column for v2 catalog should work with qualified columns") {
    val t = "testcat.ns.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint) USING foo")
      Seq("testcat.ns.tbl.id", "ns.tbl.id", "tbl.id", "id").foreach { col =>
        val df = sql(s"DESCRIBE $t $col")
        assert(df.schema.map(field => (field.name, field.dataType))
          === Seq(("info_name", StringType), ("info_value", StringType)))
        assert(df.collect() === Seq(
          Row("col_name", "id"),
          Row("data_type", "bigint"),
          Row("comment", "NULL")))
      }
    }
  }

  test("Describing nested column for v2 catalog is not supported") {
    val t = "testcat.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (d struct<a: INT, b: INT>) USING foo")
      checkError(
        exception = analysisException(s"describe $t d.a"),
        condition = "UNSUPPORTED_FEATURE.DESC_TABLE_NESTED_COLUMN",
        sqlState = "0A000",
        parameters = Map("columnName" -> "`d`.`a`"))
    }
  }

  test("SPARK-33004: Describe column should resolve to a temporary view first") {
    withTable("testcat.ns.t") {
      withTempView("t") {
        sql("CREATE TABLE testcat.ns.t (id bigint) USING foo")
        sql("CREATE TEMPORARY VIEW t AS SELECT 2 as i")
        sql("USE testcat.ns")
        checkAnswer(
          sql("DESCRIBE t i"),
          Seq(Row("col_name", "i"),
            Row("data_type", "int"),
            Row("comment", "NULL")))
      }
    }
  }

  test("CreateTable: use v2 plan and session catalog when provider is v2") {
    spark.sql(s"CREATE TABLE table_name (id bigint, data string) USING $v2Source")

    val testCatalog = catalog(SESSION_CATALOG_NAME).asTableCatalog
    val table = testCatalog.loadTable(Identifier.of(Array("default"), "table_name"))

    assert(table.name == "default.table_name")
    assert(table.partitioning.isEmpty)
    assert(table.properties == withDefaultOwnership(Map("provider" -> v2Source)).asJava)
    assert(table.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType)))

    val rdd = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
    checkAnswer(spark.internalCreateDataFrame(rdd,
      CatalogV2Util.v2ColumnsToStructType(table.columns)),
      Seq.empty)
  }

  test("CreateTable: fail if table exists") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")

    val testCatalog = catalog("testcat").asTableCatalog

    val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
    assert(table.name == "testcat.table_name")
    assert(table.partitioning.isEmpty)
    assert(table.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
    assert(table.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType)))

    // run a second create query that should fail
    checkError(
      exception = analysisException("CREATE TABLE testcat.table_name " +
          "(id bigint, data string, id2 bigint) USING bar"),
      condition = "TABLE_OR_VIEW_ALREADY_EXISTS",
      parameters = Map("relationName" -> "`table_name`"))

    // table should not have changed
    val table2 = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
    assert(table2.name == "testcat.table_name")
    assert(table2.partitioning.isEmpty)
    assert(table2.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
    assert(table2.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType)))

    // check that the table is still empty
    val rdd = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
    checkAnswer(spark.internalCreateDataFrame(rdd,
      CatalogV2Util.v2ColumnsToStructType(table.columns)),
      Seq.empty)
  }

  test("CreateTable: if not exists") {
    spark.sql(
      "CREATE TABLE IF NOT EXISTS testcat.table_name (id bigint, data string) USING foo")

    val testCatalog = catalog("testcat").asTableCatalog
    val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name == "testcat.table_name")
    assert(table.partitioning.isEmpty)
    assert(table.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
    assert(table.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType)))

    spark.sql("CREATE TABLE IF NOT EXISTS testcat.table_name (id bigint, data string) USING bar")

    // table should not have changed
    val table2 = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
    assert(table2.name == "testcat.table_name")
    assert(table2.partitioning.isEmpty)
    assert(table2.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
    assert(table2.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType)))

    // check that the table is still empty
    val rdd2 = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
    checkAnswer(spark.internalCreateDataFrame(rdd2,
      CatalogV2Util.v2ColumnsToStructType(table.columns)), Seq.empty)
  }

  test("CreateTable: use default catalog for v2 sources when default catalog is set") {
    spark.conf.set(SQLConf.DEFAULT_CATALOG.key, "testcat")
    spark.sql(s"CREATE TABLE table_name (id bigint, data string) USING foo")

    val testCatalog = catalog("testcat").asTableCatalog
    val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name == "testcat.table_name")
    assert(table.partitioning.isEmpty)
    assert(table.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
    assert(table.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType)))

    // check that the table is empty
    val rdd = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
    checkAnswer(spark.internalCreateDataFrame(rdd,
      CatalogV2Util.v2ColumnsToStructType(table.columns)),
      Seq.empty)
  }

  test("CreateTable: without USING clause") {
    withSQLConf(SQLConf.LEGACY_CREATE_HIVE_TABLE_BY_DEFAULT.key -> "false") {
      // use the default v2 session catalog.
      spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")
      val testCatalog = catalog("testcat").asTableCatalog

      sql("CREATE TABLE testcat.t1 (id int)")
      val t1 = testCatalog.loadTable(Identifier.of(Array(), "t1"))
      // Spark shouldn't set the default provider for catalog plugins.
      assert(!t1.properties.containsKey(TableCatalog.PROP_PROVIDER))

      sql("CREATE TABLE t2 (id int)")
      val t2 = spark.sessionState.catalogManager.v2SessionCatalog.asTableCatalog
        .loadTable(Identifier.of(Array("default"), "t2")).asInstanceOf[V1Table]
      // Spark should set the default provider as DEFAULT_DATA_SOURCE_NAME for the session catalog.
      assert(t2.v1Table.provider == Some(conf.defaultDataSourceName))
    }
  }

  test("CreateTable/ReplaceTable: invalid schema if has interval type") {
    Seq("CREATE", "REPLACE").foreach { action =>
      checkError(
        exception = analysisException(
          s"$action TABLE table_name (id int, value interval) USING $v2Format"),
        condition = "UNSUPPORTED_FEATURE.INTERVAL_TYPE_IN_TABLE",
        sqlState = "0A000",
        parameters = Map("columnName" -> "`value`", "columnType" -> "\"INTERVAL\""))

      checkError(
        exception = analysisException(
          s"$action TABLE table_name (id array<interval>) USING $v2Format"),
        condition = "UNSUPPORTED_FEATURE.INTERVAL_TYPE_IN_TABLE",
        sqlState = "0A000",
        parameters = Map("columnName" -> "`id`", "columnType" -> "\"ARRAY<INTERVAL>\""))
    }
  }

  test("CreateTable/ReplaceTable: PARTITIONED BY, CLUSTERED BY and CLUSTER BY need a schema") {
    Seq(
      "PARTITIONED BY (id)" -> "SPECIFY_PARTITION_IS_NOT_ALLOWED",
      "CLUSTERED BY (id) INTO 4 BUCKETS" -> "SPECIFY_BUCKETING_IS_NOT_ALLOWED",
      "CLUSTER BY (id)" -> "SPECIFY_CLUSTER_BY_IS_NOT_ALLOWED"
    ).foreach { case (clause, condition) =>
      Seq("CREATE", "REPLACE").foreach { action =>
        checkError(
          exception = analysisException(s"$action TABLE table_name USING $v2Format $clause"),
          condition = condition,
          sqlState = "42601",
          parameters = Map.empty[String, String])
      }
    }
  }

  test("CTAS/RTAS: invalid schema if has interval type") {
    withSQLConf(SQLConf.LEGACY_INTERVAL_ENABLED.key -> "true") {
      Seq("CREATE", "REPLACE").foreach { action =>
        checkError(
          exception = analysisException(
            s"$action TABLE table_name USING $v2Format as select interval 1 day"),
          condition = "UNSUPPORTED_FEATURE.INTERVAL_TYPE_IN_TABLE",
          sqlState = "0A000",
          parameters = Map(
            "columnName" -> "`INTERVAL '1 days'`",
            "columnType" -> "\"INTERVAL\""))

        checkError(
          exception = analysisException(
            s"$action TABLE table_name USING $v2Format as select array(interval 1 day)"),
          condition = "UNSUPPORTED_FEATURE.INTERVAL_TYPE_IN_TABLE",
          sqlState = "0A000",
          parameters = Map(
            "columnName" -> "`array(INTERVAL '1 days')`",
            "columnType" -> "\"ARRAY<INTERVAL>\""))
      }
    }
  }

  test("CreateTableAsSelect: use v2 plan because catalog is set") {
    val basicCatalog = catalog("testcat").asTableCatalog
    val atomicCatalog = catalog("testcat_atomic").asTableCatalog
    val basicIdentifier = "testcat.table_name"
    val atomicIdentifier = "testcat_atomic.table_name"

    Seq((basicCatalog, basicIdentifier), (atomicCatalog, atomicIdentifier)).foreach {
      case (catalog, identifier) =>
        spark.sql(s"CREATE TABLE $identifier USING foo AS SELECT id, data FROM source")
        checkInsertMetrics(identifier, numInsertedRows = 3)

        val table = catalog.loadTable(Identifier.of(Array(), "table_name"))

        assert(table.name == identifier)
        assert(table.partitioning.isEmpty)
        assert(table.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
        assert(table.columns sameElements Array(
          ColumnV2.create("id", LongType),
          ColumnV2.create("data", StringType)))

        val rdd = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
        checkAnswer(spark.internalCreateDataFrame(rdd,
          CatalogV2Util.v2ColumnsToStructType(table.columns)),
          spark.table("source"))
    }
  }

  test("CreateTableAsSelect: field IDs in query schema are not propagated to table columns") {
    val basicCatalog = catalog("testcat").asTableCatalog
    val atomicCatalog = catalog("testcat_atomic").asTableCatalog
    val basicIdentifier = "testcat.table_name"
    val atomicIdentifier = "testcat_atomic.table_name"

    // Use a non-numeric marker so it can never clash with InMemoryTable's sequential numeric IDs.
    val sourceId = "source-id"
    val nestedType = new StructType(Array(StructField("value", LongType).withId(sourceId)))
    val schema = new StructType(Array(
      StructField("id", LongType).withId(sourceId),
      StructField("nested", nestedType).withId(sourceId)))
    val sourceWithIds = spark.createDataFrame(
      spark.sparkContext.parallelize(Seq(Row(1L, Row(42L)), Row(2L, Row(43L)))), schema)

    withTempView("source_with_ids") {
      sourceWithIds.createOrReplaceTempView("source_with_ids")
      Seq((basicCatalog, basicIdentifier), (atomicCatalog, atomicIdentifier)).foreach {
        case (cat, identifier) =>
          withTable(identifier) {
            spark.sql(s"CREATE TABLE $identifier USING foo AS SELECT * FROM source_with_ids")
            val table = cat.loadTable(Identifier.of(Array(), "table_name"))
            table.columns.foreach { col =>
              assert(col.metadataInJSON == null)
              assert(col.id != sourceId)
              col.dataType match {
                case s: StructType =>
                  s.fields.foreach { f =>
                    assert(f.id.forall(_ != sourceId))
                  }
                case _ =>
              }
            }
          }
      }
    }
  }

  test("CreateTableAsSelect: do not double execute on collect(), take() and other queries") {
    val basicCatalog = catalog("testcat").asTableCatalog
    val atomicCatalog = catalog("testcat_atomic").asTableCatalog
    val basicIdentifier = "testcat.table_name"
    val atomicIdentifier = "testcat_atomic.table_name"

    Seq((basicCatalog, basicIdentifier), (atomicCatalog, atomicIdentifier)).foreach {
      case (catalog, identifier) =>
        val df = spark.sql(s"CREATE TABLE $identifier USING foo AS SELECT id, data FROM source")

        df.collect()
        df.take(5)
        df.tail(5)
        df.where("true").collect()
        df.where("true").take(5)
        df.where("true").tail(5)

        val table = catalog.loadTable(Identifier.of(Array(), "table_name"))

        assert(table.name == identifier)
        assert(table.partitioning.isEmpty)
        assert(table.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
        assert(table.columns sameElements Array(
          ColumnV2.create("id", LongType),
          ColumnV2.create("data", StringType)))

        val rdd = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
        checkAnswer(spark.internalCreateDataFrame(rdd,
          CatalogV2Util.v2ColumnsToStructType(table.columns)),
          spark.table("source"))
    }
  }

  test("SPARK-36850: CreateTableAsSelect partitions can be specified using " +
    "PARTITIONED BY and/or CLUSTERED BY") {
    val identifier = "testcat.table_name"
    val df = spark.createDataFrame(Seq((1L, "a", "a1", "a2", "a3"), (2L, "b", "b1", "b2", "b3"),
      (3L, "c", "c1", "c2", "c3"))).toDF("id", "data1", "data2", "data3", "data4")
    df.createOrReplaceTempView("source_table")
    withTable(identifier) {
      spark.sql(s"CREATE TABLE $identifier USING foo PARTITIONED BY (id) " +
        s"CLUSTERED BY (data1, data2, data3, data4) INTO 4 BUCKETS AS SELECT * FROM source_table")
      val describe = spark.sql(s"DESCRIBE $identifier")
      val part1 = describe
        .filter("col_name = 'Part 0'")
        .select("data_type").head().getString(0)
      assert(part1 === "id")
      val part2 = describe
        .filter("col_name = 'Part 1'")
        .select("data_type").head().getString(0)
      assert(part2 === "bucket(4, data1, data2, data3, data4)")
    }
  }

  test("SPARK-36850: ReplaceTableAsSelect partitions can be specified using " +
    "PARTITIONED BY and/or CLUSTERED BY") {
    val identifier = "testcat.table_name"
    val df = spark.createDataFrame(Seq((1L, "a", "a1", "a2", "a3"), (2L, "b", "b1", "b2", "b3"),
      (3L, "c", "c1", "c2", "c3"))).toDF("id", "data1", "data2", "data3", "data4")
    df.createOrReplaceTempView("source_table")
    withTable(identifier) {
      spark.sql(s"CREATE TABLE $identifier USING foo " +
        "AS SELECT id FROM source")
      spark.sql(s"REPLACE TABLE $identifier USING foo PARTITIONED BY (id) " +
        s"CLUSTERED BY (data1, data2) SORTED by (data3, data4) INTO 4 BUCKETS " +
        s"AS SELECT * FROM source_table")
      val describe = spark.sql(s"DESCRIBE $identifier")
      val part1 = describe
        .filter("col_name = 'Part 0'")
        .select("data_type").head().getString(0)
      assert(part1 === "id")
      val part2 = describe
        .filter("col_name = 'Part 1'")
        .select("data_type").head().getString(0)
      assert(part2 === "sorted_bucket(data1, data2, 4, data3, data4)")
    }
  }

  test("SPARK-49152: CreateTable should store location as qualified") {
    val tbl = "testcat.table_name"

    def testWithLocation(location: String, qualified: String): Unit = {
      withTable(tbl) {
        sql(s"CREATE TABLE $tbl USING foo LOCATION '$location'")
        val loc = catalog("testcat").asTableCatalog
          .loadTable(Identifier.of(Array.empty, "table_name"))
          .properties().get(TableCatalog.PROP_LOCATION)
        assert(loc === qualified)
      }
    }

    testWithLocation("/absolute/path", "file:/absolute/path")
    testWithLocation("s3://host/full/path", "s3://host/full/path")
    testWithLocation("relative/path", "relative/path")
    testWithLocation("/path/special+ char", "file:/path/special+ char")
  }

  test("SPARK-37545: CreateTableAsSelect should store location as qualified") {
    val basicIdentifier = "testcat.table_name"
    val atomicIdentifier = "testcat_atomic.table_name"
    Seq(basicIdentifier, atomicIdentifier).foreach { identifier =>
      withTable(identifier) {
        spark.sql(s"CREATE TABLE $identifier USING foo LOCATION '/tmp/foo' " +
          "AS SELECT id FROM source")
        val location = spark.sql(s"DESCRIBE EXTENDED $identifier")
          .filter("col_name = 'Location'")
          .select("data_type").head().getString(0)
        assert(location === "file:/tmp/foo")
      }
    }
  }

  test("SPARK-37546: ReplaceTableAsSelect should store location as qualified") {
    val basicIdentifier = "testcat.table_name"
    val atomicIdentifier = "testcat_atomic.table_name"
    Seq(basicIdentifier, atomicIdentifier).foreach { identifier =>
      withTable(identifier) {
        spark.sql(s"CREATE TABLE $identifier USING foo LOCATION '/tmp/foo' " +
          "AS SELECT id, data FROM source")
        spark.sql(s"REPLACE TABLE $identifier USING foo LOCATION '/tmp/foo' " +
          "AS SELECT id FROM source")
        val location = spark.sql(s"DESCRIBE EXTENDED $identifier")
          .filter("col_name = 'Location'")
          .select("data_type").head().getString(0)
        assert(location === "file:/tmp/foo")
      }
    }
  }

  test("ReplaceTableAsSelect: basic v2 implementation.") {
    val basicCatalog = catalog("testcat").asTableCatalog
    val atomicCatalog = catalog("testcat_atomic").asTableCatalog
    val basicIdentifier = "testcat.table_name"
    val atomicIdentifier = "testcat_atomic.table_name"

    Seq((basicCatalog, basicIdentifier), (atomicCatalog, atomicIdentifier)).foreach {
      case (catalog, identifier) =>
        spark.sql(s"CREATE TABLE $identifier USING foo AS SELECT id, data FROM source")
        val originalTable = catalog.loadTable(Identifier.of(Array(), "table_name"))

        spark.sql(s"REPLACE TABLE $identifier USING foo AS SELECT id FROM source")
        val replacedTable = catalog.loadTable(Identifier.of(Array(), "table_name"))

        assert(replacedTable != originalTable, "Table should have been replaced.")
        assert(replacedTable.name == identifier)
        assert(replacedTable.partitioning.isEmpty)
        assert(replacedTable.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
        assert(replacedTable.columns sameElements
          Array(ColumnV2.create("id", LongType)))

        val rdd = spark.sparkContext.parallelize(replacedTable.asInstanceOf[InMemoryTable].rows)
        checkAnswer(
          spark.internalCreateDataFrame(rdd,
            CatalogV2Util.v2ColumnsToStructType(replacedTable.columns)),
          spark.table("source").select("id"))
    }
  }

  test("ReplaceTableAsSelect: field IDs in query schema are not propagated to table columns") {
    val basicCatalog = catalog("testcat").asTableCatalog
    val atomicCatalog = catalog("testcat_atomic").asTableCatalog
    val basicIdentifier = "testcat.table_name"
    val atomicIdentifier = "testcat_atomic.table_name"

    val sourceId = "source-id"
    val nestedType = new StructType(Array(StructField("value", LongType).withId(sourceId)))
    val schema = new StructType(Array(
      StructField("id", LongType).withId(sourceId),
      StructField("nested", nestedType).withId(sourceId)))
    val sourceWithIds = spark.createDataFrame(
      spark.sparkContext.parallelize(Seq(Row(1L, Row(42L)), Row(2L, Row(43L)))), schema)

    withTempView("source_with_ids") {
      sourceWithIds.createOrReplaceTempView("source_with_ids")
      Seq((basicCatalog, basicIdentifier), (atomicCatalog, atomicIdentifier)).foreach {
        case (cat, identifier) =>
          withTable(identifier) {
            spark.sql(s"CREATE TABLE $identifier USING foo AS SELECT * FROM source_with_ids")
            spark.sql(s"REPLACE TABLE $identifier USING foo AS SELECT * FROM source_with_ids")
            val table = cat.loadTable(Identifier.of(Array(), "table_name"))
            table.columns.foreach { col =>
              assert(col.metadataInJSON == null)
              assert(col.id != sourceId)
              col.dataType match {
                case s: StructType =>
                  s.fields.foreach { f =>
                    assert(f.id.forall(_ != sourceId))
                  }
                case _ =>
              }
            }
          }
      }
    }
  }

  Seq("REPLACE", "CREATE OR REPLACE").foreach { cmd =>
    test(s"ReplaceTableAsSelect: do not double execute $cmd on collect()") {
      val basicCatalog = catalog("testcat").asTableCatalog
      val atomicCatalog = catalog("testcat_atomic").asTableCatalog
      val basicIdentifier = "testcat.table_name"
      val atomicIdentifier = "testcat_atomic.table_name"

      Seq((basicCatalog, basicIdentifier), (atomicCatalog, atomicIdentifier)).foreach {
        case (catalog, identifier) =>
          spark.sql(s"CREATE TABLE $identifier USING foo AS SELECT id, data FROM source")
          val originalTable = catalog.loadTable(Identifier.of(Array(), "table_name"))

          val df = spark.sql(s"$cmd TABLE $identifier USING foo AS SELECT id FROM source")

          df.collect()
          df.take(5)
          df.tail(5)
          df.where("true").collect()
          df.where("true").take(5)
          df.where("true").tail(5)

          val replacedTable = catalog.loadTable(Identifier.of(Array(), "table_name"))

          assert(replacedTable != originalTable, "Table should have been replaced.")
          assert(replacedTable.name == identifier)
          assert(replacedTable.partitioning.isEmpty)
          assert(replacedTable.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
          assert(replacedTable.columns sameElements
            Array(ColumnV2.create("id", LongType)))

          val rdd = spark.sparkContext.parallelize(replacedTable.asInstanceOf[InMemoryTable].rows)
          checkAnswer(spark.internalCreateDataFrame(rdd,
            CatalogV2Util.v2ColumnsToStructType(replacedTable.columns)),
            spark.table("source").select("id"))
      }
    }
  }

  test("ReplaceTableAsSelect: Non-atomic catalog drops the table if the write fails.") {
    spark.sql("CREATE TABLE testcat.table_name USING foo AS SELECT id, data FROM source")
    val testCatalog = catalog("testcat").asTableCatalog
    val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
    assert(table.asInstanceOf[InMemoryTable].rows.nonEmpty)

    intercept[Exception] {
      spark.sql("REPLACE TABLE testcat.table_name" +
        s" USING foo TBLPROPERTIES (`${InMemoryBaseTable.SIMULATE_FAILED_WRITE_OPTION}`=true)" +
        s" AS SELECT id FROM source")
    }

    assert(!testCatalog.tableExists(Identifier.of(Array(), "table_name")),
        "Table should have been dropped as a result of the replace.")
  }

  test("ReplaceTableAsSelect: Non-atomic catalog drops the table permanently if the" +
    " subsequent table creation fails.") {
    spark.sql("CREATE TABLE testcat.table_name USING foo AS SELECT id, data FROM source")
    val testCatalog = catalog("testcat").asTableCatalog
    val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
    assert(table.asInstanceOf[InMemoryTable].rows.nonEmpty)

    intercept[Exception] {
      spark.sql("REPLACE TABLE testcat.table_name" +
        s" USING foo" +
        s" TBLPROPERTIES (`${InMemoryTableCatalog.SIMULATE_FAILED_CREATE_PROPERTY}`=true)" +
        s" AS SELECT id FROM source")
    }

    assert(!testCatalog.tableExists(Identifier.of(Array(), "table_name")),
      "Table should have been dropped and failed to be created.")
  }

  test("ReplaceTableAsSelect: Atomic catalog does not drop the table when replace fails.") {
    spark.sql("CREATE TABLE testcat_atomic.table_name USING foo AS SELECT id, data FROM source")
    val testCatalog = catalog("testcat_atomic").asTableCatalog
    val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))

    intercept[Exception] {
      spark.sql("REPLACE TABLE testcat_atomic.table_name" +
        s" USING foo TBLPROPERTIES (`${InMemoryBaseTable.SIMULATE_FAILED_WRITE_OPTION}=true)" +
        s" AS SELECT id FROM source")
    }

    var maybeReplacedTable = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
    assert(maybeReplacedTable === table, "Table should not have changed.")

    intercept[Exception] {
      spark.sql("REPLACE TABLE testcat_atomic.table_name" +
        s" USING foo" +
        s" TBLPROPERTIES (`${InMemoryTableCatalog.SIMULATE_FAILED_CREATE_PROPERTY}`=true)" +
        s" AS SELECT id FROM source")
    }

    maybeReplacedTable = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
    assert(maybeReplacedTable === table, "Table should not have changed.")
  }

  test("ReplaceTable: Erases the table contents and changes the metadata") {
    spark.sql(s"CREATE TABLE testcat.table_name USING $v2Source AS SELECT id, data FROM source")

    val testCatalog = catalog("testcat").asTableCatalog
    val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
    assert(table.asInstanceOf[InMemoryTable].rows.nonEmpty)

    withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> "foo") {
      spark.sql("REPLACE TABLE testcat.table_name (id bigint NOT NULL DEFAULT 41 + 1) USING foo")
      val replaced = testCatalog.loadTable(Identifier.of(Array(), "table_name"))

      assert(replaced.asInstanceOf[InMemoryTable].rows.isEmpty,
        "Replaced table should have no rows after committing.")
      assert(replaced.columns.length === 1,
        "Replaced table should have new schema.")
      val actual = replaced.columns.head
      val expected = ColumnV2.create(
        "id",
        LongType,
        false, /* not nullable */
        null, /* no comment */
        new ColumnDefaultValue(
          "41 + 1",
          LiteralValue(42L, LongType),
          LiteralValue(42L, LongType)),
        null /* no metadata */)
      assert(actual === expected,
        "Replaced table should have new schema with DEFAULT column metadata.")
    }
  }

  test("ReplaceTableAsSelect: CREATE OR REPLACE new table has same behavior as CTAS.") {
    Seq("testcat", "testcat_atomic").foreach { catalogName =>
      spark.sql(
        s"""
           |CREATE TABLE $catalogName.created USING $v2Source
           |AS SELECT id, data FROM source
         """.stripMargin)
      spark.sql(
        s"""
           |CREATE OR REPLACE TABLE $catalogName.replaced USING $v2Source
           |AS SELECT id, data FROM source
         """.stripMargin)

      val testCatalog = catalog(catalogName).asTableCatalog
      val createdTable = testCatalog.loadTable(Identifier.of(Array(), "created"))
      val replacedTable = testCatalog.loadTable(Identifier.of(Array(), "replaced"))

      assert(createdTable.asInstanceOf[InMemoryTable].rows ===
        replacedTable.asInstanceOf[InMemoryTable].rows)
      assert(createdTable.columns === replacedTable.columns)
    }
  }

  test("ReplaceTableAsSelect: REPLACE TABLE throws exception if table does not exist.") {
    Seq("testcat", "testcat_atomic").foreach { catalog =>
      spark.sql(s"CREATE TABLE $catalog.created USING $v2Source AS SELECT id, data FROM source")
      checkError(
        exception = intercept[CannotReplaceMissingTableException] {
          spark.sql(s"REPLACE TABLE $catalog.replaced USING $v2Source " +
            s"AS SELECT id, data FROM source")
        },
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> "`replaced`"))
    }
  }

  test("ReplaceTableAsSelect: REPLACE TABLE throws exception if table is dropped before commit.") {
    import InMemoryTableCatalog._
    spark.sql(s"CREATE TABLE testcat_atomic.created USING $v2Source AS SELECT id, data FROM source")
    checkError(
      exception = intercept[CannotReplaceMissingTableException] {
        spark.sql(s"REPLACE TABLE testcat_atomic.replaced" +
          s" USING $v2Source" +
          s" TBLPROPERTIES (`$SIMULATE_DROP_BEFORE_REPLACE_PROPERTY`=true)" +
          s" AS SELECT id, data FROM source")
      },
      condition = "TABLE_OR_VIEW_NOT_FOUND",
      parameters = Map("relationName" -> "`replaced`"))
  }

  test("CreateTableAsSelect: use v2 plan and session catalog when provider is v2") {
    spark.sql(s"CREATE TABLE table_name USING $v2Source AS SELECT id, data FROM source")

    val testCatalog = catalog(SESSION_CATALOG_NAME).asTableCatalog
    val table = testCatalog.loadTable(Identifier.of(Array("default"), "table_name"))

    assert(table.name == "default.table_name")
    assert(table.partitioning.isEmpty)
    assert(table.properties == withDefaultOwnership(Map("provider" -> v2Source)).asJava)
    assert(table.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType)))

    val rdd = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
    checkAnswer(spark.internalCreateDataFrame(rdd,
      CatalogV2Util.v2ColumnsToStructType(table.columns)),
      spark.table("source"))
  }

  test("CreateTableAsSelect: fail if table exists") {
    spark.sql("CREATE TABLE testcat.table_name USING foo AS SELECT id, data FROM source")

    val testCatalog = catalog("testcat").asTableCatalog

    val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
    assert(table.name == "testcat.table_name")
    assert(table.partitioning.isEmpty)
    assert(table.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
    assert(table.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType)))

    val rdd = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
    checkAnswer(spark.internalCreateDataFrame(rdd,
      CatalogV2Util.v2ColumnsToStructType(table.columns)),
      spark.table("source"))

    // run a second CTAS query that should fail
    checkError(
      exception = intercept[TableAlreadyExistsException] {
        spark.sql("CREATE TABLE testcat.table_name USING bar AS " +
          "SELECT id, data, id as id2 FROM source2")
      },
      condition = "TABLE_OR_VIEW_ALREADY_EXISTS",
      parameters = Map("relationName" -> "`table_name`"))

    // table should not have changed
    val table2 = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
    assert(table2.name == "testcat.table_name")
    assert(table2.partitioning.isEmpty)
    assert(table2.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
    assert(table2.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType)))

    val rdd2 = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
      checkAnswer(spark.internalCreateDataFrame(rdd2,
        CatalogV2Util.v2ColumnsToStructType(table.columns)),
        spark.table("source"))
  }

  test("CreateTableAsSelect: if not exists") {
    spark.sql(
      "CREATE TABLE IF NOT EXISTS testcat.table_name USING foo AS SELECT id, data FROM source")

    val testCatalog = catalog("testcat").asTableCatalog
    val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name == "testcat.table_name")
    assert(table.partitioning.isEmpty)
    assert(table.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
    assert(table.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType)))

    val rdd = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
    checkAnswer(spark.internalCreateDataFrame(rdd,
      CatalogV2Util.v2ColumnsToStructType(table.columns)),
      spark.table("source"))

    spark.sql(
      "CREATE TABLE IF NOT EXISTS testcat.table_name USING foo AS SELECT id, data FROM source2")

    // check that the table contains data from just the first CTAS
    val rdd2 = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
    checkAnswer(spark.internalCreateDataFrame(rdd2,
      CatalogV2Util.v2ColumnsToStructType(table.columns)),
      spark.table("source"))
  }

  test("CreateTableAsSelect: if not exists on an existing table returns zero counts") {
    // testcat_atomic is a staging catalog
    Seq("testcat", "testcat_atomic").foreach { catalogName =>
      val t = s"$catalogName.table_name"
      withTable(t) {
        checkAnswer(
          sql(s"CREATE TABLE IF NOT EXISTS $t USING foo AS SELECT id, data FROM source"),
          Row(3L, 3L))
        checkAnswer(
          sql(s"CREATE TABLE IF NOT EXISTS $t USING foo AS SELECT id, data FROM source2"),
          Row(0L, 0L))
        checkAnswer(spark.table(t), spark.table("source"))
      }
    }
  }

  test("ReplaceTableAsSelect: a non-staging catalog returns the counts") {
    val t = "testcat.table_name"
    withSQLConf(SQLConf.LEGACY_EMPTY_V2_WRITE_COMMAND_OUTPUT.key -> "false") {
      withTable(t) {
        sql(s"CREATE TABLE $t USING foo AS SELECT id, data FROM source2")
        val result = sql(s"REPLACE TABLE $t USING foo AS SELECT id, data FROM source")
        assert(result.schema === StructType(Seq(
          StructField("num_affected_rows", LongType, nullable = false),
          StructField("num_inserted_rows", LongType, nullable = false))))
        checkAnswer(result, Row(3L, 3L))
        checkAnswer(spark.table(t), spark.table("source"))
      }
    }
  }

  test("legacy DSv2 command output is empty") {
    val t = "legacyrow.t"
    val ctas = "testcat.legacy_ctas"
    val atomic = "testcat_atomic.legacy_ctas"
    withSQLConf(
        SQLConf.LEGACY_EMPTY_V2_WRITE_COMMAND_OUTPUT.key -> "true",
        "spark.sql.catalog.legacyrow" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      withTable(t, ctas, atomic) {
        def checkCommand(statement: String, table: String, expected: Row*): Unit = {
          val result = sql(statement)
          assert(result.schema.isEmpty, statement)
          checkAnswer(result, Seq.empty[Row])
          checkAnswer(spark.table(table), expected)
        }

        checkCommand(s"CREATE TABLE $t AS SELECT 1 AS pk, 'a' AS dep", t, Row(1, "a"))
        checkCommand(s"INSERT INTO $t VALUES (2, 'b')", t, Row(1, "a"), Row(2, "b"))
        checkCommand(s"INSERT OVERWRITE $t VALUES (3, 'c'), (4, 'd')",
          t, Row(3, "c"), Row(4, "d"))
        checkCommand(s"UPDATE $t SET dep = 'e' WHERE pk = 3", t, Row(3, "e"), Row(4, "d"))
        checkCommand(s"DELETE FROM $t WHERE pk < 4", t, Row(4, "d"))
        checkCommand(
          s"""MERGE INTO $t AS target
             |USING (SELECT * FROM VALUES (4, 'f'), (5, 'g') AS s(pk, dep)) AS source
             |ON target.pk = source.pk
             |WHEN MATCHED THEN UPDATE SET *
             |WHEN NOT MATCHED THEN INSERT *""".stripMargin,
          t, Row(4, "f"), Row(5, "g"))
        checkCommand(s"REPLACE TABLE $t AS SELECT 6 AS pk, 'h' AS dep", t, Row(6, "h"))
        checkCommand(s"DELETE FROM $t", t)

        checkCommand(s"CREATE TABLE $ctas AS SELECT 1 AS id", ctas, Row(1))
        checkCommand(s"CREATE TABLE IF NOT EXISTS $ctas AS SELECT 2 AS id", ctas, Row(1))
        checkCommand(s"CREATE TABLE $atomic AS SELECT 1 AS id", atomic, Row(1))
        checkCommand(s"CREATE TABLE IF NOT EXISTS $atomic AS SELECT 2 AS id", atomic, Row(1))
        checkCommand(s"REPLACE TABLE $atomic AS SELECT 3 AS id", atomic, Row(3))
      }
    }
  }

  test("CreateTableAsSelect: use default catalog for v2 sources when default catalog is set") {
    spark.conf.set(SQLConf.DEFAULT_CATALOG.key, "testcat")

    val df = spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"))).toDF("id", "data")
    df.createOrReplaceTempView("source")

    // setting the default catalog breaks the reference to source because the default catalog is
    // used and AsTableIdentifier no longer matches
    spark.sql(s"CREATE TABLE table_name USING foo AS SELECT id, data FROM source")

    val testCatalog = catalog("testcat").asTableCatalog
    val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name == "testcat.table_name")
    assert(table.partitioning.isEmpty)
    assert(table.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
    assert(table.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType)))

    val rdd = sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
    checkAnswer(spark.internalCreateDataFrame(rdd,
      CatalogV2Util.v2ColumnsToStructType(table.columns)),
      spark.table("source"))
  }

  test("CreateTableAsSelect: v2 session catalog can load v1 source table") {
    // use the default v2 session catalog.
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")

    val df = spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"))).toDF("id", "data")
    df.createOrReplaceTempView("source")

    sql(s"CREATE TABLE table_name USING parquet AS SELECT id, data FROM source")

    checkAnswer(sql(s"TABLE default.table_name"), spark.table("source"))
    // The fact that the following line doesn't throw an exception means, the session catalog
    // can load the table.
    val t = catalog(SESSION_CATALOG_NAME).asTableCatalog
      .loadTable(Identifier.of(Array("default"), "table_name"))
    assert(t.isInstanceOf[V1Table], "V1 table wasn't returned as an unresolved table")
  }

  test("CreateTableAsSelect: nullable schema") {
    registerCatalog("testcat_nullability", classOf[ReserveSchemaNullabilityCatalog])

    val basicCatalog = catalog("testcat").asTableCatalog
    val atomicCatalog = catalog("testcat_atomic").asTableCatalog
    val reserveNullabilityCatalog = catalog("testcat_nullability").asTableCatalog
    val basicIdentifier = "testcat.table_name"
    val atomicIdentifier = "testcat_atomic.table_name"
    val reserveNullabilityIdentifier = "testcat_nullability.table_name"

    Seq(
      (basicCatalog, basicIdentifier, true),
      (atomicCatalog, atomicIdentifier, true),
      (reserveNullabilityCatalog, reserveNullabilityIdentifier, false)).foreach {
      case (catalog, identifier, nullable) =>
        spark.sql(s"CREATE TABLE $identifier USING foo AS SELECT 1 i")

        val table = catalog.loadTable(Identifier.of(Array(), "table_name"))

        assert(table.name == identifier)
        assert(table.partitioning.isEmpty)
        assert(table.properties == withDefaultOwnership(Map("provider" -> "foo")).asJava)
        assert(table.columns sameElements Array(ColumnV2.create("i", IntegerType, nullable)))

        val rdd = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
        checkAnswer(spark.internalCreateDataFrame(rdd,
          CatalogV2Util.v2ColumnsToStructType(table.columns)),
          Row(1))

        def insertNullValueAndCheck(): Unit = {
          sql(s"INSERT INTO $identifier SELECT CAST(null AS INT)")
          val rdd2 = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
          checkAnswer(spark.internalCreateDataFrame(rdd2,
            CatalogV2Util.v2ColumnsToStructType(table.columns)),
            Seq(Row(1), Row(null)))
        }
        if (nullable) {
          insertNullValueAndCheck()
        } else {
          val exception = intercept[SparkRuntimeException] {
            insertNullValueAndCheck()
          }
          assert(exception.getCondition == "NOT_NULL_ASSERT_VIOLATION")
        }
    }
  }

  // TODO: ignored by SPARK-31707, restore the test after create table syntax unification
  ignore("CreateTableAsSelect: without USING clause") {
    // use the default v2 session catalog.
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")
    val testCatalog = catalog("testcat").asTableCatalog

    sql("CREATE TABLE testcat.t1 AS SELECT 1 i")
    val t1 = testCatalog.loadTable(Identifier.of(Array(), "t1"))
    // Spark shouldn't set the default provider for catalog plugins.
    assert(!t1.properties.containsKey(TableCatalog.PROP_PROVIDER))

    sql("CREATE TABLE t2 AS SELECT 1 i")
    val t2 = spark.sessionState.catalogManager.v2SessionCatalog.asTableCatalog
      .loadTable(Identifier.of(Array("default"), "t2")).asInstanceOf[V1Table]
    // Spark should set the default provider as DEFAULT_DATA_SOURCE_NAME for the session catalog.
    assert(t2.v1Table.provider == Some(conf.defaultDataSourceName))
  }

  test("SPARK-34039: ReplaceTable (atomic or non-atomic) should invalidate cache") {
    Seq("testcat.ns.t", "testcat_atomic.ns.t").foreach { t =>
      val view = "view"
      withTable(t) {
        withTempView(view) {
          sql(s"CREATE TABLE $t USING foo AS SELECT id, data FROM source")
          sql(s"CACHE TABLE $view AS SELECT id FROM $t")
          checkAnswer(sql(s"SELECT * FROM $t"), spark.table("source"))
          checkAnswer(sql(s"SELECT * FROM $view"), spark.table("source").select("id"))

          val oldView = spark.table(view)
          assert(spark.sharedState.cacheManager.numCachedEntries == 1)
          sql(s"REPLACE TABLE $t (a bigint) USING foo")
          // it is no longer valid to materialize oldView as underlying
          // query execution captured original table before replace
          // yet cache invalidation must work correctly
          val e = intercept[AnalysisException] { oldView.collect() }
          assert(e.message.contains("Table ID has changed"))
          assert(spark.sharedState.cacheManager.isEmpty)
        }
      }
    }
  }

  test("SPARK-33492: ReplaceTableAsSelect (atomic or non-atomic) should invalidate cache") {
    Seq("testcat.ns.t", "testcat_atomic.ns.t").foreach { t =>
      val view = "view"
      withTable(t) {
        withTempView(view) {
          sql(s"CREATE TABLE $t USING foo AS SELECT id, data FROM source")
          sql(s"CACHE TABLE $view AS SELECT id FROM $t")
          checkAnswer(sql(s"SELECT * FROM $t"), spark.table("source"))
          checkAnswer(sql(s"SELECT * FROM $view"), spark.table("source").select("id"))

          sql(s"REPLACE TABLE $t USING foo AS SELECT id FROM source")
          assert(spark.sharedState.cacheManager.lookupCachedData(spark.table(view)).isEmpty)
        }
      }
    }
  }

  test("SPARK-33492: AppendData should refresh cache") {
    import testImplicits._

    val t = "testcat.ns.t"
    val view = "view"
    withTable(t) {
      withTempView(view) {
        Seq((1, "a")).toDF("i", "j").write.saveAsTable(t)
        sql(s"CACHE TABLE $view AS SELECT i FROM $t")
        checkAnswer(sql(s"SELECT * FROM $t"), Row(1, "a") :: Nil)
        checkAnswer(sql(s"SELECT * FROM $view"), Row(1) :: Nil)

        Seq((2, "b")).toDF("i", "j").write.mode(SaveMode.Append).saveAsTable(t)

        assert(spark.sharedState.cacheManager.lookupCachedData(spark.table(view)).isDefined)
        checkAnswer(sql(s"SELECT * FROM $t"), Row(1, "a") :: Row(2, "b") :: Nil)
        checkAnswer(sql(s"SELECT * FROM $view"), Row(1) :: Row(2) :: Nil)
      }
    }
  }

  test("SPARK-33492: OverwriteByExpression should refresh cache") {
    val t = "testcat.ns.t"
    val view = "view"
    withTable(t) {
      withTempView(view) {
        sql(s"CREATE TABLE $t USING foo AS SELECT id, data FROM source")
        sql(s"CACHE TABLE $view AS SELECT id FROM $t")
        checkAnswer(sql(s"SELECT * FROM $t"), spark.table("source"))
        checkAnswer(sql(s"SELECT * FROM $view"), spark.table("source").select("id"))

        sql(s"INSERT OVERWRITE TABLE $t VALUES (1, 'a')")

        assert(spark.sharedState.cacheManager.lookupCachedData(spark.table(view)).isDefined)
        checkAnswer(sql(s"SELECT * FROM $t"), Row(1, "a") :: Nil)
        checkAnswer(sql(s"SELECT * FROM $view"), Row(1) :: Nil)
      }
    }
  }

  test("SPARK-33492: OverwritePartitionsDynamic should refresh cache") {
    import testImplicits._

    val t = "testcat.ns.t"
    val view = "view"
    withTable(t) {
      withTempView(view) {
        Seq((1, "a", 1)).toDF("i", "j", "k").write.partitionBy("k") saveAsTable(t)
        sql(s"CACHE TABLE $view AS SELECT i FROM $t")
        checkAnswer(sql(s"SELECT * FROM $t"), Row(1, "a", 1) :: Nil)
        checkAnswer(sql(s"SELECT * FROM $view"), Row(1) :: Nil)

        Seq((2, "b", 1)).toDF("i", "j", "k").writeTo(t).overwritePartitions()

        assert(spark.sharedState.cacheManager.lookupCachedData(spark.table(view)).isDefined)
        checkAnswer(sql(s"SELECT * FROM $t"), Row(2, "b", 1) :: Nil)
        checkAnswer(sql(s"SELECT * FROM $view"), Row(2) :: Nil)
      }
    }
  }

  test("SPARK-63425: INSERT OVERWRITE in dynamic mode overwrites by expression only for " +
      "a fully static spec") {
    def analyzedWrite(sqlText: String): LogicalPlan = {
      val plan = spark.sessionState.sqlParser.parsePlan(sqlText)
      spark.sessionState.executePlan(plan, CommandExecutionMode.SKIP).analyzed
    }
    def assertStatic(sqlText: String): Unit = analyzedWrite(sqlText) match {
      case _: OverwriteByExpression =>
      case other => fail(s"Expected OverwriteByExpression for $sqlText, but got:\n$other")
    }
    def assertDynamic(sqlText: String): Unit = analyzedWrite(sqlText) match {
      case _: OverwritePartitionsDynamic =>
      case other => fail(s"Expected OverwritePartitionsDynamic for $sqlText, but got:\n$other")
    }

    val part = "testcat.ns.part"
    val withTransform = "testcat.ns.with_transform"
    val unpartitioned = "testcat.ns.unpartitioned"
    withTable(part, withTransform, unpartitioned) {
      sql(s"CREATE TABLE $part (id bigint, data string, p int) USING foo PARTITIONED BY (data, p)")
      sql(s"CREATE TABLE $withTransform (id bigint, ts timestamp, p int) USING foo " +
        "PARTITIONED BY (p, days(ts))")
      sql(s"CREATE TABLE $unpartitioned (id bigint, data string) USING foo")
      withSQLConf(PARTITION_OVERWRITE_MODE.key -> PartitionOverwriteMode.DYNAMIC.toString) {
        assertStatic(s"INSERT OVERWRITE $part PARTITION (data = 'a', p = 1) SELECT 1L")
        assertStatic(s"INSERT OVERWRITE $part PARTITION (P = 1, DATA = 'a') SELECT 1L")
        assertDynamic(s"INSERT OVERWRITE $part PARTITION (data = 'a', p) SELECT 1L, 1")
        assertDynamic(s"INSERT OVERWRITE $part PARTITION (p = 1) SELECT 1L, 'a'")
        assertDynamic(s"INSERT OVERWRITE $part PARTITION (data = '', p = 1) SELECT 1L")
        assertStatic(s"INSERT OVERWRITE $part PARTITION (data = NULL, p = 1) SELECT 1L")
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          assertDynamic(s"INSERT OVERWRITE $part PARTITION (data = 'a', p = 'bad') SELECT 1L")
        }
        assertDynamic(s"INSERT OVERWRITE $withTransform PARTITION (p = 1) " +
          "SELECT 1L, timestamp'2026-10-01 01:00:00'")
        assertDynamic(s"INSERT OVERWRITE $unpartitioned SELECT 1L, 'a'")
        withSQLConf(SQLConf.LEGACY_V2_DYNAMIC_OVERWRITE_WITH_STATIC_PARTITION_SPEC.key -> "true") {
          assertDynamic(s"INSERT OVERWRITE $part PARTITION (data = 'a', p = 1) SELECT 1L")
        }
      }
    }

    withSQLConf("spark.sql.catalog.dynonly" -> classOf[DynamicOverwriteOnlyCatalog].getName) {
      val noFilterOverwrite = "dynonly.ns.no_filter_overwrite"
      withTable(noFilterOverwrite) {
        sql(s"CREATE TABLE $noFilterOverwrite (id bigint, p int) USING foo PARTITIONED BY (p)")
        withSQLConf(PARTITION_OVERWRITE_MODE.key -> PartitionOverwriteMode.DYNAMIC.toString) {
          assertDynamic(s"INSERT OVERWRITE $noFilterOverwrite PARTITION (p = 1) SELECT 1L")
        }
      }
    }
  }

  test("SPARK-34947: micro batch streaming write should invalidate cache") {
    import testImplicits._

    val t = "testcat.ns.t"
    withTable(t) {
      withTempDir { checkpointDir =>
        sql(s"CREATE TABLE $t (id bigint, data string) USING foo")
        sql(s"INSERT INTO $t VALUES (1L, 'a')")
        sql(s"CACHE TABLE $t")

        val inputData = MemoryStream[(Long, String)]
        val df = inputData.toDF().toDF("id", "data")
        val query = df
          .writeStream
          .option("checkpointLocation", checkpointDir.getAbsolutePath)
          .toTable(t)

        val newData = Seq((2L, "b"))
        inputData.addData(newData)
        query.processAllAvailable()
        query.stop()

        assert(!spark.catalog.isCached("testcat.ns.t"))
        checkAnswer(sql(s"SELECT * FROM $t"), Row(1L, "a") :: Row(2L, "b") :: Nil)
      }
    }
  }

  test("Relation: basic") {
    val t1 = "testcat.ns1.ns2.tbl"
    withTable(t1) {
      sql(s"CREATE TABLE $t1 USING foo AS SELECT id, data FROM source")
      checkAnswer(sql(s"TABLE $t1"), spark.table("source"))
      checkAnswer(sql(s"SELECT * FROM $t1"), spark.table("source"))
    }
  }

  test("Relation: SparkSession.table()") {
    val t1 = "testcat.ns1.ns2.tbl"
    withTable(t1) {
      sql(s"CREATE TABLE $t1 USING foo AS SELECT id, data FROM source")
      checkAnswer(spark.table(s"$t1"), spark.table("source"))
    }
  }

  test("Relation: CTE") {
    val t1 = "testcat.ns1.ns2.tbl"
    withTable(t1) {
      sql(s"CREATE TABLE $t1 USING foo AS SELECT id, data FROM source")
      checkAnswer(
        sql(s"""
          |WITH cte AS (SELECT * FROM $t1)
          |SELECT * FROM cte
        """.stripMargin),
        spark.table("source"))
    }
  }

  test("Relation: view text") {
    val t1 = "testcat.ns1.ns2.tbl"
    val v1 = "view1"
    withTable(t1) {
      withView(v1) {
        sql(s"CREATE TABLE $t1 USING foo AS SELECT id, data FROM source")
        sql(s"CREATE VIEW $v1 AS SELECT * from $t1")
        checkAnswer(sql(s"TABLE $v1"), spark.table("source"))
      }
    }
  }

  test("Relation: join tables in 2 catalogs") {
    val t1 = "testcat.ns1.ns2.tbl"
    val t2 = "testcat2.v2tbl"
    withTable(t1, t2) {
      sql(s"CREATE TABLE $t1 USING foo AS SELECT id, data FROM source")
      sql(s"CREATE TABLE $t2 USING foo AS SELECT id, data FROM source2")
      val df1 = spark.table("source")
      val df2 = spark.table("source2")
      val df_joined = df1.join(df2).where(df1("id") + 1 === df2("id"))
      checkAnswer(
        sql(s"""
          |SELECT *
          |FROM $t1 t1, $t2 t2
          |WHERE t1.id + 1 = t2.id
        """.stripMargin),
        df_joined)
    }
  }

  test("qualified column names for v2 tables") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, point struct<x: bigint, y: bigint>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, (10, 20))")

      def check(tbl: String): Unit = {
        checkAnswer(
          sql(s"SELECT testcat.ns1.ns2.tbl.id, testcat.ns1.ns2.tbl.point.x FROM $tbl"),
          Row(1, 10))
        checkAnswer(sql(s"SELECT ns1.ns2.tbl.id, ns1.ns2.tbl.point.x FROM $tbl"), Row(1, 10))
        checkAnswer(sql(s"SELECT ns2.tbl.id, ns2.tbl.point.x FROM $tbl"), Row(1, 10))
        checkAnswer(sql(s"SELECT tbl.id, tbl.point.x FROM $tbl"), Row(1, 10))
      }

      // Test with qualified table name "testcat.ns1.ns2.tbl".
      check(t)

      // Test if current catalog and namespace is respected in column resolution.
      sql("USE testcat.ns1.ns2")
      check("tbl")

      checkError(
        exception = analysisException(s"SELECT ns1.ns2.ns3.tbl.id from $t"),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map(
          "objectName" -> "`ns1`.`ns2`.`ns3`.`tbl`.`id`",
          "proposal" -> "`testcat`.`ns1`.`ns2`.`tbl`.`id`, `testcat`.`ns1`.`ns2`.`tbl`.`point`"),
        context = ExpectedContext(
          fragment = "ns1.ns2.ns3.tbl.id",
          start = 7,
          stop = 24))
    }
  }

  test("qualified column names for v1 tables") {
    Seq(true, false).foreach { useV1Table =>
      val format = if (useV1Table) "json" else v2Format
      if (useV1Table) {
        // use the default v2 session catalog.
        spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")
      } else {
        spark.conf.set(
          V2_SESSION_CATALOG_IMPLEMENTATION, classOf[InMemoryTableSessionCatalog].getName)
      }

      withTable("t") {
        sql(s"CREATE TABLE t USING $format AS SELECT 1 AS i")
        checkAnswer(sql("select i from t"), Row(1))
        checkAnswer(sql("select t.i from t"), Row(1))
        checkAnswer(sql("select default.t.i from t"), Row(1))
        checkAnswer(sql("select spark_catalog.default.t.i from t"), Row(1))
        checkAnswer(sql("select t.i from spark_catalog.default.t"), Row(1))
        checkAnswer(sql("select default.t.i from spark_catalog.default.t"), Row(1))
        checkAnswer(sql("select spark_catalog.default.t.i from spark_catalog.default.t"), Row(1))
      }
    }
  }

  test("InsertInto: append - across catalog") {
    val t1 = "testcat.ns1.ns2.tbl"
    val t2 = "testcat2.db.tbl"
    withTable(t1, t2) {
      sql(s"CREATE TABLE $t1 USING foo AS SELECT * FROM source")
      sql(s"CREATE TABLE $t2 (id bigint, data string) USING foo")
      sql(s"INSERT INTO $t2 SELECT * FROM $t1")
      checkAnswer(spark.table(t2), spark.table("source"))
    }
  }

  test("insertInto: append by name") {
    import testImplicits._
    val t1 = "tbl"
    withTable(t1) {
      sql(s"CREATE TABLE $t1 (id bigint, data string) USING $v2Format")
      val df = Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("id", "data")
      sql(s"INSERT INTO $t1(id, data) VALUES(1L, 'a')")
      // Can be in a different order
      sql(s"INSERT INTO $t1(data, id) VALUES('b', 2L)")
      // Can be casted automatically
      sql(s"INSERT INTO $t1(data, id) VALUES('c', 3)")
      verifyTable(t1, df)
      // Missing columns
      checkError(
        exception = analysisException(s"INSERT INTO $t1 VALUES(4)"),
        condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`tbl`",
          "tableColumns" -> "`id`, `data`",
          "dataColumns" -> "`col1`"
        )
      )
      // Duplicate columns
      checkError(
        exception = analysisException(s"INSERT INTO $t1(data, data) VALUES(5)"),
        condition = "COLUMN_ALREADY_EXISTS",
        parameters = Map("columnName" -> "`data`"))
    }
  }

  test("insertInto: overwrite by name") {
    import testImplicits._
    val t1 = "tbl"
    withTable(t1) {
      sql(s"CREATE TABLE $t1 (id bigint, data string) USING $v2Format")
      sql(s"INSERT OVERWRITE $t1(id, data) VALUES(1L, 'a')")
      verifyTable(t1, Seq((1L, "a")).toDF("id", "data"))
      // Can be in a different order
      sql(s"INSERT OVERWRITE $t1(data, id) VALUES('b', 2L)")
      verifyTable(t1, Seq((2L, "b")).toDF("id", "data"))
      // Can be casted automatically
      sql(s"INSERT OVERWRITE $t1(data, id) VALUES('c', 3)")
      verifyTable(t1, Seq((3L, "c")).toDF("id", "data"))
      // Missing columns
      checkError(
        exception = analysisException(s"INSERT OVERWRITE $t1 VALUES(4)"),
        condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`tbl`",
          "tableColumns" -> "`id`, `data`",
          "dataColumns" -> "`col1`"
        )
      )
      // Duplicate columns
      checkError(
        exception = analysisException(s"INSERT OVERWRITE $t1(data, data) VALUES(5)"),
        condition = "COLUMN_ALREADY_EXISTS",
        parameters = Map("columnName" -> "`data`"))
    }
  }

  dynamicOverwriteTest("insertInto: dynamic overwrite by name") {
    import testImplicits._
    val t1 = "tbl"
    withTable(t1) {
      sql(s"CREATE TABLE $t1 (id bigint, data string, data2 string) " +
        s"USING $v2Format PARTITIONED BY (id)")
      sql(s"INSERT OVERWRITE $t1(id, data, data2) VALUES(1L, 'a', 'b')")
      verifyTable(t1, Seq((1L, "a", "b")).toDF("id", "data", "data2"))
      // Can be in a different order
      sql(s"INSERT OVERWRITE $t1(data, data2, id) VALUES('b', 'd', 2L)")
      verifyTable(t1, Seq((1L, "a", "b"), (2L, "b", "d")).toDF("id", "data", "data2"))
      // Can be casted automatically
      sql(s"INSERT OVERWRITE $t1(data, data2, id) VALUES('c', 'e', 1)")
      verifyTable(t1, Seq((1L, "c", "e"), (2L, "b", "d")).toDF("id", "data", "data2"))
      // Missing columns
      checkError(
        exception = analysisException(s"INSERT OVERWRITE $t1 VALUES('a', 4)"),
        condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`tbl`",
          "tableColumns" -> "`id`, `data`, `data2`",
          "dataColumns" -> "`col1`, `col2`"
        )
      )
      // Duplicate columns
      checkError(
        exception = analysisException(s"INSERT OVERWRITE $t1(data, data) VALUES(5)"),
        condition = "COLUMN_ALREADY_EXISTS",
        parameters = Map("columnName" -> "`data`"))
    }
  }

  test("SPARK-62609: a static UUID partition uses the declared partition type") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val id = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
      val compact = "00112233445566778899AABBCCDDEEFF"
      val t = "testcat.uuid_partition"
      withTable(t) {
        sql(s"CREATE TABLE $t (i BIGINT, p UUID) PARTITIONED BY (p)")
        for (policy <- Seq("ANSI", "STRICT")) {
          withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> policy) {
            val e = intercept[SparkRuntimeException] {
              sql(s"INSERT INTO $t PARTITION (p='not-a-uuid') SELECT 1L")
            }
            assert(e.getCondition == "CAST_INVALID_INPUT", e)
            checkAnswer(sql(s"SELECT * FROM $t"), Nil)
          }
        }
        sql(s"INSERT INTO $t PARTITION (p='$compact') SELECT 1L")
        checkAnswer(sql(s"SELECT * FROM $t"), Row(1L, id))
        intercept[AnalysisException] {
          sql(s"INSERT INTO $t SELECT 2L, '$compact'")
        }
      }
    }
  }

  test("insertInto: static partition column name should not be used in the column list") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c string) USING $v2Format PARTITIONED BY (c)")
      checkError(
        exception = analysisException("INSERT OVERWRITE t PARTITION (c='1') (c) VALUES ('2')"),
        condition = "STATIC_PARTITION_COLUMN_IN_INSERT_COLUMN_LIST",
        parameters = Map("staticName" -> "c"))
    }
  }

  test("SPARK-61935: insert checks NOT NULL for a Scala UDF with a primitive input") {
    import testImplicits._
    val t = "testcat.tbl"
    withTable(t) {
      withTempView("source") {
        withUserDefinedFunction("plus1" -> true) {
          // the UDF is not nullable, but it returns NULL for NULL input as its input is primitive
          spark.udf.register("plus1", (x: Int) => x + 1)
          sql(s"CREATE TABLE $t (id INT NOT NULL, data INT NOT NULL) USING foo")
          Seq((1, Some(10)), (2, None)).toDF("id", "data").createOrReplaceTempView("source")

          sql(s"INSERT INTO $t SELECT id, plus1(data) FROM source WHERE id = 1")
          checkAnswer(spark.table(t), Row(1, 11))

          val e = intercept[SparkRuntimeException] {
            sql(s"INSERT INTO $t SELECT id, plus1(data) FROM source")
          }
          assert(e.getCondition == "NOT_NULL_ASSERT_VIOLATION")
        }
      }
    }
  }

  test("SPARK-62051: insert a VALUES list evaluated at runtime with a nullable cast") {
    val t = "testcat.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (ts TIMESTAMP_NTZ NOT NULL, r DOUBLE) USING foo")
      // `rand()` makes the VALUES list evaluated at runtime, and the cast of `current_date()` to
      // TIMESTAMP_NTZ is nullable
      sql(s"INSERT INTO $t VALUES (current_date(), rand()), " +
        "(TIMESTAMP_NTZ'2020-01-01 00:00:00', 1.0D)")
      checkAnswer(spark.table(t).selectExpr("ts IS NULL"), Row(false) :: Row(false) :: Nil)
    }
  }

  test("ShowViews: using v1 catalog, db name with multipartIdentifier ('a.b') is not allowed.") {
    checkError(
      exception = analysisException("SHOW VIEWS FROM a.b"),
      condition = "NESTED_DATABASE_UNSUPPORTED_BY_V1_SESSION_CATALOG",
      parameters = Map("namespace" -> "`a`.`b`"))
  }

  test("ShowViews: using v2 catalog, command not supported.") {
    checkError(
      exception = analysisException("SHOW VIEWS FROM testcat"),
      condition = "MISSING_CATALOG_ABILITY.VIEWS",
      parameters = Map("plugin" -> "testcat"))
  }

  test("create/replace/alter table - reserved properties") {
    import TableCatalog._
    val keyParameters = Map[String, String](
      PROP_PROVIDER -> "please use the USING clause to specify it",
      PROP_LOCATION -> "please use the LOCATION clause to specify it",
      PROP_OWNER -> "it will be set to the current user",
      PROP_EXTERNAL -> "please use CREATE EXTERNAL TABLE"
    )
    val excludedProperties = Set(TableCatalog.PROP_COMMENT, TableCatalog.PROP_COLLATION)
    val tableLegacyProperties = CatalogV2Util.TABLE_RESERVED_PROPERTIES
      .filterNot(excludedProperties.contains)

    withSQLConf((SQLConf.LEGACY_PROPERTY_NON_RESERVED.key, "false")) {
      tableLegacyProperties.foreach { key =>
        Seq("OPTIONS", "TBLPROPERTIES").foreach { clause =>
          Seq("CREATE", "REPLACE").foreach { action =>
            val sqlText = s"$action TABLE testcat.reservedTest (key int) " +
              s"USING foo $clause ('$key'='bar')"
            checkError(
              exception = intercept[ParseException] {
                sql(sqlText)
              },
              condition = "UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY",
              parameters = Map(
                "property" -> key,
                "msg" -> keyParameters.getOrElse(
                  key, "please remove it from the TBLPROPERTIES list.")),
              context = ExpectedContext(
                fragment = sqlText,
                start = 0,
                stop = 58 + key.length + clause.length + action.length))
          }
        }

        val sql1 = s"ALTER TABLE testcat.reservedTest SET TBLPROPERTIES ('$key'='bar')"
        checkError(
          exception = intercept[ParseException] {
            sql(sql1)
          },
          condition = "UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY",
          parameters = Map(
            "property" -> key,
            "msg" -> keyParameters.getOrElse(
              key, "please remove it from the TBLPROPERTIES list.")),
          context = ExpectedContext(
            fragment = sql1,
            start = 0,
            stop = 60 + key.length))

        val sql2 = s"ALTER TABLE testcat.reservedTest UNSET TBLPROPERTIES ('$key')"
        checkError(
          exception = intercept[ParseException] {
            sql(sql2)
          },
          condition = "UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY",
          parameters = Map(
            "property" -> key,
            "msg" -> keyParameters.getOrElse(
              key, "please remove it from the TBLPROPERTIES list.")),
          context = ExpectedContext(
            fragment = sql2,
            start = 0,
            stop = 56 + key.length))
      }
    }
    withSQLConf((SQLConf.LEGACY_PROPERTY_NON_RESERVED.key, "true")) {
      tableLegacyProperties.foreach { key =>
        Seq("OPTIONS", "TBLPROPERTIES").foreach { clause =>
          withTable("testcat.reservedTest") {
            Seq("CREATE", "REPLACE").foreach { action =>
              sql(s"$action TABLE testcat.reservedTest (key int) USING foo $clause ('$key'='bar')")
              val tableCatalog = catalog("testcat").asTableCatalog
              val identifier = Identifier.of(Array(), "reservedTest")
              val originValue = tableCatalog.loadTable(identifier).properties().get(key)
              assert(originValue != "bar", "reserved properties should not have side effects")
              sql(s"ALTER TABLE testcat.reservedTest SET TBLPROPERTIES ('$key'='newValue')")
              assert(tableCatalog.loadTable(identifier).properties().get(key) == originValue,
                "reserved properties should not have side effects")
              sql(s"ALTER TABLE testcat.reservedTest UNSET TBLPROPERTIES ('$key')")
              assert(tableCatalog.loadTable(identifier).properties().get(key) == originValue,
                "reserved properties should not have side effects")
            }
          }
        }
      }
    }
  }

  test("create/replace - path property") {
    Seq("true", "false").foreach { conf =>
      withSQLConf((SQLConf.LEGACY_PROPERTY_NON_RESERVED.key, conf)) {
        withTable("testcat.reservedTest") {
          Seq("CREATE", "REPLACE").foreach { action =>
            val sql1 = s"$action TABLE testcat.reservedTest USING foo LOCATION 'foo' OPTIONS" +
              s" ('path'='bar')"
            checkError(
              exception = intercept[ParseException] {
                sql(sql1)
              },
              condition = "DUPLICATE_TABLE_PATH",
              sqlState = "42613",
              parameters = Map("pathOne" -> "foo", "pathTwo" -> "bar"),
              context = ExpectedContext(
                fragment = sql1,
                start = 0,
                stop = 74 + action.length))

            val sql2 = s"$action TABLE testcat.reservedTest USING foo OPTIONS" +
              s" ('path'='foo', 'PaTh'='bar')"
            checkError(
              exception = intercept[ParseException] {
                sql(sql2)
              },
              condition = "DUPLICATE_TABLE_PATH",
              sqlState = "42613",
              parameters = Map("pathOne" -> "foo", "pathTwo" -> "bar"),
              context = ExpectedContext(
                fragment = sql2,
                start = 0,
                stop = 73 + action.length))

            sql(s"$action TABLE testcat.reservedTest USING foo LOCATION 'foo' TBLPROPERTIES" +
              s" ('path'='bar', 'Path'='noop')")
            val tableCatalog = catalog("testcat").asTableCatalog
            val identifier = Identifier.of(Array(), "reservedTest")
            val location = tableCatalog.loadTable(identifier).properties()
              .get(TableCatalog.PROP_LOCATION)
            assert(location == "foo", "path as a table property should not have side effects")
            assert(tableCatalog.loadTable(identifier).properties().get("path") == "bar",
              "path as a table property should not have side effects")
            assert(tableCatalog.loadTable(identifier).properties().get("Path") == "noop",
              "path as a table property should not have side effects")
          }
        }
      }
    }
  }

  test("Use: basic tests with USE statements") {
    val catalogManager = spark.sessionState.catalogManager

    // Validate the initial current catalog and namespace.
    assertCurrentCatalog(SESSION_CATALOG_NAME)
    assert(catalogManager.currentNamespace === Array("default"))

    // The following implicitly creates namespaces.
    sql("CREATE TABLE testcat.ns1.ns1_1.table (id bigint) USING foo")
    sql("CREATE TABLE testcat2.ns2.ns2_2.table (id bigint) USING foo")
    sql("CREATE TABLE testcat2.ns3.ns3_3.table (id bigint) USING foo")
    sql("CREATE TABLE testcat2.testcat.table (id bigint) USING foo")
    sql("CREATE TABLE testcat2.testcat.ns1.ns1_1.table (id bigint) USING foo")

    // Catalog is resolved to 'testcat'.
    sql("USE testcat.ns1.ns1_1")
    assertCurrentCatalog("testcat")
    assert(catalogManager.currentNamespace === Array("ns1", "ns1_1"))

    // Catalog is resolved to 'testcat2'.
    sql("USE testcat2.ns2.ns2_2")
    assertCurrentCatalog("testcat2")
    assert(catalogManager.currentNamespace === Array("ns2", "ns2_2"))

    // Only the namespace is changed.
    sql("USE ns3.ns3_3")
    assertCurrentCatalog("testcat2")
    assert(catalogManager.currentNamespace === Array("ns3", "ns3_3"))

    // Only the namespace is changed (explicit).
    sql("USE NAMESPACE testcat")
    assertCurrentCatalog("testcat2")
    assert(catalogManager.currentNamespace === Array("testcat"))

    // Only the namespace is changed (explicit).
    sql("USE NAMESPACE testcat.ns1.ns1_1")
    assertCurrentCatalog("testcat2")
    assert(catalogManager.currentNamespace === Array("testcat", "ns1", "ns1_1"))

    // Catalog is resolved to `testcat`.
    sql("USE testcat")
    assertCurrentCatalog("testcat")
    assert(catalogManager.currentNamespace === Array())
  }

  test("Use: set v2 catalog as a current catalog") {
    val catalogManager = spark.sessionState.catalogManager
    assertCurrentCatalog(SESSION_CATALOG_NAME)

    sql("USE testcat")
    assertCurrentCatalog("testcat")
  }

  test("Use: v2 session catalog is used and namespace does not exist") {
    val exception = analysisException("USE ns1")
    checkError(exception,
      condition = "SCHEMA_NOT_FOUND",
      parameters = Map("schemaName" -> "`spark_catalog`.`ns1`"))
  }

  test("SPARK-31100: Use: v2 catalog that implements SupportsNamespaces is used " +
      "and namespace not exists") {
    // Namespaces are required to exist for v2 catalogs that implements SupportsNamespaces.
    val exception = intercept[NoSuchNamespaceException] {
      sql("USE testcat.ns1.ns2")
    }
    checkError(exception,
      condition = "SCHEMA_NOT_FOUND",
      parameters = Map("schemaName" -> "`testcat`.`ns1`.`ns2`"))
  }

  test("SPARK-31100: Use: v2 catalog that does not implement SupportsNameSpaces is used " +
      "and namespace does not exist") {
    // Namespaces are not required to exist for v2 catalogs
    // that does not implement SupportsNamespaces.
    withSQLConf("spark.sql.catalog.dummy" -> classOf[BasicInMemoryTableCatalog].getName) {
      val catalogManager = spark.sessionState.catalogManager

      sql("USE dummy.ns1")
      assertCurrentCatalog("dummy")
      assert(catalogManager.currentNamespace === Array("ns1"))
    }
  }

  test("SPARK-42684: Column default value only allowed with TableCatalogs that " +
    "SUPPORT_COLUMN_DEFAULT_VALUE") {
    val tblName = "my_tab"
    val tableDefinition =
      s"$tblName(c1 INT, c2 INT DEFAULT 0)"
    for (statement <- Seq("CREATE TABLE", "REPLACE TABLE")) {
      // InMemoryTableCatalog.capabilities() contains SUPPORT_COLUMN_DEFAULT_VALUE
      withTable(s"testcat.$tblName") {
        if (statement == "REPLACE TABLE") {
          sql(s"CREATE TABLE testcat.$tblName(a INT) USING foo")
        }
        // Can create table with a generated column
        sql(s"$statement testcat.$tableDefinition")
        assert(catalog("testcat").asTableCatalog.tableExists(Identifier.of(Array(), tblName)))
      }
      // BasicInMemoryTableCatalog.capabilities() = {}
      withSQLConf("spark.sql.catalog.dummy" -> classOf[BasicInMemoryTableCatalog].getName) {
        checkError(
          exception = intercept[AnalysisException] {
            sql("USE dummy")
            sql(s"$statement dummy.$tableDefinition")
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          parameters = Map(
            "tableName" -> "`dummy`.`my_tab`",
            "operation" -> "column default value"
          )
        )
      }
    }
  }

  test("SPARK-41290: Generated columns only allowed with TableCatalogs that " +
    "SUPPORTS_CREATE_TABLE_WITH_GENERATED_COLUMNS") {
    val tblName = "my_tab"
    val tableDefinition =
      s"$tblName(eventDate DATE, eventYear INT GENERATED ALWAYS AS (year(eventDate)))"
    for (statement <- Seq("CREATE TABLE", "REPLACE TABLE")) {
      // InMemoryTableCatalog.capabilities() = {SUPPORTS_CREATE_TABLE_WITH_GENERATED_COLUMNS}
      withTable(s"testcat.$tblName") {
        if (statement == "REPLACE TABLE") {
          sql(s"CREATE TABLE testcat.$tblName(a INT) USING foo")
        }
        // Can create table with a generated column
        sql(s"$statement testcat.$tableDefinition USING foo")
        assert(catalog("testcat").asTableCatalog.tableExists(Identifier.of(Array(), tblName)))
      }
      // BasicInMemoryTableCatalog.capabilities() = {}
      withSQLConf("spark.sql.catalog.dummy" -> classOf[BasicInMemoryTableCatalog].getName) {
        checkError(
          exception = intercept[AnalysisException] {
            sql("USE dummy")
            sql(s"$statement dummy.$tableDefinition USING foo")
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          parameters = Map(
            "tableName" -> "`dummy`.`my_tab`",
            "operation" -> "generated columns"
          )
        )
      }
    }
  }

  test("SPARK-41290: Column cannot have both a generation expression and a default value") {
    val tblName = "my_tab"
    val tableDefinition =
      s"$tblName(eventDate DATE, eventYear INT GENERATED ALWAYS AS (year(eventDate)) DEFAULT 0)"
    withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> "foo") {
      for (statement <- Seq("CREATE TABLE", "REPLACE TABLE")) {
        withTable(s"testcat.$tblName") {
          if (statement == "REPLACE TABLE") {
            sql(s"CREATE TABLE testcat.$tblName(a INT) USING foo")
          }
          checkError(
            exception = analysisException(s"$statement testcat.$tableDefinition USING foo"),
            condition = "GENERATED_COLUMN_WITH_DEFAULT_VALUE",
            parameters = Map(
              "colName" -> "eventYear",
              "defaultValue" -> "0",
              "genExpr" -> "year(eventDate)")
          )
        }
      }
    }
  }

  test("SPARK-41290: generation expression with an unresolved function fails") {
    val tblName = "my_tab"
    checkUnresolvedRoutineExceptionForCreate(
      tblName,
      "not_a_function(a)",
      "`not_a_function`"
    )
  }

  test("SPARK-41290: generation expression with a non-built-in function fails") {
    val tblName = "my_tab"
    spark.udf.register("timesTwo", (x: Int) => x * 2)
    checkUnsupportedGenerationExpressionForCreate(
      tblName,
      "timesTwo(a)",
      "failed to resolve `timesTwo` to a built-in function"
    )
  }

  test("SPARK-41290: generation expression with a persistent SQL function fails") {
    val tblName = "my_tab"
    // A persistent SQL function is not a built-in function either. It is rejected earlier in
    // analysis with UNSUPPORTED_SQL_UDF_USAGE, since SQL functions are not allowed in a
    // CreateTable plan node.
    withUserDefinedFunction("timesThree" -> false) {
      sql("CREATE FUNCTION timesThree(x INT) RETURNS INT RETURN x * 3")
      val expr = "timesThree(a)"
      val tableDef =
        s"CREATE TABLE testcat.$tblName(a INT, b INT GENERATED ALWAYS AS ($expr)) USING foo"
      val start = tableDef.indexOf(expr)
      withTable(s"testcat.$tblName") {
        checkError(
          exception = analysisException(tableDef),
          condition = "UNSUPPORTED_SQL_UDF_USAGE",
          parameters = Map(
            "functionName" -> "`spark_catalog`.`default`.`timesthree`",
            "nodeName" -> "CreateTable"),
          context = ExpectedContext(fragment = expr, start = start, stop = start + expr.length - 1)
        )
      }
    }
  }

  test("SPARK-41290: generation expression cannot reference itself") {
    val tblName = "my_tab"
    checkUnsupportedGenerationExpressionForCreate(
      tblName,
      "b + 1",
      "generation expression cannot reference itself"
    )
    // Obeys case sensitivity when intercepting the error message
    // Intercepts when case-insensitive
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkUnsupportedGenerationExpressionForCreate(
        tblName,
        "B + 1",
        "generation expression cannot reference itself"
      )
    }
    // Doesn't intercept when case-sensitive
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withTable(s"testcat.$tblName") {
        val sql = s"CREATE TABLE testcat.$tblName(a INT, " +
          "b INT GENERATED ALWAYS AS (B + 1)) USING foo"
        // "B" appears at position 62 in the SQL string
        val bPosition = sql.indexOf("(B + 1)") + 1
        checkError(
          exception = analysisException(sql),
          condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          parameters = Map("objectName" -> "`B`", "proposal" -> "`a`, `b`"),
          context = ExpectedContext(fragment = "B", start = bPosition, stop = bPosition)
        )
      }
    }
    // Respects case sensitivity when resolving
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withTable(s"testcat.$tblName") {
        sql(s"CREATE TABLE testcat.$tblName(" +
          "a INT, b INT GENERATED ALWAYS AS (B + 1), B INT) USING foo")
        assert(catalog("testcat").asTableCatalog.tableExists(Identifier.of(Array(), tblName)))
      }
    }
  }

  test("SPARK-41290: generation expression cannot reference other generated columns") {
    val tblName = "my_tab"
    checkUnsupportedGenerationExpressionForCreate(
      tblName,
      "c + 1",
      "generation expression cannot reference another generated column",
      customTableDef = Some(
        s"CREATE TABLE testcat.$tblName(a INT, " +
          "b INT GENERATED ALWAYS AS (c + 1), c INT GENERATED ALWAYS AS (a + 1)) USING foo"
      )
    )
    // Respects case-insensitivity
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkUnsupportedGenerationExpressionForCreate(
        tblName,
        "C + 1",
        "generation expression cannot reference another generated column",
        customTableDef = Some(
          s"CREATE TABLE testcat.$tblName(a INT, " +
            "b INT GENERATED ALWAYS AS (C + 1), c INT GENERATED ALWAYS AS (a + 1)) USING foo"
        )
      )
      checkUnsupportedGenerationExpressionForCreate(
        tblName,
        "c + 1",
        "generation expression cannot reference another generated column",
        customTableDef = Some(
          s"CREATE TABLE testcat.$tblName(a INT, " +
            "b INT GENERATED ALWAYS AS (c + 1), C INT GENERATED ALWAYS AS (a + 1)) USING foo"
        )
      )
    }
    // Respects case sensitivity when resolving
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withTable(s"testcat.$tblName") {
        sql(s"CREATE TABLE testcat.$tblName(" +
          "a INT, A INT GENERATED ALWAYS AS (a + 1), b INT GENERATED ALWAYS AS (a + 1)) USING foo")
        assert(catalog("testcat").asTableCatalog.tableExists(Identifier.of(Array(), tblName)))
      }
    }
  }

  test("SPARK-41290: generation expression cannot reference a non-existent column") {
    val tblName = "my_tab"
    withTable(s"testcat.$tblName") {
      val sql = s"CREATE TABLE testcat.$tblName(a INT, " +
        "b INT GENERATED ALWAYS AS (c + 1)) USING foo"
      val cPosition = sql.indexOf("(c + 1)") + 1
      checkError(
        exception = analysisException(sql),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map("objectName" -> "`c`", "proposal" -> "`a`, `b`"),
        context = ExpectedContext(fragment = "c", start = cPosition, stop = cPosition)
      )
    }
  }

  test("SPARK-41290: generation expression must be deterministic") {
    val tblName = "my_tab"
    checkUnsupportedGenerationExpressionForCreate(
      tblName,
      "rand()",
      "generation expression is not deterministic"
    )
  }

  test("SPARK-41290: generation expression data type must be compatible with the column type") {
    val tblName = "my_tab"
    // Data type is incompatible
    checkUnsupportedGenerationExpressionForCreate(
      tblName,
      "a + 1",
      "generation expression data type int is incompatible with column data type boolean",
      "BOOLEAN"
    )
    // But we allow valid up-casts
    withTable(s"testcat.$tblName") {
      sql(s"CREATE TABLE testcat.$tblName(a INT, b LONG GENERATED ALWAYS AS (a + 1)) USING foo")
      assert(catalog("testcat").asTableCatalog.tableExists(Identifier.of(Array(), tblName)))
    }
  }

  test("SPARK-41290: generation expression cannot contain a subquery") {
    val tblName = "my_tab"
    checkUnsupportedGenerationExpressionForCreate(
      tblName,
      "(SELECT 1)",
      "subquery expressions are not allowed for generated columns"
    )
    checkUnsupportedGenerationExpressionForCreate(
      tblName,
      "(SELECT (SELECT 2) + 1)", // nested
      "subquery expressions are not allowed for generated columns"
    )
    checkUnsupportedGenerationExpressionForCreate(
      tblName,
      "(SELECT 1) + a", // refers to another column
      "subquery expressions are not allowed for generated columns"
    )
    withTable("other") {
      sql("create table other(x INT) using parquet")
      checkUnsupportedGenerationExpressionForCreate(
        tblName,
        "(select min(x) from other)", // refers to another table
        "subquery expressions are not allowed for generated columns"
      )
    }
    checkUnsupportedGenerationExpressionForCreate(
      tblName,
      "(select min(x) from faketable)", // refers to a non-existent table
      "subquery expressions are not allowed for generated columns"
    )
  }

  test("SPARK-41290: REPLACE TABLE - generation expression with an unresolved function fails") {
    val tblName = "my_tab"
    checkUnresolvedRoutineExceptionForReplace(
      tblName,
      "not_a_function(a)",
      "`not_a_function`"
    )
  }

  test("SPARK-41290: REPLACE TABLE - generation expression with a non-built-in function fails") {
    val tblName = "my_tab"
    spark.udf.register("timesTwo", (x: Int) => x * 2)
    checkUnsupportedGenerationExpressionForReplace(
      tblName,
      "timesTwo(a)",
      "failed to resolve `timesTwo` to a built-in function"
    )
  }

  test("SPARK-41290: REPLACE TABLE - generation expression with a persistent SQL function fails") {
    val tblName = "my_tab"
    // A persistent SQL function is not a built-in function either. It is rejected earlier in
    // analysis with UNSUPPORTED_SQL_UDF_USAGE, since SQL functions are not allowed in a
    // ReplaceTable plan node.
    withUserDefinedFunction("timesThree" -> false) {
      sql("CREATE FUNCTION timesThree(x INT) RETURNS INT RETURN x * 3")
      val expr = "timesThree(a)"
      val tableDef =
        s"REPLACE TABLE testcat.$tblName(a INT, b INT GENERATED ALWAYS AS ($expr)) USING foo"
      val start = tableDef.indexOf(expr)
      withTable(s"testcat.$tblName") {
        sql(s"CREATE TABLE testcat.$tblName(dummy INT) USING foo")
        checkError(
          exception = analysisException(tableDef),
          condition = "UNSUPPORTED_SQL_UDF_USAGE",
          parameters = Map(
            "functionName" -> "`spark_catalog`.`default`.`timesthree`",
            "nodeName" -> "ReplaceTable"),
          context = ExpectedContext(fragment = expr, start = start, stop = start + expr.length - 1)
        )
      }
    }
  }

  test("SPARK-41290: REPLACE TABLE - generation expression cannot reference itself") {
    val tblName = "my_tab"
    checkUnsupportedGenerationExpressionForReplace(
      tblName,
      "b + 1",
      "generation expression cannot reference itself"
    )
    // Obeys case sensitivity when intercepting the error message
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkUnsupportedGenerationExpressionForReplace(
        tblName,
        "B + 1",
        "generation expression cannot reference itself"
      )
    }
  }

  test("SPARK-41290: REPLACE TABLE - generation expression cannot reference " +
    "other generated columns") {
    val tblName = "my_tab"
    checkUnsupportedGenerationExpressionForReplace(
      tblName,
      "c + 1",
      "generation expression cannot reference another generated column",
      customTableDef = Some(
        s"REPLACE TABLE testcat.$tblName(a INT, " +
          "b INT GENERATED ALWAYS AS (c + 1), c INT GENERATED ALWAYS AS (a + 1)) USING foo"
      )
    )
  }

  test("SPARK-41290: REPLACE TABLE - generation expression cannot reference a " +
    "non-existent column") {
    val tblName = "my_tab"
    withTable(s"testcat.$tblName") {
      sql(s"CREATE TABLE testcat.$tblName(dummy INT) USING foo")
      val replaceSql = s"REPLACE TABLE testcat.$tblName(a INT, " +
        "b INT GENERATED ALWAYS AS (c + 1)) USING foo"
      val cPosition = replaceSql.indexOf("(c + 1)") + 1
      checkError(
        exception = analysisException(replaceSql),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map("objectName" -> "`c`", "proposal" -> "`a`, `b`"),
        context = ExpectedContext(fragment = "c", start = cPosition, stop = cPosition)
      )
    }
  }

  test("SPARK-41290: REPLACE TABLE - generation expression must be deterministic") {
    val tblName = "my_tab"
    checkUnsupportedGenerationExpressionForReplace(
      tblName,
      "rand()",
      "generation expression is not deterministic"
    )
  }

  test("SPARK-41290: REPLACE TABLE - generation expression data type must be " +
    "compatible with the column type") {
    val tblName = "my_tab"
    // Data type is incompatible
    checkUnsupportedGenerationExpressionForReplace(
      tblName,
      "a + 1",
      "generation expression data type int is incompatible with column data type boolean",
      "BOOLEAN"
    )
    // But we allow valid up-casts
    withTable(s"testcat.$tblName") {
      sql(s"CREATE TABLE testcat.$tblName(dummy INT) USING foo")
      sql(s"REPLACE TABLE testcat.$tblName(a INT, b LONG GENERATED ALWAYS AS (a + 1)) USING foo")
      assert(catalog("testcat").asTableCatalog.tableExists(Identifier.of(Array(), tblName)))
    }
  }

  test("SPARK-41290: REPLACE TABLE - generation expression cannot contain a subquery") {
    val tblName = "my_tab"
    checkUnsupportedGenerationExpressionForReplace(
      tblName,
      "(SELECT 1)",
      "subquery expressions are not allowed for generated columns"
    )
    checkUnsupportedGenerationExpressionForReplace(
      tblName,
      "(SELECT (SELECT 2) + 1)", // nested
      "subquery expressions are not allowed for generated columns"
    )
    checkUnsupportedGenerationExpressionForReplace(
      tblName,
      "(SELECT 1) + a", // refers to another column
      "subquery expressions are not allowed for generated columns"
    )
    withTable("other") {
      sql("create table other(x INT) using parquet")
      checkUnsupportedGenerationExpressionForReplace(
        tblName,
        "(select min(x) from other)", // refers to another table
        "subquery expressions are not allowed for generated columns"
      )
    }
  }

  test("SPARK-57360: generation expression cannot reference temporary variables") {
    val tblName = "my_tab"
    withSessionVariable("my_var") {
      sql("DECLARE OR REPLACE VARIABLE my_var INT DEFAULT 1")
      checkUnsupportedGenerationExpressionForCreate(
        tblName,
        "a + my_var",
        "generation expression cannot reference temporary variables"
      )
    }
  }

  test("SPARK-57360: REPLACE TABLE - generation expression cannot reference temporary variables") {
    val tblName = "my_tab"
    withSessionVariable("my_var") {
      sql("DECLARE OR REPLACE VARIABLE my_var INT DEFAULT 1")
      checkUnsupportedGenerationExpressionForReplace(
        tblName,
        "a + my_var",
        "generation expression cannot reference temporary variables"
      )
    }
  }

  test("SPARK-44313: generation expression validation passes when there is a char/varchar column") {
    val tblName = "my_tab"
    // InMemoryTableCatalog.capabilities() = {SUPPORTS_CREATE_TABLE_WITH_GENERATED_COLUMNS}
    for (charVarCharCol <- Seq("name VARCHAR(64)", "name CHAR(64)")) {
      withTable(s"testcat.$tblName") {
        sql(
          s"""
             |CREATE TABLE testcat.$tblName(
             |  $charVarCharCol,
             |  tstamp TIMESTAMP,
             |  tstamp_date DATE GENERATED ALWAYS AS (CAST(tstamp AS DATE))
             |) USING foo
             |""".stripMargin)
        assert(catalog("testcat").asTableCatalog.tableExists(Identifier.of(Array(), tblName)))
      }
    }
  }

  test("SPARK-61560: column default and generation expression with a time-zone-dependent " +
      "expression in another session time zone") {
    // The V2 forms describe the default and the generated value rather than a source evaluation,
    // so they are kept whatever the session time zone.
    assert(TimeZone.getDefault.getID == "America/Los_Angeles")
    val tblName = "my_tab"
    val t = s"testcat.$tblName"
    def v2Columns(): Map[String, ColumnV2] = catalog("testcat").asTableCatalog
      .loadTable(Identifier.of(Array(), tblName)).columns().map(c => c.name -> c).toMap
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      Seq("CREATE TABLE", "REPLACE TABLE").foreach { statement =>
        withTable(t) {
          if (statement == "REPLACE TABLE") {
            sql(s"CREATE TABLE $t (a INT) USING foo")
          }
          sql(
            s"""
               |$statement $t (
               |  ts TIMESTAMP,
               |  d DATE DEFAULT CAST(TIMESTAMP '2024-01-01 00:00:00' AS DATE),
               |  h INT DEFAULT hour(TIMESTAMP '2024-01-01 21:00:00'),
               |  ts_date DATE GENERATED ALWAYS AS (CAST(ts AS DATE)),
               |  ts_hour INT GENERATED ALWAYS AS (hour(ts))
               |) USING foo
               |""".stripMargin)
          val columns = v2Columns()
          assert(columns("d").defaultValue().getExpression.isInstanceOf[V2Cast], statement)
          assert(columns("h").defaultValue().getExpression.isInstanceOf[V2Extract], statement)
          assert(columns("ts_date").columnGenerationExpression().getExpression
            .isInstanceOf[V2Cast], statement)
          assert(columns("ts_hour").columnGenerationExpression().getExpression
            .isInstanceOf[V2Extract], statement)

          // The in-memory catalog keeps only the SQL of a default set by ALTER TABLE, so read the
          // V2 form from the table change the command hands to the catalog.
          val plan = spark.sessionState.sqlParser.parsePlan(
            s"ALTER TABLE $t ALTER COLUMN h SET DEFAULT hour(TIMESTAMP '2024-01-01 22:00:00')")
          val qe = spark.sessionState.executePlan(plan, CommandExecutionMode.SKIP)
          val newDefault = qe.optimizedPlan.collectFirst {
            case a: AlterColumns => a.changes.collectFirst {
              case c: TableChange.UpdateColumnDefaultValue => c.newCurrentDefault()
            }
          }.flatten.getOrElse {
            fail(s"Expected a default value change, but got: ${qe.optimizedPlan}")
          }
          assert(newDefault.getExpression.isInstanceOf[V2Extract], statement)
        }
      }
    }
  }

  test("SPARK-48824: Column cannot have both an identity column spec and a default value") {
    val tblName = "my_tab"
    val tableDefinition =
      s"$tblName(id BIGINT GENERATED ALWAYS AS IDENTITY DEFAULT 0, name STRING)"
    withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> "foo") {
      for (statement <- Seq("CREATE TABLE", "REPLACE TABLE")) {
        withTable(s"testcat.$tblName") {
          if (statement == "REPLACE TABLE") {
            sql(s"CREATE TABLE testcat.$tblName(a INT) USING foo")
          }
          checkError(
            exception = analysisException(s"$statement testcat.$tableDefinition USING foo"),
            condition = "IDENTITY_COLUMN_WITH_DEFAULT_VALUE",
            parameters = Map(
              "colName" -> "id",
              "defaultValue" -> "0",
              "identityColumnSpec" ->
                "IdentityColumnSpec{start=1, step=1, allowExplicitInsert=false}")
          )
        }
      }
    }
  }

  test("SPARK-48824: Identity columns only allowed with TableCatalogs that " +
    "SUPPORTS_CREATE_TABLE_WITH_IDENTITY_COLUMNS") {
    val tblName = "my_tab"
    val tableDefinition =
      s"$tblName(id BIGINT GENERATED ALWAYS AS IDENTITY(), val INT)"
    for (statement <- Seq("CREATE TABLE", "REPLACE TABLE")) {
      // InMemoryTableCatalog.capabilities() = {SUPPORTS_CREATE_TABLE_WITH_IDENTITY_COLUMNS}
      withTable(s"testcat.$tblName") {
        if (statement == "REPLACE TABLE") {
          sql(s"CREATE TABLE testcat.$tblName(a INT) USING foo")
        }
        // Can create table with an identity column
        sql(s"$statement testcat.$tableDefinition USING foo")
        assert(catalog("testcat").asTableCatalog.tableExists(Identifier.of(Array(), tblName)))
      }
      // BasicInMemoryTableCatalog.capabilities() = {}
      withSQLConf("spark.sql.catalog.dummy" -> classOf[BasicInMemoryTableCatalog].getName) {
        checkError(
          exception = intercept[AnalysisException] {
            sql("USE dummy")
            sql(s"$statement dummy.$tableDefinition USING foo")
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          parameters = Map(
            "tableName" -> "`dummy`.`my_tab`",
            "operation" -> "identity column"
          )
        )
      }
    }
  }

  test("SPARK-46972: asymmetrical replacement for char/varchar in V2SessionCatalog.createTable") {
    // use the default v2 session catalog.
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")
    withTable("t") {
      sql(s"CREATE TABLE t(c char(1), v varchar(2)) USING $v2Source")
    }
  }

  test("SPARK-48709: varchar resolution mismatch for DataSourceV2 CTAS") {
    withSQLConf(
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.LEGACY.toString) {
      withTable("testcat.ns.t1", "testcat.ns.t2") {
        sql("CREATE TABLE testcat.ns.t1 (d1 string, d2 varchar(200)) USING parquet")
        sql("CREATE TABLE testcat.ns.t2 USING foo as select * from testcat.ns.t1")
      }
    }
  }

  test("ShowCurrentNamespace: basic tests") {
    def testShowCurrentNamespace(expectedCatalogName: String, expectedNamespace: String): Unit = {
      val schema = new StructType()
        .add("catalog", StringType, nullable = false)
        .add("namespace", StringType, nullable = false)
      Seq("NAMESPACE", "DATABASE", "SCHEMA").foreach { alias =>
        val df = sql(s"SHOW CURRENT $alias")
        val rows = df.collect()

        assert(df.schema === schema)
        assert(rows.length == 1)
        assert(rows(0).getAs[String](0) === expectedCatalogName)
        assert(rows(0).getAs[String](1) === expectedNamespace)
      }
    }

    // Initially, the v2 session catalog is set as a current catalog.
    testShowCurrentNamespace("spark_catalog", "default")

    withNamespace("testcat.ns1.ns2", "testcat.ns1.`inner.ns`") {
      withCurrentCatalogAndNamespace {
        sql("SET CATALOG 'testcat'")
        testShowCurrentNamespace("testcat", "")

        sql("CREATE NAMESPACE testcat.ns1.ns2")
        sql("USE testcat.ns1.ns2")
        testShowCurrentNamespace("testcat", "ns1.ns2")

        sql("CREATE NAMESPACE testcat.ns1.`inner.ns`")
        sql("USE testcat.ns1.`inner.ns`")
        testShowCurrentNamespace("testcat", "ns1.`inner.ns`")
      }
    }
  }

  test("tableCreation: partition column case insensitive resolution") {
    val testCatalog = catalog("testcat").asTableCatalog
    val sessionCatalog = catalog(SESSION_CATALOG_NAME).asTableCatalog

    def checkPartitioning(cat: TableCatalog, partition: String): Unit = {
      val namespace = if (cat.name == SESSION_CATALOG_NAME) {
        Array("default")
      } else {
        Array[String]()
      }
      val table = cat.loadTable(Identifier.of(namespace, "tbl"))
      val partitions = table.partitioning().map(_.references())
      assert(partitions.length === 1)
      val fieldNames = partitions.flatMap(_.map(_.fieldNames()))
      assert(fieldNames === Array(Array(partition)))
    }

    sql(s"CREATE TABLE tbl (a int, b string) USING $v2Source PARTITIONED BY (A)")
    checkPartitioning(sessionCatalog, "a")
    sql(s"CREATE TABLE testcat.tbl (a int, b string) USING $v2Source PARTITIONED BY (A)")
    checkPartitioning(testCatalog, "a")
    sql(s"CREATE OR REPLACE TABLE tbl (a int, b string) USING $v2Source PARTITIONED BY (B)")
    checkPartitioning(sessionCatalog, "b")
    sql(s"CREATE OR REPLACE TABLE testcat.tbl (a int, b string) USING $v2Source PARTITIONED BY (B)")
    checkPartitioning(testCatalog, "b")
  }

  test("tableCreation: partition column case sensitive resolution") {
    def checkFailure(statement: String, i: String): Unit = {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        checkError(
          exception = analysisException(statement),
          condition = "_LEGACY_ERROR_TEMP_3060",
          parameters = Map(
            "i" -> i,
            "schema" ->
              """root
                | |-- a: integer (nullable = true)
                | |-- b: string (nullable = true)
                |""".stripMargin))
      }
    }

    checkFailure(s"CREATE TABLE tbl (a int, b string) USING $v2Source PARTITIONED BY (A)", "A")
    checkFailure(s"CREATE TABLE testcat.tbl (a int, b string) USING $v2Source PARTITIONED BY (A)",
      "A")
    checkFailure(
      s"CREATE OR REPLACE TABLE tbl (a int, b string) USING $v2Source PARTITIONED BY (B)", "B")
    checkFailure(
      s"CREATE OR REPLACE TABLE testcat.tbl (a int, b string) USING $v2Source PARTITIONED BY (B)",
      "B")
  }

  test("tableCreation: duplicate column names in the table definition") {
    Seq((true, ("a", "a")), (false, ("aA", "Aa"))).foreach { case (caseSensitive, (c0, c1)) =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
        checkError(
          exception = analysisException(s"CREATE TABLE t ($c0 INT, $c1 INT) USING $v2Source"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> s"`${c0.toLowerCase(Locale.ROOT)}`"))
        checkError(
          exception = analysisException(
            s"CREATE TABLE testcat.t ($c0 INT, $c1 INT) USING $v2Source"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> s"`${c0.toLowerCase(Locale.ROOT)}`"))
        checkError(
          exception = analysisException(
            s"CREATE OR REPLACE TABLE t ($c0 INT, $c1 INT) USING $v2Source"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> s"`${c0.toLowerCase(Locale.ROOT)}`"))
        checkError(
          exception = analysisException(
            s"CREATE OR REPLACE TABLE testcat.t ($c0 INT, $c1 INT) USING $v2Source"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> s"`${c0.toLowerCase(Locale.ROOT)}`"))
      }
    }
  }

  test("tableCreation: duplicate nested column names in the table definition") {
    Seq((true, ("a", "a")), (false, ("aA", "Aa"))).foreach { case (caseSensitive, (c0, c1)) =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
        checkError(
          exception = analysisException(
            s"CREATE TABLE t (d struct<$c0: INT, $c1: INT>) USING $v2Source"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> toSQLId(s"d.${c0.toLowerCase(Locale.ROOT)}"))
        )
        checkError(
          exception = analysisException(
            s"CREATE TABLE testcat.t (d struct<$c0: INT, $c1: INT>) USING $v2Source"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> toSQLId(s"d.${c0.toLowerCase(Locale.ROOT)}")))
        checkError(
          exception = analysisException(
            s"CREATE OR REPLACE TABLE t (d struct<$c0: INT, $c1: INT>) USING $v2Source"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> toSQLId(s"d.${c0.toLowerCase(Locale.ROOT)}")))
        checkError(
          exception = analysisException(
            s"CREATE OR REPLACE TABLE testcat.t (d struct<$c0: INT, $c1: INT>) USING $v2Source"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> toSQLId(s"d.${c0.toLowerCase(Locale.ROOT)}")))
      }
    }
  }

  test("tableCreation: bucket column names not in table definition") {
    checkError(
      exception = analysisException(
        s"CREATE TABLE tbl (a int, b string) USING $v2Source CLUSTERED BY (c) INTO 4 BUCKETS"),
      condition = "_LEGACY_ERROR_TEMP_3060",
      parameters = Map(
        "i" -> "c",
        "schema" ->
          """root
            | |-- a: integer (nullable = true)
            | |-- b: string (nullable = true)
            |""".stripMargin))
    checkError(
      exception = analysisException(s"CREATE TABLE testcat.tbl (a int, b string) " +
        s"USING $v2Source CLUSTERED BY (c) INTO 4 BUCKETS"),
      condition = "_LEGACY_ERROR_TEMP_3060",
      parameters = Map(
        "i" -> "c",
        "schema" ->
          """root
            | |-- a: integer (nullable = true)
            | |-- b: string (nullable = true)
            |""".stripMargin))
    checkError(
      exception = analysisException(s"CREATE OR REPLACE TABLE tbl (a int, b string) " +
        s"USING $v2Source CLUSTERED BY (c) INTO 4 BUCKETS"),
      condition = "_LEGACY_ERROR_TEMP_3060",
      parameters = Map(
        "i" -> "c",
        "schema" ->
          """root
            | |-- a: integer (nullable = true)
            | |-- b: string (nullable = true)
            |""".stripMargin))
    checkError(
      exception = analysisException(s"CREATE OR REPLACE TABLE testcat.tbl (a int, b string) " +
        s"USING $v2Source CLUSTERED BY (c) INTO 4 BUCKETS"),
      condition = "_LEGACY_ERROR_TEMP_3060",
      parameters = Map(
        "i" -> "c",
        "schema" ->
          """root
            | |-- a: integer (nullable = true)
            | |-- b: string (nullable = true)
            |""".stripMargin))
  }

  test("tableCreation: bucket column name containing dot") {
    withTable("t") {
      sql(
        """
          |CREATE TABLE testcat.t (id int, `a.b` string) USING foo
          |CLUSTERED BY (`a.b`) INTO 4 BUCKETS
        """.stripMargin)

      val testCatalog = catalog("testcat").asTableCatalog.asInstanceOf[InMemoryTableCatalog]
      val table = testCatalog.loadTable(Identifier.of(Array.empty, "t"))
      val partitioning = table.partitioning()
      assert(partitioning.length == 1 && partitioning.head.name() == "bucket")
      val references = partitioning.head.references()
      assert(references.length == 1)
      assert(references.head.fieldNames().toSeq == Seq("a.b"))
    }
  }

  test("tableCreation: column repeated in partition columns") {
    Seq((true, ("a", "a")), (false, ("aA", "Aa"))).foreach { case (caseSensitive, (c0, c1)) =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
        val dupCol = c1.toLowerCase(Locale.ROOT)
        checkError(
          exception = analysisException(
            s"CREATE TABLE t ($c0 INT) USING $v2Source PARTITIONED BY ($c0, $c1)"),
          condition = "_LEGACY_ERROR_TEMP_3058",
          parameters = Map("checkType" -> "in the partitioning", "duplicateColumns" -> dupCol))
        checkError(
          exception = analysisException(
            s"CREATE TABLE testcat.t ($c0 INT) USING $v2Source PARTITIONED BY ($c0, $c1)"),
          condition = "_LEGACY_ERROR_TEMP_3058",
          parameters = Map("checkType" -> "in the partitioning", "duplicateColumns" -> dupCol))
        checkError(
          exception = analysisException(
            s"CREATE OR REPLACE TABLE t ($c0 INT) USING $v2Source PARTITIONED BY ($c0, $c1)"),
          condition = "_LEGACY_ERROR_TEMP_3058",
          parameters = Map("checkType" -> "in the partitioning", "duplicateColumns" -> dupCol))
        checkError(
          exception = analysisException(s"CREATE OR REPLACE TABLE testcat.t ($c0 INT) " +
            s"USING $v2Source PARTITIONED BY ($c0, $c1)"),
          condition = "_LEGACY_ERROR_TEMP_3058",
          parameters = Map("checkType" -> "in the partitioning", "duplicateColumns" -> dupCol))
      }
    }
  }

  test("tableCreation: column repeated in bucket columns") {
    Seq((true, ("a", "a")), (false, ("aA", "Aa"))).foreach { case (caseSensitive, (c0, c1)) =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
        checkError(
          exception = analysisException(
            s"CREATE TABLE t ($c0 INT) USING $v2Source " +
              s"CLUSTERED BY ($c0, $c1) INTO 2 BUCKETS"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map(
            "columnName" -> s"`${c0.toLowerCase(Locale.ROOT)}`"))
        checkError(
          exception = analysisException(
            s"CREATE TABLE testcat.t ($c0 INT) USING $v2Source " +
              s"CLUSTERED BY ($c0, $c1) INTO 2 BUCKETS"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> s"`${c0.toLowerCase(Locale.ROOT)}`"))
        checkError(
          exception = analysisException(
            s"CREATE OR REPLACE TABLE t ($c0 INT) USING $v2Source " +
              s"CLUSTERED BY ($c0, $c1) INTO 2 BUCKETS"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> s"`${c0.toLowerCase(Locale.ROOT)}`"))
        checkError(
          exception = analysisException(
            s"CREATE OR REPLACE TABLE testcat.t ($c0 INT) USING $v2Source " +
              s"CLUSTERED BY ($c0, $c1) INTO 2 BUCKETS"),
          condition = "COLUMN_ALREADY_EXISTS",
          parameters = Map("columnName" -> s"`${c0.toLowerCase(Locale.ROOT)}`"))
      }
    }
  }

  test("create table using - with sorted bucket") {
    val identifier = "testcat.table_name"
    withTable(identifier) {
      sql(s"CREATE TABLE $identifier (a int, b string, c int, d int, e int, f int) USING" +
        s" $v2Source PARTITIONED BY (a, b) CLUSTERED BY (c, d) SORTED by (e, f) INTO 4 BUCKETS")
      val describe = spark.sql(s"DESCRIBE $identifier")
      val part1 = describe
        .filter("col_name = 'Part 0'")
        .select("data_type").head().getString(0)
      assert(part1 === "a")
      val part2 = describe
        .filter("col_name = 'Part 1'")
        .select("data_type").head().getString(0)
      assert(part2 === "b")
      val part3 = describe
        .filter("col_name = 'Part 2'")
        .select("data_type").head().getString(0)
      assert(part3 === "sorted_bucket(c, d, 4, e, f)")
    }
  }

  test("REFRESH TABLE: v2 table") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string) USING foo")

      val testCatalog = catalog("testcat").asTableCatalog.asInstanceOf[InMemoryTableCatalog]
      val identifier = Identifier.of(Array("ns1", "ns2"), "tbl")

      assert(!testCatalog.isTableInvalidated(identifier))
      sql(s"REFRESH TABLE $t")
      assert(testCatalog.isTableInvalidated(identifier))
    }
  }

  test("SPARK-32990: REFRESH TABLE should resolve to a temporary view first") {
    withTable("testcat.ns.t") {
      withTempView("t") {
        sql("CREATE TABLE testcat.ns.t (id bigint) USING foo")
        sql("CREATE TEMPORARY VIEW t AS SELECT 2")
        sql("USE testcat.ns")

        val testCatalog = catalog("testcat").asTableCatalog.asInstanceOf[InMemoryTableCatalog]
        val identifier = Identifier.of(Array("ns"), "t")

        assert(!testCatalog.isTableInvalidated(identifier))
        sql("REFRESH TABLE t")
        assert(!testCatalog.isTableInvalidated(identifier))
      }
    }
  }

  test("SPARK-33435, SPARK-34099: REFRESH TABLE should refresh all caches referencing the table") {
    val tblName = "testcat.ns.t"
    withTable(tblName) {
      withTempView("t") {
        sql(s"CREATE TABLE $tblName (id bigint) USING foo")
        sql(s"INSERT INTO $tblName SELECT 0")
        sql(s"CACHE TABLE t AS SELECT id FROM $tblName")
        checkAnswer(spark.table(tblName), Row(0))
        checkAnswer(spark.table("t"), Row(0))

        sql(s"INSERT INTO $tblName SELECT 1")

        assert(spark.sharedState.cacheManager.lookupCachedData(spark.table("t")).isDefined)
        sql(s"REFRESH TABLE $tblName")
        assert(spark.sharedState.cacheManager.lookupCachedData(spark.table("t")).isDefined)
        checkAnswer(spark.table(tblName), Seq(Row(0), Row(1)))
        checkAnswer(spark.table("t"), Seq(Row(0), Row(1)))
      }
    }
  }

  test("SPARK-33653: REFRESH TABLE should recache the target table itself") {
    val tblName = "testcat.ns.t"
    withTable(tblName) {
      sql(s"CREATE TABLE $tblName (id bigint) USING foo")

      // if the table is not cached, refreshing it should not recache it
      assert(spark.sharedState.cacheManager.lookupCachedData(spark.table(tblName)).isEmpty)
      sql(s"REFRESH TABLE $tblName")
      assert(spark.sharedState.cacheManager.lookupCachedData(spark.table(tblName)).isEmpty)

      sql(s"CACHE TABLE $tblName")

      // after caching & refreshing the table should be recached
      assert(spark.sharedState.cacheManager.lookupCachedData(spark.table(tblName)).isDefined)
      sql(s"REFRESH TABLE $tblName")
      assert(spark.sharedState.cacheManager.lookupCachedData(spark.table(tblName)).isDefined)
    }
  }

  test("REPLACE TABLE: v1 table") {
    val e = analysisException(
      s"CREATE OR REPLACE TABLE tbl (a int) USING ${classOf[SimpleScanSource].getName}")
    checkError(
      exception = e,
      condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
      sqlState = "0A000",
      parameters = Map(
        "tableName" -> "`spark_catalog`.`default`.`tbl`",
        "operation" -> "REPLACE TABLE"
      )
    )
  }

  test("DeleteFrom: - delete with invalid predicate") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string, p int) USING foo PARTITIONED BY (id, p)")
      sql(s"INSERT INTO $t VALUES (2L, 'a', 2), (2L, 'b', 3), (3L, 'c', 3)")
      checkError(
        exception = analysisException(s"DELETE FROM $t WHERE id = 2 AND id = id"),
        condition = "_LEGACY_ERROR_TEMP_1110",
        parameters = Map(
          "table" -> "testcat.ns1.ns2.tbl",
          "filters" -> "[id = 2, id = id]"))
      assert(spark.table(t).count() === 3)
    }
  }

  test("SPARK-59962: DeleteFrom: a condition reading a value twice reaches the source inlined") {
    // BETWEEN reads `id + p` twice. Pre-evaluating it would put a `Project` where the planner
    // expects the table, so the condition has to reach the source inlined.
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string, p int) USING foo PARTITIONED BY (id, p)")
      checkError(
        exception = analysisException(s"DELETE FROM $t WHERE (id + p) BETWEEN 0 AND 4"),
        condition = "_LEGACY_ERROR_TEMP_1110",
        parameters = Map(
          "table" -> "testcat.ns1.ns2.tbl",
          "filters" -> "[(id + CAST(p AS long)) >= 0, (id + CAST(p AS long)) <= 4]"))
    }
  }

  test("SPARK-61560: DeleteFrom: a time-zone-dependent condition in another session time zone") {
    // The condition has to reach the source, so Spark cannot keep `hour(ts)` to evaluate it in the
    // session time zone: the DELETE fails and deletes nothing.
    assert(TimeZone.getDefault.getID == "America/Los_Angeles")
    val t = s"${catalogAndNamespace}tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, ts timestamp) USING foo")
      sql(s"INSERT INTO $t VALUES (1L, TIMESTAMP '2024-01-01 21:00:00'), " +
        "(2L, TIMESTAMP '2024-01-01 22:00:00')")
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Pacific/Honolulu") {
        val error = analysisException(s"DELETE FROM $t WHERE hour(ts) = 21")
        assert(error.getCondition == "_LEGACY_ERROR_TEMP_1109")
        assert(error.getMessageParameters.get("f").startsWith("(hour(ts"))
        assert(spark.table(t).count() === 2)
        // The legacy conf hands the condition to the table, which does not support it.
        withSQLConf(SQLConf.LEGACY_PUSH_DOWN_DATETIME_IGNORING_TIME_ZONE.key -> "true") {
          checkError(
            exception = analysisException(s"DELETE FROM $t WHERE hour(ts) = 21"),
            condition = "_LEGACY_ERROR_TEMP_1110",
            parameters = Map("table" -> t, "filters" -> "[EXTRACT(HOUR FROM ts) = 21]"))
        }
        assert(spark.table(t).count() === 2)
      }
    }
  }

  test("SPARK-62936: DeleteFrom: a decimal division condition is not translated") {
    // The condition has to reach the source, which would divide with its own scale, so the
    // DELETE fails and deletes nothing.
    val t = s"${catalogAndNamespace}tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, d decimal(10, 2)) USING foo")
      sql(s"INSERT INTO $t VALUES (1L, 2.50)")
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val error = analysisException(s"DELETE FROM $t WHERE d / 3 = 0.833333")
        assert(error.getCondition == "_LEGACY_ERROR_TEMP_1109")
        assert(error.getMessageParameters.get("f").matches("""\(\(d#\d+ / 3\) = 0\.833333\)"""))
        assert(spark.table(t).count() === 1)
        // The legacy conf hands the condition to the table, which does not support it.
        withSQLConf(
            SQLConf.LEGACY_PUSH_DOWN_DECIMAL_ARITHMETIC_IGNORING_RESULT_SCALE.key -> "true") {
          checkError(
            exception = analysisException(s"DELETE FROM $t WHERE d / 3 = 0.833333"),
            condition = "_LEGACY_ERROR_TEMP_1110",
            parameters = Map("table" -> t, "filters" -> "[(d / 3) = 0.833333]"))
        }
        assert(spark.table(t).count() === 1)
      }
    }
  }

  test("SPARK-61684: DeleteFrom: a condition on a CHAR column reaches the source as an IN") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, p char(3)) USING foo PARTITIONED BY (id, p) " +
        s"TBLPROPERTIES ('${InMemoryTable.ACCEPT_IN_FILTER}' = 'true')")
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"INSERT INTO $t VALUES (1L, 'a'), (2L, 'b')")
      }
      sql(s"INSERT INTO $t VALUES (3L, 'a')")
      // deletes 'a' stored with and without padding, as a read pads both to 'a  '
      sql(s"DELETE FROM $t WHERE p = 'a'")
      checkAnswer(spark.table(t), Row(2, "b  "))
    }
  }

  test("SPARK-62919: DeleteFrom: cached table") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string, p int) USING foo PARTITIONED BY (id, p)")
      sql(s"INSERT INTO $t VALUES (2L, 'a', 2), (2L, 'b', 3), (3L, 'c', 3)")
      sql(s"CACHE TABLE $t")
      sql(s"DELETE FROM $t WHERE id = 2")
      checkAnswer(spark.table(t), Row(3, "c", 3))
    }
  }

  test("SPARK-62919: DeleteFrom: cached v1 table") {
    withTable("tbl") {
      sql("CREATE TABLE tbl (id bigint) USING parquet")
      sql("CACHE TABLE tbl")
      checkError(
        exception = analysisException("DELETE FROM tbl WHERE id = 1"),
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        sqlState = "0A000",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`tbl`",
          "operation" -> "DELETE"))
    }
  }

  test("UPDATE TABLE") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(
        s"""
           |CREATE TABLE $t (id bigint, name string, age int, p int)
           |USING foo
           |PARTITIONED BY (id, p)
         """.stripMargin)

      // UPDATE non-existing table
      checkError(
        exception = analysisException("UPDATE dummy SET name='abc'"),
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> "`dummy`"),
        context = ExpectedContext(
          fragment = "dummy",
          start = 7,
          stop = 11))

      // UPDATE non-existing column
      checkError(
        exception = analysisException(s"UPDATE $t SET dummy='abc'"),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map(
          "objectName" -> "`dummy`",
          "proposal" -> "`age`, `id`, `name`, `p`"
        ),
        context = ExpectedContext(
          fragment = "dummy='abc'",
          start = 31,
          stop = 41))
      checkError(
        exception = analysisException(s"UPDATE $t SET name='abc' WHERE dummy=1"),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map(
          "objectName" -> "`dummy`",
          "proposal" -> "`age`, `id`, `name`, `p`"
        ),
        context = ExpectedContext(
          fragment = "dummy",
          start = 48,
          stop = 52))

      // UPDATE is not implemented yet.
      checkError(
        exception = intercept[SparkUnsupportedOperationException] {
          sql(s"UPDATE $t SET name='Robert', age=32 WHERE p=1")
        },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        parameters = Map(
          "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
          "operation" -> "UPDATE TABLE")
      )
    }
  }

  test("SPARK-62918: UPDATE and MERGE INTO TABLE: cached v1 table") {
    withTable("tbl") {
      sql("CREATE TABLE tbl (id bigint) USING parquet")
      sql("CACHE TABLE tbl")
      checkError(
        exception = intercept[SparkUnsupportedOperationException] {
          sql("UPDATE tbl SET id = 1")
        },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`tbl`",
          "operation" -> "UPDATE TABLE"))
      checkError(
        exception = intercept[SparkUnsupportedOperationException] {
          sql("MERGE INTO tbl USING source ON tbl.id = source.id WHEN MATCHED THEN DELETE")
        },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`tbl`",
          "operation" -> "MERGE INTO TABLE"))
    }
  }

  test("MERGE INTO TABLE") {
    val target = "testcat.ns1.ns2.target"
    val source = "testcat.ns1.ns2.source"
    withTable(target, source) {
      sql(
        s"""
           |CREATE TABLE $target (id bigint, name string, age int, p int)
           |USING foo
           |PARTITIONED BY (id, p)
         """.stripMargin)
      sql(
        s"""
           |CREATE TABLE $source (id bigint, name string, age int, p int)
           |USING foo
           |PARTITIONED BY (id, p)
         """.stripMargin)

      // MERGE INTO non-existing table
      checkError(
        exception = analysisException(
          s"""
             |MERGE INTO testcat.ns1.ns2.dummy AS target
             |USING testcat.ns1.ns2.source AS source
             |ON target.id = source.id
             |WHEN MATCHED AND (target.age < 10) THEN DELETE
             |WHEN MATCHED AND (target.age > 10) THEN UPDATE SET *
             |WHEN NOT MATCHED AND (target.col2='insert')
             |THEN INSERT *
           """.stripMargin),
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> "`testcat`.`ns1`.`ns2`.`dummy`"),
        context = ExpectedContext(
          fragment = "testcat.ns1.ns2.dummy",
          start = 12,
          stop = 32)
      )

      // USING non-existing table
      checkError(
        exception = analysisException(
          s"""
             |MERGE INTO testcat.ns1.ns2.target AS target
             |USING testcat.ns1.ns2.dummy AS source
             |ON target.id = source.id
             |WHEN MATCHED AND (target.age < 10) THEN DELETE
             |WHEN MATCHED AND (target.age > 10) THEN UPDATE SET *
             |WHEN NOT MATCHED AND (target.col2='insert')
             |THEN INSERT *
           """.stripMargin),
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> "`testcat`.`ns1`.`ns2`.`dummy`"),
        context = ExpectedContext(
          fragment = "testcat.ns1.ns2.dummy",
          start = 51,
          stop = 71))

      // UPDATE non-existing column
      val sql1 =
        s"""MERGE INTO testcat.ns1.ns2.target AS target
           |USING testcat.ns1.ns2.source AS source
           |ON target.id = source.id
           |WHEN MATCHED AND (target.age < 10) THEN DELETE
           |WHEN MATCHED AND (target.age > 10) THEN UPDATE SET target.dummy = source.age
           |WHEN NOT MATCHED AND (target.col2='insert')
           |THEN INSERT *""".stripMargin
      checkError(
        exception = analysisException(sql1),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map(
          "objectName" -> "`target`.`dummy`",
          "proposal" -> "`age`, `id`, `name`, `p`"),
        context = ExpectedContext("target.dummy = source.age", 206, 230))

      // UPDATE using non-existing column
      checkError(
        exception = analysisException(
          s"""MERGE INTO testcat.ns1.ns2.target AS target
             |USING testcat.ns1.ns2.source AS source
             |ON target.id = source.id
             |WHEN MATCHED AND (target.age < 10) THEN DELETE
             |WHEN MATCHED AND (target.age > 10) THEN UPDATE SET target.age = source.dummy
             |WHEN NOT MATCHED AND (target.col2='insert')
             |THEN INSERT *""".stripMargin),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map(
          "objectName" -> "`source`.`dummy`",
          "proposal" -> "`age`, `age`, `id`, `id`, `name`, `name`, `p`, `p`"),
        context = ExpectedContext("source.dummy", 219, 230))

      // MERGE INTO is not implemented yet.
      checkError(
        exception = intercept[SparkUnsupportedOperationException] {
          sql(
            s"""MERGE INTO testcat.ns1.ns2.target AS target
               |USING testcat.ns1.ns2.source AS source
               |ON target.id = source.id
               |WHEN MATCHED AND (target.p < 0) THEN DELETE
               |WHEN MATCHED AND (target.p > 0) THEN UPDATE SET *
               |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
        },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        parameters = Map(
          "tableName" -> "`testcat`.`ns1`.`ns2`.`target`",
          "operation" -> "MERGE INTO TABLE"))
    }
  }

  test("SPARK-62892: UPDATE and MERGE INTO TABLE: v1 table with a CHAR column") {
    withTable("tbl") {
      sql("CREATE TABLE tbl (id bigint, c char(3)) USING parquet")
      checkError(
        exception = intercept[SparkUnsupportedOperationException] {
          sql("UPDATE tbl SET id = 1")
        },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`tbl`",
          "operation" -> "UPDATE TABLE"))
      checkError(
        exception = intercept[SparkUnsupportedOperationException] {
          sql("MERGE INTO tbl USING source ON tbl.id = source.id WHEN MATCHED THEN DELETE")
        },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`tbl`",
          "operation" -> "MERGE INTO TABLE"))
    }
  }

  test("SPARK-62892: UPDATE TABLE: view renaming a column of a table with a CHAR column") {
    withTable("tbl") {
      withTempView("v") {
        sql("CREATE TABLE tbl (id bigint, c char(3)) USING parquet")
        sql("CREATE TEMPORARY VIEW v AS SELECT id AS pk, c FROM tbl")
        checkError(
          exception = intercept[SparkUnsupportedOperationException] {
            sql("UPDATE v SET pk = 1")
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          parameters = Map("tableName" -> "`unknown`", "operation" -> "UPDATE TABLE"))
      }
    }
  }

  test("SPARK-62892: UPDATE TABLE: view computing or reordering columns of a table with a " +
    "CHAR column") {
    withTable("tbl") {
      withTempView("v1", "v2") {
        sql("CREATE TABLE tbl (id bigint, c char(3)) USING parquet")
        sql("CREATE TEMPORARY VIEW v1 AS SELECT id + 1 AS id, c FROM tbl")
        sql("CREATE TEMPORARY VIEW v2 AS SELECT c, id FROM tbl")
        Seq("v1", "v2").foreach { v =>
          checkError(
            exception = intercept[SparkUnsupportedOperationException] {
              sql(s"UPDATE $v SET id = 1")
            },
            condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            parameters = Map("tableName" -> "`unknown`", "operation" -> "UPDATE TABLE"))
        }
      }
    }
  }

  test("SPARK-62892: UPDATE TABLE: v1 table with a CHAR column in a nested namespace") {
    withSQLConf("spark.sql.catalog.relcat" -> classOf[InMemoryRelationCatalog].getName) {
      withTable("relcat.ns1.ns2.tbl") {
        sql("CREATE TABLE relcat.ns1.ns2.tbl (id bigint, c char(3)) USING parquet")
        checkError(
          exception = intercept[SparkUnsupportedOperationException] {
            sql("UPDATE relcat.ns1.ns2.tbl SET id = 1")
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          parameters = Map(
            "tableName" -> "`relcat`.`ns1`.`ns2`.`tbl`",
            "operation" -> "UPDATE TABLE"))
      }
    }
  }

  test("SPARK-62914: UPDATE TABLE with a Python UDF") {
    assume(shouldTestPythonUDFs)
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      withUserDefinedFunction("pyudf" -> true) {
        registerTestUDF(TestPythonUDF(name = "pyudf"), spark)
        sql(s"CREATE TABLE $t (id bigint, p int) USING foo")
        checkError(
          exception = intercept[SparkUnsupportedOperationException] {
            sql(s"UPDATE $t SET p = 1 WHERE pyudf(id) = 2")
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          parameters = Map(
            "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
            "operation" -> "UPDATE TABLE"))
      }
    }
  }

  test("SPARK-62914: MERGE INTO TABLE with a Python UDF that reads both tables") {
    assume(shouldTestPythonUDFs)
    val target = "testcat.ns1.ns2.target"
    val source = "testcat.ns1.ns2.source"
    withTable(target, source) {
      withUserDefinedFunction("pyudf" -> true) {
        registerTestUDF(TestPythonUDF(name = "pyudf"), spark)
        sql(s"CREATE TABLE $target (id bigint, p int) USING foo")
        sql(s"CREATE TABLE $source (id bigint, p int) USING foo")
        checkError(
          exception = intercept[SparkUnsupportedOperationException] {
            sql(
              s"""MERGE INTO $target AS target
                 |USING $source AS source
                 |ON pyudf(target.id + source.id) = 2
                 |WHEN MATCHED THEN DELETE""".stripMargin)
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          parameters = Map(
            "tableName" -> "`testcat`.`ns1`.`ns2`.`target`",
            "operation" -> "MERGE INTO TABLE"))
      }
    }
  }

  test("rename table by ALTER VIEW") {
    withTable("testcat.ns1.new") {
      sql("CREATE TABLE testcat.ns1.ns2.old USING foo AS SELECT id, data FROM source")
      checkAnswer(sql("SHOW TABLES FROM testcat.ns1.ns2"), Seq(Row("ns1.ns2", "old", false)))
      checkError(
        exception = analysisException("ALTER VIEW testcat.ns1.ns2.old RENAME TO ns1.new"),
        condition = "EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE",
        parameters = Map(
          "operation" -> "ALTER VIEW",
          "tableName" -> "`testcat`.`ns1`.`ns2`.`old`"),
        sqlState = "42809")
    }
  }

  test("AlterTable: renaming views are not supported") {
    val e = analysisException(s"ALTER VIEW testcat.ns.tbl RENAME TO ns.view")
    checkErrorTableNotFound(e, "`testcat`.`ns`.`tbl`",
      ExpectedContext("testcat.ns.tbl", 11, 10 + "testcat.ns.tbl".length))
  }

  test("ANALYZE TABLE") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      spark.sql(s"CREATE TABLE $t (id bigint, data string) USING foo")
      testNotSupportedV2Command("ANALYZE TABLE", s"$t COMPUTE STATISTICS")
      testNotSupportedV2Command("ANALYZE TABLE", s"$t COMPUTE STATISTICS FOR ALL COLUMNS")
    }
  }

  test("MSCK REPAIR TABLE") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      spark.sql(s"CREATE TABLE $t (id bigint, data string) USING foo")
      testNotSupportedV2Command("MSCK REPAIR TABLE", t)
    }
  }

  test("LOAD DATA INTO TABLE") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(
        s"""
           |CREATE TABLE $t (id bigint, data string)
           |USING foo
           |PARTITIONED BY (id)
         """.stripMargin)

      testNotSupportedV2Command("LOAD DATA", s"INPATH 'filepath' INTO TABLE $t")
      testNotSupportedV2Command("LOAD DATA", s"LOCAL INPATH 'filepath' INTO TABLE $t")
      testNotSupportedV2Command("LOAD DATA", s"LOCAL INPATH 'filepath' OVERWRITE INTO TABLE $t")
      testNotSupportedV2Command("LOAD DATA",
        s"LOCAL INPATH 'filepath' OVERWRITE INTO TABLE $t PARTITION(id=1)")
    }
  }

  test("CACHE/UNCACHE TABLE") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      def isCached(table: String): Boolean = {
        spark.table(table).queryExecution.withCachedData.isInstanceOf[InMemoryRelation]
      }

      spark.sql(s"CREATE TABLE $t (id bigint, data string) USING foo")
      sql(s"CACHE TABLE $t")
      assert(isCached(t))

      sql(s"UNCACHE TABLE $t")
      assert(!isCached(t))
    }

    // Test a scenario where a table does not exist.
    val e = analysisException(s"UNCACHE TABLE $t")
    checkErrorTableNotFound(e, "`testcat`.`ns1`.`ns2`.`tbl`",
      ExpectedContext(t, 14, 13 + t.length))

    // If "IF EXISTS" is set, UNCACHE TABLE will not throw an exception.
    sql(s"UNCACHE TABLE IF EXISTS $t")
  }

  test("ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      spark.sql(s"CREATE TABLE $t (id bigint, data string) USING foo")

      testNotSupportedV2Command("ALTER TABLE",
        s"$t SET SERDE 'test_serde'",
        Some("ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]"))
      testNotSupportedV2Command("ALTER TABLE",
        s"$t SET SERDEPROPERTIES ('a' = 'b')",
        Some("ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]"))
    }
  }

  test("CREATE VIEW") {
    val v = "testcat.ns1.ns2.v"
    checkError(
      exception = analysisException(s"CREATE VIEW $v AS SELECT 1"),
      condition = "MISSING_CATALOG_ABILITY.VIEWS",
      parameters = Map("plugin" -> "testcat"))
  }

  test("global temp view should not be masked by v2 catalog") {
    val globalTempDB = spark.conf.get(StaticSQLConf.GLOBAL_TEMP_DATABASE.key)
    registerCatalog(globalTempDB, classOf[InMemoryTableCatalog])

    try {
      sql("create global temp view v as select 1")
      sql(s"alter view $globalTempDB.v rename to v2")
      checkAnswer(spark.table(s"$globalTempDB.v2"), Row(1))
      sql(s"drop view $globalTempDB.v2")
    } finally {
      spark.sharedState.globalTempViewManager.clear()
    }
  }

  test("SPARK-30104: global temp db is used as a table name under v2 catalog") {
    val globalTempDB = spark.conf.get(StaticSQLConf.GLOBAL_TEMP_DATABASE.key)
    val t = s"testcat.$globalTempDB"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string) USING foo")
      sql("USE testcat")
      // The following should not throw AnalysisException, but should use `testcat.$globalTempDB`.
      sql(s"DESCRIBE TABLE $globalTempDB")
    }
  }

  test("SPARK-30104: v2 catalog named global_temp will be masked") {
    val globalTempDB = spark.conf.get(StaticSQLConf.GLOBAL_TEMP_DATABASE.key)
    registerCatalog(globalTempDB, classOf[InMemoryTableCatalog])
    checkError(
      exception = analysisException(
        // Since the following multi-part name starts with `globalTempDB`, it is resolved to
        // the session catalog, not the `global_temp` v2 catalog.
        s"CREATE TABLE $globalTempDB.ns1.ns2.tbl (id bigint, data string) USING json")
,
      condition = "REQUIRES_SINGLE_PART_NAMESPACE",
      parameters = Map(
        "sessionCatalog" -> "spark_catalog",
        "identifier" -> "`global_temp`.`ns1`.`ns2`.`tbl`"))
  }

  test("table name same as catalog can be used") {
    withTable("testcat.testcat") {
      sql(s"CREATE TABLE testcat.testcat (id bigint, data string) USING foo")
      sql("USE testcat")
      // The following should not throw AnalysisException.
      sql(s"DESCRIBE TABLE testcat")
    }
  }

  test("SPARK-30001: session catalog name can be specified in SQL statements") {
    // use the default v2 session catalog.
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")

    withTable("t") {
      sql("CREATE TABLE t USING json AS SELECT 1 AS i")
      checkAnswer(sql("select * from t"), Row(1))
      checkAnswer(sql("select * from spark_catalog.default.t"), Row(1))
    }
  }

  test("SPARK-30885: v1 table name should be fully qualified") {
    def assertWrongTableIdent(): Unit = {
      withTable("t") {
        sql("CREATE TABLE t USING json AS SELECT 1 AS i")

        val t = "spark_catalog.t"

        def verify(sql: String): Unit = {
          checkError(
            exception = analysisException(sql),
            condition = "REQUIRES_SINGLE_PART_NAMESPACE",
            parameters = Map(
              "sessionCatalog" -> "spark_catalog",
              "identifier" -> "`t`"))
        }

        verify(s"select * from $t")
        // Verify V1 commands that bypass table lookups.
        verify(s"REFRESH TABLE $t")
        verify(s"DESCRIBE $t i")
        verify(s"DROP TABLE $t")
        verify(s"DROP VIEW $t")
        verify(s"ANALYZE TABLE $t COMPUTE STATISTICS")
        verify(s"ANALYZE TABLE $t COMPUTE STATISTICS FOR ALL COLUMNS")
        verify(s"MSCK REPAIR TABLE $t")
        verify(s"LOAD DATA INPATH 'filepath' INTO TABLE $t")
        verify(s"SHOW CREATE TABLE $t")
        verify(s"SHOW CREATE TABLE $t AS SERDE")
        verify(s"CACHE TABLE $t")
        verify(s"UNCACHE TABLE $t")
        verify(s"TRUNCATE TABLE $t")
      }
    }

    assertWrongTableIdent()
    // unset this config to use the default v2 session catalog.
    spark.conf.unset(V2_SESSION_CATALOG_IMPLEMENTATION.key)
    assertWrongTableIdent()
  }

  test("SPARK-30259: session catalog can be specified in CREATE TABLE AS SELECT command") {
    withTable("tbl") {
      val ident = Identifier.of(Array("default"), "tbl")
      sql("CREATE TABLE spark_catalog.default.tbl USING json AS SELECT 1 AS i")
      assert(catalog("spark_catalog").asTableCatalog.tableExists(ident) === true)
    }
  }

  test("SPARK-30259: session catalog can be specified in CREATE TABLE command") {
    withTable("tbl") {
      val ident = Identifier.of(Array("default"), "tbl")
      sql("CREATE TABLE spark_catalog.default.tbl (col string) USING json")
      assert(catalog("spark_catalog").asTableCatalog.tableExists(ident) === true)
    }
  }

  test("SPARK-30094: current namespace is used during table resolution") {
    // use the default v2 session catalog.
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")

    withTable("spark_catalog.default.t", "testcat.ns.t") {
      sql("CREATE TABLE t USING parquet AS SELECT 1")
      sql("CREATE TABLE testcat.ns.t USING parquet AS SELECT 2")

      checkAnswer(sql("SELECT * FROM t"), Row(1))

      sql("USE testcat.ns")
      checkAnswer(sql("SELECT * FROM t"), Row(2))
    }
  }

  test("SPARK-30284: CREATE VIEW should track the current catalog and namespace") {
    // use the default v2 session catalog.
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")
    val sessionCatalogName = CatalogManager.SESSION_CATALOG_NAME

    sql("CREATE NAMESPACE testcat.ns1.ns2")
    sql("USE testcat.ns1.ns2")
    sql("CREATE TABLE t USING foo AS SELECT 1 col")
    checkAnswer(spark.table("t"), Row(1))

    withTempView("t") {
      spark.range(10).createTempView("t")
      withView(s"$sessionCatalogName.default.v") {
        checkError(
          exception = analysisException(
            s"CREATE VIEW $sessionCatalogName.default.v AS SELECT * FROM t"),
          condition = "INVALID_TEMP_OBJ_REFERENCE",
          parameters = Map(
            "obj" -> "VIEW",
            "objName" -> "`spark_catalog`.`default`.`v`",
            "tempObj" -> "VIEW",
            "tempObjName" -> "`t`"))
      }
    }

    withTempView("t") {
      withView(s"$sessionCatalogName.default.v") {
        sql(s"CREATE VIEW $sessionCatalogName.default.v " +
          "AS SELECT t1.col FROM t t1 JOIN ns1.ns2.t t2")
        sql(s"USE $sessionCatalogName")
        // The view should read data from table `testcat.ns1.ns2.t` not the temp view.
        spark.range(10).createTempView("t")
        checkAnswer(spark.table("v"), Row(1))
      }
    }
  }

  test("COMMENT ON NAMESPACE") {
    // use the default v2 session catalog.
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")
    // Session catalog is used.
    sql("CREATE NAMESPACE ns")
    checkNamespaceComment("ns", "minor revision")
    checkNamespaceComment("ns", null)
    checkNamespaceComment("ns", "NULL")

    checkError(
      exception = analysisException("COMMENT ON NAMESPACE abc IS NULL"),
      condition = "SCHEMA_NOT_FOUND",
      parameters = Map("schemaName" -> "`spark_catalog`.`abc`"))

    // V2 non-session catalog is used.
    sql("CREATE NAMESPACE testcat.ns1")
    checkNamespaceComment("testcat.ns1", "minor revision")
    checkNamespaceComment("testcat.ns1", null)
    checkNamespaceComment("testcat.ns1", "NULL")
    checkError(
      exception = analysisException("COMMENT ON NAMESPACE testcat.abc IS NULL"),
      condition = "SCHEMA_NOT_FOUND",
      parameters = Map("schemaName" -> "`testcat`.`abc`"))
  }

  private def checkNamespaceComment(namespace: String, comment: String): Unit = {
    sql(s"COMMENT ON NAMESPACE $namespace IS " +
      Option(comment).map("'" + _ + "'").getOrElse("NULL"))
    val expectedComment = Option(comment).getOrElse("")
    assert(sql(s"DESC NAMESPACE extended $namespace").toDF("k", "v")
      .where(s"k='${SupportsNamespaces.PROP_COMMENT.capitalize}'")
      .head().getString(1) === expectedComment)
  }

  test("COMMENT ON TABLE") {
    // use the default v2 session catalog.
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")
    // Session catalog is used.
    withTable("t") {
      sql("CREATE TABLE t(k int) USING json")

      // Verify no comment initially
      val noCommentRows1 = sql("DESC EXTENDED t").toDF("k", "v", "c")
        .where("k='Comment'")
        .collect()
      assert(noCommentRows1.isEmpty || noCommentRows1.head.getString(1).isEmpty,
        "Expected no comment initially")

      // Set a comment
      checkTableComment("t", "minor revision")

      // Verify comment is set
      val commentRows1 = sql("DESC EXTENDED t").toDF("k", "v", "c")
        .where("k='Comment'")
        .collect()
      assert(commentRows1.nonEmpty && commentRows1.head.getString(1) === "minor revision",
        "Expected comment to be set to 'minor revision'")

      // Remove comment by setting to NULL
      checkTableComment("t", null)

      // Verify comment is removed
      val removedCommentRows1 = sql("DESC EXTENDED t").toDF("k", "v", "c")
        .where("k='Comment'")
        .collect()
      assert(removedCommentRows1.isEmpty || removedCommentRows1.head.getString(1).isEmpty,
        "Expected comment to be removed")

      // Set comment to literal "NULL" string
      checkTableComment("t", "NULL")
    }
    val sql1 = "COMMENT ON TABLE abc IS NULL"
    checkError(
      exception = analysisException(sql1),
      condition = "TABLE_OR_VIEW_NOT_FOUND",
      parameters = Map("relationName" -> "`abc`"),
      context = ExpectedContext(fragment = "abc", start = 17, stop = 19))

    // V2 non-session catalog is used.
    withTable("testcat.ns1.ns2.t") {
      sql("CREATE TABLE testcat.ns1.ns2.t(k int) USING foo")

      // Verify no comment initially
      val noCommentRows2 = sql("DESC EXTENDED testcat.ns1.ns2.t").toDF("k", "v", "c")
        .where("k='Comment'")
        .collect()
      assert(noCommentRows2.isEmpty || noCommentRows2.head.getString(1).isEmpty,
        "Expected no comment initially for testcat table")

      // Set a comment
      checkTableComment("testcat.ns1.ns2.t", "minor revision")

      // Verify comment is set
      val commentRows2 = sql("DESC EXTENDED testcat.ns1.ns2.t").toDF("k", "v", "c")
        .where("k='Comment'")
        .collect()
      assert(commentRows2.nonEmpty && commentRows2.head.getString(1) === "minor revision",
        "Expected comment to be set to 'minor revision' for testcat table")

      // Remove comment by setting to NULL
      checkTableComment("testcat.ns1.ns2.t", null)

      // Verify comment is removed
      val removedCommentRows2 = sql("DESC EXTENDED testcat.ns1.ns2.t").toDF("k", "v", "c")
        .where("k='Comment'")
        .collect()
      assert(removedCommentRows2.isEmpty || removedCommentRows2.head.getString(1).isEmpty,
        "Expected comment to be removed from testcat table")

      // Set comment to literal "NULL" string
      checkTableComment("testcat.ns1.ns2.t", "NULL")
    }
    val sql2 = "COMMENT ON TABLE testcat.abc IS NULL"
    checkError(
      exception = analysisException(sql2),
      condition = "TABLE_OR_VIEW_NOT_FOUND",
      parameters = Map("relationName" -> "`testcat`.`abc`"),
      context = ExpectedContext(fragment = "testcat.abc", start = 17, stop = 27))

    val globalTempDB = spark.conf.get(StaticSQLConf.GLOBAL_TEMP_DATABASE.key)
    registerCatalog(globalTempDB, classOf[InMemoryTableCatalog])
    withTempView("v") {
      sql("create global temp view v as select 1")
      checkError(
        exception = analysisException("COMMENT ON TABLE global_temp.v IS NULL"),
        condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        parameters = Map(
          "viewName" -> "`global_temp`.`v`",
          "operation" -> "COMMENT ON TABLE"),
        context = ExpectedContext(fragment = "global_temp.v", start = 17, stop = 29))
    }
  }

  private def checkTableComment(tableName: String, comment: String): Unit = {
    sql(s"COMMENT ON TABLE $tableName IS " + Option(comment).map("'" + _ + "'").getOrElse("NULL"))
    if (comment == null) {
      // When comment is NULL, the property should be removed completely
      val commentRows = sql(s"DESC extended $tableName").toDF("k", "v", "c")
        .where("k='Comment'")
        .collect()
      assert(commentRows.isEmpty || commentRows.head.getString(1).isEmpty,
        "Expected comment to be removed")
    } else {
      val expectedComment = comment
      assert(sql(s"DESC extended $tableName").toDF("k", "v", "c")
        .where("k='Comment'")
        .head().getString(1) === expectedComment)
    }
  }

  test("SPARK-54831: COMMENT ON COLUMN") {
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")

    // Session catalog (V1) table.
    withTable("t") {
      sql("CREATE TABLE t(k int COMMENT 'original comment', v string) USING json")

      assert(columnComment("t", "k") === Some("original comment"))

      // Update an existing comment.
      sql("COMMENT ON COLUMN t.k IS 'new comment'")
      assert(columnComment("t", "k") === Some("new comment"))

      // IS NULL removes the comment entirely, so it becomes genuinely absent (not an empty string).
      sql("COMMENT ON COLUMN t.k IS NULL")
      assert(columnComment("t", "k").isEmpty)

      // Setting back to literal 'NULL' must keep the string value.
      sql("COMMENT ON COLUMN t.k IS 'NULL'")
      assert(columnComment("t", "k") === Some("NULL"))

      // Empty string sets an empty comment, which is distinct from removing it.
      sql("COMMENT ON COLUMN t.k IS ''")
      assert(columnComment("t", "k") === Some(""))

      // Add comment to a column that didn't have one.
      sql("COMMENT ON COLUMN t.v IS 'comment for v'")
      assert(columnComment("t", "v") === Some("comment for v"))
    }

    // V2 non-session catalog table.
    withTable("testcat.ns1.ns2.t") {
      sql("CREATE TABLE testcat.ns1.ns2.t(k int COMMENT 'original', v string) USING foo")
      assert(columnComment("testcat.ns1.ns2.t", "k") === Some("original"))

      sql("COMMENT ON COLUMN testcat.ns1.ns2.t.k IS 'updated comment'")
      assert(columnComment("testcat.ns1.ns2.t", "k") === Some("updated comment"))

      // IS NULL removes the comment entirely.
      sql("COMMENT ON COLUMN testcat.ns1.ns2.t.k IS NULL")
      assert(columnComment("testcat.ns1.ns2.t", "k").isEmpty)

      // IS '' sets an empty comment, which remains present.
      sql("COMMENT ON COLUMN testcat.ns1.ns2.t.k IS ''")
      assert(columnComment("testcat.ns1.ns2.t", "k") === Some(""))
    }

    // COMMENT ON COLUMN with only one identifier part is rejected.
    val sql1 = "COMMENT ON COLUMN onlyone IS 'x'"
    checkError(
      exception = intercept[ParseException](sql(sql1)),
      condition = "INVALID_SQL_SYNTAX.COMMENT_ON_COLUMN_INCORRECT_IDENTIFIER",
      parameters = Map.empty,
      context = ExpectedContext(fragment = sql1, start = 0, stop = sql1.length - 1))

    // Unknown column is reported as an UNRESOLVED_COLUMN error.
    withTable("t2") {
      sql("CREATE TABLE t2(k int) USING json")
      val sql2 = "COMMENT ON COLUMN t2.nonexistent IS 'test'"
      checkError(
        exception = analysisException(sql2),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map("objectName" -> "`nonexistent`", "proposal" -> "`k`"),
        context = ExpectedContext(fragment = sql2, start = 0, stop = sql2.length - 1))
    }

    // Different qualification levels for the session catalog: table.column and
    // database.table.column (matching the examples in the
    // COMMENT_ON_COLUMN_INCORRECT_IDENTIFIER error message).
    withDatabase("comment_test_db") {
      sql("CREATE DATABASE comment_test_db")
      sql("USE comment_test_db")
      withTable("comment_test_db.qualified_test") {
        sql("CREATE TABLE qualified_test(x int, y string, z int) USING json")

        // table.column
        sql("COMMENT ON COLUMN qualified_test.x IS 'with table.column'")
        assert(columnComment("qualified_test", "x") === Some("with table.column"))

        // database.table.column
        sql("COMMENT ON COLUMN comment_test_db.qualified_test.y IS 'with db.table.column'")
        assert(columnComment("qualified_test", "y") === Some("with db.table.column"))

        // catalog.database.table.column
        sql(
          "COMMENT ON COLUMN spark_catalog.comment_test_db.qualified_test.z IS " +
            "'with catalog.db.table.column'")
        assert(columnComment("qualified_test", "z") === Some("with catalog.db.table.column"))
      }
    }

    // catalog.database.table.column against a V2 non-session catalog.
    withTable("testcat.ns1.ns2.qualified") {
      sql("CREATE TABLE testcat.ns1.ns2.qualified(c int) USING foo")
      sql("COMMENT ON COLUMN testcat.ns1.ns2.qualified.c IS 'v2 catalog.db.table.column'")
      assert(columnComment("testcat.ns1.ns2.qualified", "c") === Some("v2 catalog.db.table.column"))
    }

    // A view target is rejected: COMMENT ON COLUMN only supports tables.
    withView("v") {
      sql("CREATE VIEW v AS SELECT 1 AS c")
      val sql3 = "COMMENT ON COLUMN v.c IS 'test'"
      checkError(
        exception = analysisException(sql3),
        condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        parameters = Map(
          "viewName" -> "`spark_catalog`.`default`.`v`",
          "operation" -> "COMMENT ON COLUMN"),
        context = ExpectedContext(fragment = sql3, start = 0, stop = sql3.length - 1))
    }

    // The single-column `COMMENT ON COLUMN` form cannot address a nested field: the last
    // identifier part is always taken as the (top-level) column name and everything before it as
    // the table path. So `t.point.x` is parsed as table `testcat.ns1.ns2.t.point`, column `x`,
    // and fails to find that table. Nested fields must use the `COMMENT ON TABLE ... COLUMN (...)`
    // form instead (covered below).
    withTable("testcat.ns1.ns2.nested") {
      sql("CREATE TABLE testcat.ns1.ns2.nested(point struct<x: double, y: double>) USING foo")
      val sql4 = "COMMENT ON COLUMN testcat.ns1.ns2.nested.point.x IS 'x field'"
      checkError(
        exception = analysisException(sql4),
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> "`testcat`.`ns1`.`ns2`.`nested`.`point`"),
        context = ExpectedContext(fragment = sql4, start = 0, stop = sql4.length - 1))
    }
  }

  test("SPARK-54831: COMMENT ON TABLE ... COLUMN supports multiple columns and nested fields") {
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")

    withTable("testcat.ns1.ns2.t") {
      sql(
        "CREATE TABLE testcat.ns1.ns2.t(id int, data string, " +
          "point struct<x: double, y: double>) USING foo")

      sql(
        """COMMENT ON TABLE testcat.ns1.ns2.t COLUMN (
          | id IS 'id col',
          | data IS 'data col',
          | point IS 'point col')""".stripMargin)

      assert(columnComment("testcat.ns1.ns2.t", "id") === Some("id col"))
      assert(columnComment("testcat.ns1.ns2.t", "data") === Some("data col"))
      assert(columnComment("testcat.ns1.ns2.t", "point") === Some("point col"))

      // Nested fields must be commented in a separate statement because the analyzer rejects
      // commenting on a parent column and its nested fields in the same command
      // (NOT_SUPPORTED_CHANGE_SAME_COLUMN).
      sql(
        """COMMENT ON TABLE testcat.ns1.ns2.t COLUMN (
          | point.x IS 'x field',
          | point.y IS 'y field')""".stripMargin)

      val pointField = spark.table("testcat.ns1.ns2.t").schema("point")
      val struct = pointField.dataType.asInstanceOf[StructType]
      assert(struct("x").getComment().contains("x field"))
      assert(struct("y").getComment().contains("y field"))

      // IS NULL removes a column comment, making it genuinely absent.
      sql("COMMENT ON TABLE testcat.ns1.ns2.t COLUMN (id IS NULL)")
      assert(columnComment("testcat.ns1.ns2.t", "id").isEmpty)

      // A nested field comment can likewise be removed with IS NULL.
      sql("COMMENT ON TABLE testcat.ns1.ns2.t COLUMN (point.x IS NULL)")
      val pointAfter = spark.table("testcat.ns1.ns2.t").schema("point")
        .dataType.asInstanceOf[StructType]
      assert(pointAfter("x").getComment().isEmpty)
      assert(pointAfter("y").getComment().contains("y field"))
    }

    // Deeply nested fields (struct within struct) can be commented via the COLUMN (...) form.
    // A parent field and its descendant cannot be changed in the same command
    // (NOT_SUPPORTED_CHANGE_SAME_COLUMN), so comment them in separate statements.
    withTable("testcat.ns1.ns2.deep") {
      sql(
        "CREATE TABLE testcat.ns1.ns2.deep(" +
          "outer struct<inner: struct<leaf: int>>) USING foo")

      sql("COMMENT ON TABLE testcat.ns1.ns2.deep COLUMN (outer.inner IS 'inner struct')")
      sql("COMMENT ON TABLE testcat.ns1.ns2.deep COLUMN (outer.inner.leaf IS 'leaf field')")

      val outerField = spark.table("testcat.ns1.ns2.deep").schema("outer")
      val outerStruct = outerField.dataType.asInstanceOf[StructType]
      assert(outerStruct("inner").getComment().contains("inner struct"))
      val innerStruct = outerStruct("inner").dataType.asInstanceOf[StructType]
      assert(innerStruct("leaf").getComment().contains("leaf field"))
    }

    // A nested field inside an array element (`points.element.y`) can be commented and removed,
    // matching the reach of `ALTER TABLE ... ALTER COLUMN points.element.y COMMENT`.
    withTable("testcat.ns1.ns2.arr") {
      sql(
        "CREATE TABLE testcat.ns1.ns2.arr(" +
          "id int, points array<struct<x: double, y: double>>) USING foo")

      def yField(): StructField = {
        val elem = spark.table("testcat.ns1.ns2.arr").schema("points")
          .dataType.asInstanceOf[ArrayType].elementType.asInstanceOf[StructType]
        elem("y")
      }

      sql("COMMENT ON TABLE testcat.ns1.ns2.arr COLUMN (points.element.y IS 'y in array')")
      assert(yField().getComment().contains("y in array"))

      // IS NULL removes the array-element field comment.
      sql("COMMENT ON TABLE testcat.ns1.ns2.arr COLUMN (points.element.y IS NULL)")
      assert(yField().getComment().isEmpty)
    }
  }

  test("SPARK-54831: COMMENT ON TABLE ... COLUMN works on the session catalog (V1 table)") {
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")

    // Multiple top-level columns and nested fields work on an ordinary managed table, routed
    // through the shared V2 execution path rather than the single-column V1 command.
    withTable("t") {
      sql("CREATE TABLE t(id int, data string, point struct<x: double, y: double>) USING json")

      // Multiple top-level columns at once.
      sql(
        """COMMENT ON TABLE t COLUMN (
          | id IS 'id col',
          | data IS 'data col')""".stripMargin)
      assert(columnComment("t", "id") === Some("id col"))
      assert(columnComment("t", "data") === Some("data col"))

      // Nested fields.
      sql(
        """COMMENT ON TABLE t COLUMN (
          | point.x IS 'x field',
          | point.y IS 'y field')""".stripMargin)
      val struct = spark.table("t").schema("point").dataType.asInstanceOf[StructType]
      assert(struct("x").getComment().contains("x field"))
      assert(struct("y").getComment().contains("y field"))

      // A single nested field via COMMENT ON TABLE ... COLUMN.
      sql("COMMENT ON TABLE t COLUMN (point.x IS 'updated x')")
      val struct2 = spark.table("t").schema("point").dataType.asInstanceOf[StructType]
      assert(struct2("x").getComment().contains("updated x"))

      // IS NULL removes comments (top-level and nested) on the session catalog too.
      sql("COMMENT ON TABLE t COLUMN (id IS NULL, point.y IS NULL)")
      assert(columnComment("t", "id").isEmpty)
      val struct3 = spark.table("t").schema("point").dataType.asInstanceOf[StructType]
      assert(struct3("y").getComment().isEmpty)

      // The new comment is visible immediately via DESCRIBE (the relation cache is refreshed).
      sql("COMMENT ON TABLE t COLUMN (data IS 'fresh comment')")
      checkAnswer(
        sql("DESCRIBE t data").filter("info_name = 'comment'").select("info_value"),
        Row("fresh comment"))

      // The table target accepts an IDENTIFIER(...) clause, like COMMENT ON TABLE ... IS.
      sql("COMMENT ON TABLE IDENTIFIER('t') COLUMN (id IS 'via identifier')")
      assert(columnComment("t", "id") === Some("via identifier"))
    }

    // char/varchar columns keep their declared type while their comment is updated.
    withTable("t") {
      sql("CREATE TABLE t(c char(5), v varchar(6)) USING parquet")
      sql("COMMENT ON TABLE t COLUMN (c IS 'char comment', v IS 'varchar comment')")
      assert(columnComment("t", "c") === Some("char comment"))
      assert(columnComment("t", "v") === Some("varchar comment"))
      val raw = spark.sessionState.catalog.getTableRawMetadata(
        TableIdentifier("t", Some("default")))
      assert(raw.schema("c").dataType === CharType(5))
      assert(raw.schema("v").dataType === VarcharType(6))
    }

    // A parent field and its nested field still cannot be changed in the same command.
    withTable("t") {
      sql("CREATE TABLE t(point struct<x: double, y: double>) USING json")
      val sqlText =
        """COMMENT ON TABLE t COLUMN (
          | point IS 'point col',
          | point.x IS 'x field')""".stripMargin
      checkError(
        exception = intercept[AnalysisException](sql(sqlText)),
        condition = "NOT_SUPPORTED_CHANGE_SAME_COLUMN",
        parameters = Map(
          "table" -> "`spark_catalog`.`default`.`t`",
          "fieldName" -> "`point`"),
        context = ExpectedContext(fragment = sqlText, start = 0, stop = sqlText.length - 1))
    }

    // An unknown column is still reported as UNRESOLVED_COLUMN on the session catalog.
    withTable("t") {
      sql("CREATE TABLE t(id int) USING json")
      val sqlText = "COMMENT ON TABLE t COLUMN (id IS 'x', nope IS 'y')"
      checkError(
        exception = analysisException(sqlText),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map("objectName" -> "`nope`", "proposal" -> "`id`"),
        context = ExpectedContext(fragment = sqlText, start = 0, stop = sqlText.length - 1))
    }

    // Commenting a partition column is rejected.
    withTable("t") {
      sql("CREATE TABLE t(id int, p string) USING json PARTITIONED BY (p)")
      checkError(
        exception = intercept[AnalysisException](
          sql("COMMENT ON TABLE t COLUMN (id IS 'id col', p IS 'part col')")),
        condition = "CANNOT_ALTER_PARTITION_COLUMN",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t`",
          "columnName" -> "`p`"))
    }
  }

  test("SPARK-54831: session-catalog V1 comment routing is scoped to COMMENT ON ... COLUMN") {
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")

    // The dedicated V1 comment command only handles the `COMMENT ON ... COLUMN` syntax. The
    // equivalent bulk / nested-field `ALTER TABLE ... ALTER COLUMN ... COMMENT` forms build the
    // same `AlterColumns` plan but keep their pre-existing UNSUPPORTED_FEATURE.TABLE_OPERATION
    // error on the session catalog, so this PR does not silently change ALTER TABLE behavior.
    withTable("t") {
      sql("CREATE TABLE t(id int, data string, point struct<x: double, y: double>) USING json")

      // Bulk ALTER COLUMN comment change (multiple columns) is still unsupported on V1.
      checkError(
        exception = intercept[AnalysisException](
          sql("ALTER TABLE t ALTER COLUMN id COMMENT 'id col', data COMMENT 'data col'")),
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        sqlState = "0A000",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t`",
          "operation" -> "ALTER COLUMN in bulk"))
      assert(columnComment("t", "id").isEmpty)
      assert(columnComment("t", "data").isEmpty)

      // Nested-field ALTER COLUMN comment change is still unsupported on V1.
      checkError(
        exception = intercept[AnalysisException](
          sql("ALTER TABLE t ALTER COLUMN point.x COMMENT 'x field'")),
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        sqlState = "0A000",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t`",
          "operation" -> "ALTER COLUMN with qualified column"))
      val struct = spark.table("t").schema("point").dataType.asInstanceOf[StructType]
      assert(struct("x").getComment().isEmpty)

      // The single-column, top-level ALTER COLUMN comment change keeps working on V1.
      sql("ALTER TABLE t ALTER COLUMN id COMMENT 'id col'")
      assert(columnComment("t", "id") === Some("id col"))
    }
  }

  test("SPARK-54831: COMMENT ON TABLE ... COLUMN cannot change parent and child fields in the " +
    "same command") {
    spark.conf.set(V2_SESSION_CATALOG_IMPLEMENTATION, "builtin")

    withTable("testcat.ns1.ns2.t") {
      sql(
        "CREATE TABLE testcat.ns1.ns2.t(id int, " +
          "point struct<x: double, y: double>) USING foo")

      val sqlText =
        """COMMENT ON TABLE testcat.ns1.ns2.t COLUMN (
          | point IS 'point col',
          | point.x IS 'x field')""".stripMargin
      checkError(
        exception = intercept[AnalysisException](sql(sqlText)),
        condition = "NOT_SUPPORTED_CHANGE_SAME_COLUMN",
        parameters = Map(
          "table" -> "`testcat`.`ns1`.`ns2`.`t`",
          "fieldName" -> "`point`"),
        context = ExpectedContext(fragment = sqlText, start = 0, stop = sqlText.length - 1))
    }
  }

  // Returns the comment of a top-level column as stored in the table schema. Reads it from the
  // StructField metadata (not DESCRIBE, which renders both an absent and an empty comment as the
  // same empty string) so callers can distinguish a removed comment (None) from an empty one
  // (Some("")).
  private def columnComment(tableName: String, columnName: String): Option[String] = {
    spark.table(tableName).schema(columnName).getComment()
  }

  test("SPARK-31015: star expression should work for qualified column names for v2 tables") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, name string) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'hello')")

      def check(tbl: String): Unit = {
        checkAnswer(sql(s"SELECT testcat.ns1.ns2.tbl.* FROM $tbl"), Row(1, "hello"))
        checkAnswer(sql(s"SELECT ns1.ns2.tbl.* FROM $tbl"), Row(1, "hello"))
        checkAnswer(sql(s"SELECT ns2.tbl.* FROM $tbl"), Row(1, "hello"))
        checkAnswer(sql(s"SELECT tbl.* FROM $tbl"), Row(1, "hello"))
      }

      // Test with qualified table name "testcat.ns1.ns2.tbl".
      check(t)

      // Test if current catalog and namespace is respected in column resolution.
      sql("USE testcat.ns1.ns2")
      check("tbl")

      checkError(
        exception = analysisException(s"SELECT ns1.ns2.ns3.tbl.* from $t"),
        condition = "CANNOT_RESOLVE_STAR_EXPAND",
        parameters = Map(
          "targetString" -> "`ns1`.`ns2`.`ns3`.`tbl`",
          "columns" -> "`id`, `name`"),
        context = ExpectedContext(fragment = "ns1.ns2.ns3.tbl.*", start = 7, stop = 23))
    }
  }

  test("SPARK-32168: INSERT OVERWRITE - hidden days partition - dynamic mode") {
    def testTimestamp(daysOffset: Int): Timestamp = {
      Timestamp.valueOf(LocalDate.of(2020, 1, 1 + daysOffset).atStartOfDay())
    }

    withSQLConf(PARTITION_OVERWRITE_MODE.key -> PartitionOverwriteMode.DYNAMIC.toString) {
      val t1 = s"${catalogAndNamespace}tbl"
      withTable(t1) {
        val df = spark.createDataFrame(Seq(
          (testTimestamp(1), "a"),
          (testTimestamp(2), "b"),
          (testTimestamp(3), "c"))).toDF("ts", "data")
        df.createOrReplaceTempView("source_view")

        sql(s"CREATE TABLE $t1 (ts timestamp, data string) " +
            s"USING $v2Format PARTITIONED BY (days(ts))")
        sql(s"INSERT INTO $t1 VALUES " +
            s"(CAST(date_add('2020-01-01', 2) AS timestamp), 'dummy'), " +
            s"(CAST(date_add('2020-01-01', 4) AS timestamp), 'keep')")
        sql(s"INSERT OVERWRITE TABLE $t1 SELECT ts, data FROM source_view")

        val expected = spark.createDataFrame(Seq(
          (testTimestamp(1), "a"),
          (testTimestamp(2), "b"),
          (testTimestamp(3), "c"),
          (testTimestamp(4), "keep"))).toDF("ts", "data")

        verifyTable(t1, expected)
      }
    }
  }

  test("SPARK-33505: insert into partitioned table") {
    val t = "testpart.ns1.ns2.tbl"
    withTable(t) {
      sql(s"""
        |CREATE TABLE $t (id bigint, city string, data string)
        |USING foo
        |PARTITIONED BY (id, city)""".stripMargin)
      val partTable = catalog("testpart").asTableCatalog
        .loadTable(Identifier.of(Array("ns1", "ns2"), "tbl")).asInstanceOf[InMemoryPartitionTable]
      val expectedPartitionIdent = InternalRow.fromSeq(Seq(1, UTF8String.fromString("NY")))
      assert(!partTable.partitionExists(expectedPartitionIdent))
      sql(s"INSERT INTO $t PARTITION(id = 1, city = 'NY') SELECT 'abc'")
      assert(partTable.partitionExists(expectedPartitionIdent))
      // Insert into the existing partition must not fail
      sql(s"INSERT INTO $t PARTITION(id = 1, city = 'NY') SELECT 'def'")
      assert(partTable.partitionExists(expectedPartitionIdent))
    }
  }

  test("View commands are not supported in v2 catalogs that don't implement ViewCatalog") {
    def validateViewCommand(sqlStatement: String): Unit = {
      val e = analysisException(sqlStatement)
      checkError(
        e,
        condition = "MISSING_CATALOG_ABILITY.VIEWS",
        parameters = Map("plugin" -> "testcat"))
    }

    validateViewCommand("DROP VIEW testcat.v")
    validateViewCommand("ALTER VIEW testcat.v SET TBLPROPERTIES ('key' = 'val')")
    validateViewCommand("ALTER VIEW testcat.v UNSET TBLPROPERTIES ('key')")
    validateViewCommand("ALTER VIEW testcat.v AS SELECT 1")
  }

  test("SPARK-33924: INSERT INTO .. PARTITION preserves the partition location") {
    val t = "testpart.ns1.ns2.tbl"
    withTable(t) {
      sql(s"""
        |CREATE TABLE $t (id bigint, city string, data string)
        |USING foo
        |PARTITIONED BY (id, city)""".stripMargin)
      val partTable = catalog("testpart").asTableCatalog
        .loadTable(Identifier.of(Array("ns1", "ns2"), "tbl")).asInstanceOf[InMemoryPartitionTable]

      val loc = "partition_location"
      sql(s"ALTER TABLE $t ADD PARTITION (id = 1, city = 'NY') LOCATION '$loc'")

      val ident = InternalRow.fromSeq(Seq(1, UTF8String.fromString("NY")))
      assert(partTable.loadPartitionMetadata(ident).get("location") === loc)

      sql(s"INSERT INTO $t PARTITION(id = 1, city = 'NY') SELECT 'abc'")
      assert(partTable.loadPartitionMetadata(ident).get("location") === loc)
    }
  }

  test("SPARK-34468: rename table in place when the destination name has single part") {
    val tbl = s"${catalogAndNamespace}src_tbl"
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl (c0 INT) USING $v2Format")
      sql(s"INSERT INTO $tbl SELECT 0")
      checkAnswer(sql(s"SHOW TABLES FROM testcat.ns1.ns2 LIKE 'new_tbl'"), Nil)
      sql(s"ALTER TABLE $tbl RENAME TO new_tbl")
      checkAnswer(
        sql(s"SHOW TABLES FROM testcat.ns1.ns2 LIKE 'new_tbl'"),
        Row("ns1.ns2", "new_tbl", false))
      checkAnswer(sql(s"SELECT c0 FROM ${catalogAndNamespace}new_tbl"), Row(0))
    }
  }

  test("SPARK-36481: Test for SET CATALOG statement") {
    registerCatalog("testcat3", classOf[InMemoryCatalog])
    registerCatalog("testcat4", classOf[InMemoryCatalog])

    assertCurrentCatalog(SESSION_CATALOG_NAME)

    sql("SET CATALOG testcat")
    assertCurrentCatalog("testcat")

    sql("SET CATALOG testcat2")
    assertCurrentCatalog("testcat2")

    sql("SET CATALOG 'testcat3'")
    assertCurrentCatalog("testcat3")

    sql("SET CATALOG \"testcat4\"")
    assertCurrentCatalog("testcat4")

    checkSetCatalogNotFoundError("not_exist_catalog", "not_exist_catalog")
  }

  test("SPARK-49757: SET CATALOG statement with IDENTIFIER should work") {
    assertCurrentCatalog(SESSION_CATALOG_NAME)

    sql("SET CATALOG IDENTIFIER('testcat')")
    assertCurrentCatalog("testcat")

    spark.sql("SET CATALOG IDENTIFIER(:param)", Map("param" -> "testcat2"))
    assertCurrentCatalog("testcat2")

    checkSetCatalogNotFoundError("not_exist_catalog", "IDENTIFIER('not_exist_catalog')")
  }

  test("SPARK-49757: SET CATALOG statement with IDENTIFIER with multipart name should fail") {
    assertCurrentCatalog(SESSION_CATALOG_NAME)

    checkError(
      exception = intercept[AnalysisException] {
        spark.sql("SET CATALOG IDENTIFIER(:param)", Map("param" -> "testcat.ns1"))
      },
      condition = "INVALID_SQL_SYNTAX.MULTI_PART_NAME",
      parameters = Map(
        "name" -> "`testcat`.`ns1`",
        "statement" -> "SET CATALOG"
      ))
  }

  test("SPARK-55155: SET CATALOG statement with foldable expressions") {
    assertCurrentCatalog(SESSION_CATALOG_NAME)

    sql("SET CATALOG CAST(\"testcat\" AS STRING)")
    assertCurrentCatalog("testcat")

    sql("SET CATALOG CONCAT('test', 'cat2')")
    assertCurrentCatalog("testcat2")
  }

  test("SPARK-55155: SET CATALOG statement is case-sensitive") {
    assertCurrentCatalog(SESSION_CATALOG_NAME)

    checkSetCatalogNotFoundError("teStCaT", "teStCaT")
    checkSetCatalogNotFoundError("teStCaT", "'teStCaT'")
    checkSetCatalogNotFoundError("teStCaT", "IDENTIFIER('teStCaT')")
    checkSetCatalogNotFoundError("teStCaT", "CONCAT('teSt', 'CaT')")
  }

  test("SPARK-55155: SET CATALOG with session temp variable") {
    registerCatalog("testcat3", classOf[InMemoryCatalog])
    registerCatalog("testcat4", classOf[InMemoryCatalog])
    assertCurrentCatalog(SESSION_CATALOG_NAME)

    // Declare and set the session temp variable
    sql("DECLARE cat_name STRING DEFAULT 'testcat'")
    sql("DECLARE cat_name2 STRING")
    sql("SET VAR cat_name2 = 'testcat2'")

    // Using the session temp variable without IDENTIFIER()
    sql("SET CATALOG cat_name")
    assertCurrentCatalog("testcat")
    sql("SET CATALOG cat_name2")
    assertCurrentCatalog("testcat2")
    // Using the session temp variable with IDENTIFIER()
    sql("SET CATALOG IDENTIFIER(cat_name)")
    assertCurrentCatalog("testcat")
    sql("SET CATALOG IDENTIFIER(cat_name2)")
    assertCurrentCatalog("testcat2")

    // Fallback to literal when name is not a variable
    sql("SET CATALOG testcat3")
    assertCurrentCatalog("testcat3")
    sql("SET CATALOG testcat4")
    assertCurrentCatalog("testcat4")
  }

  test("SPARK-55155: SET CATALOG with multipart identifiers should fail") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("SET CATALOG testcat.ns1")
      },
      condition = "INVALID_SQL_SYNTAX.MULTI_PART_NAME",
      parameters = Map(
        "name" -> "`testcat`.`ns1`",
        "statement" -> "SET CATALOG"
      ))
  }

  test("SPARK-55155: SET CATALOG with unresolved expressions should fail") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("SET CATALOG substring(foo, 1, 3)")
      },
      condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
      parameters = Map("objectName" -> "`foo`"),
      queryContext = Array(ExpectedContext(fragment = "foo", start = 22, stop = 24)))
  }

  test("SPARK-55155: SET CATALOG with non-deterministic expressions should fail") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("SET CATALOG rand()")
      },
      condition = "INVALID_NON_DETERMINISTIC_EXPRESSIONS",
      parameters = Map("sqlExprs" -> "\"rand()\""),
      queryContext =
        Array(ExpectedContext(fragment = "SET CATALOG rand()", start = 0, stop = 17)))
  }

  test("SPARK-55155: SET CATALOG with null values should fail") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("SET CATALOG NULL")
      },
      condition = "NOT_A_CONSTANT_STRING.WRONG_TYPE",
      parameters = Map("expr" -> "NULL", "name" -> "IDENTIFIER", "dataType" -> "void"),
      queryContext = Array(ExpectedContext(fragment = "NULL", start = 12, stop = 15)))

    checkError(
      exception = intercept[AnalysisException] {
        sql("SET CATALOG CAST(NULL AS STRING)")
      },
      condition = "NOT_A_CONSTANT_STRING.NULL",
      parameters = Map("expr" -> "CAST(NULL AS STRING)", "name" -> "IDENTIFIER"),
      queryContext =
        Array(ExpectedContext(fragment = "CAST(NULL AS STRING)", start = 12, stop = 31)))
  }

  test("SPARK-55155: SET CATALOG with non-string types should fail") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("SET CATALOG 42")
      },
      condition = "NOT_A_CONSTANT_STRING.WRONG_TYPE",
      parameters = Map("expr" -> "42", "name" -> "IDENTIFIER", "dataType" -> "int"),
      queryContext = Array(ExpectedContext(fragment = "42", start = 12, stop = 13))
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("SET CATALOG 3.14")
      },
      condition = "NOT_A_CONSTANT_STRING.WRONG_TYPE",
      parameters = Map("expr" -> "3.14BD", "name" -> "IDENTIFIER", "dataType" -> "decimal(3,2)"),
      queryContext = Array(ExpectedContext(fragment = "3.14", start = 12, stop = 15)))
  }

  test("SET CATALOG with special characters with backticks in identifier") {
    assertCurrentCatalog(SESSION_CATALOG_NAME)

    // Test catalog name with special characters like %, @, -, $, #
    val catalogName = "te%s@t-c$a#t"
    registerCatalog(catalogName, classOf[InMemoryCatalog])
    // Use backtick-quoted identifier
    sql(s"SET CATALOG `$catalogName`")
    assertCurrentCatalog(catalogName)
  }

  test("SET CATALOG with backtick character in identifier") {
    assertCurrentCatalog(SESSION_CATALOG_NAME)

    val catalogName = "test`quote"
    registerCatalog(catalogName, classOf[InMemoryCatalog])
    // Use double backticks to escape the backtick in the name
    sql("SET CATALOG `test``quote`")
    assertCurrentCatalog(catalogName)
  }

  test("SPARK-35973: ShowCatalogs") {
    val schema = new StructType()
      .add("catalog", StringType, nullable = false)

    val df = sql("SHOW CATALOGS")
    assert(df.schema === schema)
    assert(df.collect() === Array(Row("spark_catalog")))

    sql("use testcat")
    sql("use testpart")
    sql("use testcat2")
    assert(sql("SHOW CATALOGS").collect() === Array(
      Row("spark_catalog"), Row("testcat"), Row("testcat2"), Row("testpart")))

    assert(sql("SHOW CATALOGS LIKE 'test*'").collect() === Array(
      Row("testcat"), Row("testcat2"), Row("testpart")))

    assert(sql("SHOW CATALOGS LIKE 'testcat*'").collect() === Array(
      Row("testcat"), Row("testcat2")))

    assert(sql("SHOW CATALOGS LIKE 'TESTCAT*'").collect() === Array(
      Row("testcat"), Row("testcat2")))

    assert(sql("SHOW CATALOGS 'TESTCAT*'").collect() === Array(
      Row("testcat"), Row("testcat2")))

    assert(sql("SHOW CATALOGS 'non_existing_catalog_pattern'").collect().isEmpty)
  }

  test("SPARK-49543: ShowCollations") {
    val schema = new StructType()
      .add("NAME", StringType, nullable = false)
      .add("LANGUAGE", StringType, nullable = true)
      .add("COUNTRY", StringType, nullable = true)
      .add("ACCENT_SENSITIVITY", StringType, nullable = false)
      .add("CASE_SENSITIVITY", StringType, nullable = false)
      .add("PAD_ATTRIBUTE", StringType, nullable = false)
      .add("ICU_VERSION", StringType, nullable = true)

    val df = sql("SHOW COLLATIONS")
    assert(df.schema === schema)

    val allCollations = df.collect()
    assert(allCollations.exists(_.getString(0) == "UTF8_BINARY"))
    assert(allCollations.exists(_.getString(0) == "UNICODE"))
    assert(allCollations.exists(_.getString(0) == "UNICODE_CI"))

    val utf8Row = allCollations.find(_.getString(0) == "UTF8_BINARY").get
    assert(utf8Row.getString(3) == "ACCENT_SENSITIVE")
    assert(utf8Row.getString(4) == "CASE_SENSITIVE")

    val likeResult = sql("SHOW COLLATIONS LIKE 'UNICODE*'").collect()
    assert(likeResult.nonEmpty)
    assert(likeResult.forall(_.getString(0).startsWith("UNICODE")))

    val exactResult = sql("SHOW COLLATIONS LIKE 'UTF8_BINARY'").collect()
    assert(exactResult.length == 1)
    assert(exactResult.head.getString(0) == "UTF8_BINARY")
  }

  test("CREATE INDEX should fail") {
    val t = "testcat.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string COMMENT 'hello') USING foo")
      val sql1 = s"CREATE index i1 ON $t(non_exist)"
      checkError(
        exception = analysisException(sql1),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        sqlState = "42703",
        parameters = Map(
          "objectName" -> "`non_exist`",
          "proposal" -> "`id`, `data`"),
        context = ExpectedContext(fragment = sql1, start = 0, stop = 40))

      val sql2 = s"CREATE index i1 ON $t(id)"
      checkError(
        exception = analysisException(sql2),
        condition = "_LEGACY_ERROR_TEMP_1332",
        parameters = Map(
          "errorMessage" -> "CreateIndex is not supported in this table testcat.tbl."))
    }
  }

  test("SPARK-37294: insert ANSI intervals into a table partitioned by the interval columns") {
    val tbl = "testpart.interval_table"
    Seq(PartitionOverwriteMode.DYNAMIC, PartitionOverwriteMode.STATIC).foreach { mode =>
      withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> mode.toString) {
        withTable(tbl) {
          sql(
            s"""
               |CREATE TABLE $tbl (i INT, part1 INTERVAL YEAR, part2 INTERVAL DAY) USING $v2Format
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

  test("Check HasPartitionKey from InMemoryPartitionTable") {
    val t = "testpart.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id string) USING foo PARTITIONED BY (key int)")
      val table = catalog("testpart").asTableCatalog
          .loadTable(Identifier.of(Array(), "tbl"))
          .asInstanceOf[InMemoryPartitionTable]

      sql(s"INSERT INTO $t VALUES ('a', 1), ('b', 2), ('c', 3)")
      var partKeys = table.data.map(_.partitionKey().getInt(0))
      assert(partKeys.length == 3)
      assert(partKeys.toSet == Set(1, 2, 3))

      sql(s"ALTER TABLE $t DROP PARTITION (key=3)")
      partKeys = table.data.map(_.partitionKey().getInt(0))
      assert(partKeys.length == 2)
      assert(partKeys.toSet == Set(1, 2))

      sql(s"ALTER TABLE $t ADD PARTITION (key=4)")
      partKeys = table.data.map(_.partitionKey().getInt(0))
      assert(partKeys.length == 3)
      assert(partKeys.toSet == Set(1, 2, 4))

      sql(s"INSERT INTO $t VALUES ('c', 3), ('e', 5)")
      partKeys = table.data.map(_.partitionKey().getInt(0))
      assert(partKeys.length == 5)
      assert(partKeys.toSet == Set(1, 2, 3, 4, 5))
    }
  }

  test("Check HasPartitionStatistics from InMemoryPartitionTable") {
    val t = "testpart.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id string) USING foo PARTITIONED BY (key int)")
      val table = catalog("testpart").asTableCatalog
        .loadTable(Identifier.of(Array(), "tbl"))
        .asInstanceOf[InMemoryPartitionTable]

      var partSizes = table.data.map(_.sizeInBytes().getAsLong)
      var partRowCounts = table.data.map(_.numRows().getAsLong)
      var partFiles = table.data.map(_.filesCount().getAsLong)
      assert(partSizes.length == 0)
      assert(partRowCounts.length == 0)
      assert(partFiles.length == 0)

      sql(s"INSERT INTO $t VALUES ('a', 1), ('b', 2), ('c', 3)")
      partSizes = table.data.map(_.sizeInBytes().getAsLong)
      assert(partSizes.length == 3)
      assert(partSizes.toSet == Set(100, 100, 100))
      partRowCounts = table.data.map(_.numRows().getAsLong)
      assert(partRowCounts.length == 3)
      assert(partRowCounts.toSet == Set(1, 1, 1))
      partFiles = table.data.map(_.filesCount().getAsLong)
      assert(partFiles.length == 3)
      assert(partFiles.toSet == Set(100, 100, 100))

      sql(s"ALTER TABLE $t DROP PARTITION (key=3)")
      partSizes = table.data.map(_.sizeInBytes().getAsLong)
      assert(partSizes.length == 2)
      assert(partSizes.toSet == Set(100, 100))
      partRowCounts = table.data.map(_.numRows().getAsLong)
      assert(partRowCounts.length == 2)
      assert(partRowCounts.toSet == Set(1, 1))
      partFiles = table.data.map(_.filesCount().getAsLong)
      assert(partFiles.length == 2)
      assert(partFiles.toSet == Set(100, 100))

      sql(s"ALTER TABLE $t ADD PARTITION (key=4)")
      partSizes = table.data.map(_.sizeInBytes().getAsLong)
      assert(partSizes.length == 3)
      assert(partSizes.toSet == Set(100, 100, 100))
      partRowCounts = table.data.map(_.numRows().getAsLong)
      assert(partRowCounts.length == 3)
      assert(partRowCounts.toSet == Set(1, 1, 0))
      partFiles = table.data.map(_.filesCount().getAsLong)
      assert(partFiles.length == 3)
      assert(partFiles.toSet == Set(100, 100, 100))

      sql(s"INSERT INTO $t VALUES ('c', 3), ('e', 5)")
      partSizes = table.data.map(_.sizeInBytes().getAsLong)
      assert(partSizes.length == 5)
      assert(partSizes.toSet == Set(100, 100, 100, 100, 100))
      partRowCounts = table.data.map(_.numRows().getAsLong)
      assert(partRowCounts.length == 5)
      assert(partRowCounts.toSet == Set(1, 1, 0, 1, 1))
      partFiles = table.data.map(_.filesCount().getAsLong)
      assert(partFiles.length == 5)
      assert(partFiles.toSet == Set(100, 100, 100, 100, 100))
    }
  }

  test("time travel") {
    sql("use testcat")
    // The testing in-memory table simply append the version/timestamp to the table name when
    // looking up tables.
    val t1 = "testcat.tSnapshot123456789"
    val t2 = "testcat.t2345678910"
    withTable(t1, t2) {
      sql(s"CREATE TABLE $t1 (id int) USING foo")
      sql(s"CREATE TABLE $t2 (id int) USING foo")

      sql(s"INSERT INTO $t1 VALUES (1)")
      sql(s"INSERT INTO $t1 VALUES (2)")
      sql(s"INSERT INTO $t2 VALUES (3)")
      sql(s"INSERT INTO $t2 VALUES (4)")

      val res1_sql = sql("SELECT * FROM t VERSION AS OF 'Snapshot123456789'").collect()
      assert(res1_sql === Array(Row(1), Row(2)))
      val res1_df = spark.read.option("versionAsOf", "Snapshot123456789").table("t").collect()
      assert(res1_df === Array(Row(1), Row(2)))
      val res2_sql = sql("SELECT * FROM t VERSION AS OF 2345678910").collect()
      assert(res2_sql === Array(Row(3), Row(4)))
      val res2_df = spark.read.option("versionAsOf", "2345678910").table("t").collect()
      assert(res2_df === Array(Row(3), Row(4)))
    }

    val ts1 = DateTimeUtils.stringToTimestampAnsi(
      UTF8String.fromString("2019-01-29 00:37:58"),
      DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
    val ts2 = DateTimeUtils.stringToTimestampAnsi(
      UTF8String.fromString("2021-01-29 00:00:00"),
      DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
    val ts1InSeconds = MICROSECONDS.toSeconds(ts1).toString
    val ts2InSeconds = MICROSECONDS.toSeconds(ts2).toString

    val t = "testcat.t"
    val t3 = s"testcat.t$ts1"
    val t4 = s"testcat.t$ts2"
    withTable(t, t3, t4) {
      sql(s"CREATE TABLE $t (ts STRING) USING foo")
      sql(s"CREATE TABLE $t3 (id int) USING foo")
      sql(s"CREATE TABLE $t4 (id int) USING foo")

      sql(s"INSERT INTO $t VALUES ('2019-01-29 00:37:58')")
      sql(s"INSERT INTO $t3 VALUES (5)")
      sql(s"INSERT INTO $t3 VALUES (6)")
      sql(s"INSERT INTO $t4 VALUES (7)")
      sql(s"INSERT INTO $t4 VALUES (8)")

      val res1_sql = sql("SELECT * FROM t TIMESTAMP AS OF '2019-01-29 00:37:58'").collect()
      assert(res1_sql === Array(Row(5), Row(6)))
      val res1_df = spark.read.option("timestampAsOf", "2019-01-29 00:37:58").table("t").collect()
      assert(res1_df === Array(Row(5), Row(6)))
      val res2_sql = sql("SELECT * FROM t TIMESTAMP AS OF '2021-01-29 00:00:00'").collect()
      assert(res2_sql === Array(Row(7), Row(8)))
      val res2_df = spark.read.option("timestampAsOf", "2021-01-29 00:00:00").table("t").collect()
      assert(res2_df === Array(Row(7), Row(8)))

      val res3 = sql(s"SELECT * FROM t TIMESTAMP AS OF $ts1InSeconds").collect()
      assert(res3 === Array(Row(5), Row(6)))
      val res4 = sql(s"SELECT * FROM t TIMESTAMP AS OF $ts2InSeconds").collect()
      assert(res4 === Array(Row(7), Row(8)))
      val res5 = sql(s"SELECT * FROM t FOR SYSTEM_TIME AS OF $ts1InSeconds").collect()
      assert(res5 === Array(Row(5), Row(6)))
      val res6 = sql(s"SELECT * FROM t FOR SYSTEM_TIME AS OF $ts2InSeconds").collect()
      assert(res6 === Array(Row(7), Row(8)))
      val res7 = sql("SELECT * FROM t TIMESTAMP AS OF make_date(2021, 1, 29)").collect()
      assert(res7 === Array(Row(7), Row(8)))
      val res8 = sql("SELECT * FROM t TIMESTAMP AS OF to_timestamp('2021-01-29 00:00:00')")
        .collect()
      assert(res8 === Array(Row(7), Row(8)))
      // Scalar subquery is also supported.
      val res9 = sql("SELECT * FROM t TIMESTAMP AS OF (SELECT make_date(2021, 1, 29))").collect()
      assert(res9 === Array(Row(7), Row(8)))
      // Nested subquery also works
      val res10 = sql("SELECT * FROM t TIMESTAMP AS OF (SELECT (SELECT make_date(2021, 1, 29)))")
        .collect()
      assert(res10 === Array(Row(7), Row(8)))
      // Subquery with table reference
      val res11 = sql("SELECT * FROM t TIMESTAMP AS OF (SELECT MIN(ts) FROM t)").collect()
      assert(res11 === Array(Row(5), Row(6)))

      checkError(
        exception = intercept[AnalysisException] {
          // `current_date()` is a valid expression for time travel timestamp, but the test uses
          // a fake time travel implementation that only supports two hardcoded timestamp values.
          sql("SELECT * FROM t TIMESTAMP AS OF current_date()").collect()
        },
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> "`t`"),
        context = ExpectedContext(
          fragment = "t",
          start = 14,
          stop = 14))

      checkError(
        exception = analysisException("SELECT * FROM t TIMESTAMP AS OF INTERVAL 1 DAY"),
        condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT",
        parameters = Map(
          "expr" -> "\"INTERVAL '1' DAY\""))

      checkError(
        exception = analysisException("SELECT * FROM t TIMESTAMP AS OF 'abc'"),
        condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT",
        parameters = Map("expr" -> "\"abc\""))

      checkError(
        exception = analysisException(s"SELECT * FROM $t TIMESTAMP AS OF NULL"),
        condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT",
        parameters = Map("expr" -> "\"NULL\""))

      checkError(
        exception = intercept[AnalysisException] {
          spark.read.option("timestampAsOf", "abc").table("t").collect()
        },
        condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.OPTION",
        parameters = Map("expr" -> "'abc'"))

      checkError(
        exception = intercept[AnalysisException] {
          spark.read
            .option("timestampAsOf", "abc")
            .option("versionAsOf", "1")
            .table("t")
            .collect()
        },
        condition = "INVALID_TIME_TRAVEL_SPEC")

      // A timestamp that reads a file is rejected, as the analyzer reads no file, and the file
      // is not looked up or opened.
      withSQLConf(FileTypeDriverAccessFileSystem.conf) {
        FileTypeDriverAccessFileSystem.clear()
        val missing = FileTypeDriverAccessFileSystem.uriOf(new java.io.File("/no/such/dir/ts.txt"))
        val file = s"CAST(named_struct('uri', '$missing', 'offset', CAST(NULL AS BIGINT), " +
          "'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), " +
          "'checksum', CAST(NULL AS STRING)) AS FILE)"
        val query = s"SELECT * FROM t TIMESTAMP AS OF CAST($file AS STRING)"
        val e = analysisException(query)
        assert(e.getCondition === "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.UNEVALUABLE")
        // EXPLAIN reports a planning error in its output instead of throwing it.
        val explain = sql(s"EXPLAIN $query").collect().map(_.getString(0)).mkString("\n")
        assert(explain.contains("Error occurred during query planning"))
        assert(explain.contains("INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.UNEVALUABLE"))
        assert(FileTypeDriverAccessFileSystem.driverAccesses.isEmpty)
        FileTypeDriverAccessFileSystem.clear()
      }

      checkError(
        exception = analysisException("SELECT * FROM t TIMESTAMP AS OF current_user()"),
        condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.UNEVALUABLE",
        parameters = Map("expr" -> "\"current_user()\""))

      checkError(
        exception = analysisException("SELECT * FROM t TIMESTAMP AS OF CAST(rand() AS STRING)"),
        condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.NON_DETERMINISTIC",
        parameters = Map("expr" -> "\"CAST(rand() AS STRING)\""))

      checkError(
        exception = analysisException("SELECT * FROM t TIMESTAMP AS OF abs(true)"),
        condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
        sqlState = None,
        parameters = Map(
          "sqlExpr" -> "\"abs(true)\"",
          "paramIndex" -> "first",
          "inputSql" -> "\"true\"",
          "inputType" -> "\"BOOLEAN\"",
          "requiredType" ->
            "(\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\")"),
        context = ExpectedContext(
          fragment = "abs(true)",
          start = 32,
          stop = 40))

      checkError(
        exception = analysisException("SELECT * FROM parquet.`/the/path` VERSION AS OF 1"),
        condition = "UNSUPPORTED_FEATURE.TIME_TRAVEL",
        sqlState = None,
        parameters = Map("relationId" -> "`parquet`.`/the/path`"))

      checkError(
        exception = analysisException("WITH x AS (SELECT 1) SELECT * FROM x VERSION AS OF 1"),
        condition = "UNSUPPORTED_FEATURE.TIME_TRAVEL",
        sqlState = None,
        parameters = Map("relationId" -> "`x`"))

      checkError(
        exception = analysisException("SELECT * FROM non_exist VERSION AS OF 1"),
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> "`non_exist`"),
        context = ExpectedContext(
          fragment = "non_exist",
          start = 14,
          stop = 22))

      val subquery1 = "SELECT 1 FROM non_exist"
      checkError(
        exception = analysisException(s"SELECT * FROM t TIMESTAMP AS OF ($subquery1)"),
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> "`non_exist`"),
        ExpectedContext(
          fragment = "non_exist",
          start = 47,
          stop = 55))
      // Nested subquery should also report error correctly.
      checkError(
        exception = analysisException(s"SELECT * FROM t TIMESTAMP AS OF (SELECT ($subquery1))"),
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> "`non_exist`"),
        ExpectedContext(
          fragment = "non_exist",
          start = 55,
          stop = 63))

      val subquery2 = "SELECT col"
      checkError(
        exception = analysisException(s"SELECT * FROM t TIMESTAMP AS OF ($subquery2)"),
        condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
        parameters = Map("objectName" -> "`col`"),
        ExpectedContext(
          fragment = "col",
          start = 40,
          stop = 42))
      checkError(
        exception = analysisException(s"SELECT * FROM t TIMESTAMP AS OF (SELECT ($subquery2))"),
        condition = "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
        parameters = Map("objectName" -> "`col`"),
        ExpectedContext(
          fragment = "col",
          start = 48,
          stop = 50))

      val subquery3 = "SELECT 1, 2"
      checkError(
        exception = analysisException(s"SELECT * FROM t TIMESTAMP AS OF ($subquery3)"),
        condition =
          "INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN",
        parameters = Map("number" -> "2"),
        ExpectedContext(
          fragment = "(SELECT 1, 2)",
          start = 32,
          stop = 44))
      checkError(
        exception = analysisException(s"SELECT * FROM t TIMESTAMP AS OF (SELECT ($subquery3))"),
        condition =
          "INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN",
        parameters = Map("number" -> "2"),
        ExpectedContext(
          fragment = "(SELECT 1, 2)",
          start = 40,
          stop = 52))

      val subquery4 = "SELECT * FROM VALUES (1), (2)"
      checkError(
        exception = intercept[SparkException] {
          sql(s"SELECT * FROM t TIMESTAMP AS OF ($subquery4)").collect()
        },
        condition = "SCALAR_SUBQUERY_TOO_MANY_ROWS",
        parameters = Map.empty,
        ExpectedContext(
          fragment = "(SELECT * FROM VALUES (1), (2))",
          start = 32,
          stop = 62))
      checkError(
        exception = intercept[SparkException] {
          sql(s"SELECT * FROM t TIMESTAMP AS OF (SELECT ($subquery4))").collect()
        },
        condition = "SCALAR_SUBQUERY_TOO_MANY_ROWS",
        parameters = Map.empty,
        ExpectedContext(
          fragment = "(SELECT * FROM VALUES (1), (2))",
          start = 40,
          stop = 70))
    }
  }

  test("time travel with a subquery that reads a CTE of the enclosing query") {
    sql("use testcat")
    // The testing in-memory table simply appends the timestamp to the table name when looking up
    // tables.
    val ts1 = DateTimeUtils.stringToTimestampAnsi(
      UTF8String.fromString("2019-01-29 00:37:58"),
      DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
    val ts2 = DateTimeUtils.stringToTimestampAnsi(
      UTF8String.fromString("2021-01-29 00:00:00"),
      DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
    val t1 = s"testcat.t$ts1"
    val t2 = s"testcat.t$ts2"
    withTable(t1, t2) {
      sql(s"CREATE TABLE $t1 (id int) USING foo")
      sql(s"CREATE TABLE $t2 (id int) USING foo")
      sql(s"INSERT INTO $t1 VALUES (5), (6)")
      sql(s"INSERT INTO $t2 VALUES (7), (8)")
      val rowsAsOfTs1 = Seq(Row(5), Row(6))
      val rowsAsOfTs2 = Seq(Row(7), Row(8))
      val ts1Literal = "TIMESTAMP '2019-01-29 00:37:58'"
      val ts2Literal = "TIMESTAMP '2021-01-29 00:00:00'"
      val cutoff = s"cutoff AS (SELECT $ts2Literal AS ts)"
      val asOfCutoff = "TIMESTAMP AS OF (SELECT ts FROM cutoff)"

      checkAnswer(sql(s"WITH $cutoff SELECT * FROM t $asOfCutoff"), rowsAsOfTs2)
      // The subquery reads the CTE in a subquery of its own.
      checkAnswer(
        sql(s"WITH $cutoff SELECT * FROM t TIMESTAMP AS OF (SELECT (SELECT ts FROM cutoff))"),
        rowsAsOfTs2)
      // Also in an IN subquery, and in LATERAL, scalar and EXISTS subqueries that reference a
      // column of the subquery around them.
      Seq(
        s"SELECT x.ts FROM (SELECT $ts2Literal AS ts) x WHERE x.ts IN (SELECT ts FROM cutoff)",
        "SELECT l.ts FROM (SELECT 1 AS k) x, LATERAL (SELECT ts FROM cutoff WHERE x.k = 1) l",
        "SELECT (SELECT max(ts) AS ts FROM cutoff WHERE x.k = 1) AS ts FROM (SELECT 1 AS k) x",
        s"SELECT x.ts FROM (SELECT $ts2Literal AS ts) x " +
          "WHERE EXISTS (SELECT 1 AS one FROM cutoff WHERE cutoff.ts = x.ts)"
      ).foreach { subquery =>
        checkAnswer(
          sql(s"WITH $cutoff SELECT * FROM t TIMESTAMP AS OF ($subquery)"),
          rowsAsOfTs2)
      }
      // The CTE reads another CTE, directly or in a subquery.
      checkAnswer(
        sql(s"WITH base AS (SELECT $ts2Literal AS ts), cutoff AS (SELECT ts FROM base) " +
          s"SELECT * FROM t $asOfCutoff"),
        rowsAsOfTs2)
      checkAnswer(
        sql(s"WITH base AS (SELECT $ts2Literal AS ts), " +
          "cutoff AS (SELECT (SELECT ts FROM base) AS ts) " +
          s"SELECT * FROM t $asOfCutoff"),
        rowsAsOfTs2)
      // A CTE of the subquery reads a CTE of the enclosing query.
      checkAnswer(
        sql(s"WITH base AS (SELECT $ts2Literal AS ts) SELECT * FROM t " +
          "TIMESTAMP AS OF (WITH cutoff AS (SELECT ts FROM base) SELECT ts FROM cutoff)"),
        rowsAsOfTs2)
      // The subquery reads the innermost CTE of the name.
      checkAnswer(
        sql(s"WITH cutoff AS (SELECT $ts1Literal AS ts) SELECT * FROM t " +
          s"TIMESTAMP AS OF (WITH $cutoff SELECT ts FROM cutoff)"),
        rowsAsOfTs2)
      checkAnswer(
        sql(s"WITH cutoff AS (SELECT $ts1Literal AS ts) SELECT * FROM " +
          s"(WITH $cutoff SELECT * FROM t $asOfCutoff)"),
        rowsAsOfTs2)
      // The query also defines a CTE that the subquery does not read. Its error cannot show
      // that the subquery is evaluated without it, as a CTE that nothing reads is dropped before
      // it is planned. The case with an unread CTE in a subquery expression, below, shows that.
      checkAnswer(
        sql(s"WITH unused AS (SELECT raise_error('unused') AS ts), $cutoff " +
          s"SELECT * FROM t $asOfCutoff"),
        rowsAsOfTs2)
      // The rest of the query can read the CTE too, also with NOT MATERIALIZED. The CTE is
      // evaluated for the subquery apart from the rest of the query.
      Seq("", "NOT MATERIALIZED ").foreach { option =>
        checkAnswer(
          sql(s"WITH cutoff AS $option(SELECT $ts2Literal AS ts, 42 AS n) " +
            s"SELECT tt.id, cutoff.n FROM t $asOfCutoff AS tt, cutoff"),
          Seq(Row(7, 42), Row(8, 42)))
      }
      checkAnswer(
        sql(s"WITH c1 AS (SELECT $ts1Literal AS ts), c2 AS (SELECT $ts2Literal AS ts) " +
          "SELECT * FROM t TIMESTAMP AS OF (SELECT ts FROM c1) UNION ALL " +
          "SELECT * FROM t TIMESTAMP AS OF (SELECT ts FROM c2)"),
        rowsAsOfTs1 ++ rowsAsOfTs2)
      checkAnswer(
        sql("WITH cutoff AS (SELECT TIMESTAMP '2021-01-30 00:00:00' AS ts) " +
          "SELECT * FROM t TIMESTAMP AS OF (SELECT ts FROM cutoff) - INTERVAL 1 DAY"),
        rowsAsOfTs2)
      checkAnswer(
        sql("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) " +
          s"SELECT * FROM t TIMESTAMP AS OF (SELECT CASE WHEN max(n) = 3 THEN $ts2Literal " +
          s"ELSE $ts1Literal END FROM r)"),
        rowsAsOfTs2)
      // The time travel is in the body of another CTE.
      checkAnswer(
        sql(s"WITH $cutoff, tt AS (SELECT * FROM t $asOfCutoff) SELECT * FROM tt"),
        rowsAsOfTs2)
      withTempView("v") {
        sql(s"CREATE TEMPORARY VIEW v AS WITH $cutoff SELECT * FROM t $asOfCutoff")
        checkAnswer(sql("SELECT * FROM v"), rowsAsOfTs2)
      }

      // The time travel is in a subquery expression, whose plan is analyzed on its own, without
      // the CTE definitions of the query around it.
      checkAnswer(
        sql(s"WITH $cutoff SELECT id FROM VALUES (6), (7) AS v(id) WHERE EXISTS " +
          s"(SELECT 1 FROM t $asOfCutoff AS tt WHERE tt.id = v.id)"),
        Row(7))
      checkAnswer(
        sql(s"WITH $cutoff SELECT id FROM VALUES (6), (7) AS v(id) WHERE id IN " +
          s"(SELECT id FROM t $asOfCutoff)"),
        Row(7))
      checkAnswer(sql(s"WITH $cutoff SELECT (SELECT max(id) FROM t $asOfCutoff)"), Row(8))
      checkAnswer(
        sql(s"WITH $cutoff SELECT v.x, l.id FROM VALUES (1) AS v(x), " +
          s"LATERAL (SELECT id FROM t $asOfCutoff) AS l"),
        Seq(Row(1, 7), Row(1, 8)))
      // The timestamp has two subqueries, and only one of them reads the CTE.
      checkAnswer(
        sql(s"WITH $cutoff SELECT id FROM VALUES (6), (7) AS v(id) WHERE EXISTS " +
          "(SELECT 1 FROM t TIMESTAMP AS OF greatest((SELECT ts FROM cutoff), " +
          s"(SELECT $ts1Literal)) AS tt WHERE tt.id = v.id)"),
        Row(7))
      // The CTE is defined in the subquery expression, and can read a CTE of the query around it.
      checkAnswer(
        sql("SELECT id FROM VALUES (6), (7) AS v(id) WHERE EXISTS " +
          s"(WITH $cutoff SELECT 1 FROM t $asOfCutoff AS tt WHERE tt.id = v.id)"),
        Row(7))
      checkAnswer(
        sql(s"WITH base AS (SELECT $ts2Literal AS ts) SELECT id FROM VALUES (6), (7) AS v(id) " +
          "WHERE EXISTS (WITH cutoff AS (SELECT ts FROM base) " +
          s"SELECT 1 FROM t $asOfCutoff AS tt WHERE tt.id = v.id)"),
        Row(7))
      // A CTE of the subquery expression that the timestamp does not read is not evaluated with
      // it, even if it reads a CTE of the query around it. If it were, its reference to `base`,
      // which the plan of the subquery expression does not define, would fail the evaluation.
      checkAnswer(
        sql(s"WITH base AS (SELECT $ts1Literal AS ts) SELECT id FROM VALUES (6), (7) AS v(id) " +
          s"WHERE EXISTS (WITH $cutoff, unread AS (SELECT ts FROM base) " +
          s"SELECT 1 FROM t $asOfCutoff AS tt WHERE tt.id = v.id)"),
        Row(7))
      // The CTE is defined in the query around nested subquery expressions, also when it shadows
      // a CTE of the same name in the main query.
      val existsAsOfCutoff = "SELECT count(*) FROM VALUES (6), (7), (8) AS v(id) WHERE EXISTS " +
        s"(SELECT 1 FROM t $asOfCutoff AS tt WHERE tt.id = v.id)"
      checkAnswer(sql(s"WITH $cutoff SELECT ($existsAsOfCutoff)"), Row(2))
      checkAnswer(sql(s"SELECT (WITH $cutoff $existsAsOfCutoff)"), Row(2))
      checkAnswer(
        sql(s"WITH cutoff AS (SELECT $ts1Literal AS ts) SELECT (WITH $cutoff $existsAsOfCutoff)"),
        Row(2))

      // The scalar subquery fails for more than one row and gives NULL for no row, also when the
      // time travel is in a subquery expression, which the analysis of the query around it
      // evaluates.
      Seq(s"SELECT * FROM t $asOfCutoff", existsAsOfCutoff).foreach { query =>
        val tooManyRows =
          s"WITH cutoff AS (SELECT $ts1Literal AS ts UNION ALL SELECT $ts2Literal) $query"
        checkError(
          exception = intercept[SparkException] {
            sql(tooManyRows).collect()
          },
          condition = "SCALAR_SUBQUERY_TOO_MANY_ROWS",
          parameters = Map.empty,
          ExpectedContext(
            fragment = "(SELECT ts FROM cutoff)",
            start = tooManyRows.indexOf("(SELECT ts FROM cutoff)"),
            stop = tooManyRows.indexOf("(SELECT ts FROM cutoff)") + 22))
        Seq(
          s"WITH cutoff AS (SELECT $ts2Literal AS ts WHERE false) $query",
          s"WITH cutoff AS (SELECT CAST(NULL AS TIMESTAMP) AS ts) $query"
        ).foreach { nullTimestamp =>
          checkError(
            exception = analysisException(nullTimestamp),
            condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT",
            parameters = Map("expr" -> "\"NULL\""))
        }
      }
      // In a timestamp with two subqueries, the error has the query context of the subquery
      // that fails, not of the timestamp.
      val twoSubqueries = s"WITH $cutoff, two AS (SELECT $ts1Literal AS ts UNION ALL " +
        s"SELECT $ts2Literal) SELECT * FROM t TIMESTAMP AS OF " +
        "greatest((SELECT ts FROM cutoff), (SELECT ts FROM two))"
      checkError(
        exception = intercept[SparkException] {
          sql(twoSubqueries).collect()
        },
        condition = "SCALAR_SUBQUERY_TOO_MANY_ROWS",
        parameters = Map.empty,
        ExpectedContext(
          fragment = "(SELECT ts FROM two)",
          start = twoSubqueries.indexOf("(SELECT ts FROM two)"),
          stop = twoSubqueries.indexOf("(SELECT ts FROM two)") + 19))
    }
  }

  test("time travel with a subquery that reads a CTE whose analysis is not finished") {
    sql("use testcat")
    val ts2 = DateTimeUtils.stringToTimestampAnsi(
      UTF8String.fromString("2021-01-29 00:00:00"),
      DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
    // The table as of the epoch, which a timestamp of 0 microseconds reads.
    val t0 = "testcat.t0"
    val t2 = s"testcat.t$ts2"
    withTable(t0, t2, "testcat.cfg") {
      sql(s"CREATE TABLE $t0 (id int) USING foo")
      sql(s"CREATE TABLE $t2 (id int) USING foo")
      sql(s"INSERT INTO $t0 VALUES (1), (2)")
      sql(s"INSERT INTO $t2 VALUES (7), (8)")
      sql("CREATE TABLE testcat.cfg (secs bigint) USING foo")
      val rowsAsOfTs2 = Seq(Row(7), Row(8))
      val ts2Literal = "TIMESTAMP '2021-01-29 00:00:00'"
      val asOfC = "TIMESTAMP AS OF (SELECT ts FROM c)"
      // A CTE that the analyzer resolves only after the plan of a subquery that references it.
      val flag = "flag AS (SELECT count(*) AS n FROM cfg)"
      // The definition of a CTE of the enclosing query is taken from a plan whose analysis is not
      // finished. The analysis of the evaluated subquery has to finish it, as the analysis of a
      // subquery finishes a CTE of its own WITH clause. This also holds for the plan of the
      // subquery, in which the analyzer has not finished an operator above a reference to a CTE
      // of the enclosing query.
      withUserDefinedFunction("epochToTs" -> true) {
        // A Scala UDF with a primitive parameter is called with 0 for NULL, unless the analyzer
        // has added a null check, which it does after the plan is resolved. Without it, the CTE
        // gives the epoch for the empty table, and the query reads the table as of the epoch.
        spark.udf.register("epochToTs", (secs: Long) => new Timestamp(secs * 1000L))
        val c = "c AS (SELECT epochToTs(max(secs)) AS ts FROM cfg)"
        // The operator with the UDF is resolved before the reference to the CTE in the subquery
        // expression of it, so the analyzer does not analyze it again when that is resolved.
        val overFlag = "SELECT CASE WHEN EXISTS (SELECT 1 AS one FROM flag) THEN " +
          "epochToTs(s.secs) END AS ts FROM (SELECT max(secs) AS secs FROM cfg) s"
        Seq(
          s"WITH $c SELECT * FROM t $asOfC",
          s"SELECT * FROM t TIMESTAMP AS OF (WITH $c SELECT ts FROM c)",
          s"WITH $c SELECT id FROM VALUES (1), (7) AS v(id) WHERE EXISTS " +
            s"(SELECT 1 FROM t $asOfC AS tt WHERE tt.id = v.id)",
          s"WITH $flag SELECT * FROM t TIMESTAMP AS OF ($overFlag)",
          s"SELECT * FROM t TIMESTAMP AS OF (WITH $flag $overFlag)",
          s"WITH $flag SELECT id FROM VALUES (1), (7) AS v(id) WHERE EXISTS " +
            s"(SELECT 1 FROM t TIMESTAMP AS OF ($overFlag) AS tt WHERE tt.id = v.id)",
          // The same holds for the plan of a subquery expression that is nested in the plan of
          // the subquery, one or two levels down, or in a CTE that the subquery reads. Every
          // select item has an alias: a plan with an item that has none is still unresolved when
          // the reference to the CTE is resolved, and the analyzer analyzes it again.
          s"WITH $flag SELECT * FROM t TIMESTAMP AS OF (SELECT ($overFlag) AS ts)",
          s"WITH $flag, c AS (SELECT ($overFlag) AS ts) SELECT * FROM t $asOfC",
          s"WITH $flag SELECT * FROM t TIMESTAMP AS OF (SELECT (SELECT ($overFlag) AS ts) AS ts)"
        ).foreach { query =>
          checkError(
            exception = analysisException(query),
            condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT",
            parameters = Map("expr" -> "\"NULL\""))
        }
        sql(s"INSERT INTO testcat.cfg VALUES (${ts2 / 1000000L})")
        checkAnswer(sql(s"WITH $c SELECT * FROM t $asOfC"), rowsAsOfTs2)
        checkAnswer(sql(s"WITH $flag SELECT * FROM t TIMESTAMP AS OF ($overFlag)"), rowsAsOfTs2)
        checkAnswer(
          sql(s"WITH $flag SELECT * FROM t TIMESTAMP AS OF (SELECT ($overFlag) AS ts)"),
          rowsAsOfTs2)
      }
      // A non-deterministic expression of an ORDER BY clause is not allowed where it is, and is
      // pulled out into a projection after the plan is resolved.
      Seq(
        s"WITH c AS (SELECT ts FROM (SELECT $ts2Literal AS ts) ORDER BY rand() LIMIT 1) " +
          s"SELECT * FROM t $asOfC",
        s"WITH $flag SELECT * FROM t TIMESTAMP AS OF " +
          s"(SELECT $ts2Literal AS ts FROM flag ORDER BY rand() LIMIT 1)",
        s"WITH $flag SELECT * FROM t TIMESTAMP AS OF " +
          s"(SELECT (SELECT $ts2Literal AS ts FROM flag ORDER BY rand() LIMIT 1))"
      ).foreach { query =>
        checkAnswer(sql(query), rowsAsOfTs2)
      }
      // A SQL function is replaced by its body, one nesting level of a call in each iteration of
      // the analyzer rules.
      withUserDefinedFunction("one" -> true, "idi" -> true, "tsp" -> true, "tsm" -> true) {
        sql("CREATE TEMPORARY FUNCTION one() RETURNS INT RETURN 1")
        sql("CREATE TEMPORARY FUNCTION idi(x INT) RETURNS INT RETURN x")
        sql("CREATE TEMPORARY FUNCTION tsp(x INT) RETURNS TIMESTAMP " +
          s"RETURN CASE WHEN x = 1 THEN $ts2Literal END")
        Seq(
          s"WITH c AS (SELECT tsp(idi(one())) AS ts) SELECT * FROM t $asOfC",
          s"WITH c(ts) AS (SELECT tsp(one())) SELECT * FROM t $asOfC",
          s"WITH $flag SELECT * FROM t TIMESTAMP AS OF (SELECT tsp(1) AS ts FROM flag)",
          s"WITH $flag SELECT * FROM t TIMESTAMP AS OF (SELECT (SELECT tsp(1) AS ts FROM flag))"
        ).foreach { query =>
          checkAnswer(sql(query), rowsAsOfTs2)
        }
        // A MATERIALIZED CTE in the body of such a function is in the plan of the CTE only when
        // the function is replaced, so the CTEs that the subquery evaluates are checked in the
        // analyzed plan. The CTE is in the text of the function, not of the query.
        sql("CREATE TEMPORARY FUNCTION tsm(x INT) RETURNS TIMESTAMP RETURN " +
          s"(WITH m AS MATERIALIZED (SELECT $ts2Literal AS ts) SELECT ts FROM m)")
        val e = analysisException(
          s"WITH c AS (SELECT tsm(idi(one())) AS ts) SELECT * FROM t $asOfC")
        assert(e.getCondition == "UNSUPPORTED_FEATURE.MATERIALIZED_CTE_IN_TIME_TRAVEL_TIMESTAMP")
        assert(e.getMessageParameters.get("cteName") == "`m`")
      }
    }
  }

  test("time travel with a subquery that reads a CTE that references an outer query") {
    sql("use testcat")
    val ts2 = DateTimeUtils.stringToTimestampAnsi(
      UTF8String.fromString("2021-01-29 00:00:00"),
      DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
    val t2 = s"testcat.t$ts2"
    withTable(t2, "testcat.events") {
      sql(s"CREATE TABLE $t2 (id int) USING foo")
      sql(s"INSERT INTO $t2 VALUES (7), (8)")
      sql("CREATE TABLE testcat.events (id int, ts timestamp) USING foo")
      sql("INSERT INTO testcat.events VALUES " +
        "(6, TIMESTAMP '2021-01-29 00:00:00'), (7, TIMESTAMP '2021-01-29 00:00:00')")
      val outer = "SELECT id FROM VALUES (6), (7) AS o(id) WHERE EXISTS"
      val correlated = "c AS (SELECT ts FROM events e WHERE e.id = o.id)"
      // The same without a table. The single-pass resolver does not analyze a plan with a DSv2
      // table, so only with this CTE do both analyzers analyze the evaluated subquery in tests.
      val correlatedWithoutTable = "c AS (SELECT TIMESTAMP '2021-01-29 00:00:00' AS ts " +
        "WHERE o.id > 0)"
      val correlatedMaterialized = "c AS MATERIALIZED (SELECT ts FROM events e WHERE e.id = o.id)"
      val asOf = "TIMESTAMP AS OF (SELECT max(ts) FROM c)"
      val asOfWithoutAggregate = "TIMESTAMP AS OF (SELECT ts FROM c)"
      val asOfUnread = "TIMESTAMP AS OF " +
        "(WITH unread AS (SELECT ts FROM c) SELECT TIMESTAMP '2021-01-29 00:00:00')"
      // The timestamp is evaluated once, so it cannot depend on a row of the outer query. This
      // also holds when the subquery reads the CTE through another CTE, when the time travel is
      // in a subquery expression of the query that defines the CTE, or in a LATERAL subquery,
      // when the timestamp does not use the column of the outer query, when the CTE is
      // MATERIALIZED, and when the reference to the outer query is under an aggregate, which
      // fails with another error without the subquery.
      Seq(
        s"$outer (WITH $correlated SELECT 1 FROM t $asOf)",
        s"$outer (WITH $correlatedWithoutTable SELECT 1 FROM t $asOfWithoutAggregate)",
        s"$outer (WITH c0 AS (SELECT ts FROM events e WHERE e.id = o.id), " +
          s"c AS (SELECT ts FROM c0) SELECT 1 FROM t $asOf)",
        s"$outer (WITH $correlated SELECT 1 FROM VALUES (1) AS x(a) WHERE EXISTS " +
          s"(SELECT 1 FROM t $asOf))",
        "SELECT o.id, l.id FROM VALUES (6), (7) AS o(id), " +
          s"LATERAL (WITH $correlated SELECT * FROM t $asOf) AS l",
        "SELECT o.id, l.id FROM VALUES (6), (7) AS o(id), " +
          s"LATERAL (WITH $correlatedWithoutTable SELECT * FROM t $asOfWithoutAggregate) AS l",
        s"$outer (WITH c AS (SELECT ts, o.id AS oid FROM events) SELECT 1 FROM t $asOf)",
        s"$outer (WITH $correlatedMaterialized SELECT 1 FROM t $asOf)",
        s"$outer (WITH c AS (SELECT max(ts) AS ts, max(o.id) AS oid FROM events) " +
          s"SELECT 1 FROM t $asOf)"
      ).foreach { query =>
        checkError(
          exception = analysisException(query),
          condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.COLUMN_REFERENCE",
          parameters = Map("expr" -> "\"scalarsubquery()\""))
      }
      // A parameter of a SQL function is a column of an outer query in the body of the function.
      withUserDefinedFunction("maxIdAsOf" -> true) {
        checkError(
          exception = analysisException(
            "CREATE TEMPORARY FUNCTION maxIdAsOf(d TIMESTAMP) RETURNS INT RETURN " +
              "(WITH c AS (SELECT d AS ts) SELECT max(id) FROM testcat.t " +
              "TIMESTAMP AS OF (SELECT ts FROM c))"),
          condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.COLUMN_REFERENCE",
          parameters = Map("expr" -> "\"scalarsubquery()\""))
      }
      // The subquery does not read the CTE if only an unread CTE of its own WITH clause reads it.
      Seq(correlated, correlatedWithoutTable).foreach { cte =>
        checkAnswer(
          sql(s"$outer (WITH $cte SELECT 1 FROM t $asOfUnread)"),
          Seq(Row(6), Row(7)))
      }
      // A MATERIALIZED CTE that the subquery does not read fails with its own error, as it does
      // without the time travel.
      val materialized = s"$outer (WITH $correlatedMaterialized SELECT 1 FROM t $asOfUnread)"
      checkError(
        exception = analysisException(materialized),
        condition = "UNSUPPORTED_FEATURE.MATERIALIZED_CTE_WITH_OUTER_REFERENCE",
        parameters = Map("colName" -> "`id`"),
        context = ExpectedContext(
          fragment = "o.id",
          start = materialized.indexOf("o.id"),
          stop = materialized.indexOf("o.id") + 3))
      // A CTE that references a column of an outer query fails before a MATERIALIZED CTE that the
      // subquery evaluates, here the one that is defined inside the CTE `c2`. Without the
      // reference to the outer query, the query fails for the MATERIALIZED CTE.
      val nested = "m AS MATERIALIZED (SELECT TIMESTAMP '2021-01-29 00:00:00' AS ts)"
      val asOfBoth = s"c2 AS (SELECT (WITH $nested SELECT ts FROM m) AS ts) " +
        "SELECT 1 FROM t TIMESTAMP AS OF (SELECT max(c.ts) FROM c, c2)"
      checkError(
        exception = analysisException(s"$outer (WITH $correlated, $asOfBoth)"),
        condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.COLUMN_REFERENCE",
        parameters = Map("expr" -> "\"scalarsubquery()\""))
      val uncorrelated = s"$outer (WITH c AS (SELECT ts FROM events), $asOfBoth)"
      checkError(
        exception = analysisException(uncorrelated),
        condition = "UNSUPPORTED_FEATURE.MATERIALIZED_CTE_IN_TIME_TRAVEL_TIMESTAMP",
        parameters = Map("cteName" -> "`m`"),
        context = ExpectedContext(
          fragment = nested,
          start = uncorrelated.indexOf(nested),
          stop = uncorrelated.indexOf(nested) + nested.length - 1))
    }
  }

  test("time travel with a subquery that reads a MATERIALIZED CTE") {
    sql("use testcat")
    val ts2 = DateTimeUtils.stringToTimestampAnsi(
      UTF8String.fromString("2021-01-29 00:00:00"),
      DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
    val t2 = s"testcat.t$ts2"
    withTable(t2) {
      sql(s"CREATE TABLE $t2 (id int) USING foo")
      sql(s"INSERT INTO $t2 VALUES (7), (8)")
      val rowsAsOfTs2 = Seq(Row(7), Row(8))
      val ts2Literal = "TIMESTAMP '2021-01-29 00:00:00'"
      val asOfCutoff = "TIMESTAMP AS OF (SELECT ts FROM cutoff)"
      withUserDefinedFunction("countEvaluations" -> true) {
        // Identity udf that tracks the number of times it is called, which is once for each
        // evaluation of a CTE with the query `counted` whose column `ts` is read.
        val countAcc = sparkContext.longAccumulator("CallCount")
        spark.udf.register("countEvaluations", (x: Int) => {
          countAcc.add(1)
          x
        })
        val counted = "(SELECT CASE WHEN countEvaluations(max(id)) > 0 " +
          s"THEN $ts2Literal END AS ts, 42 AS n FROM $t2)"
        val cutoff = s"cutoff AS MATERIALIZED $counted"
        // The query fails for the MATERIALIZED CTE `cte`, before anything is evaluated. The error
        // has no query context for a recursive CTE.
        def checkRejected(
            query: String,
            cte: String,
            cteName: String,
            hasContext: Boolean = true): Unit = {
          countAcc.setValue(0)
          val context = if (hasContext) {
            Array(ExpectedContext(cte, query.indexOf(cte), query.indexOf(cte) + cte.length - 1))
          } else {
            Array.empty[ExpectedContext]
          }
          checkError(
            exception = analysisException(query),
            condition = "UNSUPPORTED_FEATURE.MATERIALIZED_CTE_IN_TIME_TRAVEL_TIMESTAMP",
            parameters = Map("cteName" -> cteName),
            queryContext = context)
          assert(countAcc.value == 0)
        }
        def checkEvaluations(query: String, rows: Seq[Row], evaluations: Int): Unit = {
          countAcc.setValue(0)
          // Run the query only once, as each run evaluates the CTE again.
          QueryTest.checkAnswer(sql(query), rows, checkToRDD = false)
          assert(countAcc.value == evaluations)
        }

        // The subquery is evaluated on its own while the query is analyzed, so it cannot share a
        // MATERIALIZED CTE of a query around it with the rest of the query. The query fails
        // whether or not the rest of the query reads the CTE, as not every read is in the plan
        // when the timestamp is evaluated.
        Seq(
          // Only the subquery reads the CTE: once, twice, through a CTE without MATERIALIZED,
          // through a MATERIALIZED CTE of its own WITH clause, by an IDENTIFIER clause with a
          // non-literal name, and when a CTE that nothing reads reads it too.
          s"WITH $cutoff SELECT * FROM t $asOfCutoff",
          s"WITH $cutoff SELECT * FROM t TIMESTAMP AS OF (SELECT max(ts) FROM " +
            "(SELECT ts FROM cutoff UNION ALL SELECT ts FROM cutoff))",
          s"WITH $cutoff, latest AS (SELECT ts FROM cutoff) " +
            "SELECT * FROM t TIMESTAMP AS OF (SELECT ts FROM latest)",
          s"WITH $cutoff SELECT * FROM t TIMESTAMP AS OF " +
            "(WITH latest AS MATERIALIZED (SELECT ts FROM cutoff) SELECT ts FROM latest)",
          s"WITH $cutoff SELECT * FROM t " +
            "TIMESTAMP AS OF (SELECT ts FROM IDENTIFIER(lower('CUTOFF')))",
          s"WITH $cutoff, unread AS (SELECT n FROM cutoff) SELECT * FROM t $asOfCutoff",
          // Only the subquery reads the CTE, and the time travel is in a subquery expression,
          // which the analysis of the query around it evaluates.
          s"WITH $cutoff SELECT id FROM VALUES (6), (7) AS v(id) WHERE EXISTS " +
            s"(SELECT 1 FROM t $asOfCutoff AS tt WHERE tt.id = v.id)",
          s"WITH $cutoff SELECT id FROM VALUES (6), (7) AS v(id) WHERE id IN " +
            s"(SELECT id FROM t $asOfCutoff)",
          s"WITH $cutoff SELECT (SELECT max(id) FROM t $asOfCutoff)",
          s"WITH $cutoff SELECT v.x, l.id FROM VALUES (1) AS v(x), " +
            s"LATERAL (SELECT id FROM t $asOfCutoff) AS l",
          // The rest of the query reads the CTE too: directly, through a CTE without
          // MATERIALIZED that reads it, in another timestamp, or in the query around a subquery
          // expression that holds the time travel, and when the CTE is defined in that subquery
          // expression, whose plan is analyzed on its own, and read in it.
          s"WITH $cutoff SELECT tt.id, cutoff.n FROM t $asOfCutoff AS tt, cutoff",
          s"WITH $cutoff, other AS (SELECT n FROM cutoff) " +
            s"SELECT tt.id, other.n FROM t $asOfCutoff AS tt, other",
          s"WITH $cutoff SELECT * FROM t $asOfCutoff UNION ALL SELECT * FROM t $asOfCutoff",
          s"WITH $cutoff SELECT n FROM cutoff WHERE EXISTS (SELECT 1 FROM t $asOfCutoff)",
          "SELECT id FROM VALUES (6), (7) AS v(id) WHERE EXISTS " +
            s"(WITH $cutoff SELECT tt.id FROM t $asOfCutoff AS tt, cutoff)",
          // The rest of the query reads the CTE in a relation that is not in the plan when the
          // timestamp is evaluated: it is named by an IDENTIFIER clause with a non-literal name,
          // in a subquery expression of an operator above the time travel.
          s"WITH $cutoff SELECT (SELECT ts FROM IDENTIFIER(lower('CUTOFF'))) FROM t $asOfCutoff",
          s"WITH $cutoff SELECT * FROM t $asOfCutoff WHERE EXISTS " +
            "(SELECT 1 FROM IDENTIFIER(lower('CUTOFF')) WHERE ts IS NOT NULL)"
        ).foreach(checkRejected(_, cutoff, "`cutoff`"))
        // A recursive CTE, which calls the udf in its anchor, fails too.
        val recursive = "r(n) AS MATERIALIZED (SELECT countEvaluations(max(id)) - 7 " +
          s"FROM $t2 UNION ALL SELECT n + 1 FROM r WHERE n < 3)"
        checkRejected(
          s"WITH RECURSIVE $recursive SELECT * FROM t TIMESTAMP AS OF " +
            s"(SELECT CASE WHEN max(n) = 3 THEN $ts2Literal END FROM r)",
          recursive,
          "`r`",
          hasContext = false)
        // The subqueries of a timestamp are all checked before one of them is evaluated: the
        // first one, which reads a CTE without MATERIALIZED, is not evaluated when the second
        // one fails.
        val materialized = s"m AS MATERIALIZED (SELECT $ts2Literal AS ts)"
        checkRejected(
          s"WITH p AS $counted, $materialized SELECT * FROM t TIMESTAMP AS OF " +
            "greatest((SELECT ts FROM p), (SELECT ts FROM m))",
          materialized,
          "`m`")
        // The second one fails its check before the first one is executed and fails for more
        // than one row.
        checkRejected(
          s"WITH two AS (SELECT ts FROM $counted UNION ALL SELECT $ts2Literal), $materialized " +
            "SELECT * FROM t TIMESTAMP AS OF greatest((SELECT ts FROM two), (SELECT ts FROM m))",
          materialized,
          "`m`")
        // A MATERIALIZED CTE that is defined inside a CTE that the subquery reads, in a scalar
        // subquery or in a derived table of it, is evaluated with that CTE, so the query fails
        // too: when only the subquery reads that CTE, and when the rest of the query reads it
        // too, also in a relation that is not in the plan when the timestamp is evaluated.
        val nested = s"m AS MATERIALIZED $counted"
        Seq(
          s"cutoff AS (SELECT (WITH $nested SELECT ts FROM m) AS ts)",
          s"cutoff AS (SELECT ts FROM (WITH $nested SELECT ts FROM m))"
        ).foreach { nestedCutoff =>
          Seq(
            s"WITH $nestedCutoff SELECT * FROM t $asOfCutoff",
            s"WITH $nestedCutoff SELECT tt.id, cutoff.ts FROM t $asOfCutoff AS tt, cutoff",
            s"WITH $nestedCutoff SELECT (SELECT ts FROM IDENTIFIER(lower('CUTOFF'))) " +
              s"FROM t $asOfCutoff"
          ).foreach(checkRejected(_, nested, "`m`"))
        }

        // A subquery that references a CTE of the enclosing query cannot evaluate a MATERIALIZED
        // CTE of its own WITH clause either. This holds for one that reads the CTE of the
        // enclosing query, also in the WITH clause of a subquery expression of the subquery, and
        // when the time travel is in a subquery expression.
        val own = "cutoff AS MATERIALIZED (SELECT ts FROM base)"
        Seq(
          s"WITH base AS $counted SELECT * FROM t TIMESTAMP AS OF " +
            s"(WITH $own SELECT ts FROM cutoff)",
          s"WITH base AS $counted SELECT * FROM t TIMESTAMP AS OF " +
            s"(SELECT (WITH $own SELECT ts FROM cutoff))",
          s"WITH base AS $counted SELECT id FROM VALUES (6), (7) AS v(id) WHERE EXISTS (SELECT 1 " +
            s"FROM t TIMESTAMP AS OF (WITH $own SELECT ts FROM cutoff) AS tt WHERE tt.id = v.id)"
        ).foreach(checkRejected(_, own, "`cutoff`"))
        // It also holds for one that does not read the CTE of the enclosing query, when the
        // subquery reads that CTE next to it, or references it only in a CTE that it does not
        // read, and when another subquery of the timestamp reads that CTE.
        val base = s"base AS (SELECT $ts2Literal AS ts)"
        Seq(
          s"WITH $base SELECT * FROM t TIMESTAMP AS OF " +
            s"(WITH $cutoff SELECT greatest(cutoff.ts, base.ts) FROM cutoff, base)",
          s"WITH $base SELECT * FROM t TIMESTAMP AS OF " +
            s"(WITH unread AS (SELECT ts FROM base), $cutoff SELECT ts FROM cutoff)",
          s"WITH $base SELECT * FROM t TIMESTAMP AS OF " +
            s"greatest((SELECT ts FROM base), (WITH $cutoff SELECT ts FROM cutoff))",
          s"WITH $base SELECT * FROM t TIMESTAMP AS OF " +
            s"greatest((WITH $cutoff SELECT ts FROM cutoff), (SELECT ts FROM base))"
        ).foreach(checkRejected(_, cutoff, "`cutoff`"))

        // A subquery that references no CTE of the enclosing query evaluates a MATERIALIZED CTE
        // of its own WITH clause once: also when it reads the CTE twice, through another CTE of
        // that WITH clause, or by an IDENTIFIER clause with a non-literal name, when the CTE has
        // the name of a MATERIALIZED CTE of the enclosing query that the rest of the query reads,
        // and when the time travel is in a subquery expression.
        Seq(
          (s"SELECT * FROM t TIMESTAMP AS OF (WITH $cutoff SELECT ts FROM cutoff)", rowsAsOfTs2),
          (s"SELECT * FROM t TIMESTAMP AS OF (WITH $cutoff SELECT max(ts) FROM " +
            "(SELECT ts FROM cutoff UNION ALL SELECT ts FROM cutoff))", rowsAsOfTs2),
          (s"SELECT * FROM t TIMESTAMP AS OF (WITH $cutoff, latest AS (SELECT ts FROM cutoff) " +
            "SELECT ts FROM latest)", rowsAsOfTs2),
          (s"SELECT * FROM t TIMESTAMP AS OF (WITH $cutoff " +
            "SELECT ts FROM IDENTIFIER(lower('CUTOFF')))", rowsAsOfTs2),
          ("WITH cutoff AS MATERIALIZED (SELECT 43 AS n) SELECT tt.id, cutoff.n FROM t " +
            s"TIMESTAMP AS OF (WITH $cutoff SELECT ts FROM cutoff) AS tt, cutoff",
            Seq(Row(7, 43), Row(8, 43))),
          ("SELECT id FROM VALUES (6), (7) AS v(id) WHERE EXISTS (SELECT 1 FROM t " +
            s"TIMESTAMP AS OF (WITH $cutoff SELECT ts FROM cutoff) AS tt WHERE tt.id = v.id)",
            Seq(Row(7)))
        ).foreach { case (query, rows) => checkEvaluations(query, rows, evaluations = 1) }
        // A CTE of the enclosing query that only an unread CTE of the subquery reads is not
        // evaluated for the subquery, so it is evaluated once, for the rest of the query.
        val rowsWithTs = Seq(7, 8).map(Row(_, Timestamp.valueOf("2021-01-29 00:00:00")))
        checkEvaluations(
          s"WITH $cutoff SELECT tt.id, cutoff.ts FROM t TIMESTAMP AS OF " +
            s"(WITH unread AS (SELECT ts FROM cutoff) SELECT $ts2Literal) AS tt, cutoff",
          rowsWithTs,
          evaluations = 1)
        // Without MATERIALIZED, the subquery and the rest of the query can both read the CTE. It
        // is evaluated for the subquery apart from the rest of the query.
        Seq("", "NOT MATERIALIZED ").foreach { option =>
          checkEvaluations(
            s"WITH cutoff AS $option$counted " +
              s"SELECT tt.id, cutoff.ts FROM t $asOfCutoff AS tt, cutoff",
            rowsWithTs,
            evaluations = 2)
        }
      }
    }
  }

  test("time travel with a subquery that reads a MATERIALIZED CTE in a statement that inlines " +
      "its CTEs") {
    sql("use testcat")
    val ts2 = DateTimeUtils.stringToTimestampAnsi(
      UTF8String.fromString("2021-01-29 00:00:00"),
      DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
    val t2 = s"testcat.t$ts2"
    val target = "rowcat.target"
    withSQLConf(
        "spark.sql.catalog.rowcat" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      withTable(t2, target, "testcat.a", "testcat.b") {
        sql(s"CREATE TABLE $t2 (id int) USING foo")
        sql(s"INSERT INTO $t2 VALUES (7), (8)")
        sql("CREATE TABLE testcat.a (id int) USING foo")
        sql("CREATE TABLE testcat.b (id int) USING foo")
        val ts2Literal = "TIMESTAMP '2021-01-29 00:00:00'"
        val asOfCutoff = "TIMESTAMP AS OF (SELECT ts FROM cutoff)"
        withUserDefinedFunction("countEvaluations" -> true) {
          // Identity udf that tracks the number of times it is called, which is once for each
          // evaluation of a CTE with the query `counted`.
          val countAcc = sparkContext.longAccumulator("CallCount")
          spark.udf.register("countEvaluations", (x: Int) => {
            countAcc.add(1)
            x
          })
          val counted = "(SELECT CASE WHEN countEvaluations(max(id)) > 0 " +
            s"THEN $ts2Literal END AS ts FROM $t2)"
          val cutoff = s"cutoff AS MATERIALIZED $counted"
          val nested = s"m AS MATERIALIZED $counted"
          val nestedCutoff = s"cutoff AS (SELECT (WITH $nested SELECT ts FROM m) AS ts)"
          def resetTarget(): Unit = {
            sql(s"DROP TABLE IF EXISTS $target")
            sql(s"CREATE TABLE $target AS SELECT id FROM VALUES (7), (9) AS v(id)")
            countAcc.setValue(0)
          }
          // Runs the statement on a target with the ids 7 and 9, of which it deletes 7, the one
          // that the time travel has too, and returns the number of evaluations.
          def evaluations(statement: String): Long = {
            resetTarget()
            sql(statement)
            val count = countAcc.value
            checkAnswer(spark.table(target), Row(9))
            count
          }
          // CTE substitution inlines the CTEs of a MERGE and of a DELETE statement into their
          // references.
          Seq[String => String](
            source => s"MERGE INTO $target AS t USING ($source) AS s ON t.id = s.id " +
              "WHEN MATCHED THEN DELETE",
            source => s"DELETE FROM $target WHERE id IN ($source)"
          ).foreach { statement =>
            // It rejects a MATERIALIZED CTE of the statement, before anything is evaluated.
            val rejected = s"WITH $cutoff ${statement(s"SELECT id FROM t $asOfCutoff")}"
            countAcc.setValue(0)
            checkError(
              exception = analysisException(rejected),
              condition = "UNSUPPORTED_FEATURE.MATERIALIZED_CTE_ALWAYS_INLINED",
              parameters = Map("cteName" -> "`cutoff`"),
              context = ExpectedContext(
                fragment = cutoff,
                start = rejected.indexOf(cutoff),
                stop = rejected.indexOf(cutoff) + cutoff.length - 1))
            assert(countAcc.value == 0)
            // A MATERIALIZED CTE of the subquery's own WITH clause is evaluated once.
            assert(evaluations(statement(
              s"SELECT id FROM t TIMESTAMP AS OF (WITH $cutoff SELECT ts FROM cutoff)")) == 1)
            // CTE substitution accepts a MATERIALIZED CTE in the WITH clause of a subquery
            // expression, here of a CTE that it inlines into the timestamp subquery. It is
            // evaluated once when only the timestamp subquery reads that CTE.
            // TODO: When the rest of the statement reads that CTE too, the MATERIALIZED CTE is
            // evaluated for the timestamp and once more for the rest of the statement, see
            // `EvalSubqueriesForTimeTravel`.
            assert(evaluations(
              s"WITH $nestedCutoff ${statement(s"SELECT id FROM t $asOfCutoff")}") == 1)
          }
          // A CTE of the WITH clause of a subquery expression is not inlined. A timestamp with a
          // subquery that reads one, here `c`, cannot evaluate a MATERIALIZED CTE: here the copy
          // of the one that is defined inside the inlined CTE, of which the rest of the statement
          // has another copy. This holds when one subquery of the timestamp reads both CTEs, and
          // when one subquery reads `c` and another one the inlined CTE. The statement fails
          // before anything is evaluated or deleted.
          val inSubquery = "(WITH c AS (SELECT 1 AS x) SELECT tt.id FROM t " +
            "TIMESTAMP AS OF (SELECT ts FROM cutoff, c) AS tt"
          val twoSubqueries = s"(WITH c AS (SELECT $ts2Literal AS ts) SELECT tt.id FROM t " +
            "TIMESTAMP AS OF greatest((SELECT ts FROM cutoff), (SELECT ts FROM c)) AS tt"
          Seq(
            s"WITH $nestedCutoff DELETE FROM $target WHERE id IN $inSubquery, cutoff " +
              "WHERE cutoff.ts IS NOT NULL)",
            s"WITH $nestedCutoff DELETE FROM $target WHERE id IN $inSubquery) " +
              "AND EXISTS (SELECT 1 FROM cutoff WHERE ts IS NOT NULL)",
            s"WITH $nestedCutoff MERGE INTO $target AS t USING (SELECT v.id FROM VALUES (7), (8) " +
              s"AS v(id), cutoff WHERE cutoff.ts IS NOT NULL AND v.id IN $inSubquery)) AS s " +
              "ON t.id = s.id WHEN MATCHED THEN DELETE",
            s"WITH $nestedCutoff DELETE FROM $target WHERE id IN $twoSubqueries, cutoff " +
              "WHERE cutoff.ts IS NOT NULL)"
          ).foreach { statement =>
            resetTarget()
            checkError(
              exception = analysisException(statement),
              condition = "UNSUPPORTED_FEATURE.MATERIALIZED_CTE_IN_TIME_TRAVEL_TIMESTAMP",
              parameters = Map("cteName" -> "`m`"),
              context = ExpectedContext(
                fragment = nested,
                start = statement.indexOf(nested),
                stop = statement.indexOf(nested) + nested.length - 1))
            assert(countAcc.value == 0)
            checkAnswer(spark.table(target), Seq(Row(7), Row(9)))
          }
          // A multi-insert has its FROM clause once for each INSERT, so it evaluates the subquery
          // of a time travel in it, with a MATERIALIZED CTE of the subquery's own WITH clause,
          // once for each INSERT.
          countAcc.setValue(0)
          sql(s"FROM (SELECT id FROM t TIMESTAMP AS OF (WITH $cutoff SELECT ts FROM cutoff)) src " +
            "INSERT INTO testcat.a SELECT id INSERT INTO testcat.b SELECT id")
          assert(countAcc.value == 2)
          Seq("testcat.a", "testcat.b").foreach { table =>
            checkAnswer(spark.table(table), Seq(Row(7), Row(8)))
          }
        }
      }
    }
  }

  test("time travel with a subquery that reads a CTE without its definition") {
    sql("use testcat")
    // A CTE reference whose definition is not in the query is still an internal error, also when
    // the time travel is in a subquery expression, whose plan is analyzed on its own.
    val ref = CTERelationRef(
      Long.MaxValue, _resolved = true, Seq(AttributeReference("ts", TimestampType)()),
      isStreaming = false)
    val timeTravel = RelationTimeTravel(
      UnresolvedRelation(Seq("t")), Some(ScalarSubquery(Project(ref.output, ref))), None)
    Seq(
      Project(Seq(UnresolvedStar(None)), timeTravel),
      Filter(Exists(Project(Seq(UnresolvedStar(None)), timeTravel)), OneRowRelation())
    ).foreach { plan =>
      checkError(
        exception = intercept[SparkException] {
          classic.Dataset.ofRows(spark, plan)
        },
        condition = "INTERNAL_ERROR",
        parameters = Map("message" -> (s"No CTERelationDef found for CTERelationRef with id " +
          s"${Long.MaxValue} while building the CTE map.")))
    }
  }

  test("time travel with at syntax") {
    sql("use testcat")
    val t1 = "testcat.tSnapshot123456789"
    val t2 = "testcat.t2345678910"
    withTable(t1, t2) {
      sql(s"CREATE TABLE $t1 (id int) USING foo")
      sql(s"CREATE TABLE $t2 (id int) USING foo")
      sql(s"INSERT INTO $t1 VALUES (1), (2)")
      sql(s"INSERT INTO $t2 VALUES (3), (4)")

      checkAnswer(sql("SELECT * FROM t@v2345678910"), Seq(Row(3), Row(4)))
      checkAnswer(sql("SELECT * FROM t@V2345678910"), Seq(Row(3), Row(4)))
      checkAnswer(sql("SELECT * FROM t@v'Snapshot123456789'"), Seq(Row(1), Row(2)))
      checkAnswer(spark.read.table("t@v2345678910"), Seq(Row(3), Row(4)))
      checkAnswer(spark.table("t@v2345678910"), Seq(Row(3), Row(4)))

      checkError(
        exception = intercept[ParseException] {
          sql("SELECT * FROM t@v2345678910 VERSION AS OF 1")
        },
        condition = "MULTIPLE_TIME_TRAVEL_SPEC",
        parameters = Map.empty,
        context = ExpectedContext(fragment = "VERSION AS OF 1", start = 28, stop = 42))
      checkError(
        exception = intercept[ParseException] {
          sql("SELECT * FROM t@v2345678910 TIMESTAMP AS OF '2019-01-29'")
        },
        condition = "MULTIPLE_TIME_TRAVEL_SPEC",
        parameters = Map.empty,
        context = ExpectedContext(
          fragment = "TIMESTAMP AS OF '2019-01-29'", start = 28, stop = 55))
      checkError(
        exception = intercept[AnalysisException] {
          spark.read.option("versionAsOf", "2345678910").table("t@v2345678910").collect()
        },
        condition = "MULTIPLE_TIME_TRAVEL_SPEC",
        parameters = Map.empty)
      checkError(
        exception = intercept[AnalysisException] {
          spark.read.option("timestampAsOf", "2019-01-29").table("t@v2345678910").collect()
        },
        condition = "MULTIPLE_TIME_TRAVEL_SPEC",
        parameters = Map.empty)
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT * FROM t@v2345678910 WITH ('timestampAsOf' = '2019-01-29')")
        },
        condition = "MULTIPLE_TIME_TRAVEL_SPEC",
        parameters = Map.empty)

      withSQLConf(SQLConf.TIME_TRAVEL_AT_SYNTAX_ENABLED.key -> "false") {
        checkError(
          exception = intercept[ParseException] {
            sql("SELECT * FROM t@v2345678910")
          },
          condition = "UNSUPPORTED_FEATURE.TIME_TRAVEL_AT_SYNTAX",
          parameters = Map("config" -> "\"spark.sql.timeTravel.atSyntax.enabled\""),
          context = ExpectedContext(fragment = "t@v2345678910", start = 14, stop = 26))
        intercept[ParseException](spark.read.table("t@v2345678910"))
      }
    }

    val ts1 = DateTimeUtils.stringToTimestampAnsi(
      UTF8String.fromString("2019-01-29 00:37:58"),
      DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
    val t3 = s"testcat.t$ts1"
    withTable(t3) {
      sql(s"CREATE TABLE $t3 (id int) USING foo")
      sql(s"INSERT INTO $t3 VALUES (5), (6)")

      checkAnswer(sql("SELECT * FROM t@20190129003758000"), Seq(Row(5), Row(6)))
      checkAnswer(spark.read.table("t@20190129003758000"), Seq(Row(5), Row(6)))

      checkError(
        exception = intercept[AnalysisException] {
          spark.read.option("versionAsOf", "1").table("t@20190129003758000").collect()
        },
        condition = "MULTIPLE_TIME_TRAVEL_SPEC",
        parameters = Map.empty)
      checkError(
        exception = intercept[AnalysisException] {
          spark.read.option("timestampAsOf", "2019-01-29").table("t@20190129003758000").collect()
        },
        condition = "MULTIPLE_TIME_TRAVEL_SPEC",
        parameters = Map.empty)
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT * FROM t@20190129003758000 WITH ('timestampAsOf' = '2019-01-29')")
        },
        condition = "MULTIPLE_TIME_TRAVEL_SPEC",
        parameters = Map.empty)
    }

    intercept[ParseException](sql("SELECT * FROM t@foo"))
    intercept[ParseException](spark.read.table("t@foo"))
    withTable("testcat.`weird@v1`") {
      sql("CREATE TABLE testcat.`weird@v1` (id int) USING foo")
      sql("INSERT INTO testcat.`weird@v1` VALUES (42)")
      checkAnswer(sql("SELECT * FROM `weird@v1`"), Row(42))
      checkAnswer(spark.read.table("`weird@v1`"), Row(42))
    }

    withTempView("v") {
      spark.range(1).createOrReplaceTempView("v")
      checkError(
        exception = analysisException("SELECT * FROM v@v1"),
        condition = "UNSUPPORTED_FEATURE.TIME_TRAVEL",
        sqlState = None,
        parameters = Map("relationId" -> "`v`"))
    }
    checkError(
      exception = analysisException("WITH x AS (SELECT 1) SELECT * FROM x@v1"),
      condition = "UNSUPPORTED_FEATURE.TIME_TRAVEL",
      sqlState = None,
      parameters = Map("relationId" -> "`x`"))
  }

  test("SPARK-37827: put build-in properties into V1Table.properties to adapt v2 command") {
    val t = "tbl"
    withTable(t) {
      sql(
        s"""
           |CREATE TABLE $t (
           |  a bigint,
           |  b bigint
           |)
           |using parquet
           |OPTIONS (
           |  from = 0,
           |  to = 1)
           |COMMENT 'This is a comment'
           |TBLPROPERTIES ('prop1' = '1', 'prop2' = '2')
           |PARTITIONED BY (a)
           |LOCATION '/tmp'
           |DEFAULT COLLATION sr_CI_AI
        """.stripMargin)

      val table = spark.sessionState.catalogManager.v2SessionCatalog.asTableCatalog
        .loadTable(Identifier.of(Array("default"), t))
      val properties = table.properties
      assert(properties.get(TableCatalog.PROP_PROVIDER) == "parquet")
      assert(properties.get(TableCatalog.PROP_COMMENT) == "This is a comment")
      assert(properties.get(TableCatalog.PROP_COLLATION) == "sr_CI_AI")
      assert(properties.get(TableCatalog.PROP_LOCATION) == "file:/tmp")
      assert(properties.containsKey(TableCatalog.PROP_OWNER))
      assert(properties.get(TableCatalog.PROP_EXTERNAL) == "true")
      assert(properties.get(s"${TableCatalog.OPTION_PREFIX}from") == "0")
      assert(properties.get(s"${TableCatalog.OPTION_PREFIX}to") == "1")
      assert(properties.get("prop1") == "1")
      assert(properties.get("prop2") == "2")
    }
  }

  test("Overwrite: overwrite by expression: True") {
    val df = spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"))).toDF("id", "data")
    df.createOrReplaceTempView("source")
    val df2 = spark.createDataFrame(Seq((4L, "d"), (5L, "e"), (6L, "f"))).toDF("id", "data")
    df2.createOrReplaceTempView("source2")

    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(
        s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO TABLE $t SELECT * FROM source")

      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

      spark.sql(s"INSERT INTO $t REPLACE WHERE TRUE SELECT * FROM source2")
      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
    }
  }

  test("Overwrite: overwrite by expression: id = 3") {
    val df = spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"))).toDF("id", "data")
    df.createOrReplaceTempView("source")
    val df2 = spark.createDataFrame(Seq((4L, "d"), (5L, "e"), (6L, "f"))).toDF("id", "data")
    df2.createOrReplaceTempView("source2")

    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(
        s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO TABLE $t SELECT * FROM source")

      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

      spark.sql(s"INSERT INTO $t REPLACE WHERE id = 3 SELECT * FROM source2")
      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, "a"), Row(2L, "b"), Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
    }
  }

  test("SPARK-61512: REPLACE WHERE with a CHAR condition in an OR with a partition condition") {
    val t = "testcat.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, dep char(8)) USING foo PARTITIONED BY (id, dep)")
      sql(s"INSERT INTO $t VALUES (1L, 'hr'), (2L, 'it')")
      // the source does not accept an OR of V1 filters, so nothing is replaced
      checkError(
        exception = intercept[SparkException] {
          sql(s"INSERT INTO $t REPLACE WHERE dep = 'hr' OR id = 2 VALUES (3L, 'hr')")
        },
        condition = "_LEGACY_ERROR_TEMP_2245",
        parameters = Map("table" -> ".*"),
        matchPVals = true)
      checkAnswer(spark.table(t), Seq(Row(1L, "hr      "), Row(2L, "it      ")))
    }
  }

  test("Session variable in INSERT REPLACE WHERE") {
    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO TABLE $t VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      spark.sql("DECLARE OR REPLACE VARIABLE replacement_id BIGINT DEFAULT 2")
      try {
        spark.sql(
          s"""
             |INSERT INTO $t
             |  REPLACE WHERE id = replacement_id
             |  VALUES (2, 'bb')
             |""".stripMargin)

        checkAnswer(
          spark.table(t),
          Seq(Row(1L, "a"), Row(2L, "bb"), Row(3L, "c")))
      } finally {
        spark.sql("DROP TEMPORARY VARIABLE IF EXISTS replacement_id")
      }
    }
  }

  test("Selective Overwrite: REPLACE WHERE with BY NAME - column reordering") {
    val df = spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"))).toDF("id", "data")
    df.createOrReplaceTempView("source")
    val df2 = spark.createDataFrame(Seq(("d", 4L), ("e", 5L), ("f", 6L))).toDF("data", "id")
    df2.createOrReplaceTempView("source2_reordered")

    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(
        s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO TABLE $t SELECT * FROM source")

      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

      spark.sql(s"INSERT INTO $t BY NAME REPLACE WHERE id = 3 SELECT * FROM source2_reordered")
      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, "a"), Row(2L, "b"), Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
    }
  }

  test("Selective Overwrite: REPLACE WHERE with column list - maps source columns by position") {
    val df = spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"))).toDF("id", "data")
    df.createOrReplaceTempView("source")
    val df2 = spark.createDataFrame(Seq(("d", 4L), ("e", 5L), ("f", 6L))).toDF("data", "id")
    df2.createOrReplaceTempView("source2")

    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(
        s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO TABLE $t SELECT * FROM source")

      spark.sql(s"INSERT INTO $t (data, id) REPLACE WHERE id = 3 SELECT * FROM source2")
      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, "a"), Row(2L, "b"), Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
    }
  }

  test("Selective Overwrite: REPLACE WHERE with column list - omitted column becomes null") {
    val df = spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"))).toDF("id", "data")
    df.createOrReplaceTempView("source")
    val df2 = spark.createDataFrame(Seq(Tuple1(4L), Tuple1(5L))).toDF("id")
    df2.createOrReplaceTempView("source2_ids")

    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(
        s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO TABLE $t SELECT * FROM source")

      spark.sql(s"INSERT INTO $t (id) REPLACE WHERE id = 3 SELECT * FROM source2_ids")
      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, "a"), Row(2L, "b"), Row(4L, null), Row(5L, null)))
    }
  }

  test("Selective Overwrite: REPLACE WHERE with column list - too few data columns") {
    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      checkError(
        exception = analysisException(
          s"INSERT INTO $t (id, data) REPLACE WHERE id = 1 SELECT 1"),
        condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
        parameters = Map(
          "tableName" -> "`testcat`.`tbl`",
          "tableColumns" -> "`id`, `data`",
          "dataColumns" -> "`1`"))
    }
  }

  test("Selective Overwrite: REPLACE WHERE with column list - too many data columns") {
    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      checkError(
        exception = analysisException(
          s"INSERT INTO $t (id) REPLACE WHERE id = 1 SELECT 1, 'a'"),
        condition = "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
        parameters = Map(
          "tableName" -> "`testcat`.`tbl`",
          "tableColumns" -> "`id`",
          "dataColumns" -> "`1`, `a`"))
    }
  }

  test("Selective Overwrite: REPLACE WHERE with column list - unknown target column") {
    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      checkError(
        exception = analysisException(
          s"INSERT INTO $t (id, nonexistent) REPLACE WHERE id = 1 SELECT 1, 'a'"),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map(
          "objectName" -> "`nonexistent`",
          "proposal" -> "`id`, `data`"),
        context = ExpectedContext(
          fragment = s"INSERT INTO $t (id, nonexistent) REPLACE WHERE id = 1",
          start = 0,
          stop = 50 + t.length))
    }
  }

  test("Selective Overwrite: REPLACE WHERE with column list - duplicate columns") {
    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      checkError(
        exception = analysisException(
          s"INSERT INTO $t (id, id) REPLACE WHERE id = 1 SELECT 1, 2"),
        condition = "COLUMN_ALREADY_EXISTS",
        parameters = Map("columnName" -> "`id`"))
    }
  }

  test("Selective Overwrite: REPLACE WHERE with column list passes write options to the write") {
    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b'), (3, 'c')")

      // The in-memory table fails the write only if the option reaches the write path.
      intercept[IllegalStateException] {
        spark.sql(
          s"INSERT INTO $t WITH (`${InMemoryBaseTable.SIMULATE_FAILED_WRITE_OPTION}` = true) " +
            "(data, id) REPLACE WHERE id = 3 SELECT 'z', 3")
      }
      checkAnswer(
        spark.table(t),
        Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))
    }
  }

  test("Selective Overwrite: REPLACE WHERE with column list maps struct fields by position") {
    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(
        s"CREATE TABLE $t (id bigint, info struct<x: int, y: int>) USING foo PARTITIONED BY (id)")
      spark.sql(
        s"INSERT INTO $t VALUES (1, named_struct('x', 10, 'y', 20)), " +
          "(2, named_struct('x', 30, 'y', 40))")

      // Column list reorders top-level columns; struct fields still map by position, so the
      // source's ('y', 'x') order lands in the target's (x, y).
      spark.sql(
        s"INSERT INTO $t (info, id) REPLACE WHERE id = 1 " +
          "SELECT named_struct('y', 100, 'x', 200), 1")
      checkAnswer(
        spark.sql(s"SELECT id, info.x, info.y FROM $t ORDER BY id"),
        Seq(Row(1L, 100, 200), Row(2L, 30, 40)))
    }
  }

  test("Selective Overwrite: WITH SCHEMA EVOLUTION with column list widens the reordered column") {
    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(s"CREATE TABLE $t (id int, data string) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // The column list reorders to (data, id) and supplies a BIGINT for id at position 1.
      // Schema evolution must widen `id` (not `data`) to BIGINT.
      spark.sql(
        s"INSERT WITH SCHEMA EVOLUTION INTO $t (data, id) " +
          "REPLACE WHERE id = 1 SELECT 'a', CAST(100 AS BIGINT)")

      assert(spark.table(t).schema("id").dataType === LongType)
      checkAnswer(
        spark.table(t).orderBy("data"),
        Seq(Row(100L, "a"), Row(2L, "b")))
    }
  }

  test("Overwrite: REPLACE WHERE without BY NAME - positional matching") {
    val df = spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"))).toDF("id", "data")
    df.createOrReplaceTempView("source")
    val df2 = spark.createDataFrame(Seq((4L, "d"), (5L, "e"), (6L, "f"))).toDF("data", "id")
    df2.createOrReplaceTempView("source2_names_reordered")

    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(
        s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO TABLE $t SELECT * FROM source")

      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

      spark.sql(s"INSERT INTO $t REPLACE WHERE id = 3 SELECT * FROM source2_names_reordered")
      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, "a"), Row(2L, "b"), Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
    }
  }

  test("Overwrite: REPLACE WHERE without BY NAME - different column order between 2 tables, " +
    "compatible types") {
    val df = spark.createDataFrame(Seq((1L, 11L), (2L, 12L), (3L, 13L))).toDF("id", "data")
    df.createOrReplaceTempView("source")
    val df2 = spark.createDataFrame(Seq((14L, 4L), (15L, 5L), (16L, 6L))).toDF("data", "id")
    df2.createOrReplaceTempView("source2_reordered")

    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(
        s"CREATE TABLE $t (id bigint, data bigint) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO TABLE $t SELECT * FROM source")

      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, 11L), Row(2L, 12L), Row(3L, 13L)))

      spark.sql(s"INSERT INTO $t REPLACE WHERE id = 3 SELECT * FROM source2_reordered")
      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, 11L), Row(2L, 12L), Row(14L, 4L), Row(15L, 5L), Row(16L, 6L)))
    }
  }

  test("Overwrite: REPLACE WHERE without BY NAME - incompatible types") {
    val df = spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"))).toDF("id", "data")
    df.createOrReplaceTempView("source")
    val df2 = spark.createDataFrame(Seq(("d", 4L), ("e", 5L), ("f", 6L))).toDF("data", "id")
    df2.createOrReplaceTempView("source2_reordered")

    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(
        s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO TABLE $t SELECT * FROM source")

      checkAnswer(
        spark.table(s"$t"),
        Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

      checkError(
        exception = intercept[AnalysisException] {
          spark.sql(s"INSERT INTO $t REPLACE WHERE id = 3 SELECT * FROM source2_reordered")
        },
        condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
        parameters = Map(
          "tableName" -> "`testcat`.`tbl`",
          "colName" -> "`id`",
          "srcType" -> "\"STRING\"",
          "targetType" -> "\"BIGINT\"")
      )
    }
  }

  test("SPARK-46144: Fail overwrite statement if the condition contains subquery") {
    val df = spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"))).toDF("id", "data")
    df.createOrReplaceTempView("source")
    val t = "testcat.tbl"
    withTable(t) {
      spark.sql(
        s"CREATE TABLE $t (id bigint, data string) USING foo PARTITIONED BY (id)")
      spark.sql(s"INSERT INTO TABLE $t SELECT * FROM source")
      val invalidQuery = s"INSERT INTO $t REPLACE WHERE id = (select c2 from values(1) as t(c2))" +
        s" SELECT * FROM source"
      val exception = analysisException(invalidQuery)
      checkError(
        exception,
        condition = "UNSUPPORTED_FEATURE.OVERWRITE_BY_SUBQUERY",
        sqlState = "0A000",
        parameters = Map.empty,
        context = ExpectedContext(
          fragment = "id = (select c2 from values(1) as t(c2))",
          start = 38,
          stop = 77
        ))
    }
  }

  test("SPARK-41154: Incorrect relation caching for queries with time travel spec") {
    sql("use testcat")
    val t1 = "testcat.t1"
    val t2 = "testcat.t2"
    withTable(t1, t2) {
      sql(s"CREATE TABLE $t1 USING foo AS SELECT 1 as c")
      sql(s"CREATE TABLE $t2 USING foo AS SELECT 2 as c")
      assert(
        sql("""
              |SELECT * FROM t VERSION AS OF '1'
              |UNION ALL
              |SELECT * FROM t VERSION AS OF '2'
              |""".stripMargin
        ).collect() === Array(Row(1), Row(2)))
    }
  }

  test("SPARK-41378: test column stats") {
    spark.sql("CREATE TABLE testcat.test (id bigint NOT NULL, data string)")
    spark.sql("INSERT INTO testcat.test values (1, 'test1'), (2, null), (3, null)," +
      " (4, null), (5, 'test5')")
    val df = spark.sql("select * from testcat.test")

    val expectedColumnStats = Seq(
      "id" -> ColumnStat(Some(5), None, None, Some(0), None, None, None, 2),
      "data" -> ColumnStat(Some(3), None, None, Some(3), None, None, None, 2))
    df.queryExecution.optimizedPlan.collect {
      case scan: DataSourceV2ScanRelation =>
        val stats = scan.stats
        assert(stats.sizeInBytes == 200)
        assert(stats.rowCount.get == 5)
        assert(stats.attributeStats ==
          toAttributeMap(expectedColumnStats, df.queryExecution.optimizedPlan))
    }
  }

  test("DESCRIBE TABLE EXTENDED of a V2 table with a default column value") {
    withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> v2Source) {
      withTable("t") {
        spark.sql(s"CREATE TABLE t (id bigint default 42) USING $v2Source")
        val descriptionDf = spark.sql(s"DESCRIBE TABLE EXTENDED t")
        assert(descriptionDf.schema.map { field =>
          (field.name, field.dataType)
        } === Seq(
          ("col_name", StringType),
          ("data_type", StringType),
          ("comment", StringType)))
        QueryTest.checkAnswer(
          descriptionDf.filter(
            "!(col_name in ('Catalog', 'Created Time', 'Created By', 'Database', " +
              "'index', 'Location', 'Name', 'Namespace', 'Owner', 'Provider', 'Table', " +
              "'Table Properties', 'Type', '_partition', ''))"),
          Seq(
            Row("# Detailed Table Information", "", ""),
            Row("# Column Default Values", "", ""),
            Row("# Metadata Columns", "", ""),
            Row("id", "bigint", "42"),
            Row("id", "bigint", null),
            Row("Statistics", "0 bytes, 0 rows", null)
          ))
      }
    }
  }

  gridTest("SPARK-40045: post-scan filter order")(
      for {
        preserveOrder <- Seq(false, true)
        udfFirst <- Seq(false, true)
      } yield (preserveOrder, udfFirst)) { case (preserveOrder, udfFirst) =>
    withSQLConf(SQLConf.PRESERVE_QUERY_FILTER_ORDER.key -> preserveOrder.toString) {
      val t1 = s"${catalogAndNamespace}table"
      withUserDefinedFunction("udfStrLen" -> true) {
        withTable(t1) {
          spark.udf.register("udfStrLen", (str: String) => str.length)
          sql(s"CREATE TABLE $t1 (id bigint, data string) USING $v2Format")
          sql(s"INSERT INTO $t1 VALUES (1, 'a'), (2, 'b'), (3, 'c')")

          val predicates = if (udfFirst) {
            Seq("udfStrLen(data) = 1", "id = 2")
          } else {
            Seq("id = 2", "udfStrLen(data) = 1")
          }
          val df = sql(s"SELECT id, data FROM $t1 WHERE ${predicates.mkString(" AND ")}")
          val condition = find(df.queryExecution.executedPlan)(_.isInstanceOf[FilterExec])
            .head.asInstanceOf[FilterExec].condition
          val expressions = splitConjunctivePredicates(condition).map(_.toString.trim)
          val expected = if (preserveOrder && udfFirst) {
            Seq("isnotnull(id", "(udfStrLen(data", "(id")
          } else {
            Seq("isnotnull(id", "(id", "(udfStrLen(data")
          }
          assert(expressions.corresponds(expected)(_.startsWith(_)),
            s"Unexpected filter order: $expressions")
          checkAnswer(df, Row(2L, "b"))
        }
      }
    }
  }

  test("SPARK-45454: Set table owner to current_user if it is set") {
    val testOwner = "test_table_owner"
    try {
      CURRENT_USER.set(testOwner)
      spark.sql("CREATE TABLE testcat.table_name (id int) USING foo")
      val table = catalog("testcat").asTableCatalog.loadTable(Identifier.of(Array(), "table_name"))
      assert(table.properties.get(TableCatalog.PROP_OWNER) === testOwner)
    } finally {
      CURRENT_USER.remove()
    }
  }

  test("CREATE TABLE with invalid default value") {
    withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> s"$v2Format, ") {
      withTable("t") {
        // The default value references a non-existing column, which is not a constant.
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"create table t(s int default badvalue) using $v2Format")
          },
          condition = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
          parameters = Map(
            "statement" -> "CREATE TABLE",
            "colName" -> "`s`",
            "defaultValue" -> "badvalue"))
      }
    }
  }

  test("REPLACE TABLE with invalid default value") {
    withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> s"$v2Format, ") {
      withTable("t") {
        sql(s"create table t(i boolean) using $v2Format")
        // The default value references a non-existing column, which is not a constant.
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"replace table t(s int default badvalue) using $v2Format")
          },
          condition = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
          parameters = Map(
            "statement" -> "REPLACE TABLE",
            "colName" -> "`s`",
            "defaultValue" -> "badvalue"))
      }
    }
  }

  test("SPARK-52116: Create table with default value which is not deterministic") {
    withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> v2Source) {
      withTable("tab") {
        val exception = analysisException(
          // Rand function is not deterministic
          s"CREATE TABLE tab (col1 DOUBLE DEFAULT rand()) USING $v2Source")
        assert(exception.getSqlState == "42623")
        assert(exception.errorClass.get == "INVALID_DEFAULT_VALUE.NON_DETERMINISTIC")
        assert(exception.messageParameters("statement") == "CREATE TABLE")
        assert(exception.messageParameters("colName") == "`col1`")
        assert(exception.messageParameters("defaultValue") == "rand()")
      }
    }
  }

  test("SPARK-52116: Replace table with default value which is not deterministic") {
    withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> v2Source) {
      withTable("tab") {
        spark.sql(s"CREATE TABLE tab (col1 INT DEFAULT 100) USING $v2Source")
        val exception = analysisException(
          // Rand function is not deterministic
          s"REPLACE TABLE tab (col1 DOUBLE DEFAULT rand()) USING $v2Source")
        assert(exception.getSqlState == "42623")
        assert(exception.errorClass.get == "INVALID_DEFAULT_VALUE.NON_DETERMINISTIC")
        assert(exception.messageParameters("statement") == "REPLACE TABLE")
        assert(exception.messageParameters("colName") == "`col1`")
        assert(exception.messageParameters("defaultValue") == "rand()")
      }
    }
  }

  test("SPARK-52116: Add new column with default value which is not deterministic") {
    val foldableExpressions = Seq("1", "2 + 1")
    withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> v2Source) {
      withTable("tab") {
        spark.sql(s"CREATE TABLE tab (col1 INT DEFAULT 100) USING $v2Source")
        val exception = analysisException(
          // Rand function is not deterministic
          s"ALTER TABLE tab ADD COLUMN col2 DOUBLE DEFAULT rand()")
        assert(exception.getSqlState == "42623")
        assert(exception.errorClass.get == "INVALID_DEFAULT_VALUE.NON_DETERMINISTIC")
        assert(exception.messageParameters("statement") == "ALTER TABLE ADD COLUMNS")
        assert(exception.messageParameters("colName") == "`col2`")
        assert(exception.messageParameters("defaultValue") == "rand()")
      }
      foldableExpressions.foreach(expr => {
        withTable("tab") {
          spark.sql(s"CREATE TABLE tab (col1 INT DEFAULT 100) USING $v2Source")
          spark.sql(s"ALTER TABLE tab ADD COLUMN col2 DOUBLE DEFAULT $expr")
        }
      })
    }
  }

  test("SPARK-52116: alter column with default value which is not deterministic") {
    val foldableExpressions = Seq("1", "2 + 1")
    withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> v2Source) {
      withTable("tab") {
        spark.sql(s"CREATE TABLE tab (col1 DOUBLE DEFAULT 0) USING $v2Source")
        val exception = analysisException(
          // Rand function is not deterministic
          s"ALTER TABLE tab ALTER COLUMN col1 SET DEFAULT rand()")
        assert(exception.getSqlState == "42623")
        assert(exception.errorClass.get == "INVALID_DEFAULT_VALUE.NON_DETERMINISTIC")
        assert(exception.messageParameters("statement") == "ALTER TABLE ALTER COLUMN")
        assert(exception.messageParameters("colName") == "`col1`")
        assert(exception.messageParameters("defaultValue") == "rand()")
      }
      foldableExpressions.foreach(expr => {
        withTable("tab") {
          spark.sql(s"CREATE TABLE tab (col1 INT DEFAULT 100) USING $v2Source")
          spark.sql(s"ALTER TABLE tab ADD COLUMN col2 DOUBLE DEFAULT $expr")
        }
      })
    }
  }

  test("SPARK-49099: Switch current schema with custom spark_catalog") {
    // Reset CatalogManager to clear the materialized `spark_catalog` instance, so that we can
    // configure a new implementation.
    spark.sessionState.catalogManager.reset()
    withSQLConf(V2_SESSION_CATALOG_IMPLEMENTATION.key -> classOf[InMemoryCatalog].getName) {
      sql("CREATE DATABASE test_db")
      sql("USE test_db")
    }
  }

  test("SPARK-49183: custom spark_catalog generates location for managed tables") {
    // Reset CatalogManager to clear the materialized `spark_catalog` instance, so that we can
    // configure a new implementation.
    spark.sessionState.catalogManager.reset()
    withSQLConf(V2_SESSION_CATALOG_IMPLEMENTATION.key -> classOf[SimpleDelegatingCatalog].getName) {
      withTable("t") {
        sql(s"CREATE TABLE t (i INT) USING $v2Format")
        val table = catalog(SESSION_CATALOG_NAME).asTableCatalog
          .loadTable(Identifier.of(Array("default"), "t"))
        assert(!table.properties().containsKey(TableCatalog.PROP_EXTERNAL))
      }
    }
  }

  test("SPARK-49211: V2 Catalog can support built-in data sources") {
    def checkParquet(tableName: String, path: String): Unit = {
      withTable(tableName) {
        sql("CREATE TABLE " + tableName +
          " (name STRING) USING PARQUET LOCATION '" + path + "'")
        sql("INSERT INTO " + tableName + " VALUES('Bob')")
        val df = sql("SELECT * FROM " + tableName)
        assert(df.queryExecution.analyzed.exists {
          case LogicalRelationWithTable(_: HadoopFsRelation, _) => true
          case _ => false
        })
        checkAnswer(df, Row("Bob"))
      }
    }

    // Reset CatalogManager to clear the materialized `spark_catalog` instance, so that we can
    // configure a new implementation.
    val table1 = QualifiedTableName(SESSION_CATALOG_NAME, "default", "t")
    spark.sessionState.catalogManager.reset()
    withSQLConf(
      V2_SESSION_CATALOG_IMPLEMENTATION.key ->
        classOf[V2CatalogSupportBuiltinDataSource].getName) {
      withTempPath { path =>
        checkParquet(table1.toString, path.getAbsolutePath)
      }
    }
    val table2 = QualifiedTableName("testcat3", "default", "t")
    withSQLConf(
      "spark.sql.catalog.testcat3" -> classOf[V2CatalogSupportBuiltinDataSource].getName) {
      withTempPath { path =>
        checkParquet(table2.toString, path.getAbsolutePath)
      }
    }
  }

  test("SPARK-49211: V2 Catalog support CTAS") {
    def checkCTAS(tableName: String, path: String): Unit = {
      withSQLConf(
          SQLConf.LEGACY_EMPTY_V2_WRITE_COMMAND_OUTPUT.key -> "false",
          SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
        val result = sql("CREATE TABLE " + tableName + " USING PARQUET LOCATION '" + path +
          "' AS SELECT 1, 2, 3")
        assert(result.schema.fieldNames.toSeq === Seq("num_affected_rows", "num_inserted_rows"))
        checkAnswer(result, Row(-1L, -1L))
        checkAnswer(sql("SELECT * FROM " + tableName), Row(1, 2, 3))
      }
    }

    // Reset CatalogManager to clear the materialized `spark_catalog` instance, so that we can
    // configure a new implementation.
    spark.sessionState.catalogManager.reset()
    val table1 = QualifiedTableName(SESSION_CATALOG_NAME, "default", "t")
    withSQLConf(
      V2_SESSION_CATALOG_IMPLEMENTATION.key ->
        classOf[V2CatalogSupportBuiltinDataSource].getName) {
      withTempPath { path =>
        checkCTAS(table1.toString, path.getAbsolutePath)
      }
    }

    val table2 = QualifiedTableName("testcat3", "default", "t")
    withSQLConf(
      "spark.sql.catalog.testcat3" -> classOf[V2CatalogSupportBuiltinDataSource].getName) {
      withTempPath { path =>
        checkCTAS(table2.toString, path.getAbsolutePath)
      }
    }
  }

  test("DELETE FROM a v2 table that supports truncation but not deletes") {
    withSQLConf(
      "spark.sql.catalog.truncate_only" -> classOf[InMemoryTruncatableOnlyTableCatalog].getName) {
      withTable("truncate_only.ns.t") {
        sql("CREATE TABLE truncate_only.ns.t (id INT) USING foo")
        checkError(
          exception = intercept[AnalysisException] {
            sql("DELETE FROM truncate_only.ns.t WHERE id = 1")
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          sqlState = "0A000",
          parameters = Map("tableName" -> "`truncate_only`.`ns`.`t`", "operation" -> "deletes"))
      }
    }
  }

  test("TRUNCATE TABLE on a v2 table that does not support truncation") {
    withSQLConf(
      "spark.sql.catalog.testcat3" -> classOf[V2CatalogSupportBuiltinDataSource].getName) {
      withTempPath { path =>
        withTable("testcat3.default.t") {
          sql(s"CREATE TABLE testcat3.default.t (id INT) USING PARQUET LOCATION '$path'")
          checkError(
            exception = intercept[AnalysisException] {
              sql("TRUNCATE TABLE testcat3.default.t")
            },
            condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            sqlState = "0A000",
            parameters = Map(
              "tableName" -> "`default`.`t`",
              "operation" -> "truncates"))
        }
      }
    }
  }

  test("DELETE FROM a file source table whose name is not an identifier") {
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      withTempDir { dir =>
        // The name of a file source table holds its paths, which need not parse as an identifier.
        val path = dir.getCanonicalPath + "/data..parquet"
        spark.range(3).write.parquet(path)
        withTempView("v") {
          spark.read.parquet(path).createOrReplaceTempView("v")
          checkError(
            exception = intercept[AnalysisException] {
              sql("DELETE FROM v WHERE id = 1")
            },
            condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            sqlState = Some("0A000"),
            parameters = Map(
              "tableName" -> "`parquet .*/data\\.\\.parquet`",
              "operation" -> "deletes"),
            matchPVals = true)
        }
      }
    }
  }

  test("SPARK-49246: read-only catalog") {
    def assertPrivilegeError(f: => Unit, privilege: String): Unit = {
      val e = intercept[RuntimeException](f)
      assert(e.getMessage.contains(privilege))
    }

    def checkWriteOperations(catalog: String): Unit = {
      withSQLConf(s"spark.sql.catalog.$catalog" -> classOf[ReadOnlyCatalog].getName) {
        val input = sql("SELECT 1")
        val tbl = s"$catalog.default.t"
        withTable(tbl) {
          sql(s"CREATE TABLE $tbl (i INT)")
          val df = sql(s"SELECT * FROM $tbl")
          assert(df.collect().isEmpty)
          assert(df.schema == new StructType().add("i", "int"))

          assertPrivilegeError(sql(s"INSERT INTO $tbl SELECT 1"), "INSERT")
          assertPrivilegeError(
            sql(s"INSERT INTO $tbl REPLACE WHERE i = 0 SELECT 1"), "DELETE,INSERT")
          assertPrivilegeError(sql(s"INSERT OVERWRITE $tbl SELECT 1"), "DELETE,INSERT")
          assertPrivilegeError(sql(s"DELETE FROM $tbl WHERE i = 0"), "DELETE")
          assertPrivilegeError(sql(s"UPDATE $tbl SET i = 0"), "UPDATE")
          assertPrivilegeError(
            sql(s"""
               |MERGE INTO $tbl USING (SELECT 1 i) AS source
               |ON source.i = $tbl.i
               |WHEN MATCHED THEN UPDATE SET *
               |WHEN NOT MATCHED THEN INSERT *
               |WHEN NOT MATCHED BY SOURCE THEN DELETE
               |""".stripMargin),
            "DELETE,INSERT,UPDATE"
          )

          assertPrivilegeError(input.write.insertInto(tbl), "INSERT")
          assertPrivilegeError(input.write.mode("overwrite").insertInto(tbl), "DELETE,INSERT")
          assertPrivilegeError(input.write.mode("append").saveAsTable(tbl), "INSERT")
          assertPrivilegeError(input.write.mode("overwrite").saveAsTable(tbl), "DELETE,INSERT")
          assertPrivilegeError(input.writeTo(tbl).append(), "INSERT")
          assertPrivilegeError(input.writeTo(tbl).overwrite(df.col("i") === 1), "DELETE,INSERT")
          assertPrivilegeError(input.writeTo(tbl).overwritePartitions(), "DELETE,INSERT")
        }

        // Test CTAS
        withTable(tbl) {
          assertPrivilegeError(sql(s"CREATE TABLE $tbl AS SELECT 1 i"), "INSERT")
        }
        withTable(tbl) {
          assertPrivilegeError(sql(s"CREATE OR REPLACE TABLE $tbl AS SELECT 1 i"), "INSERT")
        }
        withTable(tbl) {
          assertPrivilegeError(input.write.saveAsTable(tbl), "INSERT")
        }
        withTable(tbl) {
          assertPrivilegeError(input.writeTo(tbl).create(), "INSERT")
        }
        withTable(tbl) {
          assertPrivilegeError(input.writeTo(tbl).createOrReplace(), "INSERT")
        }
      }
    }
    // Reset CatalogManager to clear the materialized `spark_catalog` instance, so that we can
    // configure a new implementation.
    spark.sessionState.catalogManager.reset()
    checkWriteOperations(SESSION_CATALOG_NAME)
    checkWriteOperations("read_only_cat")
  }

  test("SPARK-58370: read-only catalog, write whose query reads the target table") {
    def assertPrivilegeError(f: => Unit, privileges: String): Unit = {
      val e = intercept[RuntimeException](f)
      assert(e.getMessage == s"cannot write with $privileges")
    }

    def checkWritesReadingTheTarget(catalog: String): Unit = {
      withSQLConf(s"spark.sql.catalog.$catalog" -> classOf[ReadOnlyCatalog].getName) {
        val tbl = s"$catalog.default.t"
        withTable(tbl) {
          sql(s"CREATE TABLE $tbl (i INT)")

          // The write target is resolved after its query, so it used to find the query's
          // relation in the per-query relation cache and skip `loadTable(ident, writePrivileges)`.
          assertPrivilegeError(sql(s"INSERT INTO $tbl SELECT * FROM $tbl"), "INSERT")
          assertPrivilegeError(
            sql(s"INSERT OVERWRITE $tbl SELECT * FROM $tbl"), "DELETE,INSERT")
          assertPrivilegeError(
            sql(s"INSERT OVERWRITE $tbl SELECT * FROM $tbl WHERE 1 = 0"), "DELETE,INSERT")
          assertPrivilegeError(
            sql(s"INSERT INTO $tbl REPLACE WHERE i = 0 SELECT * FROM $tbl"), "DELETE,INSERT")
          // The reference to the target can be anywhere in the query.
          assertPrivilegeError(
            sql(s"INSERT INTO $tbl SELECT i FROM (SELECT i FROM $tbl) x"), "INSERT")
          assertPrivilegeError(
            sql(s"WITH c AS (SELECT i FROM $tbl) INSERT INTO $tbl SELECT i FROM c"), "INSERT")

          // `DataFrameWriterV2` passes the unanalyzed query plan, so its target is resolved in the
          // same analyzer run as the query's reference to the same table.
          assertPrivilegeError(sql(s"SELECT * FROM $tbl").writeTo(tbl).append(), "INSERT")
          assertPrivilegeError(
            sql(s"SELECT * FROM $tbl").writeTo(tbl).overwritePartitions(), "DELETE,INSERT")
          assertPrivilegeError(sql(s"SELECT * FROM $tbl").write.insertInto(tbl), "INSERT")

          // Row-level operations resolve the target before the source / subquery, so these were
          // already checked; they are here to keep both orders covered.
          assertPrivilegeError(
            sql(s"UPDATE $tbl SET i = 0 WHERE i IN (SELECT i FROM $tbl)"), "UPDATE")
          assertPrivilegeError(
            sql(s"DELETE FROM $tbl WHERE i IN (SELECT i FROM $tbl)"), "DELETE")
          assertPrivilegeError(
            sql(
              s"""
                 |MERGE INTO $tbl USING (SELECT i FROM $tbl) AS source
                 |ON source.i = $tbl.i
                 |WHEN MATCHED THEN UPDATE SET *
                 |""".stripMargin),
            "UPDATE")
        }
      }
    }

    // Reset CatalogManager to clear the materialized `spark_catalog` instance, so that we can
    // configure a new implementation.
    spark.sessionState.catalogManager.reset()
    checkWritesReadingTheTarget(SESSION_CATALOG_NAME)
    checkWritesReadingTheTarget("read_only_self_ref_cat")
  }

  test("StagingTableCatalog without atomic support") {
    withSQLConf("spark.sql.catalog.fakeStagedCat" -> classOf[FakeStagedTableCatalog].getName) {
      withTable("fakeStagedCat.t") {
        sql("CREATE TABLE fakeStagedCat.t AS SELECT 1 col")
        checkAnswer(spark.table("fakeStagedCat.t"), Row(1))
        sql("REPLACE TABLE fakeStagedCat.t AS SELECT 2 col")
        checkAnswer(spark.table("fakeStagedCat.t"), Row(2))
        sql("CREATE OR REPLACE TABLE fakeStagedCat.t AS SELECT 1 c1, 2 c2")
        checkAnswer(spark.table("fakeStagedCat.t"), Row(1, 2))
      }
    }
  }

  test("micro batch streaming write with default values") {
    import testImplicits._

    val t = "testcat.ns.t"
    withTable(t) {
      withTempDir { checkpointDir =>
        sql(s"CREATE TABLE $t (id INT, data STRING DEFAULT 'txt', salary INT DEFAULT -1) USING foo")

        val inputData = MemoryStream[Int]
        val df = inputData.toDF().toDF("id")
        val query = df
          .writeStream
          .option("checkpointLocation", checkpointDir.getAbsolutePath)
          .toTable(t)

        val newData = Seq(1, 2)
        inputData.addData(newData)
        query.processAllAvailable()
        query.stop()

        checkAnswer(
          sql(s"SELECT * FROM $t"),
          Row(1, "txt", -1) :: Row(2, "txt", -1) :: Nil)
      }
    }
  }

  test("SPARK-54491: insert into temp view on DSv2 table") {
    val t = s"testcat.default.t"
    val v = "v"
    withTable(t) {
      withTempView(v) {
        sql(s"CREATE TABLE $t (id INT) USING foo")
        spark.table(t).createOrReplaceTempView(v)
        sql(s"INSERT INTO v VALUES (1)")
        checkAnswer(sql(s"SELECT * FROM $t"), Seq(Row(1)))
      }
    }
  }

  test("SPARK-56587: Show table names for V2 write nodes in UI") {
    val t1 = s"testcat.ns1.ns2.table_name"
    withTable(t1) {
      sql(s"CREATE TABLE $t1 (id bigint, data string) USING foo")
      val df1 = sql(s"INSERT INTO $t1 VALUES (1, 'a')")
      val executed1 = df1.queryExecution.executedPlan
      assert(executed1.collect {
        case org.apache.spark.sql.execution.CommandResultExec(
            _, w: org.apache.spark.sql.execution.datasources.v2.V2ExistingTableWriteExec, _) => w
        case w: org.apache.spark.sql.execution.datasources.v2.V2ExistingTableWriteExec => w
      }.head.nodeName.contains("testcat.ns1.ns2.table_name"))

      val df2 = sql(s"INSERT OVERWRITE $t1 VALUES (2, 'b')")
      val executed2 = df2.queryExecution.executedPlan
      assert(executed2.collect {
        case org.apache.spark.sql.execution.CommandResultExec(
            _, w: org.apache.spark.sql.execution.datasources.v2.V2ExistingTableWriteExec, _) => w
        case w: org.apache.spark.sql.execution.datasources.v2.V2ExistingTableWriteExec => w
      }.head.nodeName.contains("testcat.ns1.ns2.table_name"))
    }
  }

  test("SPARK-62922: NULL scalar subquery in a string runtime filter on a partition column") {
    val tbl = s"${catalogAndNamespace}tbl"
    val dim = s"${catalogAndNamespace}dim"
    withTable(tbl, dim) {
      sql(s"CREATE TABLE $tbl (part STRING, data STRING) USING $v2Format PARTITIONED BY (part)")
      sql(s"INSERT INTO $tbl VALUES ('abc', 'abc'), ('xyz', 'xyz')")
      sql(s"CREATE TABLE $dim (pat STRING) USING $v2Format")
      sql(s"INSERT INTO $dim VALUES ('ab')")
      checkAnswer(
        sql(s"SELECT * FROM $tbl WHERE startswith(part, " +
          s"(SELECT max(pat) FROM $dim WHERE pat = 'missing'))"),
        Seq.empty)
      checkAnswer(
        sql(s"SELECT * FROM $tbl WHERE startswith(part, " +
          s"CAST(TRY_CAST((SELECT max(pat) FROM $dim) AS DATE) AS STRING))"),
        Seq.empty)
    }
  }

  private def testNotSupportedV2Command(
      sqlCommand: String,
      sqlParams: String,
      expectedArgument: Option[String] = None): Unit = {
    checkError(
      exception = analysisException(s"$sqlCommand $sqlParams"),
      condition = "NOT_SUPPORTED_COMMAND_FOR_V2_TABLE",
      sqlState = "0A000",
      parameters = Map("cmd" -> expectedArgument.getOrElse(sqlCommand)))
  }

  private def checkUnsupportedGenerationExpression(
      tblName: String,
      tableDef: String,
      expr: String,
      expectedReason: String,
      createFirst: Boolean): Unit = {
    withTable(s"testcat.$tblName") {
      if (createFirst) {
        sql(s"CREATE TABLE testcat.$tblName(dummy INT) USING foo")
      }
      checkError(
        exception = analysisException(tableDef),
        condition = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
        parameters = Map(
          "fieldName" -> "b",
          "expressionStr" -> expr,
          "reason" -> expectedReason))
    }
  }

  private def checkUnsupportedGenerationExpressionForCreate(
      tblName: String,
      expr: String,
      expectedReason: String,
      genColType: String = "INT",
      customTableDef: Option[String] = None): Unit = {
    val tableDef = customTableDef.getOrElse(
      s"CREATE TABLE testcat.$tblName(a INT, b $genColType GENERATED ALWAYS AS ($expr)) USING foo")
    checkUnsupportedGenerationExpression(
      tblName, tableDef, expr, expectedReason, createFirst = false)
  }

  private def checkUnsupportedGenerationExpressionForReplace(
      tblName: String,
      expr: String,
      expectedReason: String,
      genColType: String = "INT",
      customTableDef: Option[String] = None): Unit = {
    val tableDef = customTableDef.getOrElse(
      s"REPLACE TABLE testcat.$tblName(a INT, b $genColType " +
        s"GENERATED ALWAYS AS ($expr)) USING foo")
    checkUnsupportedGenerationExpression(
      tblName, tableDef, expr, expectedReason, createFirst = true)
  }

  private def checkUnresolvedRoutineException(
      tblName: String,
      tableDef: String,
      expr: String,
      routineName: String,
      createFirst: Boolean): Unit = {
    val start = tableDef.indexOf(expr)
    withTable(s"testcat.$tblName") {
      if (createFirst) {
        sql(s"CREATE TABLE testcat.$tblName(dummy INT) USING foo")
      }
      checkError(
        exception = analysisException(tableDef),
        condition = "UNRESOLVED_ROUTINE",
        parameters = Map(
          "routineName" -> routineName,
          "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"),
        context = ExpectedContext(fragment = expr, start = start, stop = start + expr.length - 1))
    }
  }

  private def checkUnresolvedRoutineExceptionForCreate(
      tblName: String,
      expr: String,
      routineName: String): Unit = {
    val tableDef =
      s"CREATE TABLE testcat.$tblName(a INT, b INT GENERATED ALWAYS AS ($expr)) USING foo"
    checkUnresolvedRoutineException(tblName, tableDef, expr, routineName, createFirst = false)
  }

  private def checkUnresolvedRoutineExceptionForReplace(
      tblName: String,
      expr: String,
      routineName: String): Unit = {
    val tableDef =
      s"REPLACE TABLE testcat.$tblName(a INT, b INT GENERATED ALWAYS AS ($expr)) USING foo"
    checkUnresolvedRoutineException(tblName, tableDef, expr, routineName, createFirst = true)
  }
}

@DataSourceV2Test
class DataSourceV2SQLSuiteV2Filter extends DataSourceV2SQLSuite {
  override protected val catalogAndNamespace = "testv2filter.ns1.ns2."

  test("SPARK-61512: overwrite by a condition on a CHAR column stored without padding") {
    val t = s"${catalogAndNamespace}tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, dep char(8)) USING foo PARTITIONED BY (dep) " +
        s"TBLPROPERTIES ('${InMemoryTableWithV2Filter.AcceptCharReadSidePaddingKey}' = 'true')")
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"INSERT INTO $t VALUES (1L, 'hr'), (2L, 'it')")
      }
      sql(s"INSERT INTO $t VALUES (3L, 'hr'), (4L, 'it')")

      // the source pads the stored values, so it deletes them whether stored with padding or not
      sql(s"INSERT INTO $t REPLACE WHERE dep = 'hr' VALUES (5L, 'hr')")
      sql(s"INSERT OVERWRITE $t PARTITION (dep = 'it') VALUES (6L)")
      checkAnswer(spark.table(t), Seq(Row(5L, "hr      "), Row(6L, "it      ")))
    }
  }

  test("SPARK-56467: scalar subquery filters on partition columns are pushed into runtimeFilters") {
    val tbl = s"${catalogAndNamespace}tbl"
    val dim = s"${catalogAndNamespace}dim"
    withTable(tbl, dim) {
      sql(s"CREATE TABLE $tbl (id INT, part INT) USING $v2Format PARTITIONED BY (part)")
      for (i <- 0 until 10) {
        sql(s"INSERT INTO $tbl VALUES ($i, $i)")
      }

      sql(s"CREATE TABLE $dim (val INT) USING $v2Format")
      sql(s"INSERT INTO $dim VALUES (3)")

      val df = sql(s"SELECT * FROM $tbl WHERE part = (SELECT max(val) FROM $dim)")

      // Verify query correctness
      checkAnswer(df, Row(3, 3))

      // Verify runtime filters contain the scalar subquery filter
      val batchScan = collect(df.queryExecution.executedPlan) {
        case b: BatchScanExec => b
      }.head
      assert(batchScan.runtimeFilters.nonEmpty,
        "Expected runtimeFilters to contain scalar subquery filter")
      assert(!batchScan.runtimeFilters.exists(
        _.isInstanceOf[DynamicPruning]),
        "Expected non-DPP runtime filter (scalar subquery)")

      // Verify partition pruning: only 1 of 10 partitions should remain
      val numPartitions = batchScan.filteredPartitions.count(_.isDefined)
      assert(numPartitions == 1,
        s"Expected 1 partition after scalar subquery pruning, got $numPartitions")
    }
  }

  test("SPARK-62922: NULL scalar subquery in a runtime filter on a partition column") {
    val tbl = s"${catalogAndNamespace}tbl"
    val dim = s"${catalogAndNamespace}dim"
    withTable(tbl, dim) {
      sql(s"CREATE TABLE $tbl (id INT, part INT) USING $v2Format PARTITIONED BY (part)")
      for (i <- 0 until 10) {
        sql(s"INSERT INTO $tbl VALUES ($i, $i)")
      }
      sql(s"CREATE TABLE $dim (val INT) USING $v2Format")

      Seq(
        s"part = (SELECT max(val) FROM $dim) OR part = 3",
        s"NOT (part = (SELECT max(val) FROM $dim) AND part <> 3)").foreach { condition =>
        val df = sql(s"SELECT * FROM $tbl WHERE $condition")
        checkAnswer(df, Row(3, 3))

        val batchScan = collect(df.queryExecution.executedPlan) {
          case b: BatchScanExec => b
        }.head
        val numPartitions = batchScan.filteredPartitions.count(_.isDefined)
        assert(numPartitions == 1,
          s"Expected 1 partition after scalar subquery pruning, got $numPartitions")
      }
    }
  }

  test("SPARK-58207: non-deterministic scalar subquery filters are not pushed into " +
    "runtimeFilters") {
    val tbl = s"${catalogAndNamespace}tbl"
    val dim = s"${catalogAndNamespace}dim"
    withTable(tbl, dim) {
      sql(s"CREATE TABLE $tbl (id INT, part INT) USING $v2Format PARTITIONED BY (part)")
      for (i <- 0 until 10) {
        sql(s"INSERT INTO $tbl VALUES ($i, $i)")
      }

      sql(s"CREATE TABLE $dim (val INT) USING $v2Format")
      sql(s"INSERT INTO $dim VALUES (3)")

      // `part = (subquery) OR rand() < 0.5` references only the partition column and holds a
      // scalar subquery, so it is a candidate for runtime pushdown, but it is non-deterministic.
      // Routing it would push it to the source for pruning while the FilterExec above the scan
      // re-evaluates it, and a partition the source dropped on its own evaluation could not be
      // recovered.
      val df = sql(
        s"SELECT * FROM $tbl WHERE part = (SELECT max(val) FROM $dim) OR rand() < 0.5")
      df.collect()

      val batchScan = collect(df.queryExecution.executedPlan) {
        case b: BatchScanExec => b
      }.head
      assert(batchScan.runtimeFilters.isEmpty,
        s"Expected no runtime filters for a non-deterministic filter, " +
          s"got ${batchScan.runtimeFilters}")

      // No pruning at the source, and the filter is still evaluated by Spark after the scan.
      val numPartitions = batchScan.filteredPartitions.count(_.isDefined)
      assert(numPartitions == 10,
        s"Expected all 10 partitions to be retained, got $numPartitions")
      val postScanConditions = collect(df.queryExecution.executedPlan) {
        case f: FilterExec => f.condition
      }
      assert(postScanConditions.exists(!_.deterministic),
        s"Expected the non-deterministic filter above the scan, got $postScanConditions")
    }
  }

  test("SPARK-60569: scalar subquery filters merged by MergeSubplans are pushed to the scan") {
    val tbl = s"${catalogAndNamespace}tbl"
    val dim = s"${catalogAndNamespace}dim"
    withTable(tbl, dim) {
      sql(s"CREATE TABLE $tbl (id INT, part INT) USING $v2Format PARTITIONED BY (part)")
      for (i <- 0 until 10) {
        sql(s"INSERT INTO $tbl VALUES ($i, $i)")
      }

      sql(s"CREATE TABLE $dim (val INT) USING $v2Format")
      sql(s"INSERT INTO $dim VALUES (1), (3)")

      // `MergeSubplans` merges the two subqueries into one, and each filter reads its result out
      // of the struct the merged one returns.
      val df = sql(s"SELECT * FROM $tbl " +
        s"WHERE part = (SELECT max(val) FROM $dim) AND id > (SELECT min(val) FROM $dim)")
      checkAnswer(df, Row(3, 3))

      val batchScan = collect(df.queryExecution.executedPlan) {
        case b: BatchScanExec => b
      }.head
      assert(batchScan.runtimeFilters.exists(_.exists(_.isInstanceOf[GetStructField])),
        s"Expected a runtime filter on a merged scalar subquery, got ${batchScan.runtimeFilters}")

      // Verify partition pruning: only 1 of 10 partitions should remain
      val numPartitions = batchScan.filteredPartitions.count(_.isDefined)
      assert(numPartitions == 1,
        s"Expected 1 partition after scalar subquery pruning, got $numPartitions")
    }
  }
}

/** Serves tables that support dynamic partition overwrite but not overwrite by filter. */
class DynamicOverwriteOnlyCatalog extends InMemoryCatalog {
  // scalastyle:off argcount
  override protected def newInMemoryTable(
      name: String,
      columns: Array[ColumnV2],
      partitioning: Array[Transform],
      properties: util.Map[String, String],
      constraints: Array[Constraint],
      distribution: Distribution,
      ordering: Array[SortOrder],
      requiredNumPartitions: Option[Int],
      advisoryPartitionSize: Option[Long],
      distributionStrictlyRequired: Boolean,
      numRowsPerSplit: Int,
      id: String,
      schemaAlignmentConfig: SchemaAlignmentConfig): InMemoryBaseTable = {
    // scalastyle:on argcount
    new InMemoryTable(name, columns, partitioning, properties, constraints, distribution,
      ordering, requiredNumPartitions, advisoryPartitionSize, distributionStrictlyRequired,
      numRowsPerSplit, id, schemaAlignmentConfig) {
      override def capabilities(): util.Set[TableCapability] = {
        val capabilities = new util.HashSet(super.capabilities())
        capabilities.remove(TableCapability.OVERWRITE_BY_FILTER)
        capabilities
      }
    }
  }
}

class ReserveSchemaNullabilityCatalog extends InMemoryCatalog {
  override def useNullableQuerySchema(): Boolean = false
}

class SimpleDelegatingCatalog extends DelegatingCatalogExtension {
  override def createTable(
      ident: Identifier,
      columns: Array[ColumnV2],
      partitions: Array[Transform],
      properties: util.Map[String, String]): Table = {
    val newProps = new util.HashMap[String, String]
    newProps.putAll(properties)
    newProps.put(TableCatalog.PROP_LOCATION, "/tmp/test_path")
    newProps.put(TableCatalog.PROP_IS_MANAGED_LOCATION, "true")
    super.createTable(ident, columns, partitions, newProps)
  }
}


class V2CatalogSupportBuiltinDataSource extends InMemoryCatalog {
  override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
    super.createTable(ident, tableInfo)
    null
  }

  override def loadTable(ident: Identifier): Table = {
    val superTable = super.loadTable(ident)
    val tableIdent = {
      TableIdentifier(ident.name(), Some(ident.namespace().head), Some(name))
    }
    val uri = CatalogUtils.stringToURI(superTable.properties().get(TableCatalog.PROP_LOCATION))
    val sparkTable = CatalogTable(
      tableIdent,
      tableType = CatalogTableType.EXTERNAL,
      storage = CatalogStorageFormat.empty.copy(
        locationUri = Some(uri),
        properties = superTable.properties().asScala.toMap
      ),
      schema = CatalogV2Util.v2ColumnsToStructType(superTable.columns),
      provider = Some(superTable.properties().get(TableCatalog.PROP_PROVIDER)),
      tracksPartitionsInCatalog = false
    )
    V1Table(sparkTable)
  }

  override def loadTable(
      ident: Identifier,
      writePrivileges: util.Set[TableWritePrivilege]): Table = {
    loadTable(ident)
  }
}

class ReadOnlyCatalog extends InMemoryCatalog {

  override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
    super.createTable(ident, tableInfo)
    null
  }

  override def loadTable(
      ident: Identifier,
      writePrivileges: util.Set[TableWritePrivilege]): Table = {
    throw new RuntimeException("cannot write with " +
      writePrivileges.asScala.toSeq.map(_.toString).sorted.mkString(","))
  }
}

class FakeStagedTableCatalog extends InMemoryCatalog with StagingTableCatalog {
  override def stageCreate(
      ident: Identifier,
      columns: Array[ColumnV2],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    super.createTable(ident, columns, partitions, properties)
    null
  }

  override def stageReplace(
      ident: Identifier,
      columns: Array[ColumnV2],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    super.dropTable(ident)
    super.createTable(ident, columns, partitions, properties)
    null
  }

  override def stageCreateOrReplace(
      ident: Identifier,
      columns: Array[ColumnV2],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    try {
      super.dropTable(ident)
    } catch {
      case _: Throwable =>
    }
    super.createTable(ident, columns, partitions, properties)
    null
  }
}
