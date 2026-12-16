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

import java.util
import java.util.Collections

import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

import org.apache.spark.{SparkConf, SparkException, SparkRuntimeException}
import org.apache.spark.sql.{AnalysisException, DataFrame, Row, SaveMode, SessionQueryTest, SparkSession}
import org.apache.spark.sql.QueryTest.withQueryExecutionsCaptured
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException
import org.apache.spark.sql.catalyst.expressions.{Cast, Contains, Expression, Or => CatalystOr, RLike}
import org.apache.spark.sql.catalyst.plans.logical.{AppendData, CreateTableAsSelect, Filter, LogicalPlan, ReplaceTableAsSelect}
import org.apache.spark.sql.catalyst.util.{GenericArrayData, V2ExpressionBuilder}
import org.apache.spark.sql.connector.catalog.{BasicInMemoryTableCatalog, CachingInMemoryTableCatalog, CatalogV2Util, Column, ColumnDefaultValue, DefaultValue, GenerationExpression, Identifier, InMemoryBaseTable, InMemoryTableCatalog, MixedColumnIdTableCatalog, NullColumnIdInMemoryTableCatalog, NullTableIdAndNullColumnIdInMemoryTableCatalog, NullTableIdInMemoryTableCatalog, SupportsV1OverwriteWithSaveAsTable, TableCatalog, TableInfo, TypeChangeResetsColIdTableCatalog}
import org.apache.spark.sql.connector.catalog.TableChange
import org.apache.spark.sql.connector.catalog.TableChange.{AddColumn, UpdateColumnDefaultValue}
import org.apache.spark.sql.connector.catalog.TableWritePrivilege
import org.apache.spark.sql.connector.catalog.TruncatableTable
import org.apache.spark.sql.connector.expressions.{ApplyTransform, Cast => V2Cast, Extract, FieldReference, GeneralScalarExpression, LiteralValue, Transform}
import org.apache.spark.sql.connector.expressions.filter.{AlwaysFalse, AlwaysTrue, Predicate => V2Predicate}
import org.apache.spark.sql.execution.{QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.ExplainUtils.stripAQEPlan
import org.apache.spark.sql.execution.datasources.v2.{AlterTableExec, CreateTableExec, DataSourceV2Relation, DataSourceV2ScanRelation, ReplaceTableExec}
import org.apache.spark.sql.functions.{lit, sum}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.{Filter => V2Filter, IsNotNull, Or, StringContains}
import org.apache.spark.sql.types.{BooleanType, CalendarIntervalType, DateType, DoubleType, IntegerType, LongType, StringType, StructType, TimestampType}
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.sql.util.SchemaUtils
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

@DataSourceV2Test
class DataSourceV2DataFrameSuite
  extends InsertIntoTests(supportsDynamicOverwrite = true, includeSQLOnlyTests = false)
  with SessionQueryTest
  with DSv2TempViewWithStoredPlanTests
  with DSv2RepeatedTableAccessTests
  with DSv2IncrementallyConstructedQueryTests
  with DSv2CacheTableReadTests {
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
  import testImplicits._

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.ANSI_ENABLED, true)
    .set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)
    .set("spark.sql.catalog.testcat.copyOnLoad", "true")
    .set("spark.sql.catalog.testcat2", classOf[InMemoryTableCatalog].getName)
    .set("spark.sql.catalog.cachingcat",
      classOf[CachingInMemoryTableCatalog].getName)
    .set("spark.sql.catalog.cachingcat.copyOnLoad", "true")
    .set("spark.sql.catalog.nullidcat",
      classOf[NullTableIdInMemoryTableCatalog].getName)
    .set("spark.sql.catalog.nullidcat.copyOnLoad", "true")
    .set("spark.sql.catalog.nullcolidcat",
      classOf[NullColumnIdInMemoryTableCatalog].getName)
    .set("spark.sql.catalog.nullcolidcat.copyOnLoad", "true")
    .set("spark.sql.catalog.nullbothidscat",
      classOf[NullTableIdAndNullColumnIdInMemoryTableCatalog].getName)
    .set("spark.sql.catalog.nullbothidscat.copyOnLoad", "true")
    .set("spark.sql.catalog.resetidcat",
      classOf[TypeChangeResetsColIdTableCatalog].getName)
    .set("spark.sql.catalog.resetidcat.copyOnLoad", "true")
    .set("spark.sql.catalog.mixedcolidcat",
      classOf[MixedColumnIdTableCatalog].getName)
    .set("spark.sql.catalog.mixedcolidcat.copyOnLoad", "true")
    .set(InMemoryBaseTable.ASSIGN_COLUMN_IDS, "true")

  after {
    catalog("cachingcat").asInstanceOf[CachingInMemoryTableCatalog].clearCache()
    spark.sessionState.catalogManager.reset()
  }

  override protected val catalogAndNamespace: String = "testcat.ns1.ns2.tbls"
  override protected val v2Format: String = classOf[FakeV2Provider].getName

  protected def catalog(name: String): InMemoryTableCatalog = {
    val catalog = spark.sessionState.catalogManager.catalog(name)
    catalog.asInstanceOf[InMemoryTableCatalog]
  }

  // DSv2ExternalMutationTestBase implementations for classic mode
  override protected def testPrefix: String = ""

  override protected def getTableCatalog[C <: TableCatalog: ClassTag](
      session: SparkSession,
      catalogName: String): C = {
    val c = catalog(catalogName)
    val ct = implicitly[ClassTag[C]]
    require(
      ct.runtimeClass.isInstance(c),
      s"Expected ${ct.runtimeClass.getName} but got ${c.getClass.getName}")
    c.asInstanceOf[C]
  }

  override def verifyTable(tableName: String, expected: DataFrame): Unit = {
    checkAnswer(spark.table(tableName), expected)
  }

  override protected def doInsert(tableName: String, insert: DataFrame, mode: SaveMode): Unit = {
    val dfw = insert.write.format(v2Format)
    if (mode != null) {
      dfw.mode(mode)
    }
    dfw.insertInto(tableName)
  }

  test("insertInto: append across catalog") {
    val t1 = "testcat.ns1.ns2.tbl"
    val t2 = "testcat2.db.tbl"
    withTable(t1, t2) {
      sql(s"CREATE TABLE $t1 (id bigint, data string) USING foo")
      sql(s"CREATE TABLE $t2 (id bigint, data string) USING foo")
      val df = Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("id", "data")
      df.write.insertInto(t1)
      checkInsertMetrics(t1, numInsertedRows = 3)
      spark.table(t1).write.insertInto(t2)
      checkInsertMetrics(t2, numInsertedRows = 3)
      checkAnswer(spark.table(t2), df)
    }
  }

  testQuietly("saveAsTable: table doesn't exist => create table") {
    val t1 = "testcat.ns1.ns2.tbl"
    withTable(t1) {
      val df = Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("id", "data")
      df.write.saveAsTable(t1)
      checkInsertMetrics(t1, numInsertedRows = 3)
      checkAnswer(spark.table(t1), df)
    }
  }

  testQuietly("saveAsTable: table exists => append by name") {
    val t1 = "testcat.ns1.ns2.tbl"
    withTable(t1) {
      sql(s"CREATE TABLE $t1 (id bigint, data string) USING foo")
      val df = Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("id", "data")
      // Default saveMode is ErrorIfExists
      intercept[TableAlreadyExistsException] {
        df.write.saveAsTable(t1)
      }
      assert(spark.table(t1).count() === 0)

      // appends are by name not by position
      df.select($"data", $"id").write.mode("append").saveAsTable(t1)
      checkInsertMetrics(t1, numInsertedRows = 3)
      checkAnswer(spark.table(t1), df)
    }
  }

  testQuietly("saveAsTable: table overwrite and table doesn't exist => create table") {
    val t1 = "testcat.ns1.ns2.tbl"
    withTable(t1) {
      val df = Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("id", "data")
      df.write.mode("overwrite").saveAsTable(t1)
      checkAnswer(spark.table(t1), df)
    }
  }

  testQuietly("saveAsTable: table overwrite and table exists => replace table") {
    val t1 = "testcat.ns1.ns2.tbl"
    withTable(t1) {
      sql(s"CREATE TABLE $t1 USING foo AS SELECT 'c', 'd'")
      val df = Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("id", "data")
      df.write.mode("overwrite").saveAsTable(t1)
      checkAnswer(spark.table(t1), df)
    }
  }

  testQuietly("saveAsTable: ignore mode and table doesn't exist => create table") {
    val t1 = "testcat.ns1.ns2.tbl"
    withTable(t1) {
      val df = Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("id", "data")
      df.write.mode("ignore").saveAsTable(t1)
      checkInsertMetrics(t1, numInsertedRows = 3)
      checkAnswer(spark.table(t1), df)
    }
  }

  testQuietly("saveAsTable: ignore mode and table exists => do nothing") {
    val t1 = "testcat.ns1.ns2.tbl"
    withTable(t1) {
      val df = Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("id", "data")
      sql(s"CREATE TABLE $t1 USING foo AS SELECT 'c', 'd'")
      df.write.mode("ignore").saveAsTable(t1)
      checkAnswer(spark.table(t1), Seq(Row("c", "d")))
    }
  }

  testQuietly("SPARK-29778: saveAsTable: append mode takes write options") {

    var plan: LogicalPlan = null
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        plan = qe.analyzed
      }
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
    }

    try {
      spark.listenerManager.register(listener)

      val t1 = "testcat.ns1.ns2.tbl"

      sql(s"CREATE TABLE $t1 (id bigint, data string) USING foo")

      val df = Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("id", "data")
      df.write.option("other", "20").mode("append").saveAsTable(t1)
      checkInsertMetrics(t1, numInsertedRows = 3)

      sparkContext.listenerBus.waitUntilEmpty()
      plan match {
        case p: AppendData =>
          assert(p.writeOptions == Map("other" -> "20"))
        case other =>
          fail(s"Expected to parse ${classOf[AppendData].getName} from query," +
            s"got ${other.getClass.getName}: $plan")
      }

      checkAnswer(spark.table(t1), df)
    } finally {
      spark.listenerManager.unregister(listener)
    }
  }

  test("Cannot write data with intervals to v2") {
    withSQLConf(SQLConf.LEGACY_INTERVAL_ENABLED.key -> "true") {
      withTable("testcat.table_name") {
        val testCatalog = spark.sessionState.catalogManager.catalog("testcat").asTableCatalog
        testCatalog.createTable(
          Identifier.of(Array(), "table_name"),
          Array(Column.create("i", CalendarIntervalType)),
          Array.empty[Transform], Collections.emptyMap[String, String])
        val df = sql(s"select interval 1 millisecond as i")
        val v2Writer = df.writeTo("testcat.table_name")
        checkError(
          exception = intercept[AnalysisException](v2Writer.append()),
          condition = "_LEGACY_ERROR_TEMP_1183",
          parameters = Map.empty
        )
        checkError(
          exception = intercept[AnalysisException](v2Writer.overwrite(df("i"))),
          condition = "_LEGACY_ERROR_TEMP_1183",
          parameters = Map.empty
        )
        checkError(
          exception = intercept[AnalysisException](v2Writer.overwritePartitions()),
          condition = "_LEGACY_ERROR_TEMP_1183",
          parameters = Map.empty
        )
      }
    }
  }

  test("options to scan v2 table should be passed to DataSourceV2Relation") {
    val t1 = "testcat.ns1.ns2.tbl"
    withTable(t1) {
      val df1 = Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("id", "data")
      df1.write.saveAsTable(t1)

      val optionName = "fakeOption"
      val df2 = spark.read
        .option(optionName, false)
        .table(t1)
      val options = df2.queryExecution.analyzed.collectFirst {
        case d: DataSourceV2Relation => d.options
      }.get
      assert(options.get(optionName) === "false")
    }
  }

  test("CTAS and RTAS should take write options") {

    var plan: LogicalPlan = null
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        plan = qe.analyzed
      }
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
    }

    try {
      spark.listenerManager.register(listener)

      val t1 = "testcat.ns1.ns2.tbl"

      val df1 = Seq((1L, "a"), (2L, "b"), (3L, "c")).toDF("id", "data")
      df1.write.option("option1", "20").saveAsTable(t1)

      sparkContext.listenerBus.waitUntilEmpty()
      plan match {
        case o: CreateTableAsSelect =>
          assert(o.writeOptions == Map("option1" -> "20"))
        case other =>
          fail(s"Expected to parse ${classOf[CreateTableAsSelect].getName} from query," +
            s"got ${other.getClass.getName}: $plan")
      }
      checkAnswer(spark.table(t1), df1)

      val df2 = Seq((1L, "d"), (2L, "e"), (3L, "f")).toDF("id", "data")
      df2.write.option("option2", "30").mode("overwrite").saveAsTable(t1)

      sparkContext.listenerBus.waitUntilEmpty()
      plan match {
        case o: ReplaceTableAsSelect =>
          assert(o.writeOptions == Map("option2" -> "30"))
        case other =>
          fail(s"Expected to parse ${classOf[ReplaceTableAsSelect].getName} from query," +
            s"got ${other.getClass.getName}: $plan")
      }

      checkAnswer(spark.table(t1), df2)
    } finally {
      spark.listenerManager.unregister(listener)
    }
  }

  test("RTAS adds V1 saveAsTable option when provider implements marker interface") {
    var plan: LogicalPlan = null
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        plan = qe.analyzed
      }
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
    }
    try {
      spark.listenerManager.register(listener)
      val t1 = "testcat.ns1.ns2.tbl"
      val providerName = classOf[FakeV2ProviderWithV1SaveAsTableOverwriteWriteOption].getName

      val df = Seq((1L, "a"), (2L, "b")).toDF("id", "data")
      df.write.format(providerName).mode("overwrite").saveAsTable(t1)

      sparkContext.listenerBus.waitUntilEmpty()
      plan match {
        case o: ReplaceTableAsSelect =>
          assert(o.writeOptions.get(SupportsV1OverwriteWithSaveAsTable.OPTION_NAME)
            .contains("true"))
        case other =>
          fail(s"Expected ReplaceTableAsSelect, got ${other.getClass.getName}: $plan")
      }
    } finally {
      spark.listenerManager.unregister(listener)
    }
  }

  test("RTAS does not add V1 option when provider does not implement marker interface") {
    var plan: LogicalPlan = null
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        plan = qe.analyzed
      }
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
    }
    try {
      spark.listenerManager.register(listener)
      val t1 = "testcat.ns1.ns2.tbl2"
      val providerName = classOf[FakeV2Provider].getName

      val df = Seq((1L, "a"), (2L, "b")).toDF("id", "data")
      df.write.format(providerName).mode("overwrite").saveAsTable(t1)

      sparkContext.listenerBus.waitUntilEmpty()
      plan match {
        case o: ReplaceTableAsSelect =>
          assert(!o.writeOptions.contains(SupportsV1OverwriteWithSaveAsTable.OPTION_NAME))
        case other =>
          fail(s"Expected ReplaceTableAsSelect, got ${other.getClass.getName}: $plan")
      }
    } finally {
      spark.listenerManager.unregister(listener)
    }
  }

  test("RTAS does not add V1 option when addV1OverwriteWithSaveAsTableOption returns false") {
    var plan: LogicalPlan = null
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        plan = qe.analyzed
      }
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
    }
    try {
      spark.listenerManager.register(listener)
      val t1 = "testcat.ns1.ns2.tbl3"
      val providerName =
        classOf[FakeV2ProviderWithV1SaveAsTableOverwriteWriteOptionDisabled].getName

      val df = Seq((1L, "a"), (2L, "b")).toDF("id", "data")
      df.write.format(providerName).mode("overwrite").saveAsTable(t1)

      sparkContext.listenerBus.waitUntilEmpty()
      plan match {
        case o: ReplaceTableAsSelect =>
          assert(!o.writeOptions.contains(SupportsV1OverwriteWithSaveAsTable.OPTION_NAME))
        case other =>
          fail(s"Expected ReplaceTableAsSelect, got ${other.getClass.getName}: $plan")
      }
    } finally {
      spark.listenerManager.unregister(listener)
    }
  }

  test("add columns with default values") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (id INT, dep STRING) USING foo")

      val df1 = Seq((1, "hr")).toDF("id", "dep")
      df1.writeTo(tableName).append()
      checkInsertMetrics(tableName, numInsertedRows = 1)

      sql(s"ALTER TABLE $tableName ADD COLUMN txt STRING DEFAULT 'initial-text'")

      val df2 = Seq((2, "hr"), (3, "software")).toDF("id", "dep")
      df2.writeTo(tableName).append()
      checkInsertMetrics(tableName, numInsertedRows = 2)

      sql(s"ALTER TABLE $tableName ALTER COLUMN txt SET DEFAULT 'new-text'")

      val df3 = Seq((4, "hr"), (5, "hr")).toDF("id", "dep")
      df3.writeTo(tableName).append()
      checkInsertMetrics(tableName, numInsertedRows = 2)

      val df4 = Seq((6, "hr", null), (7, "hr", "explicit-text")).toDF("id", "dep", "txt")
      df4.writeTo(tableName).append()
      checkInsertMetrics(tableName, numInsertedRows = 2)

      sql(s"ALTER TABLE $tableName ALTER COLUMN txt DROP DEFAULT")

      val df5 = Seq((8, "hr"), (9, "hr")).toDF("id", "dep")
      df5.writeTo(tableName).append()
      checkInsertMetrics(tableName, numInsertedRows = 2)

      checkAnswer(
        sql(s"SELECT * FROM $tableName"),
        Seq(
          Row(1, "hr", "initial-text"),
          Row(2, "hr", "initial-text"),
          Row(3, "software", "initial-text"),
          Row(4, "hr", "new-text"),
          Row(5, "hr", "new-text"),
          Row(6, "hr", null),
          Row(7, "hr", "explicit-text"),
          Row(8, "hr", null),
          Row(9, "hr", null)))
    }
  }

  test("create/replace table with default values") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (id INT, dep STRING DEFAULT 'hr') USING foo")

      val df1 = Seq(1, 2).toDF("id")
      df1.writeTo(tableName).append()
      checkInsertMetrics(tableName, numInsertedRows = 2)

      sql(s"ALTER TABLE $tableName ALTER COLUMN dep SET DEFAULT 'it'")

      val df2 = Seq(3, 4).toDF("id")
      df2.writeTo(tableName).append()
      checkInsertMetrics(tableName, numInsertedRows = 2)

      checkAnswer(
        sql(s"SELECT * FROM $tableName"),
        Seq(
          Row(1, "hr"),
          Row(2, "hr"),
          Row(3, "it"),
          Row(4, "it")))

      sql(s"REPLACE TABLE $tableName (id INT, dep STRING DEFAULT 'unknown') USING foo")

      val df3 = Seq(1, 2).toDF("id")
      df3.writeTo(tableName).append()
      checkInsertMetrics(tableName, numInsertedRows = 2)

      checkAnswer(
        sql(s"SELECT * FROM $tableName"),
        Seq(
          Row(1, "unknown"),
          Row(2, "unknown")))
    }
  }

  test("create/replace table with complex foldable default values") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""
              |CREATE TABLE $tableName (
              |  id INT,
              |  salary INT DEFAULT (100 + 23),
              |  dep STRING DEFAULT ('h' || 'r'),
              |  active BOOLEAN DEFAULT CAST(1 AS BOOLEAN)
              |) USING foo
              |""".stripMargin)
      }

      checkDefaultValues(
        createExec.columns,
        Array(
          null,
          new ColumnDefaultValue(
            "(100 + 23)",
            LiteralValue(123, IntegerType),
            LiteralValue(123, IntegerType)),
          new ColumnDefaultValue(
            "('h' || 'r')",
            LiteralValue(UTF8String.fromString("hr"), StringType),
            LiteralValue(UTF8String.fromString("hr"), StringType)),
          new ColumnDefaultValue(
            "CAST(1 AS BOOLEAN)",
            new AlwaysTrue,
            LiteralValue(true, BooleanType))))

      val df1 = Seq(1).toDF("id")
      df1.writeTo(tableName).append()
      checkInsertMetrics(tableName, numInsertedRows = 1)

      sql(s"ALTER TABLE $tableName ALTER COLUMN dep SET DEFAULT ('i' || 't')")

      val df2 = Seq(2).toDF("id")
      df2.writeTo(tableName).append()
      checkInsertMetrics(tableName, numInsertedRows = 1)

      checkAnswer(
        sql(s"SELECT * FROM $tableName"),
        Seq(
          Row(1, 123, "hr", true),
          Row(2, 123, "it", true)))

      val replaceExec = executeAndKeepPhysicalPlan[ReplaceTableExec] {
        sql(
          s"""
              |REPLACE TABLE $tableName (
              |  id INT,
              |  salary INT DEFAULT (50 * 2),
              |  dep STRING DEFAULT ('un' || 'known'),
              |  active BOOLEAN DEFAULT CAST(0 AS BOOLEAN)
              |) USING foo
              |""".stripMargin)
      }

      checkDefaultValues(
        replaceExec.columns,
        Array(
          null,
          new ColumnDefaultValue(
            "(50 * 2)",
            LiteralValue(100, IntegerType),
            LiteralValue(100, IntegerType)),
          new ColumnDefaultValue(
            "('un' || 'known')",
            LiteralValue(UTF8String.fromString("unknown"), StringType),
            LiteralValue(UTF8String.fromString("unknown"), StringType)),
          new ColumnDefaultValue(
            "CAST(0 AS BOOLEAN)",
            new AlwaysFalse,
            LiteralValue(false, BooleanType))))

      val df3 = Seq(1).toDF("id")
      df3.writeTo(tableName).append()
      checkInsertMetrics(tableName, numInsertedRows = 1)

      checkAnswer(
        sql(s"SELECT * FROM $tableName"),
        Seq(Row(1, 100, "unknown", false)))
    }
  }


  test("alter table add column with complex foldable default values") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      sql(
        s"""
            |CREATE TABLE $tableName (
            |  dummy INT
            |) USING foo
            |""".stripMargin)

      val alterExec = executeAndKeepPhysicalPlan[AlterTableExec] {
        sql(s"ALTER TABLE $tableName ADD COLUMNS (" +
          s"salary INT DEFAULT (100 + 23), " +
          s"dep STRING DEFAULT ('h' || 'r'), " +
          s"active BOOLEAN DEFAULT CAST(1 AS BOOLEAN))")
      }

      checkDefaultValues(
        alterExec.changes.map(_.asInstanceOf[AddColumn]).toArray,
        Array(
          new ColumnDefaultValue(
            "(100 + 23)",
            LiteralValue(123, IntegerType),
            LiteralValue(123, IntegerType)),
          new ColumnDefaultValue(
            "('h' || 'r')",
            LiteralValue(UTF8String.fromString("hr"), StringType),
            LiteralValue(UTF8String.fromString("hr"), StringType)),
          new ColumnDefaultValue(
            "CAST(1 AS BOOLEAN)",
            new AlwaysTrue,
            LiteralValue(true, BooleanType))))
    }
  }

  test("alter table alter column with complex foldable default values") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      sql(
        s"""
            |CREATE TABLE $tableName (
            |  salary INT DEFAULT (100 + 23),
            |  dep STRING DEFAULT ('h' || 'r'),
            |  active BOOLEAN DEFAULT CAST(1 AS BOOLEAN)
            |) USING foo
            |""".stripMargin)

      val alterExecCol1 = executeAndKeepPhysicalPlan[AlterTableExec] {
         sql(
           s"""
              |ALTER TABLE $tableName ALTER COLUMN
              |  salary SET DEFAULT (123 + 56),
              |  dep SET DEFAULT ('r' || 'l'),
              |  active SET DEFAULT CAST(0 AS BOOLEAN)
              |""".stripMargin)
      }
      checkDefaultValues(
        alterExecCol1.changes.map(_.asInstanceOf[UpdateColumnDefaultValue]).toArray,
        Array(
          new DefaultValue(
            "(123 + 56)",
            LiteralValue(179, IntegerType)),
          new DefaultValue(
            "('r' || 'l')",
            LiteralValue(UTF8String.fromString("rl"), StringType)),
          new DefaultValue(
            "CAST(0 AS BOOLEAN)",
            new AlwaysFalse)))
    }
  }

  test("alter table alter column drop default") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      sql(
        s"""
           |CREATE TABLE $tableName (
           |  salary INT DEFAULT (100 + 23)
           |) USING foo
           |""".stripMargin)

      val alterExecCol = executeAndKeepPhysicalPlan[AlterTableExec] {
        sql(s"ALTER TABLE $tableName ALTER COLUMN salary DROP DEFAULT")
      }
      checkDropDefaultValue(alterExecCol.changes.collect {
          case u: UpdateColumnDefaultValue => u
      }.head)
    }
  }

  test("alter table alter column should not produce default value if unchanged") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      sql(
        s"""
           |CREATE TABLE $tableName (
           |  salary INT DEFAULT (100 + 23)
           |) USING foo
           |""".stripMargin)

      val alterExecCol = executeAndKeepPhysicalPlan[AlterTableExec] {
        sql(s"ALTER TABLE $tableName ALTER COLUMN salary COMMENT 'new comment'")
      }
      assert(!alterExecCol.changes.exists(_.isInstanceOf[UpdateColumnDefaultValue]))
    }
  }

  test("create/replace table with current like default values") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(s"CREATE TABLE $tableName (id INT, cat STRING DEFAULT current_catalog()) USING foo")
      }

      checkDefaultValues(
        createExec.columns,
        Array(
          null,
          new ColumnDefaultValue(
            "current_catalog()",
            null, /* no V2 expression */
            LiteralValue(UTF8String.fromString("spark_catalog"), StringType))))

      val df1 = Seq(1).toDF("id")
      df1.writeTo(tableName).append()

      checkAnswer(
        sql(s"SELECT * FROM $tableName"),
        Seq(Row(1, "spark_catalog")))

      val replaceExec = executeAndKeepPhysicalPlan[ReplaceTableExec] {
        sql(s"REPLACE TABLE $tableName (id INT, cat STRING DEFAULT current_schema()) USING foo")
      }

      checkDefaultValues(
        replaceExec.columns,
        Array(
          null,
          new ColumnDefaultValue(
            "current_schema()",
            null, /* no V2 expression */
            LiteralValue(UTF8String.fromString("default"), StringType))))

      val df2 = Seq(1).toDF("id")
      df2.writeTo(tableName).append()

      checkAnswer(
        sql(s"SELECT * FROM $tableName"),
        Seq(Row(1, "default")))
    }
  }

  test("alter table add columns with current like default values") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      sql(
        s"""
           |CREATE TABLE $tableName (
           |  dummy INT
           |) USING foo
           |""".stripMargin)

      val alterExec = executeAndKeepPhysicalPlan[AlterTableExec] {
        sql(s"ALTER TABLE $tableName ADD COLUMNS (cat STRING DEFAULT current_catalog())")
      }

      checkDefaultValues(
        alterExec.changes.map(_.asInstanceOf[AddColumn]).toArray,
        Array(
          new ColumnDefaultValue(
            "current_catalog()",
            null, /* no V2 expression */
            LiteralValue(UTF8String.fromString("spark_catalog"), StringType))))

      val df1 = Seq(1).toDF("dummy")
      df1.writeTo(tableName).append()

      checkAnswer(
        sql(s"SELECT * FROM $tableName"),
        Seq(Row(1, "spark_catalog")))
    }
  }

  test("alter table alter column with current like default values") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      sql(
        s"""
           |CREATE TABLE $tableName (
           |  dummy INT,
           |  cat STRING
           |) USING foo
           |""".stripMargin)

      val alterExec = executeAndKeepPhysicalPlan[AlterTableExec] {
        sql(s"ALTER TABLE $tableName ALTER COLUMN cat SET DEFAULT current_catalog()")
      }

      checkDefaultValues(
        alterExec.changes.map(_.asInstanceOf[UpdateColumnDefaultValue]).toArray,
        Array(new DefaultValue("current_catalog()", null /* No V2 Expression */)))

      val df1 = Seq(1).toDF("dummy")
      df1.writeTo(tableName).append()

      checkAnswer(
        sql(s"SELECT * FROM $tableName"),
        Seq(Row(1, "spark_catalog")))
    }
  }

  test("create/replace table default value expression should have a cast") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""
             |CREATE TABLE $tableName (
             |  col1 int,
             |  col2 timestamp DEFAULT '2018-11-17 13:33:33',
             |  col3 double DEFAULT 1)
             |""".stripMargin)
      }
      checkDefaultValues(
        createExec.columns,
        Array(
          null,
          new ColumnDefaultValue(
            "'2018-11-17 13:33:33'",
            LiteralValue(1542490413000000L, TimestampType),
            LiteralValue(1542490413000000L, TimestampType)),
          new ColumnDefaultValue(
            "1",
            LiteralValue(1.0, DoubleType),
            LiteralValue(1.0, DoubleType))))

      val replaceExec = executeAndKeepPhysicalPlan[ReplaceTableExec] {
        sql(
          s"""
             |REPLACE TABLE $tableName (
             |  col1 int,
             |  col2 timestamp DEFAULT '2022-02-23 05:55:55',
             |  col3 double DEFAULT (1 + 1))
             |""".stripMargin)
      }
      checkDefaultValues(
        replaceExec.columns,
        Array(
          null,
          new ColumnDefaultValue(
            "'2022-02-23 05:55:55'",
            LiteralValue(1645624555000000L, TimestampType),
            LiteralValue(1645624555000000L, TimestampType)),
          new ColumnDefaultValue(
            "(1 + 1)",
            LiteralValue(2.0, DoubleType),
            LiteralValue(2.0, DoubleType))))
    }
  }


  test("alter table default value expression should have a cast") {
    val tableName = "testcat.ns1.ns2.tbl"
      withTable(tableName) {
        sql(s"CREATE TABLE $tableName (col1 int) using foo")
        val alterExec = executeAndKeepPhysicalPlan[AlterTableExec] {
          sql(
            s"""
               |ALTER TABLE $tableName ADD COLUMNS (
               |  col2 timestamp DEFAULT '2018-11-17 13:33:33',
               |  col3 double DEFAULT 1)
               |""".stripMargin)
        }

        checkDefaultValues(
          alterExec.changes.map(_.asInstanceOf[AddColumn]).toArray,
          Array(
            new ColumnDefaultValue(
              "'2018-11-17 13:33:33'",
              LiteralValue(1542490413000000L, TimestampType),
              LiteralValue(1542490413000000L, TimestampType)),
            new ColumnDefaultValue(
              "1",
              LiteralValue(1.0, DoubleType),
              LiteralValue(1.0, DoubleType))))

        val alterCol1 = executeAndKeepPhysicalPlan[AlterTableExec] {
          sql(
            s"""
               |ALTER TABLE $tableName ALTER COLUMN
               |  col2 SET DEFAULT '2022-02-23 05:55:55',
               |  col3 SET DEFAULT (1 + 1)
               |""".stripMargin)
        }
        checkDefaultValues(
          alterCol1.changes.map(_.asInstanceOf[UpdateColumnDefaultValue]).toArray,
          Array(
            new DefaultValue("'2022-02-23 05:55:55'",
              LiteralValue(1645624555000000L, TimestampType)),
            new DefaultValue(
              "(1 + 1)",
              LiteralValue(2.0, DoubleType))))
      }
  }

  test("write with supported expression-based default values") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val columns = Array(
        Column.create("c1", IntegerType),
        Column.create(
          "c2",
          IntegerType,
          false, /* not nullable */
          null, /* no comment */
          new ColumnDefaultValue(
            new GeneralScalarExpression(
              "+",
              Array(LiteralValue(100, IntegerType), LiteralValue(23, IntegerType))),
            LiteralValue(123, IntegerType)),
          "{}"))
      val tableInfo = new TableInfo.Builder().withColumns(columns).build()
      catalog("testcat").createTable(Identifier.of(Array("ns1", "ns2"), "tbl"), tableInfo)
      val df = Seq(1, 2, 3).toDF("c1")
      df.writeTo(tableName).append()
      checkAnswer(
        spark.table(tableName),
        Seq(Row(1, 123), Row(2, 123), Row(3, 123)))
    }
  }

  test("write with unsupported expression-based default values (no SQL provided)") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val columns = Array(
        Column.create("c1", IntegerType),
        Column.create(
          "c2",
          IntegerType,
          false, /* not nullable */
          null, /* no comment */
          new ColumnDefaultValue(
            ApplyTransform(
              "UNKNOWN_TRANSFORM",
              Seq(LiteralValue(100, IntegerType), LiteralValue(23, IntegerType))),
            LiteralValue(123, IntegerType)),
          "{}"))
      val e = intercept[SparkException] {
        val tableInfo = new TableInfo.Builder().withColumns(columns).build()
        catalog("testcat").createTable(Identifier.of(Array("ns1", "ns2"), "tbl"), tableInfo)
        val df = Seq(1, 2, 3).toDF("c1")
        df.writeTo(tableName).append()
      }
      assert(e.getMessage.contains("connector expression couldn't be converted to Catalyst"))
    }
  }

  test("write with unsupported expression-based default values (with SQL provided)") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val columns = Array(
        Column.create("c1", IntegerType),
        Column.create(
          "c2",
          IntegerType,
          false, /* not nullable */
          null, /* no comment */
          new ColumnDefaultValue(
            "100 + 23",
            ApplyTransform(
              "INVALID_TRANSFORM",
              Seq(LiteralValue(100, IntegerType), LiteralValue(23, IntegerType))),
            LiteralValue(123, IntegerType)),
          "{}"))
      val tableInfo = new TableInfo.Builder().withColumns(columns).build()
      catalog("testcat").createTable(Identifier.of(Array("ns1", "ns2"), "tbl"), tableInfo)
      val df = Seq(1, 2, 3).toDF("c1")
      df.writeTo(tableName).append()
    }
  }

  test("SPARK-52860: insert with schema evolution") {
    val tableName = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    Seq(true, false).foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
        withTable(tableName) {
          val tableInfo = new TableInfo.Builder().
            withColumns(
              Array(Column.create("c1", IntegerType)))
            .withProperties(
              Map("accept-any-schema" -> "true").asJava)
            .build()
          catalog("testcat").createTable(ident, tableInfo)

          val data = Seq((1, "a"), (2, "b"), (3, "c"))
          val df = if (caseSensitive) {
            data.toDF("c1", "C1")
          } else {
            data.toDF("c1", "c2")
          }
          df.writeTo(tableName).append()
          checkAnswer(spark.table(tableName), df)

          val cols = catalog("testcat").loadTable(ident).columns()
          val expectedCols = if (caseSensitive) {
            Array(
              Column.create("c1", IntegerType),
              Column.create("C1", StringType))
          } else {
            Array(
              Column.create("c1", IntegerType),
              Column.create("c2", StringType))
          }
          assert(CatalogV2Util.clearIds(cols) === expectedCols)
        }
      }
    }
  }

  test("test default value special column name conflicting with real column name: CREATE") {
    val t = "testcat.ns.t"
    withTable("t") {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(s"""CREATE table $t (
           c1 STRING,
           current_date DATE DEFAULT CURRENT_DATE,
           current_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
           current_time time DEFAULT CURRENT_TIME,
           current_user STRING DEFAULT CURRENT_USER,
           session_user STRING DEFAULT SESSION_USER,
           user STRING DEFAULT USER,
           current_database STRING DEFAULT CURRENT_DATABASE(),
           current_catalog STRING DEFAULT CURRENT_CATALOG())""")
      }

      val columns = createExec.columns
      checkDefaultValues(
        columns,
        Array(
          null, // c1 has no default value
          new ColumnDefaultValue("CURRENT_DATE", null),
          new ColumnDefaultValue("CURRENT_TIMESTAMP", null),
          new ColumnDefaultValue("CURRENT_TIME", null),
          new ColumnDefaultValue("CURRENT_USER", null),
          new ColumnDefaultValue("SESSION_USER", null),
          new ColumnDefaultValue("USER", null),
          new ColumnDefaultValue("CURRENT_DATABASE()", null),
          new ColumnDefaultValue("CURRENT_CATALOG()", null)),
        compareValue = false)

      sql(s"INSERT INTO $t (c1) VALUES ('a')")
      val result = sql(s"SELECT * FROM $t").collect()
      assert(result.length == 1)
      assert(result(0).getString(0) == "a")
      Seq(1 to 8: _*).foreach(i => assert(result(0).get(i) != null))
    }
  }

  test("test default value special column name conflicting with real column name: REPLACE") {
    val t = "testcat.ns.t"
    withTable("t") {
      sql(s"""CREATE table $t (
         c1 STRING)""")
      val replaceExec = executeAndKeepPhysicalPlan[ReplaceTableExec] {
        sql(
          s"""REPLACE table $t (
           c1 STRING,
           current_date DATE DEFAULT CURRENT_DATE,
           current_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
           current_time time DEFAULT CURRENT_TIME,
           current_user STRING DEFAULT CURRENT_USER,
           session_user STRING DEFAULT SESSION_USER,
           user STRING DEFAULT USER,
           current_database STRING DEFAULT CURRENT_DATABASE(),
           current_catalog STRING DEFAULT CURRENT_CATALOG())""")
      }

      val columns = replaceExec.columns
      checkDefaultValues(
        columns,
        Array(
          null, // c1 has no default value
          new ColumnDefaultValue("CURRENT_DATE", null),
          new ColumnDefaultValue("CURRENT_TIMESTAMP", null),
          new ColumnDefaultValue("CURRENT_TIME", null),
          new ColumnDefaultValue("CURRENT_USER", null),
          new ColumnDefaultValue("SESSION_USER", null),
          new ColumnDefaultValue("USER", null),
          new ColumnDefaultValue("CURRENT_DATABASE()", null),
          new ColumnDefaultValue("CURRENT_CATALOG()", null)),
        compareValue = false)

      sql(s"INSERT INTO $t (c1) VALUES ('a')")
      val result = sql(s"SELECT * FROM $t").collect()
      assert(result.length == 1)
      assert(result(0).getString(0) == "a")
      Seq(1 to 8: _*).foreach(i => assert(result(0).get(i) != null))
    }
  }

  test("create table with conflicting literal function value in nested default value") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""
             |CREATE TABLE $tableName (
             |  c1 STRING,
             |  current_date DATE DEFAULT DATE_ADD(current_date, 7)
             |) USING foo
             |""".stripMargin)
      }

      // Check that the table was created with the expected default value
      val columns = createExec.columns
      checkDefaultValues(
        columns,
        Array(
          null, // c1 has no default value
          new ColumnDefaultValue("DATE_ADD(current_date, 7)", null)),
        compareValue = false)

      val df1 = Seq("test1", "test2").toDF("c1")
      df1.writeTo(tableName).append()

      val result = sql(s"SELECT * FROM $tableName")
      assert(result.count() == 2)
      assert(result.collect().map(_.getString(0)).toSet == Set("test1", "test2"))
      assert(result.collect().forall(_.get(1) != null))
    }
  }

  test("test default value should not refer to real column") {
    val t = "testcat.ns.t"
    withTable("t") {
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"""CREATE table $t (
           c1 timestamp,
           current_timestamp TIMESTAMP DEFAULT c1)""")
        },
        condition = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
        parameters = Map(
          "statement" -> "CREATE TABLE",
          "colName" -> "`current_timestamp`",
          "defaultValue" -> "c1"
        )
      )
    }
  }

  test("SPARK-60451: default values and generated columns on a special datetime value") {
    // Evaluating a cast does not give the value of a special value such as 'today' or 'epoch'. As
    // with `current_date()`, columns on one that reads the current date have no V2 expression, so
    // writes read their SQL text. 'epoch' has a fixed value.
    val t = "testcat.ns.t"
    Seq(true, false).foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
        withTable(t) {
          sql(s"""CREATE TABLE $t (
                 |  id INT,
                 |  d DATE DEFAULT CAST('today' AS DATE),
                 |  e DATE DEFAULT CAST('epoch' AS DATE),
                 |  g DATE GENERATED ALWAYS AS (CAST('today' AS DATE)),
                 |  f DATE DEFAULT CAST('epoch' AS DATE) + 1
                 |) USING foo""".stripMargin)
          val cols = catalog("testcat").loadTable(Identifier.of(Array("ns"), "t")).columns()
          assert(cols(1).defaultValue().getExpression == null, ansi)
          assert(cols(2).defaultValue().getExpression == LiteralValue(0, DateType), ansi)
          assert(cols(3).columnGenerationExpression().getExpression == null, ansi)
          assert(cols(4).defaultValue().getExpression == LiteralValue(1, DateType), ansi)
          sql(s"INSERT INTO $t (id) VALUES (1)")
          // The date can change between the INSERT and the SELECT.
          checkAnswer(
            sql(s"SELECT datediff(current_date(), d) IN (0, 1), e, " +
              s"datediff(current_date(), g) IN (0, 1), f FROM $t"),
            Row(true, java.sql.Date.valueOf("1970-01-01"), true,
              java.sql.Date.valueOf("1970-01-02")))
          // ALTER TABLE builds the V2 expression of a new default value the same way. The test
          // catalog drops it when it rebuilds an altered column, so check the changes it receives.
          val alterExec = executeAndKeepPhysicalPlan[AlterTableExec] {
            sql(s"ALTER TABLE $t ALTER COLUMN e SET DEFAULT CAST('tomorrow' AS DATE)")
          }
          checkDefaultValues(
            alterExec.changes.map(_.asInstanceOf[UpdateColumnDefaultValue]).toArray,
            Array(new DefaultValue("CAST('tomorrow' AS DATE)", null)))
          val addExec = executeAndKeepPhysicalPlan[AlterTableExec] {
            sql(s"ALTER TABLE $t ADD COLUMN h DATE DEFAULT CAST('today' AS DATE)")
          }
          assert(addExec.changes.map(_.asInstanceOf[AddColumn].defaultValue().getExpression) ==
            Seq(null), ansi)
        }
      }
    }
  }

  test("SPARK-60451: a pushed filter does not give a value to a cast of 'epoch' that fails") {
    // The string is constant only after the optimizer substitutes `s`, so `SpecialDatetimeValues`
    // keeps the cast, and Spark fails to evaluate it under ANSI mode. The filter is not pushed.
    val t = "testcat.ns.t"
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTable(t) {
        sql(s"CREATE TABLE $t (id INT, d DATE) USING foo")
        Seq(
          "d >= CASE WHEN id > 0 THEN CAST(s AS DATE) ELSE DATE'2000-01-01' END",
          "CASE WHEN id > 0 THEN upper(CAST(CAST(s AS DATE) AS STRING)) ELSE 'x' END = 'X'"
        ).foreach { cond =>
          val plan = sql(s"SELECT * FROM (SELECT id, d, 'epoch' AS s FROM $t) WHERE $cond")
            .queryExecution.optimizedPlan
          val conditions = plan.collect { case f: Filter => f.condition }
          assert(conditions.exists(_.exists(_.isInstanceOf[Cast])), cond)
          conditions.foreach { c =>
            assert(new V2ExpressionBuilder(c, true).buildPredicate().isEmpty, cond)
          }
        }
      }
    }
  }

  test("create/replace table with generated columns should have V2 Expression") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  a INT,
             |  b INT GENERATED ALWAYS AS (a + 1),
             |  c INT GENERATED ALWAYS AS (a * 2)
             |) USING foo""".stripMargin)
      }

      checkGenerationExpressions(
        createExec.columns,
        Array(
          null, // a has no generation expression
          new GenerationExpression(
            "a + 1",
            new GeneralScalarExpression(
              "+",
              Array(FieldReference("a"), LiteralValue(1, IntegerType)))),
          new GenerationExpression(
            "a * 2",
            new GeneralScalarExpression(
              "*",
              Array(FieldReference("a"), LiteralValue(2, IntegerType))))))

      val replaceExec = executeAndKeepPhysicalPlan[ReplaceTableExec] {
        sql(
          s"""REPLACE TABLE $tableName (
             |  x INT,
             |  y INT GENERATED ALWAYS AS (x - 10)
             |) USING foo""".stripMargin)
      }

      checkGenerationExpressions(
        replaceExec.columns,
        Array(
          null, // x has no generation expression
          new GenerationExpression(
            "x - 10",
            new GeneralScalarExpression(
              "-",
              Array(FieldReference("x"), LiteralValue(10, IntegerType))))))
    }
  }

  test("create table with generated columns using functions should have V2 Expression") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  a INT,
             |  b INT,
             |  c INT GENERATED ALWAYS AS (a + b)
             |) USING foo""".stripMargin)
      }

      checkGenerationExpressions(
        createExec.columns,
        Array(
          null, // a has no generation expression
          null, // b has no generation expression
          new GenerationExpression(
            "a + b",
            new GeneralScalarExpression(
              "+",
              Array(FieldReference("a"), FieldReference("b"))))))
    }
  }

  test("generated column with CONCAT referencing multiple columns should have FieldReference") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  first_name STRING,
             |  last_name STRING,
             |  full_name STRING GENERATED ALWAYS AS (CONCAT(first_name, ' ', last_name))
             |) USING foo""".stripMargin)
      }

      checkGenerationExpressions(
        createExec.columns,
        Array(
          null, // first_name has no generation expression
          null, // last_name has no generation expression
          new GenerationExpression(
            "CONCAT(first_name, ' ', last_name)",
            new GeneralScalarExpression(
              "CONCAT",
              Array(
                FieldReference("first_name"),
                LiteralValue(UTF8String.fromString(" "), StringType),
                FieldReference("last_name"))))))
    }
  }

  test("generated column with UPPER referencing another column should have FieldReference") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  name STRING,
             |  upper_name STRING GENERATED ALWAYS AS (UPPER(name))
             |) USING foo""".stripMargin)
      }

      checkGenerationExpressions(
        createExec.columns,
        Array(
          null, // name has no generation expression
          new GenerationExpression(
            "UPPER(name)",
            new GeneralScalarExpression(
              "UPPER",
              Array(FieldReference("name"))))))
    }
  }

  test("generated column with YEAR extraction should have FieldReference") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  event_date DATE,
             |  event_year INT GENERATED ALWAYS AS (YEAR(event_date))
             |) USING foo""".stripMargin)
      }

      // Verify structure directly since Extract class doesn't implement equals()
      assert(createExec.columns.length == 2)
      assert(createExec.columns(0).columnGenerationExpression() == null)

      val genExpr = createExec.columns(1).columnGenerationExpression()
      assert(genExpr != null)
      assert(genExpr.getSql == "YEAR(event_date)")

      val v2Expr = genExpr.getExpression
      assert(v2Expr.isInstanceOf[Extract], s"Expected Extract but got ${v2Expr.getClass}")

      val extractExpr = v2Expr.asInstanceOf[Extract]
      assert(extractExpr.field() == "YEAR")

      val sourceExpr = extractExpr.source()
      assert(sourceExpr.isInstanceOf[FieldReference],
        s"Expected FieldReference but got ${sourceExpr.getClass}")

      val fieldRef = sourceExpr.asInstanceOf[FieldReference]
      assert(fieldRef.fieldNames.toSeq == Seq("event_date"),
        s"Expected field 'event_date' but got ${fieldRef.fieldNames.mkString(".")}")
    }
  }

  test("generated column with nested expression referencing multiple columns") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      // Expression: (a + b) * c should produce nested GeneralScalarExpression with FieldReferences
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  a INT,
             |  b INT,
             |  c INT,
             |  result INT GENERATED ALWAYS AS ((a + b) * c)
             |) USING foo""".stripMargin)
      }

      checkGenerationExpressions(
        createExec.columns,
        Array(
          null, // a has no generation expression
          null, // b has no generation expression
          null, // c has no generation expression
          new GenerationExpression(
            "(a + b) * c",
            new GeneralScalarExpression(
              "*",
              Array(
                new GeneralScalarExpression(
                  "+",
                  Array(FieldReference("a"), FieldReference("b"))),
                FieldReference("c"))))))
    }
  }

  test("generated column with COALESCE referencing multiple columns") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  primary_value INT,
             |  fallback_value INT,
             |  effective_value INT GENERATED ALWAYS AS (COALESCE(primary_value, fallback_value, 0))
             |) USING foo""".stripMargin)
      }

      checkGenerationExpressions(
        createExec.columns,
        Array(
          null, // primary_value has no generation expression
          null, // fallback_value has no generation expression
          new GenerationExpression(
            "COALESCE(primary_value, fallback_value, 0)",
            new GeneralScalarExpression(
              "COALESCE",
              Array(
                FieldReference("primary_value"),
                FieldReference("fallback_value"),
                LiteralValue(0, IntegerType))))))
    }
  }

  test("generated column with CAST should have V2 Cast expression") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  a INT,
             |  b BIGINT GENERATED ALWAYS AS (CAST(a AS BIGINT))
             |) USING foo""".stripMargin)
      }

      checkGenerationExpressions(
        createExec.columns,
        Array(
          null, // a has no generation expression
          new GenerationExpression(
            "CAST(a AS BIGINT)",
            new V2Cast(FieldReference("a"), IntegerType, LongType))))
    }
  }

  test("generated column with comparison should have V2 Predicate expression") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  a INT,
             |  b BOOLEAN GENERATED ALWAYS AS (a > 5)
             |) USING foo""".stripMargin)
      }

      checkGenerationExpressions(
        createExec.columns,
        Array(
          null, // a has no generation expression
          new GenerationExpression(
            "a > 5",
            new V2Predicate(
              ">",
              Array(FieldReference("a"), LiteralValue(5, IntegerType))))))
    }
  }

  test("generated column with CASE WHEN should have V2 expression") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  a INT,
             |  b INT GENERATED ALWAYS AS (CASE WHEN a > 0 THEN 1 ELSE 0 END)
             |) USING foo""".stripMargin)
      }

      checkGenerationExpressions(
        createExec.columns,
        Array(
          null, // a has no generation expression
          new GenerationExpression(
            "CASE WHEN a > 0 THEN 1 ELSE 0 END",
            new GeneralScalarExpression(
              "CASE_WHEN",
              Array(
                new V2Predicate(">", Array(FieldReference("a"), LiteralValue(0, IntegerType))),
                LiteralValue(1, IntegerType),
                LiteralValue(0, IntegerType))))))
    }
  }

  test("generated column with a literal should have V2 Literal expression") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  a INT,
             |  b INT GENERATED ALWAYS AS (1)
             |) USING foo""".stripMargin)
      }

      checkGenerationExpressions(
        createExec.columns,
        Array(
          null, // a has no generation expression
          new GenerationExpression("1", LiteralValue(1, IntegerType))))
    }
  }

  test("generated column with a non-translatable expression preserves SQL but has null V2 expr") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      // `factorial` is a built-in, deterministic function, so the generated column is valid, but
      // V2ExpressionBuilder has no mapping for it. The V2 expression is therefore null while the
      // original SQL text is still preserved.
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  a INT,
             |  b BIGINT GENERATED ALWAYS AS (factorial(a))
             |) USING foo""".stripMargin)
      }

      assert(createExec.columns.length == 2)
      assert(createExec.columns(0).columnGenerationExpression() == null)

      val genExpr = createExec.columns(1).columnGenerationExpression()
      assert(genExpr != null)
      assert(genExpr.getSql == "factorial(a)")
      assert(genExpr.getExpression == null,
        s"Expected null V2 expression but got ${genExpr.getExpression}")
    }
  }

  test("generation expression with special column name should fail") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      // When the column name matches a special SQL keyword like CURRENT_DATE,
      // the generation expression CURRENT_DATE is resolved as a reference to itself
      checkError(
        exception = intercept[AnalysisException] {
          sql(
            s"""CREATE TABLE $tableName (
               |  current_date DATE GENERATED ALWAYS AS (CURRENT_DATE)
               |) USING foo""".stripMargin)
        },
        condition = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
        parameters = Map(
          "fieldName" -> "current_date",
          "expressionStr" -> "CURRENT_DATE",
          "reason" -> "generation expression cannot reference itself"))
    }
  }

  test("generation expression with current_timestamp and different column name should work") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      // When the column name is different, CURRENT_TIMESTAMP is resolved as the function.
      val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
        sql(
          s"""CREATE TABLE $tableName (
             |  c1 TIMESTAMP GENERATED ALWAYS AS (CURRENT_TIMESTAMP)
             |) USING foo""".stripMargin)
      }

      assert(createExec.columns.length == 1)
      val genExpr = createExec.columns(0).columnGenerationExpression()
      assert(genExpr != null)
      // The SQL form is preserved so the connector can re-evaluate it.
      assert(genExpr.getSql == "CURRENT_TIMESTAMP")
      // The V2 expression is built from the analyzed (pre-optimization) child, so CURRENT_TIMESTAMP
      // is not frozen into a definition-time literal. Since CURRENT_TIMESTAMP has no V2
      // representation yet, the V2 expression is null and the connector falls back to the SQL form.
      assert(genExpr.getExpression == null)
    }
  }

  // enforceReservedKeywords is only effective when ANSI is enabled, but with the conf off it is
  // disabled in both ANSI modes, so the column-priority behavior should hold regardless of ANSI.
  Seq("true", "false").foreach { ansiEnabled =>
    test("generation expression resolves a reserved keyword to the column when " +
      s"enforceReservedKeywords is disabled (ansi=$ansiEnabled)") {
      val tableName = "testcat.ns1.ns2.tbl"
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansiEnabled,
          SQLConf.ENFORCE_RESERVED_KEYWORDS.key -> "false") {
        withTable(tableName) {
          // With reserved keyword enforcement off (the default), the unquoted `current_date` in the
          // generation expression binds to the same-named column rather than the CURRENT_DATE
          // function, so it is passed to the connector as a field reference.
          val createExec = executeAndKeepPhysicalPlan[CreateTableExec] {
            sql(
              s"""CREATE TABLE $tableName (
                 |  `current_date` DATE,
                 |  c2 DATE GENERATED ALWAYS AS (current_date)
                 |) USING foo""".stripMargin)
          }
          val genExpr = createExec.columns.find(_.name == "c2").get.columnGenerationExpression()
          assert(genExpr != null)
          assert(genExpr.getSql == "current_date")
          // The column reference is representable in V2 as a field reference, proving the column
          // takes priority over the CURRENT_DATE function.
          genExpr.getExpression match {
            case ref: FieldReference => assert(ref.fieldNames().toSeq == Seq("current_date"))
            case other => fail(s"Expected a FieldReference to current_date but got: $other")
          }
        }
      }
    }
  }

  // Unlike the disabled case above, this behavior is not parameterized over ANSI: reserved keyword
  // enforcement (enforceReservedKeywords = ansiEnabled && ENFORCE_RESERVED_KEYWORDS) can only be on
  // when ANSI is enabled. With ANSI disabled the conf is a no-op.
  test("generation expression with a reserved keyword is rejected when " +
    "enforceReservedKeywords is enabled") {
    val tableName = "testcat.ns1.ns2.tbl"
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.ENFORCE_RESERVED_KEYWORDS.key -> "true") {
      withTable(tableName) {
        // With reserved keyword enforcement on, the unquoted `current_date` in the generation
        // expression binds to the built-in CURRENT_DATE function. A write reads the stored text
        // without the enforcement and would bind it to the same-named column instead.
        checkError(
          exception = intercept[AnalysisException] {
            sql(
              s"""CREATE TABLE $tableName (
                 |  `current_date` DATE,
                 |  c2 DATE GENERATED ALWAYS AS (current_date)
                 |) USING foo""".stripMargin)
          },
          condition = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
          parameters = Map(
            "fieldName" -> "c2",
            "expressionStr" -> "current_date",
            "reason" -> ("a write reads it with the default values of the parser configs, " +
              "such as spark.sql.parser.escapedStringLiterals and " +
              "spark.sql.ansi.enforceReservedKeywords, and this session reads it differently")))

        // CURDATE is not a reserved keyword, so it reads as the function in both cases.
        sql(s"CREATE TABLE $tableName (c2 DATE GENERATED ALWAYS AS (curdate())) USING foo")
      }
    }
  }

  private def executeAndKeepPhysicalPlan[T <: SparkPlan](func: => Unit): T = {
    val qe = withQueryExecutionsCaptured(spark) {
      func
    }.head
    stripAQEPlan(qe.executedPlan).asInstanceOf[T]
  }

  private def scanRelationOf(df: DataFrame): DataSourceV2ScanRelation = {
    df.queryExecution.optimizedPlan.collectFirst {
      case scan: DataSourceV2ScanRelation => scan
    }.get
  }

  test("RLIKE simplification controls V2 filter translation and handoff") {
    val tableName = "testcat.ns1.ns2.tbl"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (id INT, value STRING) USING foo")
      sql(s"INSERT INTO $tableName VALUES (1, 'foo'), (2, 'xxbarxx'), (3, 'baz'), (4, NULL)")

      def query: DataFrame = spark.table(tableName).where("value RLIKE 'foo|bar'").select("id")
      def pushedFilters(df: DataFrame): Seq[V2Filter] = scanRelationOf(df).scan match {
        case scan: InMemoryBaseTable#InMemoryBatchScan => scan.pushedFilters.toSeq
        case other => fail(s"unexpected scan type ${other.getClass.getName}")
      }
      def residualConditions(df: DataFrame): Seq[Expression] =
        df.queryExecution.optimizedPlan.collect {
          case Filter(condition, _) => condition
        }

      // This unpartitioned source records every offered filter but cannot evaluate these
      // predicates, so both modes retain a Spark Filter above the scan.
      val disabled = query
      assert(pushedFilters(disabled).toSet == Set(IsNotNull("value")))
      assert(residualConditions(disabled).exists(_.exists(_.isInstanceOf[RLike])))
      checkAnswer(disabled, Seq(Row(1), Row(2)))

      withSQLConf(SQLConf.RLIKE_SIMPLIFICATION_ENABLED.key -> "true") {
        val enabled = query
        assert(pushedFilters(enabled).toSet == Set(
          IsNotNull("value"),
          Or(StringContains("value", "foo"), StringContains("value", "bar"))))
        assert(residualConditions(enabled).exists(_.exists {
          case CatalystOr(_: Contains, _: Contains) => true
          case _ => false
        }))
        checkAnswer(enabled, Seq(Row(1), Row(2)))
      }
    }
  }

  private def checkDefaultValues(
      columns: Array[Column],
      expectedDefaultValues: Array[ColumnDefaultValue],
      compareValue: Boolean = true): Unit = {
    assert(columns.length == expectedDefaultValues.length)

    columns.zip(expectedDefaultValues).foreach {
      case (column, expectedDefault) =>
        assert(compareColumnDefaultValue(column.defaultValue(), expectedDefault, compareValue),
          s"Default value mismatch for column '${column.toString}': " +
            s"expected $expectedDefault but found ${column.defaultValue}")
    }
  }

  private def checkDefaultValues(
      columns: Array[AddColumn],
      expectedDefaultValues: Array[ColumnDefaultValue]): Unit = {
    assert(columns.length == expectedDefaultValues.length)

    columns.zip(expectedDefaultValues).foreach {
      case (column, expectedDefault) =>
        assert(
          column.defaultValue == expectedDefault,
          s"Default value mismatch for column '${column.toString}': " +
          s"expected $expectedDefault but found ${column.defaultValue}")
    }
  }

  private def checkDefaultValues(
      columns: Array[UpdateColumnDefaultValue],
      expectedDefaultValues: Array[DefaultValue]): Unit = {
    assert(columns.length == expectedDefaultValues.length)

    columns.zip(expectedDefaultValues).foreach {
      case (column, expectedDefault) =>
        assert(
          column.newCurrentDefault() == expectedDefault,
          s"Default value mismatch for column '${column.toString}': " +
            s"expected $expectedDefault but found ${column.newCurrentDefault}")
    }
  }

  private def checkDropDefaultValue(
      column: UpdateColumnDefaultValue): Unit = {
    assert(
      column.newCurrentDefault() == null,
      s"Default value mismatch for column '${column.toString}': " +
        s"expected empty but found ${column.newCurrentDefault()}")
  }

  private def compareColumnDefaultValue(
      left: ColumnDefaultValue,
      right: ColumnDefaultValue,
      compareValue: Boolean) = {
    (left, right) match {
      case (null, null) => true
      case (null, _) | (_, null) => false
      case _ => left.getSql == right.getSql &&
        left.getExpression == right.getExpression &&
        (!compareValue || left.getValue == right.getValue)
    }
  }

  test("SPARK-54157: detect table ID change after DataFrame analysis") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, data STRING) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

      // create DataFrame and trigger analysis
      val df = spark.table(t)

      // capture original table
      val originalTable = catalog("testcat").loadTable(ident)
      val originalId = originalTable.id()

      // drop and recreate table with same name and schema
      sql(s"DROP TABLE $t")
      sql(s"CREATE TABLE $t (id INT, data STRING) USING foo")
      sql(s"INSERT INTO $t VALUES (3, 'c')")

      // load new table
      val newTable = catalog("testcat").loadTable(ident)
      val newId = newTable.id()

      // verify IDs are different
      assert(originalId != newId)

      // execution should fail with table ID mismatch
      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.TABLE_ID_MISMATCH",
        sqlState = Some("51024"),
        parameters = Map(
          "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
          "capturedTableId" -> originalId,
          "currentTableId" -> newId))
    }
  }

  test("SPARK-54157: detect column removal after DataFrame analysis") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, data STRING, extra STRING) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a', 'x')")

      // create DataFrame and trigger analysis
      val df = spark.table(t).select($"id", $"data", $"extra")

      // remove column in table
      sql(s"ALTER TABLE $t DROP COLUMN extra")

      // execution should fail with column mismatch
      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        parameters = Map(
          "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
          "errors" -> "- `extra` STRING has been removed"))
    }
  }

  test("SPARK-54157: allow column addition after DataFrame analysis") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, data STRING) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a')")

      // create DataFrame and trigger analysis
      val df = spark.table(t)

      // add columns to table
      sql(s"ALTER TABLE $t ADD COLUMN new_col1 INT")
      sql(s"ALTER TABLE $t ADD COLUMN new_col2 INT")

      // execution should succeed as column additions are allowed
      checkAnswer(df, Seq(Row(1, "a")))
    }
  }

  test("a captured nested field a fresh query cannot resolve fails the refreshed query too") {
    // Spark resolves a top-level column by folding names with `toLowerCase(ROOT)` to collect
    // candidates and only then filtering them with the resolver, but resolves a struct field with
    // the resolver alone. Adding U+017F LONG S beside `s` therefore leaves a top-level `s`
    // resolvable while making a nested `st.s` ambiguous. A refreshed plan has to report that
    // ambiguity rather than keep reading one of the two, so that a stale plan and a fresh query
    // agree on whether the name is readable.
    //
    // Spark's own DDL refuses the addition at either level (it looks for an existing field with the
    // resolver and reports FIELD_ALREADY_EXISTS), so it is applied through the catalog the way
    // another engine would. That is also why this only reaches tables mutated outside Spark.
    val longS = new String(Character.toChars(0x17f))
    val t = "testcat.ns1.ns2.tbl"

    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, st STRUCT<s: INT>) USING foo")

      // Analyze but do not execute: a Dataset memoizes its optimized plan, so collecting here would
      // refresh once and never see the change below.
      val stale = spark.table(t).selectExpr("st.s AS v")
      assert(stale.queryExecution.analyzed.resolved)

      catalog("testcat")
        .alterTable(testIdent, TableChange.addColumn(Array("st", longS), IntegerType, true))

      val fresh = intercept[AnalysisException](sql(s"SELECT st.s FROM $t").collect())
      assert(fresh.getCondition == "AMBIGUOUS_REFERENCE_TO_FIELDS")

      val refreshed = intercept[AnalysisException](stale.collect())
      assert(
        refreshed.getCondition == "AMBIGUOUS_REFERENCE_TO_FIELDS",
        "the refreshed plan must report the ambiguity a fresh query reports")
    }

    // The same addition at the top level stays readable, for both a fresh and a refreshed plan.
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, s INT) USING foo")
      val stale = spark.table(t).filter("id > 0")
      assert(stale.queryExecution.analyzed.resolved)

      val cat = catalog("testcat")
      cat.alterTable(testIdent, TableChange.addColumn(Array(longS), IntegerType, true))
      externalAppend(cat, testIdent, InternalRow(1, 10, 99))

      checkAnswer(sql(s"SELECT s FROM $t"), Seq(Row(10)))
      checkAnswer(stale, Seq(Row(1, 10)))
    }
  }

  test("rebind a captured column renamed beside an addition the resolver cannot tell apart") {
    // U+017F LONG S folds to itself under `toLowerCase`, so it is a distinct column name to the
    // fold that name resolution and refresh validation key on, while `equalsIgnoreCase` equates it
    // with `s`. Renaming `s` to `S` and adding U+017F is therefore a compatible change, and the
    // captured `s` must keep reading the renamed column rather than becoming ambiguous.
    val longS = new String(Character.toChars(0x17f))
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, s INT) USING foo")

      // Analyze the plan but do not execute it: a Dataset memoizes its optimized plan, so a collect
      // before the change would refresh once and never see the change below.
      val df = spark.table(t).filter("id > 0")
      assert(df.queryExecution.analyzed.resolved)

      // Spark's own DDL refuses both changes because it checks for an existing field with the
      // resolver, so apply them through the catalog the way another engine would. Data is written
      // afterwards because this fixture migrates rows by exact field name and so drops the values
      // of a renamed column.
      val cat = catalog("testcat")
      cat.alterTable(testIdent, TableChange.renameColumn(Array("s"), "S"))
      cat.alterTable(testIdent, TableChange.addColumn(Array(longS), IntegerType, true))
      externalAppend(cat, testIdent, InternalRow(2, 20, 99))

      // Reading 99 instead of 20 would mean the captured name bound to the addition.
      checkAnswer(df, Seq(Row(2, 20)))
      assert(df.queryExecution.optimizedPlan.output.map(_.name) == Seq("id", "s"))
    }
  }

  test("refresh keeps an exact-name binding under a Turkish locale fold collision") {
    val capitalIDot = new String(Character.toChars(0x130))
    val iCombiningDot = "i" + new String(Character.toChars(0x307))
    val t = "testcat.ns1.ns2.tbl"

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      withLocale("tr") {
        withTable(t) {
          sql(s"CREATE TABLE $t (id INT, `$iCombiningDot` INT) USING foo")

          // Analyze but do not execute so that collection has to refresh this captured plan.
          val stale = spark.table(t).selectExpr("id", s"`$iCombiningDot`")
          assert(stale.queryExecution.analyzed.resolved)

          // Under a Turkish default locale, duplicate validation admits U+0130 beside
          // i+U+0307, although Spark's root-locale fold puts both names in one lookup bucket.
          // Put the addition first so that choosing the bucket's first field would be observable.
          val cat = catalog("testcat")
          cat.alterTable(
            testIdent,
            TableChange.addColumn(
              Array(capitalIDot),
              IntegerType,
              true,
              null,
              TableChange.ColumnPosition.first(),
              null))
          assert(
            cat.loadTable(testIdent).columns().map(_.name).toSeq ==
              Seq(capitalIDot, "id", iCombiningDot))
          externalAppend(cat, testIdent, InternalRow(99, 1, 20))

          // A fresh query establishes that the exact name reads 20. The captured plan must make
          // the same choice rather than read 99 from the preceding addition.
          checkAnswer(sql(s"SELECT id, `$iCombiningDot` FROM $t"), Seq(Row(1, 20)))
          checkAnswer(stale, Seq(Row(1, 20)))
        }
      }
    }
  }

  test("refresh reconciles a wider partially-pruned scan with stored temp view output") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      withView("v") {
        sql(
          s"""CREATE TABLE $t (id INT, salary INT) USING foo
             |TBLPROPERTIES (
             |  '${InMemoryBaseTable.SIMULATE_PARTIAL_COLUMN_PRUNING}' = 'true')
             |""".stripMargin)
        sql(s"INSERT INTO $t VALUES (1, 100)")

        spark.table(t).filter("salary < 999").createOrReplaceTempView("v")
        checkAnswer(spark.table("v"), Seq(Row(1, 100)))

        val cat = catalog("testcat")
        val addCol = TableChange.addColumn(Array("new_column"), IntegerType, true)
        cat.alterTable(testIdent, addCol)
        externalAppend(cat, testIdent, InternalRow(2, 200, -1))

        val refreshedView = spark.table("v")
        val scan = refreshedView.queryExecution.optimizedPlan.collectFirst {
          case scan: DataSourceV2ScanRelation => scan
        }.get
        assert(scan.output.map(_.name) == Seq("id", "salary", "new_column"))
        assert(refreshedView.queryExecution.optimizedPlan.output.map(_.name) == Seq("id", "salary"))
        checkAnswer(refreshedView, Seq(Row(1, 100), Row(2, 200)))
      }
    }
  }

  test("refresh recreates a captured nested schema from a partially-pruned scan") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(
        s"""CREATE TABLE $t (id INT, person STRUCT<name: STRING>) USING foo
           |TBLPROPERTIES (
           |  '${InMemoryBaseTable.SIMULATE_PARTIAL_COLUMN_PRUNING}' = 'true')
           |""".stripMargin)
      sql(s"INSERT INTO $t VALUES (1, named_struct('name', 'Alice'))")

      val df = spark.table(t)
      assert(df.queryExecution.analyzed.resolved)

      sql(s"ALTER TABLE $t ADD COLUMN person.age INT FIRST")
      sql(s"INSERT INTO $t VALUES (2, named_struct('age', 25, 'name', 'Bob'))")
      sql(s"INSERT INTO $t VALUES (3, NULL)")

      checkAnswer(df, Seq(
        Row(1, Row("Alice")),
        Row(2, Row("Bob")),
        Row(3, null)))
    }
  }

  test("refresh checks only the captured CHAR/VARCHAR fields of an array element") {
    val t = "testcat.ns1.ns2.tbl"
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true") {
      withTable(t) {
        sql(s"CREATE TABLE $t (id INT, n ARRAY<STRUCT<c: CHAR(3)>>) USING foo")
        val captured = spark.table(t)
        assert(captured.queryExecution.analyzed.resolved)

        sql(s"ALTER TABLE $t ADD COLUMN n.element.bad VARCHAR(1)")
        // Bypass write-side normalization so the fresh read has to reject this row.
        val element = InternalRow(UTF8String.fromString("x"), UTF8String.fromString("long"))
        val row = InternalRow(1, new GenericArrayData(Seq(element)))
        externalAppend(catalog("testcat"), testIdent, row)

        checkAnswer(captured, Row(1, Seq(Row("x  "))))
        checkError(
          exception = intercept[SparkRuntimeException] { spark.table(t).collect() },
          condition = "EXCEED_LIMIT_LENGTH",
          parameters = Map("limit" -> "1"))
      }
    }
  }

  test("refresh recreates a captured nested schema without nested pruning or filter pushdown") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, person STRUCT<name: STRING, city: STRING>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, named_struct('name', 'Alice', 'city', 'SF'))")

      def nestedQuery(): DataFrame =
        spark.table(t).where("person.name = 'Alice'").select("person.name")

      def personFieldsRead(df: DataFrame): Seq[String] = {
        val readSchema = scanRelationOf(df).scan.readSchema()
        readSchema("person").dataType.asInstanceOf[StructType].fieldNames.toSeq
      }

      // Every filter this source reports is one Spark managed to translate and hand to
      // `pushFilters`. The scan relation's own `pushedFilters` cannot be used here: it keeps only
      // fully-pushed filters, and this source evaluates none on an unpartitioned table.
      def filtersReachingSource(df: DataFrame): Seq[String] = {
        scanRelationOf(df).scan match {
          case scan: InMemoryBaseTable#InMemoryBatchScan =>
            scan.pushedFilters.map(_.toString).toSeq
          case other =>
            fail(s"unexpected scan type ${other.getClass.getName}")
        }
      }

      // capture the plan, then add a field inside the struct
      val captured = nestedQuery()
      assert(captured.queryExecution.analyzed.resolved)
      sql(s"ALTER TABLE $t ADD COLUMN person.age INT FIRST")
      sql(s"INSERT INTO $t VALUES (2, named_struct('age', 25, 'name', 'Bob', 'city', 'NY'))")

      val fresh = nestedQuery()
      checkAnswer(captured, Seq(Row("Alice")))
      checkAnswer(fresh, Seq(Row("Alice")))

      // a plan analyzed after the change prunes to the one field it reads and translates the
      // predicate down to the source
      assert(personFieldsRead(fresh) == Seq("name"))
      assert(filtersReachingSource(fresh).nonEmpty)

      // Rebinding rebuilds the struct as `If(IsNull(person), null, CreateNamedStruct(...))`, which
      // the extraction, schema-pruning and pushdown rules cannot see through, so the captured plan
      // reads the whole current struct and its predicate never reaches the source. Results stay
      // correct, only wider than necessary. Tighten both assertions to match `fresh` once the
      // projection uses an optimizer-friendly null-preserving form.
      assert(personFieldsRead(captured) == Seq("age", "name", "city"))
      assert(filtersReachingSource(captured).isEmpty)
    }
  }

  test("refresh recreates a captured schema nested through a map and an array") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      // A struct is needed between the map and the array: CatalogV2Util.replace only walks into a
      // collection whose element/value type is a struct, so ALTER TABLE cannot reach the inner
      // field of MAP<STRING, ARRAY<STRUCT<...>>>. AnalyzedSchemaProjectionSuite covers that shape
      // directly at the expression level.
      sql(
        s"""CREATE TABLE $t (
           |  id INT,
           |  data STRUCT<m: MAP<STRING, STRUCT<arr: ARRAY<STRUCT<v: STRING>>>>>)
           |USING foo
           |TBLPROPERTIES (
           |  '${InMemoryBaseTable.SIMULATE_PARTIAL_COLUMN_PRUNING}' = 'true')
           |""".stripMargin)
      sql(
        s"""INSERT INTO $t VALUES (
           |  1,
           |  named_struct('m', map('k', named_struct('arr', array(named_struct('v', 'a'))))))
           |""".stripMargin)

      val df = spark.table(t)
      assert(df.queryExecution.analyzed.resolved)

      // Add a field at two depths, each FIRST, so the captured field that follows it moves to a
      // different ordinal at each level.
      sql(s"ALTER TABLE $t ADD COLUMN data.m.value.arr.element.extra INT FIRST")
      sql(s"ALTER TABLE $t ADD COLUMN data.added INT FIRST")
      sql(
        s"""INSERT INTO $t VALUES (
           |  2,
           |  named_struct(
           |    'added', 9,
           |    'm', map('k', named_struct('arr', array(named_struct('extra', 7, 'v', 'b'))))))
           |""".stripMargin)

      checkAnswer(df, Seq(
        Row(1, Row(Map("k" -> Row(Seq(Row("a")))))),
        Row(2, Row(Map("k" -> Row(Seq(Row("b"))))))))
    }
  }

  // Narrowing a map key back to the captured type is the one case where rebinding cannot reproduce
  // the captured output: dropping a key field can collapse keys that are distinct under the current
  // type into one captured key, and the captured type then cannot say how many entries the map has.
  // The projection rebuilds the map through Spark's map builder, so the map-key uniqueness
  // invariant decides the outcome instead.
  test("refresh fails when narrowing a map key collapses distinct keys") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(
        s"""CREATE TABLE $t (m MAP<STRUCT<name: STRING>, INT>) USING foo
           |TBLPROPERTIES (
           |  '${InMemoryBaseTable.SIMULATE_PARTIAL_COLUMN_PRUNING}' = 'true')
           |""".stripMargin)

      val df = spark.table(t).selectExpr("size(m) AS n", "map_keys(m) AS keys")
      assert(df.queryExecution.analyzed.resolved)

      sql(s"ALTER TABLE $t ADD COLUMN m.key.id INT")
      sql(
        s"""INSERT INTO $t SELECT map(
           |  named_struct('name', 'a', 'id', 1), 10,
           |  named_struct('name', 'a', 'id', 2), 20)
           |""".stripMargin)

      withSQLConf(
          SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.EXCEPTION.toString) {
        checkError(
          exception = intercept[SparkRuntimeException] {
            df.collect()
          },
          condition = "DUPLICATED_MAP_KEY",
          parameters = Map(
            "key" -> "[a]",
            "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\""))
      }

      withSQLConf(
          SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
        checkAnswer(df, Seq(Row(1, Seq(Row("a")))))
      }
    }
  }

  test("refresh does not evaluate an unselected sibling with a narrowed map key") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(
        s"""CREATE TABLE $t (
           |  payload STRUCT<x: INT, m: MAP<STRUCT<name: STRING>, INT>>)
           |USING foo
           |""".stripMargin)

      val selectedMap = spark.table(t).select("payload.m")
      val selectedSibling = spark.table(t).select("payload.x")
      assert(selectedMap.queryExecution.analyzed.resolved)
      assert(selectedSibling.queryExecution.analyzed.resolved)

      sql(s"ALTER TABLE $t ADD COLUMN payload.m.key.id INT")
      sql(
        s"""INSERT INTO $t SELECT named_struct(
           |  'x', 1,
           |  'm', map(
           |    named_struct('name', 'a', 'id', 1), 10,
           |    named_struct('name', 'a', 'id', 2), 20))
           |""".stripMargin)

      withSQLConf(
          SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.EXCEPTION.toString) {
        // Reading the map proves that this row's keys collapse under the captured key type.
        val error = intercept[SparkRuntimeException] {
          selectedMap.collect()
        }
        assert(error.getCondition == "DUPLICATED_MAP_KEY")

        // Reading only the sibling must not evaluate the unused map reconstruction.
        checkAnswer(selectedSibling, Seq(Row(1)))
      }
    }
  }

  test("refresh preserves a captured metadata column across a wider partially-pruned scan") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      withView("v") {
        sql(
          s"""CREATE TABLE $t (id INT, salary INT) USING foo
             |TBLPROPERTIES (
             |  '${InMemoryBaseTable.SIMULATE_PARTIAL_COLUMN_PRUNING}' = 'true')
             |""".stripMargin)
        sql(s"INSERT INTO $t VALUES (1, 100)")

        spark.table(t).select("id", "salary", "index").createOrReplaceTempView("v")
        checkAnswer(spark.table("v"), Seq(Row(1, 100, 0)))

        val cat = catalog("testcat")
        cat.alterTable(testIdent, TableChange.addColumn(Array("new_column"), IntegerType, true))
        externalAppend(cat, testIdent, InternalRow(2, 200, -1))

        val refreshedView = spark.table("v")
        assert(refreshedView.schema.map(_.name) == Seq("id", "salary", "index"))
        checkAnswer(refreshedView, Seq(Row(1, 100, 0), Row(2, 200, 0)))
      }
    }
  }

  // This test does not enable partial column pruning, so the scan reports only the captured
  // columns and `toOutputAttrs` finds every name: the new data column never reaches the read
  // schema, and so cannot collapse onto the captured metadata attribute. What is pinned here is
  // that rebinding keeps the captured `index` bound to the metadata column, which this connector
  // exposes under a renamed name, rather than to the new data column. Unlike the other tests in
  // this group it therefore also passes without the rebinding call.
  test("refresh keeps a captured metadata column when a new data column takes its name") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      withView("v") {
        sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
        sql(s"INSERT INTO $t VALUES (1, 100)")

        spark.table(t).select("id", "salary", "index").createOrReplaceTempView("v")
        checkAnswer(spark.table("v"), Seq(Row(1, 100, 0)))

        // The new data column conflicts with the `index` metadata column, so the current relation
        // exposes the metadata column under a conflict-renamed name.
        val cat = catalog("testcat")
        cat.alterTable(testIdent, TableChange.addColumn(Array("index"), IntegerType, true))
        externalAppend(cat, testIdent, InternalRow(2, 200, -1))

        val refreshedView = spark.table("v")
        assert(refreshedView.schema.map(_.name) == Seq("id", "salary", "index"))
        // `index` still resolves to the metadata column (0), not to the new data column (-1).
        checkAnswer(refreshedView, Seq(Row(1, 100, 0), Row(2, 200, 0)))
      }
    }
  }

  test("refresh restores the captured column order when a column is added first") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      withView("v") {
        sql(
          s"""CREATE TABLE $t (id INT, salary INT) USING foo
             |TBLPROPERTIES (
             |  '${InMemoryBaseTable.SIMULATE_PARTIAL_COLUMN_PRUNING}' = 'true')
             |""".stripMargin)
        sql(s"INSERT INTO $t VALUES (1, 100)")

        spark.table(t).filter("salary < 999").createOrReplaceTempView("v")
        checkAnswer(spark.table("v"), Seq(Row(1, 100)))

        sql(s"ALTER TABLE $t ADD COLUMN new_column INT FIRST")
        sql(s"INSERT INTO $t VALUES (-1, 2, 200)")

        val refreshedView = spark.table("v")
        val scan = refreshedView.queryExecution.optimizedPlan.collectFirst {
          case scan: DataSourceV2ScanRelation => scan
        }.get
        assert(scan.output.map(_.name) == Seq("new_column", "id", "salary"))
        // The projection restores the captured order, not the current table order.
        assert(refreshedView.queryExecution.optimizedPlan.output.map(_.name) == Seq("id", "salary"))
        checkAnswer(refreshedView, Seq(Row(1, 100), Row(2, 200)))
      }
    }
  }

  // A case-only rename is rejected by ALTER TABLE, so it can only reach the refresh path when an
  // external writer performs it directly through the catalog. This test also does not enable
  // partial column pruning, but it still fails without the rebinding call: the scan reports renamed
  // `SALARY` while the captured output has `salary`, and `toOutputAttrs` looks read-schema names up
  // in `relation.output`.
  test("refresh restores the captured column name after an external case-only rename") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      withView("v") {
        sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
        sql(s"INSERT INTO $t VALUES (1, 100)")

        spark.table(t).filter("salary < 999").createOrReplaceTempView("v")
        checkAnswer(spark.table("v"), Seq(Row(1, 100)))

        val cat = catalog("testcat")
        cat.alterTable(testIdent, TableChange.renameColumn(Array("salary"), "SALARY"))
        assert(cat.loadTable(testIdent).columns().map(_.name).toSeq == Seq("id", "SALARY"))

        // The scan reads the current name while the view keeps the captured one. Rows written
        // before the rename are not asserted here: the in-memory connector resolves buffered rows
        // by exact column name, so it cannot read them back under the new name.
        val refreshedView = spark.table("v")
        val scan = refreshedView.queryExecution.optimizedPlan.collectFirst {
          case scan: DataSourceV2ScanRelation => scan
        }.get
        assert(scan.output.map(_.name) == Seq("id", "SALARY"))
        assert(refreshedView.queryExecution.optimizedPlan.output.map(_.name) == Seq("id", "salary"))
        assert(refreshedView.schema.map(_.name) == Seq("id", "salary"))
      }
    }
  }

  test("refresh keeps a captured column bound to its exact name past a folding sibling") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      withView("v") {
        sql(s"CREATE TABLE $t (s INT) USING foo")
        sql(s"INSERT INTO $t VALUES (1)")

        spark.table(t).createOrReplaceTempView("v")
        checkAnswer(spark.table("v"), Seq(Row(1)))

        // U+017F is a distinct name to the duplicate-name check, which folds names with
        // `toLowerCase`, and equal to `s` for the case-insensitive resolver. The column is added
        // through the catalog, like the other external changes in this group.
        val longS = new String(Character.toChars(0x17f))
        val cat = catalog("testcat")
        cat.alterTable(
          testIdent,
          TableChange.addColumn(
            Array(longS), IntegerType, true, null, TableChange.ColumnPosition.first(), null))
        assert(cat.loadTable(testIdent).columns().map(_.name).toSeq == Seq(longS, "s"))
        externalAppend(cat, testIdent, InternalRow(7, 2))

        // The captured `s` reads the current `s`, not the column that precedes it and matches only
        // after folding.
        checkAnswer(spark.table("v"), Seq(Row(1), Row(2)))
      }
    }
  }

  test("refresh rebinds every relation of a self-joined partially-pruned table") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      withView("v") {
        sql(
          s"""CREATE TABLE $t (id INT, salary INT) USING foo
             |TBLPROPERTIES (
             |  '${InMemoryBaseTable.SIMULATE_PARTIAL_COLUMN_PRUNING}' = 'true')
             |""".stripMargin)
        sql(s"INSERT INTO $t VALUES (1, 100)")

        sql(s"SELECT l.id, r.salary FROM $t l JOIN $t r ON l.id = r.id")
          .createOrReplaceTempView("v")
        checkAnswer(spark.table("v"), Seq(Row(1, 100)))

        val cat = catalog("testcat")
        cat.alterTable(testIdent, TableChange.addColumn(Array("new_column"), IntegerType, true))
        externalAppend(cat, testIdent, InternalRow(2, 200, -1))

        val refreshedView = spark.table("v")
        val scans = refreshedView.queryExecution.optimizedPlan.collect {
          case scan: DataSourceV2ScanRelation => scan
        }
        assert(scans.size == 2)
        // Both sides see the current schema; column pruning then keeps only what each side needs.
        assert(scans.forall(_.relation.output.map(_.name) == Seq("id", "salary", "new_column")))
        assert(refreshedView.schema.map(_.name) == Seq("id", "salary"))
        checkAnswer(refreshedView, Seq(Row(1, 100), Row(2, 200)))
      }
    }
  }

  test("SPARK-54157: detect multiple change types after DataFrame analysis") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (col1 INT, col2 STRING, col3 BOOLEAN NOT NULL, col4 STRING) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a', true, 'x')")

      // create DataFrame and trigger analysis
      val df = spark.table(t).select($"col1", $"col2", $"col3", $"col4")

      // make multiple changes in table
      sql(s"ALTER TABLE $t DROP COLUMN col4")
      sql(s"ALTER TABLE $t ALTER COLUMN col3 DROP NOT NULL")

      // execution should fail with column mismatch
      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        parameters = Map(
          "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
          "errors" ->
            """- `col3` is nullable now
              |- `col4` STRING has been removed""".stripMargin))
    }
  }

  test("SPARK-59014: detect a data column hiding a captured metadata column after analysis") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      // this table suppresses metadata/data name conflicts instead of renaming them, which is the
      // default in SupportsMetadataColumns and the case where the metadata column becomes lost
      sql(s"CREATE TABLE $t (id INT, data STRING) USING foo " +
        "TBLPROPERTIES ('rename-conflicting-metadata-columns' = 'false')")
      sql(s"INSERT INTO $t VALUES (1, 'a')")

      // create DataFrame projecting the metadata column and trigger analysis
      val table = spark.table(t)
      val df = table.select($"id", table.metadataColumn("index"))

      // a data column takes the metadata column's name after the plan was analyzed
      sql(s"ALTER TABLE $t ADD COLUMN `index` INT")

      // execution should fail instead of silently reading the data column's values
      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.METADATA_COLUMNS_MISMATCH",
        parameters = Map(
          "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
          "errors" -> "- `index` metadata column is hidden by a data column with the same name"))
    }
  }

  test("SPARK-54157: cached temp view allows top-level column additions") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, data STRING) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a')")

      // create a temp view on top of the DSv2 table and cache the view
      spark.table(t).createOrReplaceTempView("v")
      sql("CACHE TABLE v")
      assertCached(sql("SELECT * FROM v"))

      // change table schema after the view has been analyzed and cached
      sql(s"ALTER TABLE $t ADD COLUMN extra INT")

      // execution should succeed as top-level column additions are allowed
      // the temp view captures the original columns just like SQL views
      checkAnswer(spark.table("v"), Seq(Row(1, "a")))
    }
  }

  test("SPARK-54157: detect incompatible nested struct field changes after DataFrame analysis") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, person STRUCT<name: STRING, age: INT>) USING foo")
      sql(s"INSERT INTO $t SELECT 1, named_struct('name', 'Alice', 'age', 30)")

      // create DataFrame and trigger analysis
      val df = spark.table(t)

      // remove nested field from struct column
      sql(s"ALTER TABLE $t DROP COLUMN person.age")

      // The standard InMemoryTableCatalog preserves column IDs across type
      // changes. Dropping a nested field
      // changes the parent struct type but keeps the same column ID, so
      // schema validation catches the type mismatch.
      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("SPARK-54157: allow nested struct field addition after DataFrame analysis") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, person STRUCT<name: STRING>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, named_struct('name', 'Alice'))")

      // create DataFrame and trigger analysis
      val df = spark.table(t)

      // add nested field to struct column
      sql(s"ALTER TABLE $t ADD COLUMN person.age INT")
      sql(s"INSERT INTO $t VALUES (2, named_struct('name', 'Bob', 'age', 25))")

      // stale DataFrame reads use ALLOW_NEW_FIELDS mode, so adding nested
      // fields is permitted. The stale DataFrame reads the original columns.
      checkAnswer(df, Seq(Row(1, Row("Alice")), Row(2, Row("Bob"))))
    }
  }

  test("SPARK-54157: allow compatible schema changes in join with same table") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, name STRING, value INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a', 10), (2, 'b', 20)")

      // create first DataFrame
      val df1 = spark.table(t)
      checkAnswer(df1, Seq(Row(1, "a", 10), Row(2, "b", 20)))

      // insert more data
      sql(s"INSERT INTO $t VALUES (3, 'c', 30)")

      // create second DataFrame with new data
      val df2 = spark.table(t)
      checkAnswer(df2, Seq(Row(1, "a", 10), Row(2, "b", 20), Row(3, "c", 30)))

      // it should be valid to join df1 and df2
      // Spark will refresh versions in joined DataFrame before execution
      assert(df1.join(df2, df1("id") === df2("id")).count() == 3)

      // df1 has been executed that must have pinned the version
      checkAnswer(df1, Seq(Row(1, "a", 10), Row(2, "b", 20)))

      // add column and insert more data
      sql(s"ALTER TABLE $t ADD COLUMN extra STRING")
      sql(s"INSERT INTO $t VALUES (4, 'd', 40, 'x')")

      // create third DataFrame with new data and schema
      val df3 = spark.table(t)
      checkAnswer(df3, Seq(
        Row(1, "a", 10, null),
        Row(2, "b", 20, null),
        Row(3, "c", 30, null),
        Row(4, "d", 40, "x")))

      // join between df1 and df3 is allowed as schema changes are compatible with df1
      // Spark will refresh versions in joined DataFrame before execution
      checkAnswer(df1.join(df3, df1("id") === df3("id")), Seq(
        Row(1, "a", 10, 1, "a", 10, null),
        Row(2, "b", 20, 2, "b", 20, null),
        Row(3, "c", 30, 3, "c", 30, null),
        Row(4, "d", 40, 4, "d", 40, "x")))

      // DataFrame execution before joins must have pinned used versions
      // subsequent version refreshes must not be visible in original DataFrames
      checkAnswer(df1, Seq(Row(1, "a", 10), Row(2, "b", 20)))
      checkAnswer(df2, Seq(Row(1, "a", 10), Row(2, "b", 20), Row(3, "c", 30)))
      checkAnswer(df3, Seq(
        Row(1, "a", 10, null),
        Row(2, "b", 20, null),
        Row(3, "c", 30, null),
        Row(4, "d", 40, "x")))
    }
  }

  test("SPARK-54157: prohibit incompatible schema changes in join with same table") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, name STRING, value INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a', 10), (2, 'b', 20)")

      // create first DataFrame
      val df1 = spark.table(t)
      checkAnswer(df1, Seq(Row(1, "a", 10), Row(2, "b", 20)))

      // insert more data
      sql(s"INSERT INTO $t VALUES (3, 'c', 30)")

      // create second DataFrame with new data
      val df2 = spark.table(t)
      checkAnswer(df2, Seq(Row(1, "a", 10), Row(2, "b", 20), Row(3, "c", 30)))

      // it should be valid to join df1 and df2
      // Spark will refresh versions in joined DataFrame before execution
      assert(df1.join(df2, df1("id") === df2("id")).count() == 3)

      // df1 has been executed that must have pinned the version
      checkAnswer(df1, Seq(Row(1, "a", 10), Row(2, "b", 20)))

      // remove column and insert more data
      sql(s"ALTER TABLE $t DROP COLUMN value")
      sql(s"INSERT INTO $t VALUES (4, 'd')")

      // create third DataFrame with new data and schema
      val df3 = spark.table(t)
      checkAnswer(df3, Seq(
        Row(1, "a"),
        Row(2, "b"),
        Row(3, "c"),
        Row(4, "d")))

      // join between df1 and df3 should fail due to incompatible schema changes
      checkError(
        exception = intercept[AnalysisException] {
          df1.join(df3, df1("id") === df3("id")).collect()
        },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        parameters = Map(
          "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
          "errors" -> "- `value` INT has been removed"))

      // DataFrame execution before joins must have pinned used versions
      // subsequent version refreshes must not be visible in original DataFrames
      checkAnswer(df1, Seq(Row(1, "a", 10), Row(2, "b", 20)))
      checkAnswer(df2, Seq(Row(1, "a", 10), Row(2, "b", 20), Row(3, "c", 30)))
      checkAnswer(df3, Seq(
        Row(1, "a"),
        Row(2, "b"),
        Row(3, "c"),
        Row(4, "d")))
    }
  }

  test("SPARK-54157: join time travel and current version") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    val version = "v1"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, name STRING, value INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a', 10), (2, 'b', 20)")

      pinTable("testcat", ident, version)

      // insert data
      sql(s"INSERT INTO $t VALUES (3, 'c', 30)")

      // create first DataFrame pointing to current version
      val df1 = spark.table(t)
      checkAnswer(df1, Seq(Row(1, "a", 10), Row(2, "b", 20), Row(3, "c", 30)))

      // create second DataFrame with time travel
      val df2 = spark.sql(s"SELECT * FROM $t VERSION AS OF '$version'")
      checkAnswer(df2, Seq(Row(1, "a", 10), Row(2, "b", 20)))

      // it should be valid to join df1 and df2 despite version mismatch
      // as df2 was created using time travel
      assert(df1.join(df2, df1("id") === df2("id")).count() == 2)
    }
  }

  test("SPARK-54157: version is refreshed before cache lookup") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, name STRING, value INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a', 10), (2, 'b', 20)")

      // create first DataFrame without executing it
      val df1 = spark.table(t)

      // insert data
      sql(s"INSERT INTO $t VALUES (3, 'c', 30)")

      // create second DataFrame and cache it
      val df2 = spark.table(t)
      df2.cache()
      assertCached(df2)
      checkAnswer(df2, Seq(Row(1, "a", 10), Row(2, "b", 20), Row(3, "c", 30)))

      // execute first DataFrame that should trigger version refresh
      assertCached(df1)
      checkAnswer(df1, Seq(Row(1, "a", 10), Row(2, "b", 20), Row(3, "c", 30)))
    }
  }

  test("SPARK-54157: replace table as select reading from same table") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, name STRING, data STRING, extra INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 'a', 'x', 100), (2, 'b', 'y', 200), (3, 'c', 'z', 300)")

      checkAnswer(
        spark.table(t),
        Seq(Row(1, "a", "x", 100), Row(2, "b", "y", 200), Row(3, "c", "z", 300)))

      // replace table with subset of columns from itself using DataFrame API
      // RTAS drops original table before executing query so refresh is special
      val df = spark.table(t).select($"id", $"name")
      df.writeTo(t).replace()

      // verify table was replaced with only selected columns
      checkAnswer(
        spark.table(t),
        Seq(Row(1, "a"), Row(2, "b"), Row(3, "c")))
    }
  }

  test("SPARK-54157: insert overwrite reading from same table") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, value INT, category STRING) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 10, 'A'), (2, 20, 'B'), (3, 30, 'A')")

      checkAnswer(
        spark.table(t),
        Seq(Row(1, 10, "A"), Row(2, 20, "B"), Row(3, 30, "A")))

      // overwrite with transformed data from same table using DataFrame API
      val df = spark.table(t)
        .filter($"category" === "A")
        .select($"id", ($"value" * 2).as("value"), $"category")
      df.writeTo(t).overwrite(lit(true))

      // verify table was overwritten with transformed data
      checkAnswer(
        spark.table(t),
        Seq(Row(1, 20, "A"), Row(3, 60, "A")))
    }
  }

  // Column ID tests: Mismatch detection
  //
  // Core behavior: when a DataFrame captures column IDs at analysis time,
  // and those IDs change before execution, the query is rejected with
  // COLUMNS_MISMATCH.

  test("drop+re-add column with same name and type rejects stale DataFrame") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("drop+re-add column with different type rejects stale DataFrame") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary STRING")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map(
          "tableName" -> ".*",
          "errors" ->
            """|
               |- `salary` field ID has changed from \d+ to \d+
               |- `salary` type has changed from INT to STRING
               |""".stripMargin.strip))
    }
  }

  test("drop+re-add column with different case rejects stale DataFrame") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN SALARY INT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("drop+re-add multiple columns reports all mismatches") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT, bonus INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100, 10)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t DROP COLUMN bonus")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")
      sql(s"ALTER TABLE $t ADD COLUMN bonus INT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*",
          "errors" -> "(?s).*salary.*bonus.*"))
    }
  }

  // With case-sensitive analysis, "salary" and "SALARY" are different columns.
  // The column ID check skips (original "salary" not found in current table),
  // and the schema check fires instead (column missing).
  test("case-sensitive mode: different case column name triggers schema mismatch") {
    val t = "testcat.ns1.ns2.tbl"
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withTable(t) {
        sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
        sql(s"INSERT INTO $t VALUES (1, 100)")
        val df = spark.table(t)

        sql(s"ALTER TABLE $t DROP COLUMN salary")
        sql(s"ALTER TABLE $t ADD COLUMN SALARY INT")

        checkError(
          exception = intercept[AnalysisException] { df.collect() },
          condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
          matchPVals = true,
          parameters = Map("tableName" -> ".*", "errors" -> ".*"))
      }
    }
  }

  test("drop+re-add column with mixed case type rejects stale DataFrame") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary InT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("column addition does not trigger column ID mismatch") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t ADD COLUMN bonus INT")
      sql(s"INSERT INTO $t VALUES (2, 200, 50)")

      checkAnswer(df, Seq(Row(1, 100), Row(2, 200)))
    }
  }

  // Column ID tests: Complex types

  test("drop+re-add array column rejects stale DataFrame") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, tags ARRAY<STRING>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, array('a', 'b'))")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN tags")
      sql(s"ALTER TABLE $t ADD COLUMN tags ARRAY<STRING>")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("drop+re-add map column rejects stale DataFrame") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, props MAP<STRING, INT>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, map('x', 1))")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN props")
      sql(s"ALTER TABLE $t ADD COLUMN props MAP<STRING, INT>")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("drop+re-add nested struct field rejects stale DataFrame") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, person STRUCT<name: STRING, age: INT>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, named_struct('name', 'Alice', 'age', 30))")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN person.age")
      sql(s"ALTER TABLE $t ADD COLUMN person.age INT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  // The standard InMemoryTableCatalog preserves column IDs across type
  // changes. Adding a nested field keeps
  // the same column ID but changes the struct type. Column ID check passes,
  // and since the query uses ALLOW_NEW_FIELDS mode (reads allow new fields),
  // adding a nested struct field is permitted.
  test("same column ID but expanded struct type: read tolerates nested field addition") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, person STRUCT<name: STRING>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, named_struct('name', 'Alice'))")
      val df = spark.table(t)

      // add nested field; the standard catalog preserves
      // the person column ID despite the type change
      sql(s"ALTER TABLE $t ADD COLUMN person.age INT")

      // Read queries use ALLOW_NEW_FIELDS mode, so adding nested fields is
      // permitted. The stale DataFrame reads the original columns successfully.
      checkAnswer(df, Seq(Row(1, Row("Alice"))))
    }
  }

  test("add field to array element struct rejects stale DataFrame") {
    val t = "resetidcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, items ARRAY<STRUCT<name: STRING>>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, array(named_struct('name', 'x')))")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t ADD COLUMN items.element.price INT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("add field to map value struct rejects stale DataFrame") {
    val t = "resetidcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, props MAP<STRING, STRUCT<v: INT>>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, map('a', named_struct('v', 1)))")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t ADD COLUMN props.value.label STRING")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("inserting new data into array column does not trigger column ID mismatch") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, tags ARRAY<STRING>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, array('a', 'b'))")
      val df = spark.table(t)

      sql(s"INSERT INTO $t VALUES (2, array('c', 'd', 'e'))")

      checkAnswer(df, Seq(
        Row(1, Seq("a", "b")),
        Row(2, Seq("c", "d", "e"))))
    }
  }

  test("inserting new data into map column does not trigger column ID mismatch") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, props MAP<STRING, INT>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, map('x', 1))")
      val df = spark.table(t)

      sql(s"INSERT INTO $t VALUES (2, map('y', 2, 'z', 3))")

      checkAnswer(df, Seq(
        Row(1, Map("x" -> 1)),
        Row(2, Map("y" -> 2, "z" -> 3))))
    }
  }

  test("inserting new data into struct column does not trigger column ID mismatch") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, person STRUCT<name: STRING, age: INT>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, named_struct('name', 'Alice', 'age', 30))")
      val df = spark.table(t)

      sql(s"INSERT INTO $t VALUES (2, named_struct('name', 'Bob', 'age', 25))")

      checkAnswer(df, Seq(
        Row(1, Row("Alice", 30)),
        Row(2, Row("Bob", 25))))
    }
  }

  // Column ID tests: Additional nested coverage

  // Nested type change with preserved top-level ID: the standard catalog
  // preserves the parent ID, so schema validation catches the incompatible
  // nested type change.
  test("nested type change with preserved ID caught by schema validation") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, person STRUCT<name: STRING, age: INT>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, named_struct('name', 'Alice', 'age', 30))")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t ALTER COLUMN person.age TYPE LONG")

      // Top-level person ID is preserved (standard catalog behavior).
      // Schema validation catches the nested type mismatch.
      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("depth 3 nesting detects deep nested field drop+re-add") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, a STRUCT<b: STRUCT<c: INT>>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, named_struct('b', named_struct('c', 42)))")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN a.b.c")
      sql(s"ALTER TABLE $t ADD COLUMN a.b.c INT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  // Nested rename changes the parent struct type (different field name),
  // so schema validation catches it. The top-level ID is preserved
  // because the standard catalog matches by column name.
  test("non-composed catalog: nested rename caught by " +
      "data columns validation") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, person STRUCT<name: STRING, age: INT>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, named_struct('name', 'Alice', 'age', 30))")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t RENAME COLUMN person.name TO first_name")

      // Top-level person ID is preserved. The struct type changed
      // (field name differs), so schema validation fires.
      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  // Column ID tests: Top-level ID preservation across nested changes
  //
  // The standard InMemoryTableCatalog preserves top-level column IDs when
  // nested fields are added or dropped (assignMissingIds matches by name
  // only). These tests verify that behavior using the catalog API.

  test("drop+re-add in array element struct detected by field ID") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, items ARRAY<STRUCT<name: STRING, price: INT>>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, array(named_struct('name', 'x', 'price', 10)))")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN items.element.price")
      sql(s"ALTER TABLE $t ADD COLUMN items.element.price INT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("drop+re-add in map value struct detected by field ID") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, props MAP<STRING, STRUCT<x: INT, y: INT>>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, map('k1', named_struct('x', 10, 'y', 20)))")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN props.value.y")
      sql(s"ALTER TABLE $t ADD COLUMN props.value.y INT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("reorder preserves top-level column ID") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, person STRUCT<name: STRING, age: INT>) USING foo")

      val cat = catalog("testcat")
      val personBefore = cat.loadTable(ident).columns().find(_.name() == "person").get
      val idBefore = personBefore.id()
      val typeBefore = personBefore.dataType()

      // REPLACE COLUMNS does not support nested fields, so use ALTER
      // COLUMN ... FIRST to reorder within the struct.
      sql(s"ALTER TABLE $t ALTER COLUMN person.age FIRST")

      val personAfter = cat.loadTable(ident).columns().find(_.name() == "person").get
      val idAfter = personAfter.id()
      val typeAfter = personAfter.dataType()

      // Confirm the schema actually changed (age moved to first position).
      assert(typeBefore != typeAfter,
        "Struct field order should have changed after ALTER COLUMN ... FIRST")
      assert(typeAfter.toString.startsWith("StructType(StructField(age"),
        s"age should be first field after reorder, got: $typeAfter")

      // The top-level column ID is preserved after reorder.
      assert(idBefore == idAfter,
        s"Top-level column ID should be unchanged after reorder: $idBefore vs $idAfter")
    }
  }

  test("drop+re-add in map key struct detected by field ID") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t " +
        s"(id INT, coords MAP<STRUCT<x: INT, y: INT>, STRING>) USING foo")
      sql(s"INSERT INTO $t VALUES " +
        s"(1, map(named_struct('x', 1, 'y', 2), 'origin'))")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN coords.key.y")
      sql(s"ALTER TABLE $t ADD COLUMN coords.key.y INT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("non-composed catalog: top-level ID preserved when nested field dropped") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, info STRUCT<name: STRING, age: INT>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, named_struct('name', 'Alice', 'age', 30))")

      val cat = catalog("testcat")
      val colsBefore = cat.loadTable(ident).columns()
      val idColId = colsBefore.find(_.name() == "id").get.id()
      val infoColId = colsBefore.find(_.name() == "info").get.id()

      sql(s"ALTER TABLE $t DROP COLUMN info.name")

      val colsAfter = cat.loadTable(ident).columns()
      // Parent struct column ID is preserved after nested field drop
      assert(colsAfter.find(_.name() == "info").get.id() == infoColId)
      // Sibling column ID is preserved
      assert(colsAfter.find(_.name() == "id").get.id() == idColId)

      // Data verification: age is intact after dropping name
      checkAnswer(
        sql(s"SELECT id, info.age FROM $t"),
        Seq(Row(1, 30)))
    }
  }

  test("non-composed catalog: top-level ID preserved when nested field added") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, info STRUCT<name: STRING, age: INT>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, named_struct('name', 'Alice', 'age', 30))")

      val cat = catalog("testcat")
      val colsBefore = cat.loadTable(ident).columns()
      val idColId = colsBefore.find(_.name() == "id").get.id()
      val infoColId = colsBefore.find(_.name() == "info").get.id()

      sql(s"ALTER TABLE $t ADD COLUMN info.email STRING")

      val colsAfter = cat.loadTable(ident).columns()
      // Parent struct column ID is preserved after nested field addition
      assert(colsAfter.find(_.name() == "info").get.id() == infoColId)
      // Sibling column ID is preserved
      assert(colsAfter.find(_.name() == "id").get.id() == idColId)

      // Old row has NULL for new field, new row has value
      sql(s"INSERT INTO $t VALUES (2, named_struct('name', 'Bob', 'age', 25, 'email', 'bob@test'))")
      checkAnswer(
        sql(s"SELECT id, info.name, info.age, info.email FROM $t ORDER BY id"),
        Seq(Row(1, "Alice", 30, null), Row(2, "Bob", 25, "bob@test")))
    }
  }

  // The standard InMemoryTableCatalog preserves column IDs across type
  // widening (e.g., INT -> LONG). The
  // column ID check passes but schema validation catches the type mismatch.
  test("same column ID but widened type caught by schema validation") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")
      val df = spark.table(t)

      sql(s"ALTER TABLE $t ALTER COLUMN salary TYPE LONG")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  // Column ID tests: Join detection

  test("join rejects stale DataFrame after drop+re-add column") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val df1 = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")
      sql(s"INSERT INTO $t VALUES (1, 999)")

      val df2 = spark.table(t)

      checkError(
        exception = intercept[AnalysisException] {
          df1.join(df2, df1("id") === df2("id")).collect()
        },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  // Column ID tests: DataFrame operation types
  //
  // The refresh logic validates column IDs for every DataSourceV2Relation
  // in the plan, regardless of the operation applied on top (filter,
  // aggregation, sort, projection).

  test("filter on stale DataFrame after drop+re-add column rejects") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100), (2, 200)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      checkError(
        exception = intercept[AnalysisException] { df.filter("salary > 50").collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("aggregate on stale DataFrame after drop+re-add column rejects") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100), (2, 200)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      checkError(
        exception = intercept[AnalysisException] {
          df.groupBy("id").agg(sum("salary")).collect()
        },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("sort on stale DataFrame after drop+re-add column rejects") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100), (2, 200)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      checkError(
        exception = intercept[AnalysisException] { df.orderBy("salary").collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("select specific column from stale DataFrame after drop+re-add rejects") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      checkError(
        exception = intercept[AnalysisException] { df.select("salary").collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  // Column ID tests: Subquery
  //
  // The refresh logic uses transformWithSubqueries, so column IDs in
  // subquery plans are also validated.

  test("subquery referencing stale table detects column ID mismatch") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100), (2, 200)")

      val df = spark.sql(s"SELECT * FROM $t WHERE id IN (SELECT id FROM $t)")

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  // Column ID tests: Rename column interaction
  //
  // When a column is renamed, the old column name no longer exists in
  // the current table. The column ID check skips it (not found by name),
  // and the schema validation catches it as a missing column.

  test("rename column triggers schema mismatch not column ID mismatch") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t RENAME COLUMN salary TO wage")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  // Column ID tests: Sequential schema changes
  //
  // Multiple schema changes between analysis and execution should still
  // be correctly detected by the column ID validation.

  test("double drop+re-add detects column ID mismatch") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val df = spark.table(t)

      // first drop+re-add
      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")
      // second drop+re-add
      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))
    }
  }

  test("drop+re-add one column while adding another does not affect unchanged columns") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")
      sql(s"ALTER TABLE $t ADD COLUMN bonus INT")

      // stale DataFrame detects salary ID mismatch
      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*salary.*"))

      // a fresh DataFrame succeeds (all current column IDs are consistent)
      sql(s"INSERT INTO $t VALUES (2, 200, 50)")
      // After DROP + re-ADD, InMemoryTable loses the old salary data for
      // existing rows, so row 1 reads null for both re-added and new columns.
      checkAnswer(spark.table(t), Seq(Row(1, null, null), Row(2, 200, 50)))
    }
  }

  // Column ID tests: Type change in a catalog that resets IDs on type changes
  //
  // TypeChangeResetsColIdTableCatalog assigns new column IDs when the
  // data type changes. This is the inverse of the standard InMemoryTableCatalog
  // which preserves IDs across type changes.

  test("type widening in reset-id catalog triggers column ID mismatch") {
    val t = "resetidcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t ALTER COLUMN salary TYPE LONG")

      // reset-id catalog assigns a new ID for the widened column
      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map(
          "tableName" -> ".*",
          "errors" ->
            """|
               |- `salary` field ID has changed from \d+ to \d+
               |- `salary` type has changed from INT to BIGINT
               |""".stripMargin.strip))
    }
  }

  // Column ID tests: Assignment verification
  //
  // Verifies that the InMemoryTableCatalog assigns unique, incrementing
  // column IDs across schema changes.

  test("column IDs are unique and incrementing across schema changes") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")

      val cat = catalog("testcat")
      val initialCols = cat.loadTable(ident).columns()
      val idColId = initialCols.find(_.name() == "id").get.id()
      val salaryColId = initialCols.find(_.name() == "salary").get.id()
      assert(idColId != null && salaryColId != null, "initial columns should have IDs")
      assert(idColId != salaryColId, "initial column IDs should be unique")

      // add a column: new ID should be different from existing ones
      sql(s"ALTER TABLE $t ADD COLUMN bonus INT")
      val afterAddCols = cat.loadTable(ident).columns()
      val bonusColId = afterAddCols.find(_.name() == "bonus").get.id()
      assert(bonusColId != null, "added column should have an ID")
      assert(bonusColId != idColId && bonusColId != salaryColId,
        "added column ID should differ from existing IDs")
      // existing column IDs should be preserved
      assert(afterAddCols.find(_.name() == "id").get.id() == idColId)
      assert(afterAddCols.find(_.name() == "salary").get.id() == salaryColId)

      // drop+re-add: new ID should differ from all previous IDs
      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")
      val afterReaddCols = cat.loadTable(ident).columns()
      val newSalaryColId = afterReaddCols.find(_.name() == "salary").get.id()
      assert(newSalaryColId != salaryColId,
        "re-added column should have a different ID than original")
      assert(newSalaryColId != idColId && newSalaryColId != bonusColId,
        "re-added column ID should be unique")
      // unchanged column IDs should still be preserved
      assert(afterReaddCols.find(_.name() == "id").get.id() == idColId)
      assert(afterReaddCols.find(_.name() == "bonus").get.id() == bonusColId)
    }
  }

  // Column ID tests: Temp view behavior
  //
  // SQL views do not capture column IDs. They resolve columns by name
  // on each access, so column ID changes are invisible to them.

  test("temp view tolerates drop+re-add column with same type") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      spark.table(t).createOrReplaceTempView("tmp_view")
      checkAnswer(spark.sql("SELECT * FROM tmp_view"), Seq(Row(1, 100)))

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")
      sql(s"INSERT INTO $t VALUES (2, 200)")

      checkAnswer(
        spark.sql("SELECT * FROM tmp_view"),
        Seq(Row(1, null), Row(2, 200)))
    }
  }

  test("temp view rejects drop+re-add column with different type") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")
      spark.table(t).createOrReplaceTempView("tmp")
      checkAnswer(sql("SELECT * FROM tmp"), Seq(Row(1, 100)))

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary STRING")

      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT * FROM tmp").collect()
        },
        condition = "INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION",
        matchPVals = true,
        parameters = Map(
          "viewName" -> ".*", "tableName" -> ".*",
          "colType" -> ".*", "errors" -> ".*"))
    }
  }

  // Column ID tests: Write operations

  test("writeTo().append() rejects stale source after drop+re-add column") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")
      val source = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      checkError(
        exception = intercept[AnalysisException] {
          source.writeTo(t).append()
        },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> "(?s).*"))
    }
  }

  test("insertInto rejects stale source after drop+re-add column") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")
      val source = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      checkError(
        exception = intercept[AnalysisException] {
          source.write.format(v2Format).insertInto(t)
        },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> "(?s).*"))
    }
  }

  // Column ID tests: Null table ID connector

  // When a connector does not support table IDs but does support column IDs,
  // column ID validation still catches drop+recreate.
  test("null table ID: column IDs still detect drop+recreate") {
    val t = "nullidcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val cat = catalog("nullidcat")
      assert(cat.loadTable(ident).id == null,
        "NullTableIdInMemoryTableCatalog should produce null table IDs")

      val df = spark.table(t)

      sql(s"DROP TABLE $t")
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")

      checkError(
        exception = intercept[AnalysisException] { df.collect() },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> "(?s).*"))
    }
  }

  // Column ID tests: Null column ID connector

  // When a connector does not support column IDs, validation is skipped, but version
  // tracking still detects the schema change and refreshes the table reference.
  test("connector with null column IDs: drop+re-add column not detected") {
    val t = "nullcolidcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      assert(catalog("nullcolidcat").loadTable(ident).columns().forall(_.id() == null),
        "NullColumnIdInMemoryTableCatalog should produce null column IDs")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      // No column ID error because IDs are null. The table version changed, so
      // [[V2TableRefreshUtil]] reloads it and the re-added salary column has null values.
      checkAnswer(df, Seq(Row(1, null)))
    }
  }

  test("connector with null column IDs: stale DataFrame reads after column addition " +
      "without ID mismatch") {
    val t = "nullcolidcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      val df = spark.table(t)

      sql(s"ALTER TABLE $t ADD COLUMN bonus INT")

      // The stale DataFrame has only [id, salary] while the table now has
      // [id, salary, bonus]. Since column IDs are null, no COLUMNS_MISMATCH
      // error is thrown; new columns are tolerated for read queries.
      checkAnswer(df, Seq(Row(1, 100)))
    }
  }

  // Column ID tests: Mixed null/non-null column IDs

  test("mixed column IDs: original non-null ID, current null ID after drop+re-add not detected") {
    val t = "mixedcolidcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      MixedColumnIdTableCatalog.reset()
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      // salary has a non-null column ID at analysis time
      val salaryCol = catalog("mixedcolidcat").loadTable(ident).columns()
        .find(_.name() == "salary").get
      assert(salaryCol.id() != null, "salary should have a non-null ID initially")

      val df = spark.table(t)

      // make salary return null ID from now on
      MixedColumnIdTableCatalog.nullIdColumnNames.add("salary")
      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      val newSalaryCol = catalog("mixedcolidcat").loadTable(ident).columns()
        .find(_.name() == "salary").get
      assert(newSalaryCol.id() == null, "salary should have a null ID after re-add")

      // No column ID error because current ID is null. The table is refreshed via
      // version tracking, so the re-added salary column has null values.
      checkAnswer(df, Seq(Row(1, null)))
    }
  }

  test("mixed column IDs: original null ID, current non-null ID after drop+re-add not detected") {
    val t = "mixedcolidcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      MixedColumnIdTableCatalog.reset()
      MixedColumnIdTableCatalog.nullIdColumnNames.add("salary")
      sql(s"CREATE TABLE $t (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 100)")

      // salary has a null column ID at analysis time
      val salaryCol = catalog("mixedcolidcat").loadTable(ident).columns()
        .find(_.name() == "salary").get
      assert(salaryCol.id() == null, "salary should have a null ID initially")

      val df = spark.table(t)

      // make salary return non-null ID from now on
      MixedColumnIdTableCatalog.nullIdColumnNames.remove("salary")
      sql(s"ALTER TABLE $t DROP COLUMN salary")
      sql(s"ALTER TABLE $t ADD COLUMN salary INT")

      val newSalaryCol = catalog("mixedcolidcat").loadTable(ident).columns()
        .find(_.name() == "salary").get
      assert(newSalaryCol.id() != null, "salary should have a non-null ID after re-add")

      // No column ID error because original ID is null. The table is refreshed via
      // version tracking, so the re-added salary column has null values.
      checkAnswer(df, Seq(Row(1, null)))
    }
  }

  test("SPARK-57544: V1 CTAS from DSv2 scan does not persist column IDs in catalog schema") {
    val v2Src = "testcat.ns1.ns2.v2_src"
    val v1Dst = "v1_dst"
    withTable(v2Src, v1Dst) {
      sql(s"CREATE TABLE $v2Src (id INT, salary INT) USING foo")
      sql(s"INSERT INTO $v2Src VALUES (1, 100)")

      // DSv2 source carries column IDs on its output attributes.
      assert(spark.table(v2Src).schema.fields.forall(_.id.isDefined))

      // V1 CTAS from a DSv2 scan: column IDs must not be stored in the V1 catalog schema.
      sql(s"CREATE TABLE $v1Dst USING parquet AS SELECT * FROM $v2Src")
      assert(spark.table(v1Dst).schema.fields.forall(_.id.isEmpty))
    }
  }

  test("SPARK-53924: temp view on DSv2 table allows top-level column additions") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string) USING foo")

      // create temp view using DataFrame API
      spark.table(t).createOrReplaceTempView("v")
      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "data"))
      checkAnswer(spark.table("v"), Seq.empty)

      // add top-level column to underlying table
      sql(s"ALTER TABLE $t ADD COLUMN age int")

      // accessing temp view should succeed as top-level column additions are allowed
      // view captures original columns
      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "data"))
      checkAnswer(spark.table("v"), Seq.empty)

      // insert data to verify view still works correctly
      sql(s"INSERT INTO $t VALUES (1, 'a', 25)")
      checkAnswer(spark.table("v"), Seq(Row(1, "a")))
    }
  }

  test("SPARK-53924: temp view on DSv2 table detects nested column additions") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, address STRUCT<street: STRING, city: STRING>) USING foo")

      // create temp view using DataFrame API
      spark.table(t).createOrReplaceTempView("v")
      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "address"))
      checkAnswer(spark.table("v"), Seq.empty)

      // add nested column to underlying table
      sql(s"ALTER TABLE $t ADD COLUMN address.zipCode string")

      // accessing temp view should detect schema change for nested additions
      checkError(
        exception = intercept[AnalysisException] { spark.table("v").collect() },
        condition = "INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION",
        parameters = Map(
          "viewName" -> "`v`",
          "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
          "colType" -> "data",
          "errors" -> "- `address`.`zipCode` STRING has been added"))
    }
  }

  test("SPARK-53924: temp view on DSv2 table detects removed columns") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string, age int) USING foo")

      // create temp view
      spark.table(t).createOrReplaceTempView("v")
      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "data", "age"))
      checkAnswer(spark.table("v"), Seq.empty)

      // drop column from underlying table
      sql(s"ALTER TABLE $t DROP COLUMN age")

      // accessing temp view should detect schema change
      checkError(
        exception = intercept[AnalysisException] { spark.table("v").collect() },
        condition = "INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION",
        parameters = Map(
          "viewName" -> "`v`",
          "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
          "colType" -> "data",
          "errors" -> "- `age` INT has been removed"))
    }
  }

  test("SPARK-53924: temp view on DSv2 table detects nested column removal") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, address STRUCT<street: STRING, city: STRING>) USING foo")

      // create temp view using DataFrame API
      spark.table(t).createOrReplaceTempView("v")
      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "address"))
      checkAnswer(spark.table("v"), Seq.empty)

      // drop nested column from underlying table
      sql(s"ALTER TABLE $t DROP COLUMN address.city")

      // accessing temp view should detect schema change for nested removals
      checkError(
        exception = intercept[AnalysisException] { spark.table("v").collect() },
        condition = "INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION",
        parameters = Map(
          "viewName" -> "`v`",
          "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
          "colType" -> "data",
          "errors" -> "- `address`.`city` STRING has been removed"))
    }
  }

  test("SPARK-53924: temp view on DSv2 table detects nullability changes") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string NOT NULL) USING foo")

      // create temp view
      spark.table(t).createOrReplaceTempView("v")
      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "data"))
      checkAnswer(spark.table("v"), Seq.empty)

      // change nullability constraint using ALTER TABLE
      sql(s"ALTER TABLE $t ALTER COLUMN data DROP NOT NULL")

      // accessing temp view should detect schema change
      checkError(
        exception = intercept[AnalysisException] { spark.table("v").collect() },
        condition = "INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION",
        parameters = Map(
          "viewName" -> "`v`",
          "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
          "colType" -> "data",
          "errors" -> "- `data` is nullable now"))
    }
  }

  test("SPARK-53924: temp view on DSv2 table accepts table ID changes") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string) USING foo")
      val df = Seq((1L, "a"), (2L, "b")).toDF("id", "data")
      df.write.insertInto(t)

      // create temp view
      spark.table(t).createOrReplaceTempView("v")
      checkAnswer(spark.table("v"), df)

      // capture the original table ID
      val originalTableId = catalog("testcat").loadTable(ident).id

      // drop and recreate table (this changes the table ID)
      sql(s"DROP TABLE $t")
      sql(s"CREATE TABLE $t (id bigint, data string) USING foo")

      // verify table ID changed
      val newTableId = catalog("testcat").loadTable(ident).id
      assert(originalTableId != newTableId)

      // accessing temp view should work despite table ID change (returns empty data)
      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "data"))
      checkAnswer(spark.table("v"), Seq.empty)

      // insert new data and verify view reflects it
      val newDF = Seq((3L, "c"), (4L, "d")).toDF("id", "data")
      newDF.write.insertInto(t)
      checkAnswer(spark.table("v"), newDF)
    }
  }

  test("SPARK-53924: createOrReplaceTempView works after schema change") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data STRING, extra INT) USING foo")

      spark.table(t).createOrReplaceTempView("v")
      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "data", "extra"))
      checkAnswer(spark.table("v"), Seq.empty)

      // alter table
      sql(s"ALTER TABLE $t DROP COLUMN extra")

      // old view fails
      intercept[AnalysisException] { spark.table("v").collect() }

      // recreate view with updated schema
      spark.table(t).createOrReplaceTempView("v")
      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "data"))
      checkAnswer(spark.table("v"), Seq.empty)

      // now it should work with new schema
      val df = Seq((1L, "a"), (2L, "b")).toDF("id", "data")
      df.write.insertInto(t)
      checkAnswer(spark.table("v"), df)
    }
  }


  test("SPARK-53924: temp view on DSv2 table with read options") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string) USING foo")

      // create temp view with options
      val df = spark.read.option("fakeOption", "testValue").table(t)
      df.createOrReplaceTempView("v")

      // verify options are preserved in the view
      val options = spark.table("v").queryExecution.analyzed.collectFirst {
        case d: DataSourceV2Relation => d.options
      }.get
      assert(options.get("fakeOption") == "testValue")

      // add top-level column to underlying table
      sql(s"ALTER TABLE $t ADD COLUMN age int")

      // accessing temp view should succeed as top-level column additions are allowed

      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "data"))
      checkAnswer(spark.table("v"), Seq.empty)
    }
  }

  test("SPARK-53924: temp view on DSv2 table created using SQL with plan and top-level additions") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> "true") {
        sql(s"CREATE TABLE $t (id bigint, data string) USING foo")

        // create temp view using SQL that should capture plan
        sql(s"CREATE OR REPLACE TEMPORARY VIEW v AS SELECT * FROM $t")
        assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "data"))
        checkAnswer(spark.table("v"), Seq.empty)

        // verify that view stores analyzed plan
        val Some(view) = spark.sessionState.catalog.getRawTempView("v")
        assert(view.plan.isDefined)

        // add top-level column to underlying table
        sql(s"ALTER TABLE $t ADD COLUMN age int")

        // accessing temp view should succeed as top-level column additions are allowed
        assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "data"))
        checkAnswer(spark.table("v"), Seq.empty)

        // insert data to verify view still works correctly
        sql(s"INSERT INTO $t VALUES (1, 'a', 25)")
        checkAnswer(spark.table("v"), Seq(Row(1, "a")))
      }
    }
  }

  test("SPARK-53924: temp view on DSv2 table detects VARCHAR/CHAR type changes") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, name VARCHAR(10)) USING foo")

      // create temp view
      spark.table(t).createOrReplaceTempView("v")
      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "name"))
      checkAnswer(spark.table("v"), Seq.empty)

      // change VARCHAR(10) to VARCHAR(20)
      sql(s"ALTER TABLE $t ALTER COLUMN name TYPE VARCHAR(20)")

      // accessing temp view should detect type change
      checkError(
        exception = intercept[AnalysisException] { spark.table("v").collect() },
        condition = "INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION",
        parameters = Map(
          "viewName" -> "`v`",
          "tableName" -> "`testcat`.`ns1`.`ns2`.`tbl`",
          "colType" -> "data",
          "errors" -> "- `name` type has changed from VARCHAR(10) to VARCHAR(20)"))
    }
  }

  test("SPARK-53924: temp view on DSv2 table works after inserting data") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string) USING foo")

      // create temp view
      spark.table(t).createOrReplaceTempView("v")
      assert(spark.table("v").schema.fieldNames.toSeq == Seq("id", "data"))
      checkAnswer(spark.table("v"), Seq.empty)

      // insert data into underlying table (no schema change)
      val df = Seq((1L, "a"), (2L, "b")).toDF("id", "data")
      df.write.insertInto(t)

      // accessing temp view should work and reflect new data
      checkAnswer(spark.table("v"), df)

      // insert more data
      val df2 = Seq((3L, "c"), (4L, "d")).toDF("id", "data")
      df2.write.insertInto(t)

      // view should reflect all data
      checkAnswer(spark.table("v"), df.union(df2))
    }
  }

  test("cached DSv2 table DataFrame is refreshed and reused after insert") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint, data string) USING foo")
      val df1 = Seq((1L, "a"), (2L, "b")).toDF("id", "data")
      df1.write.insertInto(t)

      // cache DataFrame pointing to table
      val readDF1 = spark.table(t)
      readDF1.cache()
      assertCached(readDF1)
      checkAnswer(readDF1, Seq(Row(1L, "a"), Row(2L, "b")))

      // insert more data, invalidating and refreshing cache entry
      val df2 = Seq((3L, "c"), (4L, "d")).toDF("id", "data")
      df2.write.insertInto(t)

      // verify underlying plan is recached and picks up new data
      val readDF2 = spark.table(t)
      assertCached(readDF2)
      checkAnswer(readDF2, Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c"), Row(4L, "d")))
    }
  }

  test("SPARK-54022: caching table via Dataset API should pin table state") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, value INT, category STRING) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 10, 'A'), (2, 20, 'B'), (3, 30, 'A')")

      // cache table
      spark.table(t).cache()

      // verify caching works as expected
      assertCached(spark.table(t))
      checkAnswer(spark.table(t), Seq(Row(1, 10, "A"), Row(2, 20, "B"), Row(3, 30, "A")))

      // modify table directly to mimic external changes
      val table = catalog("testcat").loadTable(ident, util.Set.of(TableWritePrivilege.DELETE))
      table.asInstanceOf[TruncatableTable].truncateTable()

      // verify external changes have no impact on cached state
      assertCached(spark.table(t))
      checkAnswer(spark.table(t), Seq(Row(1, 10, "A"), Row(2, 20, "B"), Row(3, 30, "A")))

      // add more data within session that should invalidate cache
      sql(s"INSERT INTO $t VALUES (10, 100, 'x')")

      // table should be re-cached correctly
      assertCached(spark.table(t))
      checkAnswer(spark.table(t), Seq(Row(10, 100, "x")))
    }
  }

  test("SPARK-54022: caching a query via Dataset API should not pin table state") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, value INT, category STRING) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 10, 'A'), (2, 20, 'B'), (3, 30, 'A')")

      // cache query on top of table
      val df = spark.table(t).select("id")
      df.cache()

      // verify query caching works as expected
      assertCached(spark.table(t).select("id"))
      checkAnswer(spark.table(t).select("id"), Seq(Row(1), Row(2), Row(3)))

      // verify table itself is not cached
      assertNotCached(spark.table(t))
      checkAnswer(spark.table(t), Seq(Row(1, 10, "A"), Row(2, 20, "B"), Row(3, 30, "A")))

      // modify table directly to mimic external changes
      val table = catalog("testcat").loadTable(ident, util.Set.of(TableWritePrivilege.DELETE))
      table.asInstanceOf[TruncatableTable].truncateTable()

      // verify cached DataFrame is unaffected by external changes
      assertCached(df)
      checkAnswer(df, Seq(Row(1), Row(2), Row(3)))

      // verify external changes are reflected correctly when table is queried
      assertNotCached(spark.table(t))
      assert(spark.table(t).schema.fieldNames.toSeq == Seq("id", "value", "category"))
      checkAnswer(spark.table(t), Seq.empty)
    }
  }

  test("SPARK-54504: self-subquery refreshes both table references before execution") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, value INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 10), (2, 20)")

      // create DataFrame with self-subquery without executing
      val df = spark.sql(
        s"""
           |SELECT t1.id, t1.value, t2.value as other_value
           |FROM $t t1
           |JOIN (
           |  SELECT id, value FROM $t
           |  WHERE id IN (SELECT id FROM $t WHERE value > 5)
           |) t2 ON t1.id = t2.id
           |""".stripMargin)

      // insert more data into base table
      sql(s"INSERT INTO $t VALUES (3, 30)")

      // all three table references should be refreshed to see new data
      checkAnswer(df, Seq(
        Row(1, 10, 10),
        Row(2, 20, 20),
        Row(3, 30, 30)))
    }
  }

  test("SPARK-54444: any schema changes after analysis are prohibited in commands") {
    val s = "testcat.ns1.s"
    val t = "testcat.ns1.t"
    withTable(s, t) {
      sql(s"CREATE TABLE $s (id bigint, data string) USING foo")
      sql(s"INSERT INTO $s VALUES (1, 'a'), (2, 'b')")

      // create source DataFrame without executing it
      val sourceDF = spark.table(s)

      // derive another DataFrame from pre-analyzed source
      val filteredSourceDF = sourceDF.filter("id < 10")

      // add column
      sql(s"ALTER TABLE $s ADD COLUMN dep STRING")

      // insert more data into source table
      sql(s"INSERT INTO $s VALUES (3, 'c', 'finance')")

      // CTAS should fail as commands must operate on current schema
      val e = intercept[AnalysisException] {
        filteredSourceDF.writeTo(t).createOrReplace()
      }
      assert(e.message.contains("incompatible changes to table `testcat`.`ns1`.`s`"))
    }
  }

  test("SPARK-54424: refresh table cache on schema changes (column removed)") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, value INT, category STRING) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 10, 'A'), (2, 20, 'B'), (3, 30, 'A')")

      // cache table
      spark.table(t).cache()

      // verify caching works as expected
      assertCached(spark.table(t))
      checkAnswer(
        spark.table(t),
        Seq(Row(1, 10, "A"), Row(2, 20, "B"), Row(3, 30, "A")))

      // evolve table directly to mimic external changes
      // these external changes make cached plan invalid (column is no longer there)
      val change = TableChange.deleteColumn(Array("category"), false)
      catalog("testcat").alterTable(ident, change)

      // refresh table is supposed to trigger recaching
      spark.sql(s"REFRESH TABLE $t")

      // recaching is expected to succeed
      assert(spark.sharedState.cacheManager.numCachedEntries == 1)

      // verify cache reflects latest schema and data
      assertCached(spark.table(t))
      checkAnswer(spark.table(t), Seq(Row(1, 10), Row(2, 20), Row(3, 30)))
    }
  }

  test("SPARK-54424: refresh table cache on schema changes (column added)") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, value INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 10), (2, 20), (3, 30)")

      // cache table
      spark.table(t).cache()

      // verify caching works as expected
      assertCached(spark.table(t))
      checkAnswer(
        spark.table(t),
        Seq(Row(1, 10), Row(2, 20), Row(3, 30)))

      // evolve table directly to mimic external changes
      // these external changes make cached plan invalid (table state has changed)
      val change = TableChange.addColumn(Array("category"), StringType, true)
      catalog("testcat").alterTable(ident, change)

      // refresh table is supposed to trigger recaching
      spark.sql(s"REFRESH TABLE $t")

      // recaching is expected to succeed
      assert(spark.sharedState.cacheManager.numCachedEntries == 1)

      // verify cache reflects latest schema and data
      assertCached(spark.table(t))
      checkAnswer(spark.table(t), Seq(Row(1, 10, null), Row(2, 20, null), Row(3, 30, null)))
    }
  }

  test("SPARK-54424: successfully refresh cache with compatible schema changes") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, value INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 10), (2, 20), (3, 30)")

      // cache query
      val df = spark.table(t).filter("id < 100")
      df.cache()

      // verify caching works as expected
      assertCached(spark.table(t).filter("id < 100"))
      checkAnswer(
        spark.table(t).filter("id < 100"),
        Seq(Row(1, 10), Row(2, 20), Row(3, 30)))

      // evolve table directly to mimic external changes
      // adding columns should be OK
      val change = TableChange.addColumn(Array("category"), StringType, true)
      catalog("testcat").alterTable(ident, change)

      // refresh table is supposed to trigger recaching
      spark.sql(s"REFRESH TABLE $t")

      // recaching is expected to succeed
      assert(spark.sharedState.cacheManager.numCachedEntries == 1)

      // verify derived queries still benefit from refreshed cache
      assertCached(df.filter("id > 0"))
      checkAnswer(df.filter("id > 0"), Seq(Row(1, 10), Row(2, 20), Row(3, 30)))

      // add more data
      sql(s"INSERT INTO $t VALUES (4, 40, '40')")

      // verify derived queries still benefit from refreshed cache
      assertCached(df.filter("id > 0"))
      checkAnswer(df.filter("id > 0"), Seq(Row(1, 10), Row(2, 20), Row(3, 30), Row(4, 40)))

      // verify latest schema is propagated (new column has NULL values for existing rows)
      checkAnswer(
        spark.table(t),
        Seq(Row(1, 10, null), Row(2, 20, null), Row(3, 30, null), Row(4, 40, "40")))

      // a second compatible change now refreshes a cached plan that was already rebound once
      val secondChange = TableChange.addColumn(Array("extra"), StringType, true)
      catalog("testcat").alterTable(ident, secondChange)

      // refresh table is supposed to trigger recaching
      spark.sql(s"REFRESH TABLE $t")

      // recaching is expected to succeed
      assert(spark.sharedState.cacheManager.numCachedEntries == 1)

      // Rebinding an already rebound plan adds a second projection rather than replacing the first,
      // so the retained entry no longer matches the single projection a derived query rebuilds from
      // its own captured output, and stops being reused. Assert that directly: the entry surviving
      // is not the same claim as the entry being usable. Flip this back to `assertCached` once
      // refresh replaces the generated projection instead of nesting inside it.
      assertNotCached(df.filter("id > 0"))

      // Derived queries must still return the captured schema and the latest data.
      checkAnswer(df.filter("id > 0"), Seq(Row(1, 10), Row(2, 20), Row(3, 30), Row(4, 40)))

      // verify latest schema is propagated again
      checkAnswer(
        spark.table(t),
        Seq(
          Row(1, 10, null, null),
          Row(2, 20, null, null),
          Row(3, 30, null, null),
          Row(4, 40, "40", null)))
    }
  }

  test("SPARK-54424: inability to refresh cache shouldn't fail operations") {
    val t = "testcat.ns1.ns2.tbl"
    val ident = Identifier.of(Array("ns1", "ns2"), "tbl")
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, value INT) USING foo")
      sql(s"INSERT INTO $t VALUES (1, 10), (2, 20), (3, 30)")

      // cache query
      val df = spark.table(t).filter("id < 100")
      df.cache()

      // verify caching works as expected
      assertCached(spark.table(t).filter("id < 100"))
      checkAnswer(
        spark.table(t).filter("id < 100"),
        Seq(Row(1, 10), Row(2, 20), Row(3, 30)))

      // evolve table directly to mimic external changes
      // removing columns should be make cached plan invalid
      val change = TableChange.deleteColumn(Array("value"), false)
      catalog("testcat").alterTable(ident, change)

      // refresh table is supposed to trigger recaching
      spark.sql(s"REFRESH TABLE $t")

      // recaching is expected to fail
      assert(spark.sharedState.cacheManager.isEmpty)

      // verify latest schema is propagated
      checkAnswer(spark.table(t), Seq(Row(1), Row(2), Row(3)))
    }
  }

  test("SPARK-54812: caching dataframe created from CREATE shouldn't re-execute the command") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      val df = sql(s"CREATE TABLE $t USING foo AS SELECT 1 AS c1, 'a' AS c2")

      // Verify the table was created with the correct data
      checkAnswer(spark.table(t), Row(1, "a"))

      // Caching the DataFrame created from CREATE TABLE AS SELECT should not re-execute
      // the command. If it did, it would fail with TableAlreadyExistsException.
      df.cache()

      // The cached result should preserve the CTAS output without re-executing the command.
      checkAnswer(df, Row(1L, 1L))
    }
  }

  test("SPARK-54812: caching dataframe created from ALTER TABLE shouldn't re-execute the command") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (c1 int) USING foo")
      sql(s"INSERT INTO $t VALUES (1), (2)")

      // Add a column via ALTER TABLE
      val alterDf = sql(s"ALTER TABLE $t ADD COLUMN c2 string")

      // Verify the column was added
      assert(spark.table(t).schema.fieldNames.toSeq == Seq("c1", "c2"))

      // Caching the DataFrame created from ALTER TABLE should not re-execute the command.
      // If it did, it would fail because the column already exists.
      alterDf.cache()

      // Schema should still have the same columns (not duplicated)
      assert(spark.table(t).schema.fieldNames.toSeq == Seq("c1", "c2"))

      // The cached result should be empty (ALTER TABLE returns no rows)
      checkAnswer(alterDf, Seq.empty)
    }
  }

  test("SPARK-54812: caching dataframe created from DROP TABLE shouldn't re-execute the command") {
    val t = "testcat.ns1.ns2.tbl"
    sql(s"CREATE TABLE $t (c1 int, c2 string) USING foo")
    sql(s"INSERT INTO $t VALUES (1, 'a'), (2, 'b')")

    // Drop the table
    val dropDf = sql(s"DROP TABLE $t")

    // Verify the table no longer exists
    assert(!spark.catalog.tableExists(t))

    // Caching the DataFrame created from DROP TABLE should not re-execute the command.
    // If it did, it would fail with NoSuchTableException.
    dropDf.cache()

    // The cached result should be empty (DROP TABLE returns no rows)
    checkAnswer(dropDf, Seq.empty)
  }

  test("SPARK-54812: DESCRIBE TABLE v2 cache should be a no-op") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (c1 int, c2 string) USING foo")

      // Create describe DataFrame but don't cache yet
      val describeDf = sql(s"DESCRIBE TABLE $t")

      // add column c3
      sql(s"ALTER TABLE $t ADD COLUMN c3 double")

      describeDf.cache()

      // Verify describe shows schema at the initialization of describeDf
      val cachedColumns = describeDf.select("col_name").collect().map(_.getString(0)).toSet
      assert(cachedColumns.contains("c1"))
      assert(cachedColumns.contains("c2"))
      assert(!cachedColumns.contains("c3"), "Cached DESCRIBE should reflect c3 added before cache")

      // A fresh DESCRIBE TABLE call should show the latest schema (with c3)
      val freshDescribeDf = sql(s"DESCRIBE TABLE $t")
      val freshColumns = freshDescribeDf.select("col_name").collect().map(_.getString(0)).toSet
      assert(freshColumns.contains("c1"))
      assert(freshColumns.contains("c2"))
      assert(freshColumns.contains("c3"))
    }
  }

  private def pinTable(catalogName: String, ident: Identifier, version: String): Unit = {
    catalog(catalogName) match {
      case inMemory: BasicInMemoryTableCatalog => inMemory.pinTable(ident, version)
      case _ => fail(s"can't pin $ident in $catalogName")
    }
  }

  test("CTAS/RTAS should trigger two query executions") {
    // CTAS/RTAS triggers 2 query executions:
    // 1. The outer CTAS/RTAS command execution
    // 2. The inner AppendData/OverwriteByExpression execution
    var executionCount = 0
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        executionCount += 1
      }
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
    }

    try {
      // drain listener bus before registering the listener.
      sparkContext.listenerBus.waitUntilEmpty()
      spark.listenerManager.register(listener)
      val t = "testcat.ns1.ns2.tbl"
      withTable(t) {
        // Test CTAS (CreateTableAsSelect)
        executionCount = 0
        sql(s"CREATE TABLE $t USING foo AS SELECT 1 as id, 'a' as data")
        sparkContext.listenerBus.waitUntilEmpty()
        assert(executionCount == 2,
          s"CTAS should trigger 2 executions, got $executionCount")

        // Test RTAS (ReplaceTableAsSelect)
        executionCount = 0
        sql(s"CREATE OR REPLACE TABLE $t USING foo AS SELECT 2 as id, 'b' as data")
        sparkContext.listenerBus.waitUntilEmpty()
        assert(executionCount == 2,
          s"RTAS should trigger 2 executions, got $executionCount")
      }
    } finally {
      spark.listenerManager.unregister(listener)
    }
  }

  test("withSchemaEvolution: saveAsTable append evolves the table schema to add a new column") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint) USING $v2Format")
      val df = Seq((1L, "a")).toDF("id", "data")

      df.write.mode("append").format(v2Format).withSchemaEvolution().saveAsTable(t)

      assert(SchemaUtils.clearFieldIds(spark.table(t).schema) ===
        new StructType().add("id", LongType).add("data", StringType))
      checkAnswer(spark.table(t), Seq(Row(1L, "a")))
    }
  }

  test("withSchemaEvolution: insertInto evolves the table schema to add a new column") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint) USING $v2Format")
      val df = Seq((1L, "a")).toDF("id", "data")

      df.write.format(v2Format).withSchemaEvolution().insertInto(t)

      assert(SchemaUtils.clearFieldIds(spark.table(t).schema) ===
        new StructType().add("id", LongType).add("data", StringType))
      checkAnswer(spark.table(t), Seq(Row(1L, "a")))
    }
  }

  test("withSchemaEvolution: insertInto Overwrite evolves the table schema") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint) USING $v2Format")
      val df = Seq((1L, "a")).toDF("id", "data")

      df.write.mode("overwrite").format(v2Format).withSchemaEvolution().insertInto(t)

      assert(SchemaUtils.clearFieldIds(spark.table(t).schema) ===
        new StructType().add("id", LongType).add("data", StringType))
      checkAnswer(spark.table(t), Seq(Row(1L, "a")))
    }
  }

  test("withSchemaEvolution: dynamic partition overwrite evolves the table schema") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t (id bigint) USING $v2Format PARTITIONED BY (id)")
      withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key ->
          SQLConf.PartitionOverwriteMode.DYNAMIC.toString) {
        Seq((1L, "a")).toDF("id", "data")
          .write.mode("overwrite").format(v2Format).withSchemaEvolution().insertInto(t)

        assert(SchemaUtils.clearFieldIds(spark.table(t).schema) ===
          new org.apache.spark.sql.types.StructType()
            .add("id", org.apache.spark.sql.types.LongType)
            .add("data", StringType))
        checkAnswer(spark.table(t), Seq(Row(1L, "a")))
      }
    }
  }

  test("withSchemaEvolution: saveAsTable Overwrite with existing table fails with REPLACE") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      sql(s"CREATE TABLE $t USING $v2Format AS SELECT 0L id, 'z' data")
      checkError(
        exception = intercept[AnalysisException] {
          Seq((1L, "a")).toDF("id", "data")
            .write.mode("overwrite").format(v2Format).withSchemaEvolution().saveAsTable(t)
        },
        condition = "UNSUPPORTED_SCHEMA_EVOLUTION.REPLACE_TABLE",
        parameters = Map.empty)
    }
  }

  test("withSchemaEvolution: saveAsTable Overwrite with missing table fails with REPLACE") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      checkError(
        exception = intercept[AnalysisException] {
          Seq((1L, "a")).toDF("id", "data")
            .write.mode("overwrite").format(v2Format).withSchemaEvolution().saveAsTable(t)
        },
        condition = "UNSUPPORTED_SCHEMA_EVOLUTION.REPLACE_TABLE",
        parameters = Map.empty)
    }
  }

  test("withSchemaEvolution: saveAsTable ErrorIfExists/Ignore fails with CREATE_TABLE") {
    val t = "testcat.ns1.ns2.tbl"
    withTable(t) {
      val df = Seq((1L, "a")).toDF("id", "data")
      checkError(
        exception = intercept[AnalysisException] {
          df.write.format(v2Format).withSchemaEvolution().saveAsTable(t)
        },
        condition = "UNSUPPORTED_SCHEMA_EVOLUTION.CREATE_TABLE",
        parameters = Map.empty)

      checkError(
        exception = intercept[AnalysisException] {
          df.write.mode("ignore").format(v2Format).withSchemaEvolution().saveAsTable(t)
        },
        condition = "UNSUPPORTED_SCHEMA_EVOLUTION.CREATE_TABLE",
        parameters = Map.empty)
    }
  }

  test("withSchemaEvolution: save/saveAsTable/insertInto to a V1 source/table fail") {
    withTempPath { p =>
      val path = p.getCanonicalPath
      // V1 file-based source (parquet) - no V2 batch write, falls back to V1.
      checkError(
        exception = intercept[AnalysisException] {
          Seq((1L, "a")).toDF("id", "data")
            .write.format("parquet").withSchemaEvolution().save(path)
        },
        condition = "UNSUPPORTED_SCHEMA_EVOLUTION.V1_TABLE",
        parameters = Map.empty)
    }

    withTable("v1_table") {
      sql("CREATE TABLE v1_table (id bigint, data string) USING parquet")
      val df = Seq((1L, "a")).toDF("id", "data")

      checkError(
        exception = intercept[AnalysisException] {
          df.write.mode("append").withSchemaEvolution().saveAsTable("v1_table")
        },
        condition = "UNSUPPORTED_SCHEMA_EVOLUTION.V1_TABLE",
        parameters = Map.empty)

      checkError(
        exception = intercept[AnalysisException] {
          df.write.withSchemaEvolution().insertInto("v1_table")
        },
        condition = "UNSUPPORTED_SCHEMA_EVOLUTION.V1_TABLE",
        parameters = Map.empty)
    }
  }

  private def checkGenerationExpressions(
      columns: Array[Column],
      expectedGenerationExprs: Array[GenerationExpression]): Unit = {
    assert(columns.length == expectedGenerationExprs.length)

    columns.zip(expectedGenerationExprs).foreach {
      case (column, expectedGenExpr) =>
        assert(
          compareGenerationExpression(column.columnGenerationExpression(), expectedGenExpr),
          s"Generation expression mismatch for column '${column.toString}': " +
            s"expected $expectedGenExpr but found ${column.columnGenerationExpression}")
    }
  }

  private def compareGenerationExpression(
      left: GenerationExpression,
      right: GenerationExpression): Boolean = {
    (left, right) match {
      case (null, null) => true
      case (null, _) | (_, null) => false
      case _ => left.getSql == right.getSql && left.getExpression == right.getExpression
    }
  }
}
