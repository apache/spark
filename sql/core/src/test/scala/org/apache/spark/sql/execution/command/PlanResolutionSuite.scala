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

package org.apache.spark.sql.execution.command

import java.net.URI
import java.util.Collections

import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, when}
import org.mockito.invocation.InvocationOnMock

import org.apache.spark.{SparkRuntimeException, SparkUnsupportedOperationException}
import org.apache.spark.sql.{AnalysisException, Row, SaveMode}
import org.apache.spark.sql.catalyst.{AliasIdentifier, CatalystTypeConverters, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{AnalysisContext, AnalysisTest, Analyzer, AsOfVersion, CreateTableHelper, DescribeCommandHelper, EmptyFunctionRegistry, KeepLegacyOutputs, NoSuchTableException, RelationCache, RelationResolution, ResolvedFieldName, ResolvedFieldPosition, ResolvedIdentifier, ResolvedNamespace, ResolvedTable, ResolvedTempView, ResolveSessionCatalog, RowLevelAssignmentResolution, ShowCommandHelper, TimeTravelSpec, UnresolvedAttribute, UnresolvedFieldPosition, UnresolvedInlineTable, UnresolvedNamespace, UnresolvedPartitionSpec, UnresolvedRelation, UnresolvedSubqueryColumnAliases, UnresolvedTable}
import org.apache.spark.sql.catalyst.catalog.{BucketSpec, CatalogStorageFormat, CatalogTable, CatalogTableType, InMemoryCatalog, SessionCatalog, TempVariableManager}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, CaseWhen, Cast, CreateArray, CreateMap, CreateNamedStruct, EqualTo, Expression, GetStructField, If, InSubquery, IntegerLiteral, ListQuery, Literal, StringLiteral}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.{AlterColumns, AlterColumnSpec, AnalysisOnlyCommand, AppendData, Assignment, CreateTable, CreateTableAsSelect, DefaultValueExpression, DeleteAction, DeleteFromTable, DescribeNamespace, DescribeRelation, DescribeTablePartition, DropTable, InsertAction, InsertIntoStatement, LocalRelation, LogicalPlan, MergeIntoTable, OneRowRelation, OverwriteByExpression, OverwritePartitionsDynamic, Project, ReplaceTable, ReplaceTableAsSelect, SetTableLocation, SetTableProperties, ShowColumns, ShowCreateTable, ShowFunctions, ShowPartitions, ShowTablePartition, ShowTableProperties, ShowTables, ShowTablesExtended, ShowViews, SubqueryAlias, TableSpec, UnsetTableProperties, UpdateAction, UpdateTable}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.TypeUtils.toSQLId
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connector.FakeV2Provider
import org.apache.spark.sql.connector.catalog.{CatalogManager, Column, ColumnDefaultValue, Identifier, SupportsDelete, Table, TableCapability, TableCatalog, TableChange, TableContext, TableWritePrivilege, V1Table, WriteDistributionMode}
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.connector.expressions.{FieldReference, LiteralValue, NullOrdering, SortDirection, Transform}
import org.apache.spark.sql.connector.expressions.LogicalExpressions.{bucket, sort}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.datasources.{CreateTable => CreateTableV1}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.{HiveSerDe, SQLConf}
import org.apache.spark.sql.internal.SQLConf.{PARTITION_OVERWRITE_MODE, PartitionOverwriteMode}
import org.apache.spark.sql.sources.SimpleScanSource
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, BooleanType, CharType, DataType, DoubleType, IntegerType, LongType, MapType, StringType, StructField, StructType, VarcharType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.unsafe.types.UTF8String

class PlanResolutionSuite extends SharedSparkSession with AnalysisTest {
  private def parsePlan(statement: String) = spark.sessionState.sqlParser.parsePlan(statement)

  private val v1Format = classOf[SimpleScanSource].getName
  private val v2Format = classOf[FakeV2Provider].getName

  private val table: Table = {
    val t = mock(classOf[SupportsDelete])
    when(t.name()).thenReturn("tab")
    when(t.columns()).thenReturn(
      Array(Column.create("i", IntegerType), Column.create("s", StringType)))
    when(t.partitioning()).thenReturn(Array.empty[Transform])
    t
  }

  private val table1: Table = {
    val t = mock(classOf[Table])
    when(t.columns()).thenReturn(
      Array(Column.create("s", StringType), Column.create("i", IntegerType)))
    when(t.partitioning()).thenReturn(Array.empty[Transform])
    t
  }

  private val table2: Table = {
    val t = mock(classOf[Table])
    when(t.columns()).thenReturn(
      Array(Column.create("i", IntegerType), Column.create("x", StringType, false)))
    when(t.partitioning()).thenReturn(Array.empty[Transform])
    when(t.name()).thenReturn("tab2")
    t
  }

  private val tableWithAcceptAnySchemaCapability: Table = {
    val t = mock(classOf[Table])
    when(t.name()).thenReturn("v2TableWithAcceptAnySchemaCapability")
    when(t.columns()).thenReturn(Array(Column.create("i", IntegerType)))
    when(t.capabilities()).thenReturn(Collections.singleton(TableCapability.ACCEPT_ANY_SCHEMA))
    t
  }

  private val charVarcharTable: Table = {
    val t = mock(classOf[Table])
    when(t.columns()).thenReturn(
      Array(Column.create("c1", CharType(5)), Column.create("c2", VarcharType(5))))
    when(t.partitioning()).thenReturn(Array.empty[Transform])
    t
  }

  private val defaultValues: Table = {
    val t = mock(classOf[Table])
    val default1 = new ColumnDefaultValue("true", LiteralValue(true, BooleanType))
    val default2 = new ColumnDefaultValue("42", LiteralValue(42, IntegerType))
    when(t.columns()).thenReturn(Array(
      Column.create("i", BooleanType, true, null, default1, null),
      Column.create("s", IntegerType, true, null, default2, null)))
    when(t.partitioning()).thenReturn(Array.empty[Transform])
    t
  }

  private val defaultValues2: Table = {
    val t = mock(classOf[Table])
    val default = new ColumnDefaultValue(
      "'abc'", LiteralValue(UTF8String.fromString("abc"), StringType))
    when(t.columns()).thenReturn(Array(
      Column.create("i", StringType),
      Column.create("e", StringType, true, null, default, null)))
    when(t.partitioning()).thenReturn(Array.empty[Transform])
    t
  }

  private val tableWithColumnNamedDefault: Table = {
    val t = mock(classOf[Table])
    when(t.columns()).thenReturn(Array(
      Column.create("s", StringType),
      Column.create("default", StringType)))
    when(t.partitioning()).thenReturn(Array.empty[Transform])
    t
  }

  private def createV1TableMock(
      ident: Identifier,
      provider: String = v1Format,
      tableType: CatalogTableType = CatalogTableType.MANAGED): V1Table = {
    import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
    val t = mock(classOf[CatalogTable])
    when(t.schema).thenReturn(new StructType()
      .add("i", "int")
      .add("s", "string")
      .add("point", new StructType().add("x", "int").add("y", "int")))
    when(t.tableType).thenReturn(tableType)
    // Mockito returns false for unstubbed Boolean methods, so analyzer code paths that
    // dispatch through `CatalogTable.isViewLike` (e.g. `RelationResolution.lookupTableOrView`'s v1
    // session-catalog branch) would misclassify a mocked VIEW fixture as a table. Stub
    // the method to compute from the just-stubbed `tableType` so any view-like type
    // (VIEW today, METRIC_VIEW or future kinds) resolves correctly.
    when(t.isViewLike).thenReturn(CatalogTable.isViewLike(tableType))
    when(t.provider).thenReturn(Some(provider))
    when(t.identifier).thenReturn(
      ident.asTableIdentifier.copy(catalog = Some(SESSION_CATALOG_NAME)))
    when(t.storage).thenReturn(CatalogStorageFormat.empty)
    when(t.properties).thenReturn(Map.empty)
    when(t.comment).thenReturn(None)
    when(t.collation).thenReturn(None)
    if (tableType == CatalogTableType.VIEW) {
      // Stub the view-only fields that resolution reads through `V1View.builderFrom`.
      // Mockito returns `null` for unstubbed Object methods, which would NPE the moment
      // builderFrom calls `.getOrElse` / `.asJava` / `.toArray` on a null Option/Seq/Map.
      when(t.viewText).thenReturn(None)
      when(t.viewCatalogAndNamespace).thenReturn(Seq.empty)
      when(t.viewSQLConfigs).thenReturn(Map.empty)
      when(t.viewQueryColumnNames).thenReturn(Seq.empty)
    }
    V1Table(t)
  }

  private val testCat: TableCatalog = {
    val newCatalog = mock(classOf[TableCatalog])
    when(newCatalog.loadTable(any())).thenAnswer((invocation: InvocationOnMock) => {
      invocation.getArguments()(0).asInstanceOf[Identifier].name match {
        case "tab" => table
        case "tab1" => table1
        case "tab2" => table2
        case "charvarchar" => charVarcharTable
        case "defaultvalues" => defaultValues
        case "defaultvalues2" => defaultValues2
        case "tablewithcolumnnameddefault" => tableWithColumnNamedDefault
        case "v2TableWithAcceptAnySchemaCapability" => tableWithAcceptAnySchemaCapability
        case name => throw new NoSuchTableException(Seq(name))
      }
    })
    when(newCatalog.loadTable(any(), any[String]())).thenAnswer((invocation: InvocationOnMock) => {
      val ident = invocation.getArguments()(0).asInstanceOf[Identifier]
      val version = invocation.getArguments()(1).asInstanceOf[String]
      (ident.name, version) match {
        case ("tab", "v1" | "v2") => table
        case ("tab", _) => throw new RuntimeException("Unknown version: " + version)
        case _ => throw new NoSuchTableException(Seq(ident.name))
      }
    })
    when(newCatalog.loadTable(any(), any[java.util.Set[TableWritePrivilege]]()))
      .thenCallRealMethod()
    // The options-aware overload runs the real default dispatch, which delegates to the
    // stubbed overloads above.
    when(newCatalog.loadTable(any(), any[TableContext](), any[CaseInsensitiveStringMap]()))
      .thenCallRealMethod()
    when(newCatalog.name()).thenReturn("testcat")
    newCatalog
  }

  private val v2SessionCatalog: TableCatalog = {
    val newCatalog = mock(classOf[TableCatalog])
    when(newCatalog.loadTable(any())).thenAnswer((invocation: InvocationOnMock) => {
      val ident = invocation.getArguments()(0).asInstanceOf[Identifier]
      ident.name match {
        case "v1Table" | "v1Table1" => createV1TableMock(ident)
        case "v1HiveTable" => createV1TableMock(ident, provider = "hive")
        case "v2Table" => table
        case "v2Table1" => table1
        case "view" => createV1TableMock(ident, tableType = CatalogTableType.VIEW)
        case name => throw new NoSuchTableException(Seq(name))
      }
    })
    when(newCatalog.loadTable(any(), any[java.util.Set[TableWritePrivilege]]()))
      .thenCallRealMethod()
    // The options-aware overload runs the real default dispatch, which delegates to the
    // stubbed overloads above.
    when(newCatalog.loadTable(any(), any[TableContext](), any[CaseInsensitiveStringMap]()))
      .thenCallRealMethod()
    when(newCatalog.name()).thenReturn(CatalogManager.SESSION_CATALOG_NAME)
    newCatalog
  }

  private val v1SessionCatalog: SessionCatalog = new SessionCatalog(
    new InMemoryCatalog,
    EmptyFunctionRegistry,
    new SQLConf().copy(SQLConf.CASE_SENSITIVE -> true))
  createTempView(v1SessionCatalog, "v", LocalRelation(Nil), false)

  private val tempVariableManager = new TempVariableManager

  private val catalogManagerWithDefault = {
    val manager = mock(classOf[CatalogManager])
    when(manager.catalog(any())).thenAnswer((invocation: InvocationOnMock) => {
      invocation.getArguments()(0).asInstanceOf[String] match {
        case "testcat" =>
          testCat
        case CatalogManager.SESSION_CATALOG_NAME =>
          v2SessionCatalog
        case name => throw QueryExecutionErrors.catalogNotFoundError(name)
      }
    })
    when(manager.currentCatalog).thenReturn(testCat)
    when(manager.currentNamespace).thenReturn(Array.empty[String])
    when(manager.v1SessionCatalog).thenReturn(v1SessionCatalog)
    when(manager.tempVariableManager).thenReturn(tempVariableManager)
    when(manager.sessionPathEntries).thenReturn(None)
    val defaultPath = SQLConf.get.resolutionSearchPath(Seq(testCat.name()))
    when(manager.sqlResolutionPathEntries(
      any[String], any[Seq[String]], any[String], any[Seq[String]]))
      .thenReturn(defaultPath)
    when(manager.sqlResolutionPathEntries(any[String], any[Seq[String]]))
      .thenReturn(defaultPath)
    when(manager.resolutionPathEntriesForAnalysis(
      any[Option[Seq[Seq[String]]]], any[Seq[String]]))
      .thenReturn(defaultPath)
    manager
  }

  private val catalogManagerWithoutDefault = {
    val manager = mock(classOf[CatalogManager])
    when(manager.catalog(any())).thenAnswer((invocation: InvocationOnMock) => {
      invocation.getArguments()(0).asInstanceOf[String] match {
        case "testcat" =>
          testCat
        case CatalogManager.SESSION_CATALOG_NAME =>
          v2SessionCatalog
        case name => throw QueryExecutionErrors.catalogNotFoundError(name)
      }
    })
    when(manager.currentCatalog).thenReturn(v2SessionCatalog)
    when(manager.currentNamespace).thenReturn(Array("default"))
    when(manager.v1SessionCatalog).thenReturn(v1SessionCatalog)
    when(manager.tempVariableManager).thenReturn(tempVariableManager)
    when(manager.sessionPathEntries).thenReturn(None)
    val defaultPath2 = SQLConf.get.resolutionSearchPath(
      (v2SessionCatalog.name() +: Array("default")).toSeq)
    when(manager.sqlResolutionPathEntries(
      any[String], any[Seq[String]], any[String], any[Seq[String]]))
      .thenReturn(defaultPath2)
    when(manager.sqlResolutionPathEntries(any[String], any[Seq[String]]))
      .thenReturn(defaultPath2)
    when(manager.resolutionPathEntriesForAnalysis(
      any[Option[Seq[Seq[String]]]], any[Seq[String]]))
      .thenReturn(defaultPath2)
    manager
  }

  def parseAndResolve(
      query: String,
      withDefault: Boolean = false,
      checkAnalysis: Boolean = false): LogicalPlan = {
    val catalogManager = if (withDefault) {
      catalogManagerWithDefault
    } else {
      catalogManagerWithoutDefault
    }
    val analyzer = new Analyzer(catalogManager) {
      override val extendedResolutionRules: Seq[Rule[LogicalPlan]] = Seq(
        new ResolveSessionCatalog(this.catalogManager))
    }
    // We don't check analysis here by default, as we expect the plan to be unresolved
    // such as `CreateTable`.
    val analyzed = analyzer.execute(parsePlan(query))
    if (checkAnalysis) {
      analyzer.checkAnalysis(analyzed)
    }
    analyzed
  }

  private def parseResolveCompare(query: String, expected: LogicalPlan): Unit =
    comparePlans(parseAndResolve(query), expected, checkAnalysis = true)

  private def extractTableDesc(sql: String): (CatalogTable, Boolean) = {
    parseAndResolve(sql).collect {
      case CreateTableV1(tableDesc, mode, _) => (tableDesc, mode == SaveMode.Ignore)
    }.head
  }

  private def assertUnsupported(
      sql: String,
      parameters: Map[String, String],
      context: ExpectedContext): Unit = {
    checkError(
      exception = intercept[ParseException] {
        parsePlan(sql)
      },
      condition = "_LEGACY_ERROR_TEMP_0035",
      parameters = parameters,
      context = context
    )
  }

  test("create table preprocessing preserves table metadata while normalizing column names") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val partition = StructField("Part", IntegerType)
      val value = StructField("Value", IntegerType)
      val table = CatalogTable(
        identifier = TableIdentifier("table", Some("default")),
        tableType = CatalogTableType.EXTERNAL,
        storage = CatalogStorageFormat.empty.copy(locationUri = Some(new URI("file:/table"))),
        schema = StructType(Seq(partition, value)),
        provider = Some("parquet"),
        partitionColumnNames = Seq("part"),
        bucketSpec = Some(BucketSpec(4, Seq("VALUE"), Seq("value"))),
        properties = Map("createdBy" -> "user"),
        comment = Some("table comment"),
        createTime = 123L,
        lastAccessTime = 456L)
      val create = CreateTableV1(table, SaveMode.Ignore, None)

      val normalized = CreateTableHelper.normalizeCreateTableWithoutQuery(create)

      assert(normalized == create.copy(tableDesc = table.copy(
        schema = StructType(Seq(value, partition)),
        partitionColumnNames = Seq("Part"),
        bucketSpec = Some(BucketSpec(4, Seq("Value"), Seq("Value"))))))
    }
  }

  test("create table - with partitioned by") {
    val query = "CREATE TABLE my_tab(a INT comment 'test', b STRING) " +
        "USING parquet PARTITIONED BY (a)"

    val expectedTableDesc = CatalogTable(
      identifier = TableIdentifier("my_tab", Some("default"), Some(SESSION_CATALOG_NAME)),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = new StructType()
          .add("a", IntegerType, nullable = true, "test")
          .add("b", StringType),
      provider = Some("parquet"),
      partitionColumnNames = Seq("a")
    )

    parseAndResolve(query) match {
      case CreateTableV1(tableDesc, _, None) =>
        assert(tableDesc == expectedTableDesc.copy(createTime = tableDesc.createTime))
      case other =>
        fail(s"Expected to parse ${classOf[CreateTableCommand].getClass.getName} from query," +
            s"got ${other.getClass.getName}: $query")
    }
  }

  test("create table - partitioned by transforms") {
    val transforms = Seq("years(ts)", "months(ts)", "days(ts)", "hours(ts)", "foo(a, 'bar', 34)")
    transforms.foreach { transform =>
      val query =
        s"""
           |CREATE TABLE my_tab(a INT, b STRING) USING parquet
           |PARTITIONED BY ($transform)
           """.stripMargin
      checkError(
        exception = intercept[SparkUnsupportedOperationException] {
          parseAndResolve(query)
        },
        condition = "UNSUPPORTED_PARTITION_TRANSFORM",
        parameters = Map("transform" -> toSQLId(transform)))
    }
  }

  test("create table - partitioned by multiple bucket transforms") {
    val transforms = Seq("bucket(32, b), sorted_bucket(b, 32, c)")
    transforms.foreach { transform =>
      val query =
        s"""
           |CREATE TABLE my_tab(a INT, b STRING, c String) USING parquet
           |PARTITIONED BY ($transform)
           """.stripMargin
      checkError(
        exception = intercept[SparkUnsupportedOperationException] {
          parseAndResolve(query)
        },
        condition = "UNSUPPORTED_FEATURE.MULTIPLE_BUCKET_TRANSFORMS",
        parameters = Map.empty)
    }
  }

  test("create table - with bucket") {
    val query = "CREATE TABLE my_tab(a INT, b STRING) USING parquet " +
        "CLUSTERED BY (a) SORTED BY (b) INTO 5 BUCKETS"

    val expectedTableDesc = CatalogTable(
      identifier = TableIdentifier("my_tab", Some("default"), Some(SESSION_CATALOG_NAME)),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = new StructType().add("a", IntegerType).add("b", StringType),
      provider = Some("parquet"),
      bucketSpec = Some(BucketSpec(5, Seq("a"), Seq("b")))
    )

    parseAndResolve(query) match {
      case CreateTableV1(tableDesc, _, None) =>
        assert(tableDesc == expectedTableDesc.copy(createTime = tableDesc.createTime))
      case other =>
        fail(s"Expected to parse ${classOf[CreateTableCommand].getClass.getName} from query," +
            s"got ${other.getClass.getName}: $query")
    }
  }

  test("create table - with comment") {
    val sql = "CREATE TABLE my_tab(a INT, b STRING) USING parquet COMMENT 'abc'"

    val expectedTableDesc = CatalogTable(
      identifier = TableIdentifier("my_tab", Some("default"), Some(SESSION_CATALOG_NAME)),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = new StructType().add("a", IntegerType).add("b", StringType),
      provider = Some("parquet"),
      comment = Some("abc"))

    parseAndResolve(sql) match {
      case CreateTableV1(tableDesc, _, None) =>
        assert(tableDesc == expectedTableDesc.copy(createTime = tableDesc.createTime))
      case other =>
        fail(s"Expected to parse ${classOf[CreateTableCommand].getClass.getName} from query," +
            s"got ${other.getClass.getName}: $sql")
    }
  }

  test("create table - with table properties") {
    val sql = "CREATE TABLE my_tab(a INT, b STRING) USING parquet TBLPROPERTIES('test' = 'test')"

    val expectedTableDesc = CatalogTable(
      identifier = TableIdentifier("my_tab", Some("default"), Some(SESSION_CATALOG_NAME)),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = new StructType().add("a", IntegerType).add("b", StringType),
      provider = Some("parquet"),
      properties = Map("test" -> "test"))

    parseAndResolve(sql) match {
      case CreateTableV1(tableDesc, _, None) =>
        assert(tableDesc == expectedTableDesc.copy(createTime = tableDesc.createTime))
      case other =>
        fail(s"Expected to parse ${classOf[CreateTableCommand].getClass.getName} from query," +
            s"got ${other.getClass.getName}: $sql")
    }
  }

  test("create table - with location") {
    val v1 = "CREATE TABLE my_tab(a INT, b STRING) USING parquet LOCATION '/tmp/file'"

    val expectedTableDesc = CatalogTable(
      identifier = TableIdentifier("my_tab", Some("default"), Some(SESSION_CATALOG_NAME)),
      tableType = CatalogTableType.EXTERNAL,
      storage = CatalogStorageFormat.empty.copy(locationUri = Some(new URI("/tmp/file"))),
      schema = new StructType().add("a", IntegerType).add("b", StringType),
      provider = Some("parquet"))

    parseAndResolve(v1) match {
      case CreateTableV1(tableDesc, _, None) =>
        assert(tableDesc == expectedTableDesc.copy(createTime = tableDesc.createTime))
      case other =>
        fail(s"Expected to parse ${classOf[CreateTableCommand].getClass.getName} from query," +
            s"got ${other.getClass.getName}: $v1")
    }

    val v2 =
      """CREATE TABLE my_tab(a INT, b STRING)
        |USING parquet
        |OPTIONS (path '/tmp/file')
        |LOCATION '/tmp/file'""".stripMargin
    checkError(
      exception = intercept[ParseException] {
        parseAndResolve(v2)
      },
      condition = "DUPLICATE_TABLE_PATH",
      sqlState = "42613",
      parameters = Map("pathOne" -> "/tmp/file", "pathTwo" -> "/tmp/file"),
      context = ExpectedContext(
        fragment = v2,
        start = 0,
        stop = 97))
  }

  test("create table - byte length literal table name") {
    val sql = "CREATE TABLE 1m.2g(a INT) USING parquet"

    val expectedTableDesc = CatalogTable(
      identifier = TableIdentifier("2g", Some("1m"), Some(SESSION_CATALOG_NAME)),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = new StructType().add("a", IntegerType),
      provider = Some("parquet"))

    parseAndResolve(sql) match {
      case CreateTableV1(tableDesc, _, None) =>
        assert(tableDesc == expectedTableDesc.copy(createTime = tableDesc.createTime))
      case other =>
        fail(s"Expected to parse ${classOf[CreateTableCommand].getClass.getName} from query," +
            s"got ${other.getClass.getName}: $sql")
    }
  }

  test("support for other types in OPTIONS") {
    val sql =
      """
        |CREATE TABLE table_name USING json
        |OPTIONS (a 1, b 0.1, c TRUE)
      """.stripMargin

    val expectedTableDesc = CatalogTable(
      identifier = TableIdentifier("table_name", Some("default"), Some(SESSION_CATALOG_NAME)),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty.copy(
        properties = Map("a" -> "1", "b" -> "0.1", "c" -> "true")
      ),
      schema = new StructType,
      provider = Some("json")
    )

    parseAndResolve(sql) match {
      case CreateTableV1(tableDesc, _, None) =>
        assert(tableDesc == expectedTableDesc.copy(createTime = tableDesc.createTime))
      case other =>
        fail(s"Expected to parse ${classOf[CreateTableCommand].getClass.getName} from query," +
            s"got ${other.getClass.getName}: $sql")
    }
  }

  test("Test CTAS against data source tables") {
    val s1 =
      """
        |CREATE TABLE IF NOT EXISTS mydb.page_view
        |USING parquet
        |COMMENT 'This is the staging page view table'
        |LOCATION '/user/external/page_view'
        |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
        |AS SELECT * FROM src
      """.stripMargin

    val s2 =
      """
        |CREATE TABLE IF NOT EXISTS mydb.page_view
        |USING parquet
        |LOCATION '/user/external/page_view'
        |COMMENT 'This is the staging page view table'
        |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
        |AS SELECT * FROM src
      """.stripMargin

    val s3 =
      """
        |CREATE TABLE IF NOT EXISTS mydb.page_view
        |USING parquet
        |COMMENT 'This is the staging page view table'
        |LOCATION '/user/external/page_view'
        |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
        |AS SELECT * FROM src
      """.stripMargin

    checkParsing(s1)
    checkParsing(s2)
    checkParsing(s3)

    def checkParsing(sql: String): Unit = {
      val (desc, exists) = extractTableDesc(sql)
      assert(exists)
      assert(desc.identifier.catalog.contains(SESSION_CATALOG_NAME))
      assert(desc.identifier.database.contains("mydb"))
      assert(desc.identifier.table == "page_view")
      assert(desc.storage.locationUri.contains(new URI("/user/external/page_view")))
      assert(desc.schema.isEmpty) // will be populated later when the table is actually created
      assert(desc.comment.contains("This is the staging page view table"))
      assert(desc.viewText.isEmpty)
      assert(desc.viewCatalogAndNamespace.isEmpty)
      assert(desc.viewQueryColumnNames.isEmpty)
      assert(desc.partitionColumnNames.isEmpty)
      assert(desc.provider.contains("parquet"))
      assert(desc.properties == Map("p1" -> "v1", "p2" -> "v2"))
    }
  }

  test("Test v2 CreateTable with known catalog in identifier") {
    val sql =
      s"""
         |CREATE TABLE IF NOT EXISTS testcat.mydb.table_name (
         |    id bigint,
         |    description string,
         |    point struct<x: double, y: double>)
         |USING parquet
         |COMMENT 'table comment'
         |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
         |OPTIONS (path 's3://bucket/path/to/data', other 20)
      """.stripMargin

    parseAndResolve(sql) match {
      case create: CreateTable =>
        assert(create.name.asInstanceOf[ResolvedIdentifier].catalog.name == "testcat")
        assert(create.name.asInstanceOf[ResolvedIdentifier].identifier.toString ==
          "mydb.table_name")
        assert(create.tableSchema == new StructType()
            .add("id", LongType)
            .add("description", StringType)
            .add("point", new StructType().add("x", DoubleType).add("y", DoubleType)))
        assert(create.partitioning.isEmpty)
        assert(create.ignoreIfExists)

      case other =>
        fail(s"Expected to parse ${classOf[CreateTable].getName} from query," +
            s"got ${other.getClass.getName}: $sql")
    }
  }

  test("Test v2 CreateTable with default catalog") {
    val sql =
      s"""
         |CREATE TABLE IF NOT EXISTS mydb.table_name (
         |    id bigint,
         |    description string,
         |    point struct<x: double, y: double>)
         |USING parquet
         |COMMENT 'table comment'
         |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
         |OPTIONS (path 's3://bucket/path/to/data', other 20)
      """.stripMargin

    parseAndResolve(sql, withDefault = true) match {
      case create: CreateTable =>
        assert(create.name.asInstanceOf[ResolvedIdentifier].catalog.name == "testcat")
        assert(create.name.asInstanceOf[ResolvedIdentifier].identifier.toString ==
          "mydb.table_name")
        assert(create.tableSchema == new StructType()
            .add("id", LongType)
            .add("description", StringType)
            .add("point", new StructType().add("x", DoubleType).add("y", DoubleType)))
        assert(create.partitioning.isEmpty)
        assert(create.ignoreIfExists)

      case other =>
        fail(s"Expected to parse ${classOf[CreateTable].getName} from query," +
            s"got ${other.getClass.getName}: $sql")
    }
  }

  test("Test v2 CreateTable with data source v2 provider and no default") {
    val sql =
      s"""
         |CREATE TABLE IF NOT EXISTS mydb.page_view (
         |    id bigint,
         |    description string,
         |    point struct<x: double, y: double>)
         |USING $v2Format
         |COMMENT 'This is the staging page view table'
         |LOCATION '/user/external/page_view'
         |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
      """.stripMargin

    parseAndResolve(sql) match {
      case create: CreateTable =>
        assert(create.name.asInstanceOf[ResolvedIdentifier].catalog.name ==
          CatalogManager.SESSION_CATALOG_NAME)
        assert(create.name.asInstanceOf[ResolvedIdentifier].identifier.toString ==
          "mydb.page_view")
        assert(create.tableSchema == new StructType()
            .add("id", LongType)
            .add("description", StringType)
            .add("point", new StructType().add("x", DoubleType).add("y", DoubleType)))
        assert(create.partitioning.isEmpty)
        assert(create.ignoreIfExists)

      case other =>
        fail(s"Expected to parse ${classOf[CreateTable].getName} from query," +
            s"got ${other.getClass.getName}: $sql")
    }
  }

  test("Test v2 CTAS with known catalog in identifier") {
    val sql =
      s"""
         |CREATE TABLE IF NOT EXISTS testcat.mydb.table_name
         |USING parquet
         |COMMENT 'table comment'
         |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
         |OPTIONS (path 's3://bucket/path/to/data', other 20)
         |AS SELECT * FROM src
      """.stripMargin

    parseAndResolve(sql) match {
      case ctas: CreateTableAsSelect =>
        assert(ctas.name.asInstanceOf[ResolvedIdentifier].catalog.name == "testcat")
        assert(
          ctas.name.asInstanceOf[ResolvedIdentifier].identifier.toString == "mydb.table_name"
        )
        assert(ctas.writeOptions.isEmpty)
        assert(ctas.partitioning.isEmpty)
        assert(ctas.ignoreIfExists)

      case other =>
        fail(s"Expected to parse ${classOf[CreateTableAsSelect].getName} from query," +
            s"got ${other.getClass.getName}: $sql")
    }
  }

  test("Test v2 CTAS with default catalog") {
    val sql =
      s"""
         |CREATE TABLE IF NOT EXISTS mydb.table_name
         |USING parquet
         |COMMENT 'table comment'
         |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
         |OPTIONS (path 's3://bucket/path/to/data', other 20)
         |AS SELECT * FROM src
      """.stripMargin

    parseAndResolve(sql, withDefault = true) match {
      case ctas: CreateTableAsSelect =>
        assert(ctas.name.asInstanceOf[ResolvedIdentifier].catalog.name == "testcat")
        assert(
          ctas.name.asInstanceOf[ResolvedIdentifier].identifier.toString == "mydb.table_name"
        )
        assert(ctas.writeOptions.isEmpty)
        assert(ctas.partitioning.isEmpty)
        assert(ctas.ignoreIfExists)

      case other =>
        fail(s"Expected to parse ${classOf[CreateTableAsSelect].getName} from query," +
            s"got ${other.getClass.getName}: $sql")
    }
  }

  test("Test v2 CTAS with data source v2 provider and no default") {
    val sql =
      s"""
        |CREATE TABLE IF NOT EXISTS mydb.page_view
        |USING $v2Format
        |COMMENT 'This is the staging page view table'
        |LOCATION '/user/external/page_view'
        |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
        |AS SELECT * FROM src
      """.stripMargin

    parseAndResolve(sql) match {
      case ctas: CreateTableAsSelect =>
        assert(ctas.name.asInstanceOf[ResolvedIdentifier].catalog.name ==
          CatalogManager.SESSION_CATALOG_NAME)
        assert(ctas.name.asInstanceOf[ResolvedIdentifier].identifier.toString ==
          "mydb.page_view")
        assert(ctas.writeOptions.isEmpty)
        assert(ctas.partitioning.isEmpty)
        assert(ctas.ignoreIfExists)

      case other =>
        fail(s"Expected to parse ${classOf[CreateTableAsSelect].getName} from query," +
            s"got ${other.getClass.getName}: $sql")
    }
  }

  test("SHOW helpers preserve output attributes and legacy schema configuration") {
    val namespace = ResolvedNamespace(v2SessionCatalog, Seq("db"))
    val tables = ShowTables(namespace, Some("t*"))
    val extended = ShowTablesExtended(namespace, "t*")
    val views = ShowViews(namespace, Some("v*"))
    val functions = ShowFunctions(namespace, userScope = true, systemScope = false,
      pattern = Some("f*"))

    for (useV1 <- Seq(false, true); legacy <- Seq(false, true)) {
      withSQLConf(
        SQLConf.LEGACY_USE_V1_COMMAND.key -> useV1.toString,
        SQLConf.LEGACY_KEEP_COMMAND_OUTPUT_SCHEMA.key -> legacy.toString) {
        val renamedTables = KeepLegacyOutputs.keepLegacyShowTablesOutput(tables)
        val resolvedTables = ShowCommandHelper.rewrite(renamedTables)
        val expectedTables = if (useV1) {
          ShowTablesCommand(Some("db"), Some("t*"), renamedTables.output)
        } else {
          renamedTables
        }
        comparePlans(resolvedTables, expectedTables)
        assert(resolvedTables.output.map(_.exprId) == tables.output.map(_.exprId))
        assert(resolvedTables.output.head.name == (if (legacy) "database" else "namespace"))

        val resolvedExtended = ShowCommandHelper.rewrite(extended)
        assert(resolvedExtended.output.map(_.exprId) == extended.output.map(_.exprId))
        assert(resolvedExtended.output.head.name == (if (legacy) "database" else "namespace"))
        comparePlans(resolvedExtended,
          ShowTablesCommand(Some("db"), Some("t*"), resolvedExtended.output, isExtended = true))
        comparePlans(ShowCommandHelper.rewrite(views),
          ShowViewsCommand("db", Some("v*"), views.output))
        comparePlans(ShowCommandHelper.rewrite(functions),
          ShowFunctionsCommand("db", Some("f*"), true, false, functions.output))
      }
    }
  }

  test("table-targeted SHOW helpers preserve Hive and V1 SHOW CREATE TABLE precedence") {
    val identifier = Identifier.of(Array("db"), "t")
    for {
      provider <- Seq(v1Format, "hive")
      useV1 <- Seq(false, true)
      asSerde <- Seq(false, true)
      hiveAsSerde <- Seq(false, true)
    } {
      withSQLConf(
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key -> "builtin",
        SQLConf.LEGACY_USE_V1_COMMAND.key -> useV1.toString,
        SQLConf.HIVE_TABLE_SHOW_CREATE_TABLE_AS_SERDE.key -> hiveAsSerde.toString) {
        val table = createV1TableMock(identifier, provider)
        val target = ResolvedTable.create(v2SessionCatalog, identifier, table)
        val command = ShowCreateTable(target, asSerde)
        val expected = if (asSerde || (provider == "hive" && hiveAsSerde)) {
          ShowCreateTableAsSerdeCommand(table.catalogTable.identifier, command.output)
        } else if (useV1 || provider == "hive") {
          ShowCreateTableCommand(table.catalogTable.identifier, command.output)
        } else {
          command
        }
        comparePlans(ShowCommandHelper.rewrite(command), expected)
        assert(ShowCommandHelper.rewrite(command).output == command.output)
      }
    }
  }

  test("table-targeted SHOW helpers preserve raw partition specs and output attributes") {
    val identifier = Identifier.of(Array("db"), "t")
    val table = createV1TableMock(identifier)
    val target = ResolvedTable.create(v2SessionCatalog, identifier, table)
    val specification = UnresolvedPartitionSpec(Map("i" -> "01"))
    Seq(false, true).foreach { legacy =>
      withSQLConf(
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key -> "builtin",
        SQLConf.LEGACY_KEEP_COMMAND_OUTPUT_SCHEMA.key -> legacy.toString) {
        val extended = ShowTablePartition(target, specification)
        val rewritten = ShowCommandHelper.rewrite(extended).asInstanceOf[ShowTablesCommand]
        assert(rewritten.partitionSpec == Some(specification.spec))
        assert(rewritten.output.map(_.exprId) == extended.output.map(_.exprId))
        assert(rewritten.output.head.name == (if (legacy) "database" else "namespace"))
        comparePlans(rewritten, ShowTablesCommand(
          Some("db"), Some("t"), rewritten.output, isExtended = true, Some(specification.spec)))
        Seq(None, Some(specification)).foreach { pattern =>
          val command = ShowPartitions(target, pattern)
          val result = ShowCommandHelper.rewrite(command)
          comparePlans(result, ShowPartitionsCommand(
            table.catalogTable.identifier, command.output, pattern.map(_.spec)))
          assert(result.output == command.output)
        }
      }
    }
  }

  test("table-targeted SHOW helpers preserve temporary-view identifiers") {
    for (database <- Seq(None, Some("global_temp")); useV1 <- Seq(false, true)) {
      withSQLConf(SQLConf.LEGACY_USE_V1_COMMAND.key -> useV1.toString) {
        val identifier = Identifier.of(database.toArray, "v")
        val metadata = createV1TableMock(
          Identifier.of(Array("db"), "v"), tableType = CatalogTableType.VIEW).catalogTable
        val target = ResolvedTempView(identifier, metadata)
        val tableName = TableIdentifier("v", database)
        Seq(false, true).foreach { asSerde =>
          val command = ShowCreateTable(target, asSerde)
          val expected = if (asSerde) {
            ShowCreateTableAsSerdeCommand(tableName, command.output)
          } else {
            ShowCreateTableCommand(tableName, command.output)
          }
          comparePlans(ShowCommandHelper.rewrite(command), expected)
        }
        val properties = ShowTableProperties(target, Some("key"))
        comparePlans(ShowCommandHelper.rewrite(properties),
          ShowTablePropertiesCommand(tableName, Some("key"), properties.output))
        val columns = ShowColumns(target, database.map(Seq(_)))
        val expectedTableName = TableIdentifier("v")
        comparePlans(ShowCommandHelper.rewrite(columns),
          ShowColumnsCommand(target, database, expectedTableName, columns.output))
      }
    }
  }

  test("table-targeted SHOW helpers preserve keyed legacy output before V1 lowering") {
    val identifier = Identifier.of(Array("db"), "t")
    val table = createV1TableMock(identifier)
    val target = ResolvedTable.create(v2SessionCatalog, identifier, table)
    for (useV1 <- Seq(false, true); legacy <- Seq(false, true); key <- Seq(None, Some("k"))) {
      withSQLConf(
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key -> "builtin",
        SQLConf.LEGACY_USE_V1_COMMAND.key -> useV1.toString,
        SQLConf.LEGACY_KEEP_COMMAND_OUTPUT_SCHEMA.key -> legacy.toString) {
        val command = ShowTableProperties(target, key)
        val prepared = KeepLegacyOutputs(command).asInstanceOf[ShowTableProperties]
        val expectedOutput = if (legacy && key.isDefined) {
          Seq(command.output.last)
        } else {
          command.output
        }
        assert(prepared.output == expectedOutput)
        assert(KeepLegacyOutputs.keepLegacyShowTablePropertiesOutput(command).output ==
          (if (key.isDefined) Seq(command.output.last) else command.output))
        val expected = if (useV1) {
          ShowTablePropertiesCommand(table.catalogTable.identifier, key, expectedOutput)
        } else {
          prepared
        }
        comparePlans(ShowCommandHelper.rewrite(prepared), expected)
      }
    }
  }

  test("table-targeted SHOW lowering preserves the owning rule's configuration") {
    val owner = new SQLConf
    var reads = 0
    val rule = new ResolveSessionCatalog(catalogManagerWithDefault) {
      override def conf: SQLConf = {
        reads += 1
        owner
      }
    }
    val identifier = Identifier.of(Array("db"), "t")
    val table = createV1TableMock(identifier)
    val target = ResolvedTable.create(v2SessionCatalog, identifier, table)
    Seq(false, true).foreach { enabled =>
      owner.setConf(SQLConf.LEGACY_USE_V1_COMMAND, enabled)
      owner.setConf(SQLConf.LEGACY_KEEP_COMMAND_OUTPUT_SCHEMA, enabled)
      owner.setConf(SQLConf.HIVE_TABLE_SHOW_CREATE_TABLE_AS_SERDE, false)
      owner.setConf(SQLConf.CASE_SENSITIVE, enabled)
      withSQLConf(
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key -> "builtin",
        SQLConf.LEGACY_USE_V1_COMMAND.key -> (!enabled).toString,
        SQLConf.LEGACY_KEEP_COMMAND_OUTPUT_SCHEMA.key -> (!enabled).toString,
        SQLConf.HIVE_TABLE_SHOW_CREATE_TABLE_AS_SERDE.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> (!enabled).toString) {
        val create = ShowCreateTable(target, asSerde = false)
        reads = 0
        val expected = if (enabled) {
          ShowCreateTableCommand(table.catalogTable.identifier, create.output)
        } else {
          create
        }
        comparePlans(rule(create), expected)
        assert(reads == 2)
        val extended = ShowTablePartition(target, UnresolvedPartitionSpec(Map("i" -> "1")))
        reads = 0
        assert(rule(extended).output.head.name == (if (enabled) "database" else "namespace"))
        assert(reads == 1)
        val properties = ShowTableProperties(target, None)
        reads = 0
        assert(rule(properties).isInstanceOf[ShowTablePropertiesCommand] == enabled)
        assert(reads == 1)
        val columns = ShowColumns(target, Some(Seq("DB")))
        reads = 0
        if (enabled) {
          checkError(
            exception = intercept[AnalysisException] { rule(columns) },
            condition = "SHOW_COLUMNS_WITH_CONFLICT_NAMESPACE",
            parameters = Map("namespaceA" -> "`DB`", "namespaceB" -> "`db`"))
        } else {
          comparePlans(rule(columns), ShowColumnsCommand(
            target, Some("DB"), table.catalogTable.identifier, columns.output))
        }
        assert(reads == 1)
      }
    }
  }

  test("table-targeted SHOW helpers defer configuration for V2 and unresolved targets") {
    val identifier = Identifier.of(Array("db"), "t")
    val targets = Seq(
      ResolvedTable.create(v2SessionCatalog, identifier, table),
      ResolvedTable.create(testCat, identifier, createV1TableMock(identifier)),
      UnresolvedTable(Seq("t"), "SHOW"))
    def noConfiguration: SQLConf = fail("unexpected owning-rule configuration lookup")
    targets.foreach { target =>
      val commands = Seq(
        ShowCreateTable(target, asSerde = false),
        ShowCreateTable(target, asSerde = true),
        ShowColumns(target, None),
        ShowTableProperties(target, Some("k")),
        ShowPartitions(target, None),
        ShowTablePartition(target, UnresolvedPartitionSpec(Map("i" -> "1"))))
      commands.foreach { command =>
        assert(ShowCommandHelper.rewrite(command, noConfiguration) eq command)
      }
    }
  }

  test("SHOW helpers preserve namespace errors even when V1 commands are disabled") {
    withSQLConf(SQLConf.LEGACY_USE_V1_COMMAND.key -> "false") {
      Seq(Seq.empty[String], Seq("a", "b")).foreach { namespace =>
        val target = ResolvedNamespace(v2SessionCatalog, namespace)
        val commands = Seq(
          ShowTables(target, None),
          ShowTablesExtended(target, "*"),
          ShowViews(target, None),
          ShowFunctions(target, userScope = true, systemScope = true, pattern = None))
        commands.foreach { command =>
          val condition = if (namespace.isEmpty) {
            "MISSING_DATABASE_FOR_V1_SESSION_CATALOG"
          } else {
            "NESTED_DATABASE_UNSUPPORTED_BY_V1_SESSION_CATALOG"
          }
          val parameters = if (namespace.isEmpty) Map.empty[String, String] else {
            Map("namespace" -> "`a`.`b`")
          }
          checkError(
            exception = intercept[AnalysisException] { ShowCommandHelper.rewrite(command) },
            condition = condition,
            parameters = parameters)
        }
      }
    }
  }

  test("SHOW helpers leave V2 and unresolved targets unchanged") {
    val targets = Seq(UnresolvedNamespace(Seq("db")), ResolvedNamespace(testCat, Seq("db")))
    targets.foreach { target =>
      val commands = Seq(
        ShowTables(target, None),
        ShowTablesExtended(target, "*"),
        ShowFunctions(target, userScope = true, systemScope = true, pattern = None))
      commands.foreach { command => assert(ShowCommandHelper.rewrite(command) eq command) }
    }
    val unresolvedViews = ShowViews(targets.head, None)
    assert(ShowCommandHelper.rewrite(unresolvedViews) eq unresolvedViews)
    checkError(
      exception = intercept[AnalysisException] {
        ShowCommandHelper.rewrite(ShowViews(targets.last, None))
      },
      condition = "MISSING_CATALOG_ABILITY.VIEWS",
      parameters = Map("plugin" -> "testcat"))
  }

  test("SHOW lowering preserves the owning rule's V1 command configuration") {
    val owner = new SQLConf
    var reads = 0
    val rule = new ResolveSessionCatalog(catalogManagerWithDefault) {
      override def conf: SQLConf = {
        reads += 1
        owner
      }
    }
    val command = ShowTables(ResolvedNamespace(v2SessionCatalog, Seq("db")), Some("t*"))
    Seq(false, true).foreach { useV1 =>
      owner.setConf(SQLConf.LEGACY_USE_V1_COMMAND, useV1)
      withSQLConf(
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key -> "builtin",
        SQLConf.LEGACY_USE_V1_COMMAND.key -> (!useV1).toString) {
        reads = 0
        val resolved = rule(command)
        if (useV1) {
          comparePlans(resolved, ShowTablesCommand(Some("db"), Some("t*"), command.output))
        } else {
          assert(resolved eq command)
        }
        assert(resolved.output.map(_.exprId) == command.output.map(_.exprId))
        assert(reads == 1)
      }
    }
  }

  test("SHOW lowering preserves the owning rule's legacy output configuration") {
    val owner = new SQLConf
    var reads = 0
    val rule = new ResolveSessionCatalog(catalogManagerWithDefault) {
      override def conf: SQLConf = {
        reads += 1
        owner
      }
    }
    val command = ShowTablesExtended(ResolvedNamespace(v2SessionCatalog, Seq("db")), "t*")
    Seq(false, true).foreach { legacy =>
      owner.setConf(SQLConf.LEGACY_KEEP_COMMAND_OUTPUT_SCHEMA, legacy)
      withSQLConf(
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key -> "builtin",
        SQLConf.LEGACY_KEEP_COMMAND_OUTPUT_SCHEMA.key -> (!legacy).toString) {
        reads = 0
        val resolved = rule(command).asInstanceOf[ShowTablesCommand]
        assert(resolved.isExtended)
        assert(resolved.output.head.name == (if (legacy) "database" else "namespace"))
        assert(resolved.output.map(_.exprId) == command.output.map(_.exprId))
        assert(reads == 1)
      }
    }
  }

  test("SHOW lowering defers the owning rule's configuration until it is needed") {
    val owner = new SQLConf
    var reads = 0
    val rule = new ResolveSessionCatalog(catalogManagerWithDefault) {
      override def conf: SQLConf = {
        reads += 1
        owner
      }
    }
    withSQLConf(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key -> "builtin") {
      val targets = Seq(UnresolvedNamespace(Seq("db")), ResolvedNamespace(testCat, Seq("db")))
      targets.foreach { target =>
        val commands = Seq(
          ShowTables(target, None),
          ShowTablesExtended(target, "*"),
          ShowFunctions(target, userScope = true, systemScope = true, pattern = None))
        commands.foreach { command =>
          reads = 0
          assert(rule(command) eq command)
          assert(reads == 0)
        }
      }
      val namespace = ResolvedNamespace(v2SessionCatalog, Seq("db"))
      val commands = Seq(
        ShowViews(namespace, None),
        ShowFunctions(namespace, userScope = true, systemScope = true, pattern = None))
      commands.foreach { command =>
        reads = 0
        rule(command)
        assert(reads == 0)
      }
      Seq(Seq.empty[String], Seq("a", "b")).foreach { name =>
        val target = ResolvedNamespace(v2SessionCatalog, name)
        Seq(ShowTables(target, None), ShowTablesExtended(target, "*")).foreach { command =>
          reads = 0
          checkError(
            exception = intercept[AnalysisException] { rule(command) },
            condition = if (name.isEmpty) {
              "MISSING_DATABASE_FOR_V1_SESSION_CATALOG"
            } else {
              "NESTED_DATABASE_UNSUPPORTED_BY_V1_SESSION_CATALOG"
            },
            parameters = if (name.isEmpty) Map.empty[String, String] else {
              Map("namespace" -> "`a`.`b`")
            })
          assert(reads == 0)
        }
      }
    }
  }

  test("drop table") {
    val tableName1 = "db.v1Table"
    val tableIdent1 = ResolvedIdentifier(v2SessionCatalog, Identifier.of(Array("db"), "v1Table"))
    val tableName2 = "v1Table"
    val tableIdent2 = ResolvedIdentifier(v2SessionCatalog, Identifier.of(Array("default"),
      "v1Table"))

    parseResolveCompare(s"DROP TABLE $tableName1",
      DropTable(tableIdent1, ifExists = false, purge = false))
    parseResolveCompare(s"DROP TABLE IF EXISTS $tableName1",
      DropTable(tableIdent1, ifExists = true, purge = false))
    parseResolveCompare(s"DROP TABLE $tableName2",
      DropTable(tableIdent2, ifExists = false, purge = false))
    parseResolveCompare(s"DROP TABLE IF EXISTS $tableName2",
      DropTable(tableIdent2, ifExists = true, purge = false))
    parseResolveCompare(s"DROP TABLE $tableName2 PURGE",
      DropTable(tableIdent2, ifExists = false, purge = true))
    parseResolveCompare(s"DROP TABLE IF EXISTS $tableName2 PURGE",
      DropTable(tableIdent2, ifExists = true, purge = true))
  }

  test("drop table in v2 catalog") {
    val tableName1 = "testcat.db.tab"
    val tableIdent1 = Identifier.of(Array("db"), "tab")
    val tableName2 = "testcat.tab"
    val tableIdent2 = Identifier.of(Array.empty, "tab")

    parseResolveCompare(s"DROP TABLE $tableName1",
      DropTable(ResolvedIdentifier(testCat, tableIdent1), ifExists = false, purge = false))
    parseResolveCompare(s"DROP TABLE IF EXISTS $tableName1",
      DropTable(ResolvedIdentifier(testCat, tableIdent1), ifExists = true, purge = false))
    parseResolveCompare(s"DROP TABLE $tableName2",
      DropTable(ResolvedIdentifier(testCat, tableIdent2), ifExists = false, purge = false))
    parseResolveCompare(s"DROP TABLE IF EXISTS $tableName2",
      DropTable(ResolvedIdentifier(testCat, tableIdent2), ifExists = true, purge = false))
  }

  test("drop view") {
    val viewName1 = "db.view"
    val viewIdent1 = TableIdentifier("view", Option("db"), Some(SESSION_CATALOG_NAME))
    val viewName2 = "view"
    val viewIdent2 = TableIdentifier("view", Option("default"), Some(SESSION_CATALOG_NAME))
    val tempViewName = "v"
    val tempViewIdent = Identifier.of(Array.empty, "v")

    parseResolveCompare(s"DROP VIEW $viewName1",
      DropTableCommand(viewIdent1, ifExists = false, isView = true, purge = false))
    parseResolveCompare(s"DROP VIEW IF EXISTS $viewName1",
      DropTableCommand(viewIdent1, ifExists = true, isView = true, purge = false))
    parseResolveCompare(s"DROP VIEW $viewName2",
      DropTableCommand(viewIdent2, ifExists = false, isView = true, purge = false))
    parseResolveCompare(s"DROP VIEW IF EXISTS $viewName2",
      DropTableCommand(viewIdent2, ifExists = true, isView = true, purge = false))
    parseResolveCompare(s"DROP VIEW $tempViewName",
      DropTempViewCommand(tempViewIdent))
    parseResolveCompare(s"DROP VIEW IF EXISTS $tempViewName",
      DropTempViewCommand(tempViewIdent, ifExists = true))
  }

  test("drop view in v2 catalog") {
    val e = intercept[AnalysisException] {
      parseAndResolve("DROP VIEW testcat.db.view", checkAnalysis = true)
    }
    checkError(
      e,
      condition = "MISSING_CATALOG_ABILITY.VIEWS",
      parameters = Map("plugin" -> "testcat"))
  }

  // ALTER VIEW view_name SET TBLPROPERTIES ('comment' = new_comment);
  // ALTER VIEW view_name UNSET TBLPROPERTIES [IF EXISTS] ('comment', 'key');
  test("alter view: alter view properties") {
    val sql1_view = "ALTER VIEW view SET TBLPROPERTIES ('test' = 'test', " +
        "'comment' = 'new_comment')"
    val sql2_view = "ALTER VIEW view UNSET TBLPROPERTIES ('comment', 'test')"
    val sql3_view = "ALTER VIEW view UNSET TBLPROPERTIES IF EXISTS ('comment', 'test')"

    val parsed1_view = parseAndResolve(sql1_view)
    val parsed2_view = parseAndResolve(sql2_view)
    val parsed3_view = parseAndResolve(sql3_view)

    val tableIdent = TableIdentifier("view", Some("default"), Some(SESSION_CATALOG_NAME))
    val expected1_view = AlterTableSetPropertiesCommand(
      tableIdent, Map("test" -> "test", "comment" -> "new_comment"), isView = true)
    val expected2_view = AlterTableUnsetPropertiesCommand(
      tableIdent, Seq("comment", "test"), ifExists = false, isView = true)
    val expected3_view = AlterTableUnsetPropertiesCommand(
      tableIdent, Seq("comment", "test"), ifExists = true, isView = true)

    comparePlans(parsed1_view, expected1_view)
    comparePlans(parsed2_view, expected2_view)
    comparePlans(parsed3_view, expected3_view)
  }

  // ALTER TABLE table_name SET TBLPROPERTIES ('comment' = new_comment);
  // ALTER TABLE table_name UNSET TBLPROPERTIES [IF EXISTS] ('comment', 'key');
  test("alter table: alter table properties") {
    Seq("v1Table" -> true, "v2Table" -> false, "testcat.tab" -> false).foreach {
      case (tblName, useV1Command) =>
        val sql1 = s"ALTER TABLE $tblName SET TBLPROPERTIES ('test' = 'test', " +
          "'comment' = 'new_comment')"
        val sql2 = s"ALTER TABLE $tblName UNSET TBLPROPERTIES ('comment', 'test')"
        val sql3 = s"ALTER TABLE $tblName UNSET TBLPROPERTIES IF EXISTS ('comment', 'test')"

        val parsed1 = parseAndResolve(sql1)
        val parsed2 = parseAndResolve(sql2)
        val parsed3 = parseAndResolve(sql3)

        if (useV1Command) {
          val tableIdent = TableIdentifier(tblName, Some("default"), Some(SESSION_CATALOG_NAME))
          val expected1 = AlterTableSetPropertiesCommand(
            tableIdent, Map("test" -> "test", "comment" -> "new_comment"), isView = false)
          val expected2 = AlterTableUnsetPropertiesCommand(
            tableIdent, Seq("comment", "test"), ifExists = false, isView = false)
          val expected3 = AlterTableUnsetPropertiesCommand(
            tableIdent, Seq("comment", "test"), ifExists = true, isView = false)

          comparePlans(parsed1, expected1)
          comparePlans(parsed2, expected2)
          comparePlans(parsed3, expected3)
        } else {
          parsed1 match {
            case SetTableProperties(_: ResolvedTable, properties) =>
              assert(properties == Map(("test", "test"), ("comment", "new_comment")))
            case _ => fail(s"expect ${SetTableProperties.getClass.getName}")
          }

          parsed2 match {
            case UnsetTableProperties(_: ResolvedTable, propertyKeys, ifExists) =>
              assert(propertyKeys == Seq("comment", "test"))
              assert(!ifExists)
            case _ => fail(s"expect ${UnsetTableProperties.getClass.getName}")
          }

          parsed3 match {
            case UnsetTableProperties(_: ResolvedTable, propertyKeys, ifExists) =>
              assert(propertyKeys == Seq("comment", "test"))
              assert(ifExists)
            case _ => fail(s"expect ${UnsetTableProperties.getClass.getName}")
          }
        }
    }

    val sql4 = "ALTER TABLE non_exist SET TBLPROPERTIES ('test' = 'test')"
    val sql5 = "ALTER TABLE non_exist UNSET TBLPROPERTIES ('test')"
    val parsed4 = parseAndResolve(sql4)
    val parsed5 = parseAndResolve(sql5)

    // For non-existing tables, we convert it to v2 command with `UnresolvedV2Table`
    parsed4 match {
      case SetTableProperties(_: UnresolvedTable, _) => // OK
      case _ =>
        fail(s"Expect ${SetTableProperties.getClass.getName}, but got:\n" + parsed4.treeString)
    }
    parsed5 match {
      case UnsetTableProperties(_: UnresolvedTable, _, _) => // OK
      case _ =>
        fail(s"Expect ${UnsetTableProperties.getClass.getName}, but got:\n" + parsed5.treeString)
    }
  }

  test("support for other types in TBLPROPERTIES") {
    Seq("v1Table" -> true, "v2Table" -> false, "testcat.tab" -> false).foreach {
      case (tblName, useV1Command) =>
        val sql =
          s"""
            |ALTER TABLE $tblName
            |SET TBLPROPERTIES ('a' = 1, 'b' = 0.1, 'c' = TRUE)
          """.stripMargin
        val parsed = parseAndResolve(sql)
        if (useV1Command) {
          val expected = AlterTableSetPropertiesCommand(
            TableIdentifier(tblName, Some("default"), Some(SESSION_CATALOG_NAME)),
            Map("a" -> "1", "b" -> "0.1", "c" -> "true"),
            isView = false)

          comparePlans(parsed, expected)
        } else {
          parsed match {
            case SetTableProperties(_: ResolvedTable, changes) =>
              assert(changes == Map(("a", "1"), ("b", "0.1"), ("c", "true")))
            case _ => fail("Expect AlterTable, but got:\n" + parsed.treeString)
          }
        }
    }
  }

  test("alter table: set location") {
    Seq("v1Table" -> true, "v2Table" -> false, "testcat.tab" -> false).foreach {
      case (tblName, useV1Command) =>
        val sql = s"ALTER TABLE $tblName SET LOCATION 'new location'"
        val parsed = parseAndResolve(sql)
        if (useV1Command) {
          val expected = AlterTableSetLocationCommand(
            TableIdentifier(tblName, Some("default"), Some(SESSION_CATALOG_NAME)),
            None,
            "new location")
          comparePlans(parsed, expected)
        } else {
          parsed match {
            case SetTableLocation(_: ResolvedTable, _, location) =>
              assert(location === "new location")
            case _ =>
              fail(s"Expect ${SetTableLocation.getClass.getName}, but got:\n" + parsed.treeString)
          }
        }
    }
  }

  test("DESCRIBE relation") {
    Seq("v1Table" -> true, "v2Table" -> false, "testcat.tab" -> false).foreach {
      case (tblName, useV1Command) =>
        val sql1 = s"DESC TABLE $tblName"
        val sql2 = s"DESC TABLE EXTENDED $tblName"
        val parsed1 = parseAndResolve(sql1)
        val parsed2 = parseAndResolve(sql2)
        if (useV1Command) {
          val expected1 = DescribeTableCommand(
            parsed1.asInstanceOf[DescribeTableCommand].child,
            TableIdentifier(tblName, Some("default"), Some(SESSION_CATALOG_NAME)),
            Map.empty, false, parsed1.output)
          val expected2 = DescribeTableCommand(
            parsed2.asInstanceOf[DescribeTableCommand].child,
            TableIdentifier(tblName, Some("default"), Some(SESSION_CATALOG_NAME)),
            Map.empty, true, parsed2.output)

          comparePlans(parsed1, expected1)
          comparePlans(parsed2, expected2)
        } else {
          parsed1 match {
            case DescribeRelation(_: ResolvedTable, isExtended, _) =>
              assert(!isExtended)
            case _ => fail("Expect DescribeTable, but got:\n" + parsed1.treeString)
          }

          parsed2 match {
            case DescribeRelation(_: ResolvedTable, isExtended, _) =>
              assert(isExtended)
            case _ => fail("Expect DescribeTable, but got:\n" + parsed2.treeString)
          }
        }

        val sql3 = s"DESC TABLE $tblName PARTITION(a=1)"
        val parsed3 = parseAndResolve(sql3)
        if (useV1Command) {
          val expected3 = DescribeTableCommand(
            parsed3.asInstanceOf[DescribeTableCommand].child,
            TableIdentifier(tblName, Some("default"), Some(SESSION_CATALOG_NAME)),
            Map("a" -> "1"), false, parsed3.output)
          comparePlans(parsed3, expected3)
        } else {
          parsed3 match {
            case DescribeTablePartition(_: ResolvedTable, partitionSpec, isExtended, _) =>
              assert(!isExtended)
              assert(partitionSpec == UnresolvedPartitionSpec(Map("a" -> "1")))
            case _ => fail("Expect DescribeTablePartition, but got:\n" + parsed3.treeString)
          }
        }
    }

    // use v1 command to describe views.
    val sql4 = "DESC TABLE v"
    val parsed4 = parseAndResolve(sql4)
    assert(parsed4.isInstanceOf[DescribeTableCommand])
  }

  gridTest("DESCRIBE lowering preserves command output")(
      Seq("DESC TABLE v1Table", "DESC TABLE EXTENDED v1Table",
        "DESC TABLE v1Table PARTITION(a=1)", "DESC TABLE v1Table i",
        "DESC NAMESPACE default")) { statement =>
    withSQLConf(
        SQLConf.LEGACY_USE_V1_COMMAND.key -> "true",
        SQLConf.LEGACY_KEEP_COMMAND_OUTPUT_SCHEMA.key -> "false",
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key -> "builtin") {
      val command = parsePlan(statement)
      val analyzer = new Analyzer(catalogManagerWithoutDefault) {
        override val extendedResolutionRules: Seq[Rule[LogicalPlan]] = Seq(
          new ResolveSessionCatalog(this.catalogManager))
      }
      val analyzed = analyzer.execute(command)
      assert(analyzed.isInstanceOf[RunnableCommand])
      assert(analyzed.output == command.output)
    }
  }

  gridTest("DESCRIBE NAMESPACE preserves the owning rule's deferred configuration")(
      Seq(false, true)) { useV1Command =>
    withSQLConf(
        SQLConf.LEGACY_USE_V1_COMMAND.key -> (!useV1Command).toString,
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key -> "builtin") {
      val ownerConf = new SQLConf
      ownerConf.setConf(SQLConf.LEGACY_USE_V1_COMMAND, useV1Command)
      var reads = 0
      val rule = new ResolveSessionCatalog(catalogManagerWithoutDefault) {
        override def conf: SQLConf = {
          reads += 1
          ownerConf
        }
      }
      val command = DescribeNamespace(
        ResolvedNamespace(v2SessionCatalog, Seq("default")), extended = false)
      val resolved = rule(command)
      assert(resolved.isInstanceOf[DescribeDatabaseCommand] == useV1Command)
      assert(resolved.output == command.output)
      if (!useV1Command) assert(resolved eq command)
      assert(reads == 1)

      reads = 0
      val v2Command = command.copy(namespace = ResolvedNamespace(testCat, Seq("ns")))
      assert(rule(v2Command) eq v2Command)
      assert(reads == 0)

      val invalid = command.copy(
        namespace = ResolvedNamespace(v2SessionCatalog, Seq("db", "nested")))
      checkError(
        exception = intercept[AnalysisException](rule(invalid)),
        condition = "NESTED_DATABASE_UNSUPPORTED_BY_V1_SESSION_CATALOG",
        parameters = Map("namespace" -> "`db`.`nested`"))
      assert(reads == 0)
    }
  }

  test("DESCRIBE helpers return an unhandled command unchanged") {
    val relation = parseAndResolve("DESC TABLE testcat.tab").asInstanceOf[DescribeRelation]
    assert(DescribeCommandHelper.rewriteDescribeRelation(relation) eq relation)
    val partition = parseAndResolve("DESC TABLE testcat.tab PARTITION(a=1)")
      .asInstanceOf[DescribeTablePartition]
    assert(DescribeCommandHelper.rewriteDescribeTablePartition(partition) eq partition)
  }

  test("DELETE FROM") {
    Seq("v2Table", "testcat.tab").foreach { tblName =>
      val sql1 = s"DELETE FROM $tblName"
      val sql2 = s"DELETE FROM $tblName where name='Robert'"
      val sql3 = s"DELETE FROM $tblName AS t where t.name='Robert'"
      val sql4 =
        s"""
           |WITH s(name) AS (SELECT 'Robert')
           |DELETE FROM $tblName AS t WHERE t.name IN (SELECT s.name FROM s)
         """.stripMargin

      val parsed1 = parseAndResolve(sql1)
      val parsed2 = parseAndResolve(sql2)
      val parsed3 = parseAndResolve(sql3)
      val parsed4 = parseAndResolve(sql4)

      parsed1 match {
        case DeleteFromTable(AsDataSourceV2Relation(_), Literal.TrueLiteral, _) =>
        case _ => fail("Expect DeleteFromTable, but got:\n" + parsed1.treeString)
      }

      parsed2 match {
        case DeleteFromTable(
          AsDataSourceV2Relation(_),
          EqualTo(name: UnresolvedAttribute, StringLiteral("Robert")), _) =>
          assert(name.name == "name")
        case _ => fail("Expect DeleteFromTable, but got:\n" + parsed2.treeString)
      }

      parsed3 match {
        case DeleteFromTable(
          SubqueryAlias(AliasIdentifier("t", Seq()), AsDataSourceV2Relation(_)),
          EqualTo(name: UnresolvedAttribute, StringLiteral("Robert")), _) =>
          assert(name.name == "t.name")
        case _ => fail("Expect DeleteFromTable, but got:\n" + parsed3.treeString)
      }

      parsed4 match {
        case DeleteFromTable(
            SubqueryAlias(AliasIdentifier("t", Seq()), AsDataSourceV2Relation(_)),
            InSubquery(values, query), _) =>
          assert(values.size == 1 && values.head.isInstanceOf[UnresolvedAttribute])
          assert(values.head.asInstanceOf[UnresolvedAttribute].name == "t.name")
          query match {
            case ListQuery(Project(projects, SubqueryAlias(AliasIdentifier("s", Seq()),
                UnresolvedSubqueryColumnAliases(outputColumnNames, Project(_, _: OneRowRelation)))),
                _, _, _, _, _) =>
              assert(projects.size == 1 && projects.head.name == "s.name")
              assert(outputColumnNames.size == 1 && outputColumnNames.head == "name")
            case o => fail("Unexpected subquery: \n" + o.treeString)
          }

        case _ => fail("Expect DeleteFromTable, bug got:\n" + parsed4.treeString)
      }
    }
  }

  test("UPDATE TABLE") {
    Seq("v2Table", "testcat.tab").foreach { tblName =>
      val sql1 = s"UPDATE $tblName SET name='Robert', age=32"
      val sql2 = s"UPDATE $tblName AS t SET name='Robert', age=32"
      val sql3 = s"UPDATE $tblName AS t SET name='Robert', age=32 WHERE p=1"
      val sql4 =
        s"""
           |WITH s(name) AS (SELECT 'Robert')
           |UPDATE $tblName AS t
           |SET t.age=32
           |WHERE t.name IN (SELECT s.name FROM s)
         """.stripMargin
      val sql5 = s"UPDATE $tblName SET name=DEFAULT, age=DEFAULT"
      // Note: 'i' and 's' are the names of the columns in 'tblName'.
      val sql6 = s"UPDATE $tblName SET i=DEFAULT, s=DEFAULT"

      val parsed1 = parseAndResolve(sql1)
      val parsed2 = parseAndResolve(sql2)
      val parsed3 = parseAndResolve(sql3)
      val parsed4 = parseAndResolve(sql4)
      val parsed5 = parseAndResolve(sql5)
      val parsed6 = parseAndResolve(sql6)

      parsed1 match {
        case UpdateTable(
            AsDataSourceV2Relation(_),
            Seq(Assignment(name: UnresolvedAttribute, StringLiteral("Robert")),
              Assignment(age: UnresolvedAttribute, IntegerLiteral(32))),
            None, _) =>
          assert(name.name == "name")
          assert(age.name == "age")

        case _ => fail("Expect UpdateTable, but got:\n" + parsed1.treeString)
      }

      parsed2 match {
        case UpdateTable(
            SubqueryAlias(AliasIdentifier("t", Seq()), AsDataSourceV2Relation(_)),
            Seq(Assignment(name: UnresolvedAttribute, StringLiteral("Robert")),
              Assignment(age: UnresolvedAttribute, IntegerLiteral(32))),
            None, _) =>
          assert(name.name == "name")
          assert(age.name == "age")

        case _ => fail("Expect UpdateTable, but got:\n" + parsed2.treeString)
      }

      parsed3 match {
        case UpdateTable(
            SubqueryAlias(AliasIdentifier("t", Seq()), AsDataSourceV2Relation(_)),
            Seq(Assignment(name: UnresolvedAttribute, StringLiteral("Robert")),
              Assignment(age: UnresolvedAttribute, IntegerLiteral(32))),
            Some(EqualTo(p: UnresolvedAttribute, IntegerLiteral(1))), _) =>
          assert(name.name == "name")
          assert(age.name == "age")
          assert(p.name == "p")

        case _ => fail("Expect UpdateTable, but got:\n" + parsed3.treeString)
      }

      parsed4 match {
        case UpdateTable(SubqueryAlias(AliasIdentifier("t", Seq()), AsDataSourceV2Relation(_)),
          Seq(Assignment(key: UnresolvedAttribute, IntegerLiteral(32))),
          Some(InSubquery(values, query)), _) =>
          assert(key.name == "t.age")
          assert(values.size == 1 && values.head.isInstanceOf[UnresolvedAttribute])
          assert(values.head.asInstanceOf[UnresolvedAttribute].name == "t.name")
          query match {
            case ListQuery(Project(projects, SubqueryAlias(AliasIdentifier("s", Seq()),
                UnresolvedSubqueryColumnAliases(outputColumnNames, Project(_, _: OneRowRelation)))),
                _, _, _, _, _) =>
              assert(projects.size == 1 && projects.head.name == "s.name")
              assert(outputColumnNames.size == 1 && outputColumnNames.head == "name")
            case o => fail("Unexpected subquery: \n" + o.treeString)
          }

        case _ => fail("Expect UpdateTable, but got:\n" + parsed4.treeString)
      }

      parsed5 match {
        case UpdateTable(
          AsDataSourceV2Relation(_),
          Seq(
            Assignment(name: UnresolvedAttribute, UnresolvedAttribute(Seq("DEFAULT"))),
            Assignment(age: UnresolvedAttribute, UnresolvedAttribute(Seq("DEFAULT")))),
          None, _) =>
          assert(name.name == "name")
          assert(age.name == "age")

        case _ => fail("Expect UpdateTable, but got:\n" + parsed5.treeString)
      }

      parsed6 match {
        case UpdateTable(
          AsDataSourceV2Relation(_),
          Seq(
            // Note that when resolving DEFAULT column references, the analyzer will insert literal
            // NULL values if the corresponding table does not define an explicit default value for
            // that column. This is intended.
            Assignment(i: AttributeReference, Literal(null, IntegerType)),
            Assignment(s: AttributeReference, Literal(null, StringType))),
          None, _) =>
          assert(i.name == "i")
          assert(s.name == "s")

        case _ => fail("Expect UpdateTable, but got:\n" + parsed6.treeString)
      }
    }

    val sql1 = "UPDATE non_existing SET id=1"
    val parsed1 = parseAndResolve(sql1)
    parsed1 match {
      case u: UpdateTable =>
        assert(u.table.isInstanceOf[UnresolvedRelation])
      case _ => fail("Expect UpdateTable, but got:\n" + parsed1.treeString)
    }

    val sql2 = "UPDATE testcat.charvarchar SET c1='a', c2=1"
    val parsed2 = parseAndResolve(sql2)
    parsed2 match {
      case u: UpdateTable =>
        assert(u.assignments.length == 2)
        u.assignments(0).value match {
          case s: StaticInvoke =>
            assert(s.arguments.length == 2)
            assert(s.functionName == "charTypeWriteSideCheck")
          case other => fail("Expect StaticInvoke, but got: " + other)
        }
        u.assignments(1).value match {
          case s: StaticInvoke =>
            assert(s.arguments.length == 2)
            assert(s.arguments.head.isInstanceOf[Cast])
            val cast = s.arguments.head.asInstanceOf[Cast]
            assert(cast.getTagValue(Cast.BY_TABLE_INSERTION).isDefined)
            assert(s.functionName == "varcharTypeWriteSideCheck")
          case other => fail("Expect StaticInvoke, but got: " + other)
        }
      case _ => fail("Expect UpdateTable, but got:\n" + parsed2.treeString)
    }

    val sql3 = "UPDATE testcat.defaultvalues SET i=DEFAULT, s=DEFAULT"
    val sql4 = "UPDATE testcat.defaultvalues2 SET i=DEFAULT"
    // Table with ACCEPT_ANY_SCHEMA can also resolve the column DEFAULT.
    val sql5 = "UPDATE testcat.v2TableWithAcceptAnySchemaCapability SET i=DEFAULT"

    val parsed3 = parseAndResolve(sql3)
    val parsed4 = parseAndResolve(sql4)
    val parsed5 = parseAndResolve(sql5)

    parsed3 match {
      case UpdateTable(
      _,
      Seq(
      Assignment(i: AttributeReference, Literal(true, BooleanType)),
      Assignment(s: AttributeReference, Literal(42, IntegerType))),
      None, _) =>
        assert(i.name == "i")
        assert(s.name == "s")

      case _ => fail("Expect UpdateTable, but got:\n" + parsed3.treeString)
    }

    parsed4 match {
      case UpdateTable(
      _,
      Seq(Assignment(i: AttributeReference, Literal(null, StringType))),
      None, _) =>
        assert(i.name == "i")

      case _ => fail("Expect UpdateTable, but got:\n" + parsed4.treeString)
    }

    parsed5 match {
      case UpdateTable(
      _,
      Seq(Assignment(i: AttributeReference, Literal(null, IntegerType))),
      None, _) =>
        assert(i.name == "i")

      case _ => fail("Expect UpdateTable, but got:\n" + parsed5.treeString)
    }

    // Negative cases.
    // UPDATE condition won't resolve column "DEFAULT"
    val sql6 = "UPDATE testcat.defaultvalues SET i=DEFAULT, s=DEFAULT WHERE i=DEFAULT"
    checkError(
      exception = intercept[AnalysisException] {
        parseAndResolve(sql6, checkAnalysis = true)
      },
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      parameters = Map("objectName" -> "`DEFAULT`", "proposal" -> "`i`, `s`"),
      context = ExpectedContext(
        fragment = "DEFAULT",
        start = 62,
        stop = 68))

    val sql7 = "UPDATE testcat.tab2 SET x=DEFAULT"
    checkError(
      exception = intercept[AnalysisException] {
        parseAndResolve(sql7, checkAnalysis = true)
      },
      condition = "NO_DEFAULT_COLUMN_VALUE_AVAILABLE",
      parameters = Map("colName" -> "`x`")
    )
  }

  // The configs that the SPARK-62961 tests expect, unless a test sets them otherwise: struct
  // fields are matched by name, and names are compared case-insensitively.
  private def withStructAssignmentByName(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.CASE_SENSITIVE.key -> "false",
        SQLConf.LEGACY_ROW_LEVEL_COMMAND_STRUCT_ASSIGNMENT_BY_POSITION.key -> "false") {
      f
    }
  }

  // A v1 table does not support row-level operations. Spark does not run UPDATE or MERGE on it,
  // but a data source that runs these commands itself relies on the analyzed assignments.
  private def withStructTable(f: => Unit): Unit = {
    withStructTableOfColumns("addr STRUCT<city: STRING, zip: STRING>, " +
      "phones ARRAY<STRUCT<kind: STRING, num: STRING>>, " +
      "places MAP<STRING, STRUCT<lat: DOUBLE, lon: DOUBLE>>")(f)
  }

  // A table like the one of `withStructTable`, with structs nested in structs and struct map keys.
  private def withNestedStructTable(f: => Unit): Unit = {
    withStructTableOfColumns("info STRUCT<addr: STRUCT<city: STRING, zip: STRING>, n: INT>, " +
      "s STRUCT<n: STRUCT<a: INT, b: INT>, x: INT>, m MAP<STRUCT<a: INT, b: INT>, STRING>")(f)
  }

  private def withStructTableOfColumns(columns: String)(f: => Unit): Unit = {
    withStructAssignmentByName {
      withTable("t") {
        sql(s"CREATE TABLE t (id INT, $columns) USING parquet")
        f
      }
    }
  }

  private def analyzeWithSession(command: String): LogicalPlan = {
    spark.sessionState.analyzer.execute(parsePlan(command))
  }

  // The analyzed value that the UPDATE command assigns to the column.
  private def updatedValue(command: String, column: String): Expression = {
    analyzeWithSession(command).asInstanceOf[UpdateTable].assignments.collectFirst {
      case Assignment(key: AttributeReference, value) if key.name == column => value
    }.get
  }

  // Checks the values that the UPDATE command assigns to the rows of its table.
  private def checkUpdatedRows(update: UpdateTable, expected: Seq[Row]): Unit = {
    val newValues = update.assignments.map { assignment =>
      Alias(assignment.value, assignment.key.asInstanceOf[Attribute].name)()
    }
    checkAnswer(Dataset.ofRows(spark, Project(newValues, update.table)), expected)
  }

  // Evaluates the values assigned to the given columns, which must not reference other columns.
  private def evalAssignedValues(
      assignments: Seq[Assignment],
      columns: String*): Map[String, Any] = {
    assignments.collect {
      case Assignment(key: AttributeReference, value) if columns.contains(key.name) =>
        key.name -> CatalystTypeConverters.convertToScala(value.eval(), value.dataType)
    }.toMap
  }

  test("SPARK-62961: UPDATE on a table without row-level operations matches struct fields " +
      "by name") {
    withStructTable {
      val update = analyzeWithSession(
        """UPDATE t SET
          |  addr = named_struct('zip', '98101', 'city', 'SEA'),
          |  phones = array(named_struct('num', '555', 'kind', 'home')),
          |  places = map('hq', named_struct('lon', -122.3D, 'lat', 47.6D))
          |""".stripMargin).asInstanceOf[UpdateTable]
      assert(evalAssignedValues(update.assignments, "addr", "phones", "places") == Map(
        "addr" -> Row("SEA", "98101"),
        "phones" -> Seq(Row("home", "555")),
        "places" -> Map("hq" -> Row(47.6, -122.3))))
    }
  }

  test("SPARK-62961: UPDATE on a table without row-level operations matches the struct fields " +
      "of a value computed from the row by name") {
    withStructTable {
      sql("INSERT INTO t VALUES (1, named_struct('city', 'sf', 'zip', '94110'), " +
        "array(named_struct('kind', 'home', 'num', '555')), NULL), (2, NULL, NULL, NULL)")
      val update = analyzeWithSession(
        """UPDATE t SET
          |  addr = CASE WHEN addr IS NOT NULL
          |    THEN named_struct('zip', addr.zip, 'city', upper(addr.city)) END,
          |  phones = transform(phones, p -> named_struct('num', p.num, 'kind', upper(p.kind)))
          |""".stripMargin).asInstanceOf[UpdateTable]
      checkUpdatedRows(update,
        Seq(Row(Row("SF", "94110"), Seq(Row("HOME", "555"))), Row(null, null)))
    }
  }

  test("SPARK-62961: UPDATE on a table without row-level operations matches struct fields " +
      "by position if the names differ") {
    withStructTable {
      def assignedAddr(value: String): Any = {
        val update = analyzeWithSession(s"UPDATE t SET addr = $value").asInstanceOf[UpdateTable]
        evalAssignedValues(update.assignments, "addr")("addr")
      }
      // The field names of the column in another order: matched by name.
      assert(assignedAddr("named_struct('zip', 98101, 'city', 'SEA')") == Row("SEA", "98101"))
      assert(assignedAddr("named_struct('ZIP', '98101', 'City', 'SEA')") == Row("SEA", "98101"))
      // The dotless i and i have different lower cases but the same upper case, I, so
      // `String.equalsIgnoreCase` matches them.
      val dotlessI = Character.toString(0x131)
      assert(assignedAddr(s"named_struct('z${dotlessI}p', '98101', 'c${dotlessI}ty', 'SEA')") ==
        Row("SEA", "98101"))
      assert(assignedAddr("CAST(NULL AS STRUCT<zip: STRING, city: STRING>)") == null)
      // The field names of the column in its order.
      assert(assignedAddr("named_struct('city', 'SEA', 'zip', '98101')") == Row("SEA", "98101"))
      // Other field names: matched by position.
      assert(assignedAddr("struct('SEA', '98101')") == Row("SEA", "98101"))
      assert(assignedAddr("named_struct('town', 'SEA', 'zip', '98101')") == Row("SEA", "98101"))
      assert(assignedAddr("named_struct('city', 'SEA', 'city', '98101')") == Row("SEA", "98101"))
      updatedValue("UPDATE t SET addr = struct('SEA', '98101')", "addr") match {
        case Cast(_: CreateNamedStruct, _, _, _) =>
        case other => fail("Expect the cast of the struct, but got:\n" + other.treeString)
      }
      // Other field names that include the field names of the column: left to the cast, which
      // cannot drop the extra field.
      val e = intercept[AnalysisException] {
        sql("UPDATE t SET addr = named_struct('zip', '98101', 'city', 'SEA', 'extra', 'x')")
      }
      assert(e.getCondition == "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", e.getMessage)
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        assert(assignedAddr("named_struct('ZIP', '98101', 'City', 'SEA')") == Row("98101", "SEA"))
      }
      withSQLConf(SQLConf.LEGACY_ROW_LEVEL_COMMAND_STRUCT_ASSIGNMENT_BY_POSITION.key -> "true") {
        assert(assignedAddr("named_struct('zip', '98101', 'city', 'SEA')") == Row("98101", "SEA"))
      }
    }
  }

  test("SPARK-62961: MERGE on a table without row-level operations matches struct fields " +
      "by name") {
    withStructTable {
      val merge = analyzeWithSession(
        """MERGE INTO t
          |USING (SELECT 1 AS i) s
          |ON t.id = s.i
          |WHEN MATCHED THEN UPDATE SET addr = named_struct('zip', '98101', 'city', 'SEA')
          |WHEN NOT MATCHED THEN INSERT (id, addr, phones, places) VALUES (
          |  s.i,
          |  named_struct('zip', '10001', 'city', 'NYC'),
          |  array(named_struct('num', '555', 'kind', 'home')),
          |  map('hq', named_struct('lon', -74.0D, 'lat', 40.7D)))
          |""".stripMargin)
      merge match {
        case MergeIntoTable(_, _, _, Seq(UpdateAction(_, updateAssigns, _)),
            Seq(InsertAction(_, insertAssigns)), Nil, _, _) =>
          assert(evalAssignedValues(updateAssigns, "addr") == Map("addr" -> Row("SEA", "98101")))
          assert(evalAssignedValues(insertAssigns, "addr", "phones", "places") == Map(
            "addr" -> Row("NYC", "10001"),
            "phones" -> Seq(Row("home", "555")),
            "places" -> Map("hq" -> Row(40.7, -74.0))))
        case other => fail("Expect MergeIntoTable, but got:\n" + other.treeString)
      }
    }
  }

  test("SPARK-62961: UPDATE on a table without row-level operations matches the fields of " +
      "nested structs and struct map keys by name") {
    withNestedStructTable {
      def assigned(column: String, value: String): Any = {
        val update = analyzeWithSession(s"UPDATE t SET $column = $value").asInstanceOf[UpdateTable]
        evalAssignedValues(update.assignments, column)(column)
      }
      // A struct matched by position, holding a struct with the field names of its target in
      // another order.
      assert(assigned("info", "struct(named_struct('zip', '98101', 'city', 'SEA'), 1)") ==
        Row(Row("SEA", "98101"), 1))
      assert(assigned("info", "struct(struct('SEA', '98101'), 1)") == Row(Row("SEA", "98101"), 1))
      // A struct with an extra field, holding a struct with the field names of its target in
      // another order: left to the cast, which cannot drop the extra field.
      val e = intercept[AnalysisException] {
        sql("UPDATE t SET info = struct(named_struct('zip', '98101', 'city', 'SEA'), 1, 'x')")
      }
      assert(e.getCondition == "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", e.getMessage)
      // A struct matched by name, with its fields in the order of the target or in another order,
      // holding a struct with the field names of its target in another order.
      assert(assigned("s", "named_struct('n', named_struct('b', 1, 'a', 2), 'x', 3)") ==
        Row(Row(2, 1), 3))
      assert(assigned("s", "named_struct('x', 3, 'n', named_struct('b', 1, 'a', 2))") ==
        Row(Row(2, 1), 3))
      // A map key.
      assert(assigned("m", "map(named_struct('b', 1, 'a', 2), 'v')") == Map(Row(2, 1) -> "v"))
    }
  }

  test("SPARK-62961: MERGE on a table without row-level operations matches the fields of a " +
      "struct nested in a struct matched by position by name") {
    withNestedStructTable {
      val merge = analyzeWithSession(
        """MERGE INTO t
          |USING (SELECT 1 AS i,
          |  named_struct('address', named_struct('zip', '98101', 'city', 'SEA'), 'n', 1) AS v) s
          |ON t.id = s.i
          |WHEN MATCHED THEN UPDATE SET info = s.v
          |""".stripMargin)
      merge match {
        case MergeIntoTable(
            _, source, _, Seq(UpdateAction(_, Seq(assignment), _)), Nil, Nil, _, _) =>
          checkAnswer(
            Dataset.ofRows(spark, Project(Seq(Alias(assignment.value, "info")()), source)),
            Row(Row(Row("SEA", "98101"), 1)))
        case other => fail("Expect MergeIntoTable, but got:\n" + other.treeString)
      }
    }
  }

  test("SPARK-62961: UPDATE on a table without row-level operations evaluates a struct value " +
      "whose fields it matches by name once") {
    withNestedStructTable {
      sql("INSERT INTO t VALUES (1, NULL, NULL, NULL), (0, NULL, NULL, NULL)")
      val update = analyzeWithSession(
        """UPDATE t SET
          |  info = CASE WHEN id > 0
          |    THEN named_struct('n', id, 'addr', named_struct('zip', '98101', 'city', 'SEA')) END,
          |  s = named_struct('x', id, 'n', named_struct('b', 1, 'a', 2))
          |""".stripMargin).asInstanceOf[UpdateTable]
      val values = update.assignments.map { assignment =>
        assignment.key.asInstanceOf[Attribute].name -> assignment.value
      }.toMap
      val (info, s) = (values("info"), values("s"))
      // A computed value is evaluated once, and the fields of a struct constructor are its
      // children, which are not read back out of it.
      assert(info.collect { case c: CaseWhen => c }.size == 1, info.treeString)
      assert(s.collect { case g: GetStructField => g }.isEmpty, s.treeString)
      checkUpdatedRows(update, Seq(
        Row(Row(Row("SEA", "98101"), 1), Row(Row(2, 1), 1)),
        Row(null, Row(Row(2, 1), 0))))
      // A computed value whose fields are in the order of the target, holding a struct with the
      // field names of its target in another order.
      val nestedUpdate = analyzeWithSession(
        """UPDATE t SET s = CASE WHEN id > 0
          |  THEN named_struct('n', named_struct('b', id, 'a', 2), 'x', 3) END
          |""".stripMargin).asInstanceOf[UpdateTable]
      val nested = nestedUpdate.assignments.head.value
      assert(nested.collect { case c: CaseWhen => c }.size == 1, nested.treeString)
      checkUpdatedRows(nestedUpdate, Seq(Row(Row(Row(2, 1), 3)), Row(null)))
    }
  }

  test("SPARK-62961: UPDATE on a table without row-level operations evaluates a map value " +
      "whose struct values it matches by name once") {
    withStructTable {
      sql("INSERT INTO t VALUES (1, NULL, NULL, NULL), (0, NULL, NULL, NULL)")
      val update = analyzeWithSession(
        """UPDATE t SET places = CASE WHEN id > 0
          |  THEN map('hq', named_struct('lon', CAST(id AS DOUBLE), 'lat', 47.6D)) END
          |""".stripMargin).asInstanceOf[UpdateTable]
      val places = update.assignments.head.value
      // A computed map is evaluated once, rather than once for its keys and once for its values.
      assert(places.collect { case c: CaseWhen => c }.size == 1, places.treeString)
      checkUpdatedRows(update, Seq(Row(Map("hq" -> Row(47.6, 1.0))), Row(null)))
    }
  }

  test("SPARK-62961: the analyzed value of a computed struct or map that is matched by name " +
      "evaluates without the optimizer") {
    withNestedStructTable {
      // The analyzed value is evaluated directly, without rewriting it first, as a data source may
      // do with the assignments of UPDATE.
      def evaluated(column: String, value: String): Any = {
        val update = analyzeWithSession(s"UPDATE t SET $column = $value").asInstanceOf[UpdateTable]
        val assigned = update.assignments.head.value
        CatalystTypeConverters.convertToScala(assigned.eval(), assigned.dataType)
      }
      assert(evaluated("info", "CASE WHEN true THEN named_struct('n', 1, 'addr', " +
        "named_struct('zip', '98101', 'city', 'SEA')) END") == Row(Row("SEA", "98101"), 1))
      assert(evaluated("info", "CASE WHEN false THEN named_struct('n', 1, 'addr', " +
        "named_struct('zip', '98101', 'city', 'SEA')) END") == null)
      assert(evaluated("s", "CASE WHEN true THEN named_struct('x', 3, " +
        "'n', named_struct('b', 1, 'a', 2)) END") == Row(Row(2, 1), 3))
      assert(evaluated("s", "CAST(NULL AS STRUCT<x: INT, n: STRUCT<b: INT, a: INT>>)") == null)
      assert(evaluated("m", "map(named_struct('b', 1, 'a', 2), 'v')") == Map(Row(2, 1) -> "v"))
      assert(evaluated("m", "CAST(NULL AS MAP<STRUCT<b: INT, a: INT>, STRING>)") == null)
    }
  }

  // Resolves the assignment of the value to a column of the given type and nullability, and
  // evaluates the value.
  private def evalResolvedAssignment(
      keyType: DataType,
      value: Expression,
      keyNullable: Boolean = true): Any = {
    val resolved = RowLevelAssignmentResolution.resolveAssignment(
      Assignment(AttributeReference("col", keyType, keyNullable)(), value)).value
    assert(resolved.resolved, resolved.treeString)
    CatalystTypeConverters.convertToScala(resolved.eval(), resolved.dataType)
  }

  // A struct of the NOT NULL integer fields `a` and `b`, and a value of a struct of these fields
  // in the order `b`, `a`.
  private val notNullAB =
    StructType(Seq("a", "b").map(StructField(_, IntegerType, nullable = false)))
  private val notNullBA = CreateNamedStruct(Seq(Literal("b"), Literal(1), Literal("a"), Literal(2)))

  test("SPARK-62961: matching struct fields by name keeps the nullability of the fields") {
    withStructAssignmentByName {
      // A value that may be NULL, with NOT NULL fields, into a struct of NOT NULL fields.
      Seq(true -> Row(2, 1), false -> null).foreach { case (condition, expected) =>
        val value = If(Literal(condition), notNullBA, Literal(null, notNullBA.dataType))
        assert(evalResolvedAssignment(notNullAB, value) == expected)
      }
    }
  }

  test("SPARK-62961: matching struct fields by name keeps the NOT NULL check of the column") {
    withStructAssignmentByName {
      // A value that may be NULL, with NOT NULL fields, into a NOT NULL struct of NOT NULL fields.
      def value(condition: Boolean): Expression =
        If(Literal(condition), notNullBA, Literal(null, notNullBA.dataType))
      assert(evalResolvedAssignment(notNullAB, value(true), keyNullable = false) == Row(2, 1))
      val e = intercept[SparkRuntimeException] {
        evalResolvedAssignment(notNullAB, value(false), keyNullable = false)
      }
      assert(e.getCondition == "NOT_NULL_ASSERT_VIOLATION", e.getMessage)
    }
  }

  test("SPARK-62961: matching struct fields by name keeps the nullability of the fields of " +
      "array elements and map values") {
    withStructAssignmentByName {
      val nullBA = Literal(null, notNullBA.dataType)
      assert(evalResolvedAssignment(ArrayType(notNullAB, containsNull = true),
        CreateArray(Seq(notNullBA, nullBA))) == Seq(Row(2, 1), null))
      assert(evalResolvedAssignment(MapType(StringType, notNullAB, valueContainsNull = true),
        CreateMap(Seq(Literal("k1"), notNullBA, Literal("k2"), nullBA))) ==
        Map("k1" -> Row(2, 1), "k2" -> null))
    }
  }

  test("SPARK-62961: a wide struct value with the field names of the target in its order is " +
      "cast as it is") {
    withStructAssignmentByName {
      val names = (0 until 5000).map(i => s"f$i")
      val value = CreateNamedStruct(names.flatMap(name => Seq(Literal(name), Literal(1))))
      // The target fields may be NULL, so the types differ only in the nullability of the fields.
      val targetType = StructType(names.map(StructField(_, IntegerType)))
      RowLevelAssignmentResolution.resolveAssignment(
          Assignment(AttributeReference("col", targetType)(), value)).value match {
        case Cast(child, _, _, _) => assert(child eq value)
        case other => fail("Expect the cast of the struct, but got:\n" + other.treeString)
      }
    }
  }

  test("SPARK-38869 INSERT INTO table with ACCEPT_ANY_SCHEMA capability") {
    // Note: 'i' is the correct column name, but since the table has ACCEPT_ANY_SCHEMA capability,
    // DEFAULT column resolution should skip this table.
    val sql1 = s"INSERT INTO v2TableWithAcceptAnySchemaCapability VALUES(DEFAULT)"
    val sql2 = s"INSERT INTO v2TableWithAcceptAnySchemaCapability SELECT DEFAULT"
    val parsed1 = parseAndResolve(sql1)
    val parsed2 = parseAndResolve(sql2)
    parsed1 match {
      case InsertIntoStatement(
        _, _, _,
        UnresolvedInlineTable(_, Seq(Seq(UnresolvedAttribute(Seq("DEFAULT"))))),
        _, _, _, _, _) =>

      case _ => fail("Expect UpdateTable, but got:\n" + parsed1.treeString)
    }
    parsed2 match {
      case InsertIntoStatement(
        _, _, _,
        Project(Seq(UnresolvedAttribute(Seq("DEFAULT"))), _),
        _, _, _, _, _) =>

      case _ => fail("Expect UpdateTable, but got:\n" + parsed2.treeString)
    }
  }

  test("INSERT INTO table with default column value") {
    val sql1 = "INSERT INTO testcat.defaultvalues VALUES (DEFAULT, DEFAULT)"
    parseAndResolve(sql1) match {
      // The top-most Project just adds aliases.
      case AppendData(_: DataSourceV2Relation, Project(_, l: LocalRelation), _, _, _, _, _, _) =>
        assert(l.data.length == 1)
        val row = l.data.head
        assert(row.numFields == 2)
        assert(row.getBoolean(0) == true)
        assert(row.getInt(1) == 42)
      case other => fail("Expected AppendData, but got:\n" + other.treeString)
    }

    val sql2 = "INSERT INTO testcat.tab2 VALUES (1, DEFAULT)"
    checkError(
      exception = intercept[AnalysisException] {
        parseAndResolve(sql2, checkAnalysis = true)
      },
      condition = "NO_DEFAULT_COLUMN_VALUE_AVAILABLE",
      parameters = Map("colName" -> "`x`")
    )

    val sql3 = "INSERT INTO testcat.tab2 VALUES (1)"
    checkError(
      exception = intercept[AnalysisException] {
        parseAndResolve(sql3, checkAnalysis = true)
      },
      condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
      parameters = Map(
        "tableName" -> "`testcat`.`tab2`",
        "tableColumns" -> "`i`, `x`",
        "dataColumns" -> "`col1`")
    )
  }

  test("InsertIntoStatement byName") {
    val tblName = "testcat.tab1"
    val insertSql = s"INSERT INTO $tblName(i, s) VALUES (3, 'a')"
    val insertParsed = parseAndResolve(insertSql)
    val overwriteSql = s"INSERT OVERWRITE $tblName(i, s) VALUES (3, 'a')"
    val overwriteParsed = parseAndResolve(overwriteSql)
    insertParsed match {
      case AppendData(_: DataSourceV2Relation, _, _, isByName, _, _, _, _) =>
        assert(isByName)
      case _ => fail("Expected AppendData, but got:\n" + insertParsed.treeString)
    }
    overwriteParsed match {
      case OverwriteByExpression(_: DataSourceV2Relation, _, _, _, isByName, _, _, _, _) =>
        assert(isByName)
      case _ => fail("Expected OverwriteByExpression, but got:\n" + overwriteParsed.treeString)
    }
    withSQLConf(PARTITION_OVERWRITE_MODE.key -> PartitionOverwriteMode.DYNAMIC.toString) {
      val dynamicOverwriteParsed = parseAndResolve(overwriteSql)
      dynamicOverwriteParsed match {
        case OverwritePartitionsDynamic(_: DataSourceV2Relation, _, _, isByName, _, _, _) =>
          assert(isByName)
        case _ =>
          fail("Expected OverwriteByExpression, but got:\n" + dynamicOverwriteParsed.treeString)
      }
    }
  }

  test("INSERT INTO REPLACE ON is unsupported for V2 tables") {
    checkError(
      exception = intercept[AnalysisException] {
        parseAndResolve(
          "INSERT INTO testcat.tab AS t REPLACE ON t.i = 1 " +
            "SELECT * FROM v2Table")
      },
      condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
      sqlState = "0A000",
      parameters = Map(
        "tableName" -> "`tab`",
        "operation" -> "INSERT INTO ... REPLACE ON/USING")
    )
  }

  test("INSERT INTO REPLACE USING is unsupported for V2 tables") {
    checkError(
      exception = intercept[AnalysisException] {
        parseAndResolve(
          "INSERT INTO testcat.tab AS t REPLACE USING (i) " +
            "SELECT * FROM v2Table")
      },
      condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
      sqlState = "0A000",
      parameters = Map(
        "tableName" -> "`tab`",
        "operation" -> "INSERT INTO ... REPLACE ON/USING")
    )
  }

  test("INSERT INTO REPLACE WHERE with column list") {
    val parsed = parseAndResolve(
      """INSERT INTO testcat.tab (i, s)
        |REPLACE WHERE i = 1
        |SELECT * FROM v2Table""".stripMargin)
    parsed match {
      case overwriteByExpression: OverwriteByExpression =>
        // ResolveInsertInto resolves the column list into a Project and converts the statement
        // into a by-name OverwriteByExpression whose delete expression is the REPLACE WHERE
        // condition, resolved against the target table.
        assert(overwriteByExpression.isByName)
        assert(overwriteByExpression.deleteExpr.resolved)
      case other =>
        fail(s"Expected OverwriteByExpression, but got: $other")
    }
  }

  test("INSERT INTO REPLACE ON is blocked when feature flag is disabled") {
    withSQLConf(SQLConf.INSERT_INTO_REPLACE_ON_ENABLED.key -> "false") {
      val ex = intercept[ParseException] {
        parseAndResolve(
          "INSERT INTO testcat.tab AS t REPLACE ON t.i = 1 SELECT * FROM v2Table")
      }
      assert(ex.getCondition === "INSERT_REPLACE_ON_NOT_ENABLED")
    }
  }

  test("INSERT INTO REPLACE USING is blocked when feature flag is disabled") {
    withSQLConf(SQLConf.INSERT_INTO_REPLACE_USING_ENABLED.key -> "false") {
      val ex = intercept[ParseException] {
        parseAndResolve(
          "INSERT INTO testcat.tab AS t REPLACE USING (i) SELECT * FROM v2Table")
      }
      assert(ex.getCondition === "INSERT_REPLACE_USING_NOT_ENABLED")
    }
  }

  test("INSERT INTO BY NAME REPLACE ON is blocked when feature flag is disabled") {
    withSQLConf(SQLConf.INSERT_INTO_REPLACE_ON_BY_NAME_ENABLED.key -> "false") {
      val ex = intercept[ParseException] {
        parseAndResolve(
          "INSERT INTO testcat.tab AS t BY NAME REPLACE ON t.i = 1 SELECT * FROM v2Table")
      }
      assert(ex.getCondition === "INSERT_REPLACE_ON_BY_NAME_NOT_ENABLED")
    }
  }

  test("INSERT INTO BY NAME REPLACE USING is blocked when feature flag is disabled") {
    withSQLConf(SQLConf.INSERT_INTO_REPLACE_USING_BY_NAME_ENABLED.key -> "false") {
      val ex = intercept[ParseException] {
        parseAndResolve(
          "INSERT INTO testcat.tab AS t BY NAME REPLACE USING (i) SELECT * FROM v2Table")
      }
      assert(ex.getCondition === "INSERT_REPLACE_USING_BY_NAME_NOT_ENABLED")
    }
  }

  test("ALTER COLUMN preserves the owning rule's deferred resolver") {
    var reads = 0
    val rule = new ResolveSessionCatalog(catalogManagerWithDefault) {
      override def conf: SQLConf = {
        reads += 1
        SQLConf.get
      }
    }
    val identifier = Identifier.of(Array("default"), "t")
    val v1Table = createV1TableMock(identifier)
    val target = ResolvedTable.create(v2SessionCatalog, identifier, v1Table)
    val specification = AlterColumnSpec(
      ResolvedFieldName(Nil, v1Table.schema("i")), None, None, Some("comment"), None, None)
    reads = 0
    val resolved = rule(AlterColumns(target, Seq(specification)))
    assert(resolved.isInstanceOf[AlterTableChangeColumnCommand])
    assert(reads == 1)
  }

  test("alter table: alter column") {
    Seq("v1Table" -> true, "v2Table" -> false, "testcat.tab" -> false).foreach {
      case (tblName, useV1Command) =>
        val sql1 = s"ALTER TABLE $tblName ALTER COLUMN i TYPE bigint"
        val sql2 = s"ALTER TABLE $tblName ALTER COLUMN i COMMENT 'new comment'"
        val sql3 =
          s"""ALTER TABLE $tblName ALTER COLUMN
             |  i TYPE bigint,
             |  s SET DEFAULT 'value'""".stripMargin

        val parsed1 = parseAndResolve(sql1)
        val parsed2 = parseAndResolve(sql2)

        if (useV1Command) {
          val tableIdent = TableIdentifier(tblName, Some("default"), Some(SESSION_CATALOG_NAME))
          val oldColumn = StructField("i", IntegerType)
          val newColumn = StructField("i", LongType)
          val expected1 = AlterTableChangeColumnCommand(
            tableIdent, "i", newColumn)
          val expected2 = AlterTableChangeColumnCommand(
            tableIdent, "i", oldColumn.withComment("new comment"))

          comparePlans(parsed1, expected1)
          comparePlans(parsed2, expected2)

          checkError(
            exception = intercept[AnalysisException] {
              parseAndResolve(sql3)
            },
            condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            sqlState = "0A000",
            parameters = Map("tableName" -> "`spark_catalog`.`default`.`v1Table`",
              "operation" -> "ALTER COLUMN in bulk"))

          val sql4 = s"ALTER TABLE $tblName ALTER COLUMN j COMMENT 'new comment'"
          checkError(
            exception = intercept[AnalysisException] {
              parseAndResolve(sql4)
            },
            condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            sqlState = "42703",
            parameters = Map(
              "objectName" -> "`j`",
              "proposal" -> "`i`, `s`, `point`"),
            context = ExpectedContext(fragment = sql4, start = 0, stop = 55))

          val sql5 = s"ALTER TABLE $tblName ALTER COLUMN point.x TYPE bigint"
          val e2 = intercept[AnalysisException] {
            parseAndResolve(sql5)
          }
          checkError(
            exception = e2,
            condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            sqlState = "0A000",
            parameters = Map("tableName" -> "`spark_catalog`.`default`.`v1Table`",
              "operation" -> "ALTER COLUMN with qualified column"))

          checkError(
            exception = intercept[AnalysisException] {
              parseAndResolve(s"ALTER TABLE $tblName ALTER COLUMN i SET NOT NULL")
            },
            condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            sqlState = "0A000",
            parameters = Map("tableName" -> "`spark_catalog`.`default`.`v1Table`",
              "operation" -> "ALTER COLUMN ... SET NOT NULL"))
        } else {
          parsed1 match {
            case AlterColumns(
                _: ResolvedTable,
                Seq(AlterColumnSpec(
                  column: ResolvedFieldName,
                  Some(LongType),
                  None,
                  None,
                  None,
                  None,
                  false,
                  false)),
                _) =>
              assert(column.name == Seq("i"))
            case _ => fail("expect AlterColumns")
          }

          parsed2 match {
            case AlterColumns(
                _: ResolvedTable,
                Seq(AlterColumnSpec(
                  column: ResolvedFieldName,
                  None,
                  None,
                  Some("new comment"),
                  None,
                  None,
                  false,
                  false)),
                _) =>
              assert(column.name == Seq("i"))
            case _ => fail("expect AlterColumns")
          }

          val parsed3 = parseAndResolve(sql3)
          parsed3 match {
            case AlterColumns(
                _: ResolvedTable,
                Seq(
                  AlterColumnSpec(
                    column1: ResolvedFieldName,
                    Some(LongType),
                    None,
                    None,
                    None,
                    None,
                    false,
                    false),
                  AlterColumnSpec(
                    column2: ResolvedFieldName,
                    None,
                    None,
                    None,
                    None,
                    Some(DefaultValueExpression(_, _, _)),
                    false,
                    false)),
                _) =>
              assert(column1.name == Seq("i"))
              assert(column2.name == Seq("s"))
            case _ => fail("expect AlterColumns")
          }
        }
    }

    val sql = s"ALTER TABLE v1HiveTable ALTER COLUMN i TYPE char(1)"
    val newColumnWithCleanedType = StructField("i", CharType(1), true)
    val expected = AlterTableChangeColumnCommand(
      TableIdentifier("v1HiveTable", Some("default"), Some(SESSION_CATALOG_NAME)),
      "i", newColumnWithCleanedType)
    val parsed = parseAndResolve(sql)
    comparePlans(parsed, expected)
  }

  test("SPARK-51010: AlterColumnSpec should correctly report resolved status") {
    val unresolvedSpec = AlterColumnSpec(
      ResolvedFieldName(Seq("test"), StructField("i", IntegerType)),
      newDataType = None,
      newNullability = None,
      newComment = None,
      newPosition = Some(UnresolvedFieldPosition(TableChange.ColumnPosition.first)),
      newDefaultExpression = None)
    assert(!unresolvedSpec.resolved)

    val partiallyResolvedSpec = unresolvedSpec.copy(
      column = ResolvedFieldName(Seq("test"), StructField("i", IntegerType)))
    assert(!partiallyResolvedSpec.resolved)

    val resolvedSpec = partiallyResolvedSpec.copy(
      newPosition = Some(ResolvedFieldPosition(TableChange.ColumnPosition.first)))
    assert(resolvedSpec.resolved)
  }

  test("alter table: alter column action is not specified") {
    val sql = "ALTER TABLE v1Table ALTER COLUMN i"
    checkError(
      exception = intercept[ParseException] {
        parseAndResolve(sql)
      },
      condition = "_LEGACY_ERROR_TEMP_0035",
      parameters = Map("message" ->
        "ALTER TABLE table ALTER COLUMN requires a TYPE, a SET/DROP, a COMMENT, or a FIRST/AFTER"),
      context = ExpectedContext(fragment = sql, start = 0, stop = 33))
  }

  test("alter table: alter column case sensitivity for v1 table") {
    val tblName = "v1Table"
    Seq(true, false).foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
        val sql = s"ALTER TABLE $tblName ALTER COLUMN I COMMENT 'new comment'"
        if (caseSensitive) {
          checkError(
            exception = intercept[AnalysisException] {
              parseAndResolve(sql)
            },
            condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            sqlState = "42703",
            parameters = Map(
              "objectName" -> "`I`",
              "proposal" -> "`i`, `s`, `point`"),
            context = ExpectedContext(fragment = sql, start = 0, stop = 55))
        } else {
          val actual = parseAndResolve(sql)
          val expected = AlterTableChangeColumnCommand(
            TableIdentifier(tblName, Some("default"), Some(SESSION_CATALOG_NAME)),
            "i",
            StructField("i", IntegerType).withComment("new comment"))
          comparePlans(actual, expected)
        }
      }
    }
  }

  test("alter table: hive style change column") {
    Seq("v2Table", "testcat.tab").foreach { tblName =>
      parseAndResolve(s"ALTER TABLE $tblName CHANGE COLUMN i i int COMMENT 'an index'") match {
        case AlterColumns(
            _: ResolvedTable,
            Seq(AlterColumnSpec(
              _: ResolvedFieldName,
              None,
              None,
              Some(comment),
              None,
              None,
              false,
              false)),
            _) =>
          assert(comment == "an index")
        case _ => fail("expect AlterTableAlterColumn with comment change only")
      }

      parseAndResolve(s"ALTER TABLE $tblName CHANGE COLUMN i i long COMMENT 'an index'") match {
        case AlterColumns(
            _: ResolvedTable,
            Seq(AlterColumnSpec(
              _: ResolvedFieldName,
              Some(dataType),
              None,
              Some(comment),
              None,
              None,
              false,
              false)),
            _) =>
          assert(comment == "an index")
          assert(dataType == LongType)
        case _ => fail("expect AlterTableAlterColumn with type and comment changes")
      }
    }
  }

  val DSV2ResolutionTests = {
    val v2SessionCatalogTable = s"${CatalogManager.SESSION_CATALOG_NAME}.default.v2Table"
    Seq(
      ("ALTER TABLE testcat.tab ALTER COLUMN i TYPE bigint", false),
      ("ALTER TABLE tab ALTER COLUMN i TYPE bigint", false),
      (s"ALTER TABLE $v2SessionCatalogTable ALTER COLUMN i TYPE bigint", true),
      ("INSERT INTO TABLE tab VALUES (1, 'a')", false),
      ("INSERT INTO TABLE testcat.tab VALUES (1, 'a')", false),
      (s"INSERT INTO TABLE $v2SessionCatalogTable VALUES (1, 'a')", true),
      ("DESC TABLE tab", false),
      ("DESC TABLE testcat.tab", false),
      (s"DESC TABLE $v2SessionCatalogTable", true),
      ("SHOW TBLPROPERTIES tab", false),
      ("SHOW TBLPROPERTIES testcat.tab", false),
      (s"SHOW TBLPROPERTIES $v2SessionCatalogTable", true),
      ("SELECT * from tab", false),
      ("SELECT * from testcat.tab", false),
      (s"SELECT * from $v2SessionCatalogTable", true)
    )
  }

  DSV2ResolutionTests.foreach { case (sql, isSessionCatalog) =>
    test(s"Data source V2 relation resolution '$sql'") {
      val parsed = parseAndResolve(sql, withDefault = true)
      val catalog = if (isSessionCatalog) v2SessionCatalog else testCat
      val tableIdent = if (isSessionCatalog) "v2Table" else "tab"
      parsed match {
        case AlterColumns(r: ResolvedTable, _, _) =>
          assert(r.catalog == catalog)
          assert(r.identifier.name() == tableIdent)
        case Project(_, AsDataSourceV2Relation(r)) =>
          assert(r.catalog.contains(catalog))
          assert(r.identifier.exists(_.name() == tableIdent))
        case AppendData(r: DataSourceV2Relation, _, _, _, _, _, _, _) =>
          assert(r.catalog.contains(catalog))
          assert(r.identifier.exists(_.name() == tableIdent))
        case DescribeRelation(r: ResolvedTable, _, _) =>
          assert(r.catalog == catalog)
          assert(r.identifier.name() == tableIdent)
        case ShowTableProperties(r: ResolvedTable, _, _) =>
          assert(r.catalog == catalog)
          assert(r.identifier.name() == tableIdent)
        case ShowTablePropertiesCommand(t: TableIdentifier, _, _) =>
          assert(t.identifier == tableIdent)
      }
    }
  }

  test("MERGE INTO TABLE - primary") {
    def getAttributes(plan: LogicalPlan): (AttributeReference, AttributeReference) =
      (plan.output.find(_.name == "i").get.asInstanceOf[AttributeReference],
        plan.output.find(_.name == "s").get.asInstanceOf[AttributeReference])

    def checkMergeConditionResolution(
        target: LogicalPlan,
        source: LogicalPlan,
        mergeCondition: Expression): Unit = {
      val (si, _) = getAttributes(source)
      val (ti, _) = getAttributes(target)
      mergeCondition match {
        case EqualTo(l: AttributeReference, r: AttributeReference) =>
          assert(l.sameRef(ti) && r.sameRef(si))
        case Literal(_, BooleanType) => // this is acceptable as a merge condition
        case other => fail("unexpected merge condition " + other)
      }
    }

    def checkMatchedClausesResolution(
        target: LogicalPlan,
        source: LogicalPlan,
        deleteCondAttr: Option[AttributeReference],
        updateCondAttr: Option[AttributeReference],
        updateAssigns: Seq[Assignment],
        starInUpdate: Boolean = false): Unit = {
      val (si, ss) = getAttributes(source)
      val (ti, ts) = getAttributes(target)
      deleteCondAttr.foreach(a => assert(a.sameRef(ts)))
      updateCondAttr.foreach(a => assert(a.sameRef(ts)))

      if (starInUpdate) {
        assert(updateAssigns.size == 2)
        assert(updateAssigns(0).key.asInstanceOf[AttributeReference].sameRef(ti))
        assert(updateAssigns(0).value.asInstanceOf[AttributeReference].sameRef(si))
        assert(updateAssigns(1).key.asInstanceOf[AttributeReference].sameRef(ts))
        assert(updateAssigns(1).value.asInstanceOf[AttributeReference].sameRef(ss))
      } else {
        assert(updateAssigns.size == 1)
        assert(updateAssigns.head.key.asInstanceOf[AttributeReference].sameRef(ts))
        assert(updateAssigns.head.value.asInstanceOf[AttributeReference].sameRef(ss))
      }
    }

    def checkNotMatchedClausesResolution(
        target: LogicalPlan,
        source: LogicalPlan,
        insertCondAttr: Option[AttributeReference],
        insertAssigns: Seq[Assignment],
        starInInsert: Boolean = false): Unit = {
      val (si, ss) = getAttributes(source)
      val (ti, ts) = getAttributes(target)
      insertCondAttr.foreach(a => assert(a.sameRef(ss)))

      if (starInInsert) {
        assert(insertAssigns.size == 2)
        assert(insertAssigns(0).key.asInstanceOf[AttributeReference].sameRef(ti))
        assert(insertAssigns(0).value.asInstanceOf[AttributeReference].sameRef(si))
        assert(insertAssigns(1).key.asInstanceOf[AttributeReference].sameRef(ts))
        assert(insertAssigns(1).value.asInstanceOf[AttributeReference].sameRef(ss))
      } else {
        assert(insertAssigns.size == 2)
        assert(insertAssigns(0).key.asInstanceOf[AttributeReference].sameRef(ti))
        assert(insertAssigns(0).value.asInstanceOf[AttributeReference].sameRef(si))
        assert(insertAssigns(1).key.asInstanceOf[AttributeReference].sameRef(ts))
        assert(insertAssigns(1).value.asInstanceOf[AttributeReference].sameRef(ss))
      }
    }

    def checkNotMatchedBySourceClausesResolution(
        target: LogicalPlan,
        deleteCondAttr: Option[AttributeReference],
        updateCondAttr: Option[AttributeReference],
        updateAssigns: Seq[Assignment]): Unit = {
      val (_, ts) = getAttributes(target)
      deleteCondAttr.foreach(a => assert(a.sameRef(ts)))
      updateCondAttr.foreach(a => assert(a.sameRef(ts)))
      assert(updateAssigns.size == 1)
      assert(updateAssigns.head.key.asInstanceOf[AttributeReference].sameRef(ts))
    }

    Seq(("v2Table", "v2Table1"), ("testcat.tab", "testcat.tab1")).foreach {
      case(target, source) =>
        // basic
        val sql1 =
          s"""
             |MERGE WITH SCHEMA EVOLUTION INTO $target AS target
             |USING $source AS source
             |ON target.i = source.i
             |WHEN MATCHED AND (target.s='delete') THEN DELETE
             |WHEN MATCHED AND (target.s='update') THEN UPDATE SET target.s = source.s
             |WHEN NOT MATCHED AND (source.s='insert')
             |  THEN INSERT (target.i, target.s) values (source.i, source.s)
             |WHEN NOT MATCHED BY SOURCE AND (target.s='delete') THEN DELETE
             |WHEN NOT MATCHED BY SOURCE AND (target.s='update') THEN UPDATE SET target.s = 'delete'
           """.stripMargin
        parseAndResolve(sql1) match {
          case MergeIntoTable(
              SubqueryAlias(AliasIdentifier("target", Seq()), AsDataSourceV2Relation(target)),
              SubqueryAlias(AliasIdentifier("source", Seq()), AsDataSourceV2Relation(source)),
              mergeCondition,
              Seq(DeleteAction(Some(EqualTo(dl: AttributeReference, StringLiteral("delete")))),
                UpdateAction(Some(EqualTo(ul: AttributeReference, StringLiteral("update"))),
                  updateAssigns, _)),
              Seq(InsertAction(Some(EqualTo(il: AttributeReference, StringLiteral("insert"))),
                  insertAssigns)),
              Seq(DeleteAction(Some(EqualTo(ndl: AttributeReference, StringLiteral("delete")))),
                UpdateAction(Some(EqualTo(nul: AttributeReference, StringLiteral("update"))),
                  notMatchedBySourceUpdateAssigns, _)),
              withSchemaEvolution, _) =>
            checkMergeConditionResolution(target, source, mergeCondition)
            checkMatchedClausesResolution(target, source, Some(dl), Some(ul), updateAssigns)
            checkNotMatchedClausesResolution(target, source, Some(il), insertAssigns)
            checkNotMatchedBySourceClausesResolution(target, Some(ndl), Some(nul),
              notMatchedBySourceUpdateAssigns)
            assert(withSchemaEvolution === true)

          case other => fail("Expect MergeIntoTable, but got:\n" + other.treeString)
        }

        // star with schema evolution
        val sqlStarSchemaEvolution =
          s"""
             |MERGE WITH SCHEMA EVOLUTION INTO $target AS target
             |USING $source AS source
             |ON target.i = source.i
             |WHEN MATCHED AND (target.s='delete') THEN DELETE
             |WHEN MATCHED AND (target.s='update') THEN UPDATE SET *
             |WHEN NOT MATCHED AND (source.s='insert') THEN INSERT *
           """.stripMargin
        parseAndResolve(sqlStarSchemaEvolution) match {
          case MergeIntoTable(
          SubqueryAlias(AliasIdentifier("target", Seq()), AsDataSourceV2Relation(target)),
          SubqueryAlias(AliasIdentifier("source", Seq()), AsDataSourceV2Relation(source)),
          mergeCondition,
          Seq(DeleteAction(Some(EqualTo(dl: AttributeReference, StringLiteral("delete")))),
          UpdateAction(Some(EqualTo(ul: AttributeReference,
          StringLiteral("update"))), updateAssigns, _)),
          Seq(InsertAction(Some(EqualTo(il: AttributeReference, StringLiteral("insert"))),
          insertAssigns)),
          Seq(),
          withSchemaEvolution, _) =>
            checkMergeConditionResolution(target, source, mergeCondition)
            checkMatchedClausesResolution(target, source, Some(dl), Some(ul), updateAssigns,
              starInUpdate = true)
            checkNotMatchedClausesResolution(target, source, Some(il), insertAssigns,
              starInInsert = true)
            assert(withSchemaEvolution === true)

          case other => fail("Expect MergeIntoTable, but got:\n" + other.treeString)
        }

        // star
        val sqlStarWithoutSchemaEvolution =
          s"""
             |MERGE INTO $target AS target
             |USING $source AS source
             |ON target.i = source.i
             |WHEN MATCHED AND (target.s='delete') THEN DELETE
             |WHEN MATCHED AND (target.s='update') THEN UPDATE SET *
             |WHEN NOT MATCHED AND (source.s='insert') THEN INSERT *
           """.stripMargin
        parseAndResolve(sqlStarWithoutSchemaEvolution) match {
          case MergeIntoTable(
              SubqueryAlias(AliasIdentifier("target", Seq()), AsDataSourceV2Relation(target)),
              SubqueryAlias(AliasIdentifier("source", Seq()), AsDataSourceV2Relation(source)),
              mergeCondition,
              Seq(DeleteAction(Some(EqualTo(dl: AttributeReference, StringLiteral("delete")))),
                UpdateAction(Some(EqualTo(ul: AttributeReference,
                  StringLiteral("update"))), updateAssigns, _)),
              Seq(InsertAction(Some(EqualTo(il: AttributeReference, StringLiteral("insert"))),
                  insertAssigns)),
              Seq(),
              withSchemaEvolution, _) =>
            checkMergeConditionResolution(target, source, mergeCondition)
            checkMatchedClausesResolution(target, source, Some(dl), Some(ul), updateAssigns,
              starInUpdate = true)
            checkNotMatchedClausesResolution(target, source, Some(il), insertAssigns,
              starInInsert = true)
            assert(withSchemaEvolution === false)

          case other => fail("Expect MergeIntoTable, but got:\n" + other.treeString)
        }

        // merge with star should get resolved into specific actions even if there
        // is no other unresolved expression in the merge
        parseAndResolve(
          s"""
             |MERGE INTO $target AS target
             |USING $source AS source
             |ON true
             |WHEN MATCHED THEN UPDATE SET *
             |WHEN NOT MATCHED THEN INSERT *
           """.stripMargin) match {
          case MergeIntoTable(
              SubqueryAlias(AliasIdentifier("target", Seq()), AsDataSourceV2Relation(target)),
              SubqueryAlias(AliasIdentifier("source", Seq()), AsDataSourceV2Relation(source)),
              mergeCondition,
              Seq(UpdateAction(None, updateAssigns, _)),
              Seq(InsertAction(None, insertAssigns)),
              Seq(),
              withSchemaEvolution, _) =>
            checkMergeConditionResolution(target, source, mergeCondition)
            checkMatchedClausesResolution(target, source, None, None, updateAssigns,
              starInUpdate = true)
            checkNotMatchedClausesResolution(target, source, None, insertAssigns,
              starInInsert = true)
            assert(withSchemaEvolution === false)

          case other => fail("Expect MergeIntoTable, but got:\n" + other.treeString)
        }

        // no additional conditions
        val sql3 =
          s"""
             |MERGE INTO $target AS target
             |USING $source AS source
             |ON target.i = source.i
             |WHEN MATCHED AND (target.s='delete') THEN DELETE
             |WHEN MATCHED THEN UPDATE SET target.s = source.s
             |WHEN NOT MATCHED THEN INSERT (target.i, target.s) values (source.i, source.s)
             |WHEN NOT MATCHED BY SOURCE AND (target.s='delete') THEN DELETE
             |WHEN NOT MATCHED BY SOURCE THEN UPDATE SET target.s = 'delete'
           """.stripMargin
        parseAndResolve(sql3) match {
          case MergeIntoTable(
              SubqueryAlias(AliasIdentifier("target", Seq()), AsDataSourceV2Relation(target)),
              SubqueryAlias(AliasIdentifier("source", Seq()), AsDataSourceV2Relation(source)),
              mergeCondition,
              Seq(DeleteAction(Some(_)), UpdateAction(None, updateAssigns, _)),
              Seq(InsertAction(None, insertAssigns)),
              Seq(DeleteAction(Some(EqualTo(_: AttributeReference, StringLiteral("delete")))),
                UpdateAction(None, notMatchedBySourceUpdateAssigns, _)),
              withSchemaEvolution, _) =>
            checkMergeConditionResolution(target, source, mergeCondition)
            checkMatchedClausesResolution(target, source, None, None, updateAssigns)
            checkNotMatchedClausesResolution(target, source, None, insertAssigns)
            checkNotMatchedBySourceClausesResolution(target, None, None,
              notMatchedBySourceUpdateAssigns)
            assert(withSchemaEvolution === false)

          case other => fail("Expect MergeIntoTable, but got:\n" + other.treeString)
        }

        // using subquery
        val sql4 =
          s"""
             |MERGE INTO $target AS target
             |USING (SELECT * FROM $source) AS source
             |ON target.i = source.i
             |WHEN MATCHED AND (target.s='delete') THEN DELETE
             |WHEN MATCHED AND (target.s='update') THEN UPDATE SET target.s = source.s
             |WHEN NOT MATCHED AND (source.s='insert')
             |  THEN INSERT (target.i, target.s) values (source.i, source.s)
             |WHEN NOT MATCHED BY SOURCE AND (target.s='delete') THEN DELETE
             |WHEN NOT MATCHED BY SOURCE AND (target.s='update') THEN UPDATE SET target.s = 'delete'
           """.stripMargin
        parseAndResolve(sql4) match {
          case MergeIntoTable(
              SubqueryAlias(AliasIdentifier("target", Seq()), AsDataSourceV2Relation(target)),
              SubqueryAlias(AliasIdentifier("source", Seq()), source: Project),
              mergeCondition,
              Seq(DeleteAction(Some(EqualTo(dl: AttributeReference, StringLiteral("delete")))),
                UpdateAction(Some(EqualTo(ul: AttributeReference, StringLiteral("update"))),
                  updateAssigns, _)),
              Seq(InsertAction(Some(EqualTo(il: AttributeReference, StringLiteral("insert"))),
                  insertAssigns)),
              Seq(DeleteAction(Some(EqualTo(ndl: AttributeReference, StringLiteral("delete")))),
                UpdateAction(Some(EqualTo(nul: AttributeReference, StringLiteral("update"))),
                  notMatchedBySourceUpdateAssigns, _)),
              withSchemaEvolution, _) =>
            checkMergeConditionResolution(target, source, mergeCondition)
            checkMatchedClausesResolution(target, source, Some(dl), Some(ul), updateAssigns)
            checkNotMatchedClausesResolution(target, source, Some(il), insertAssigns)
            checkNotMatchedBySourceClausesResolution(target, Some(ndl), Some(nul),
              notMatchedBySourceUpdateAssigns)
            assert(withSchemaEvolution === false)

          case other => fail("Expect MergeIntoTable, but got:\n" + other.treeString)
        }

        // cte
        val sql5 =
          s"""
             |WITH source(s, i) AS
             | (SELECT * FROM $source)
             |MERGE INTO $target AS target
             |USING source
             |ON target.i = source.i
             |WHEN MATCHED AND (target.s='delete') THEN DELETE
             |WHEN MATCHED AND (target.s='update') THEN UPDATE SET target.s = source.s
             |WHEN NOT MATCHED AND (source.s='insert')
             |THEN INSERT (target.i, target.s) values (source.i, source.s)
             |WHEN NOT MATCHED BY SOURCE AND (target.s='delete') THEN DELETE
             |WHEN NOT MATCHED BY SOURCE AND (target.s='update') THEN UPDATE SET target.s = 'delete'
           """.stripMargin
        parseAndResolve(sql5) match {
          case MergeIntoTable(
              SubqueryAlias(AliasIdentifier("target", Seq()), AsDataSourceV2Relation(target)),
              SubqueryAlias(AliasIdentifier("source", Seq()), source: Project),
              mergeCondition,
              Seq(DeleteAction(Some(EqualTo(dl: AttributeReference, StringLiteral("delete")))),
                UpdateAction(Some(EqualTo(ul: AttributeReference, StringLiteral("update"))),
                  updateAssigns, _)),
              Seq(InsertAction(Some(EqualTo(il: AttributeReference, StringLiteral("insert"))),
                  insertAssigns)),
              Seq(DeleteAction(Some(EqualTo(ndl: AttributeReference, StringLiteral("delete")))),
                UpdateAction(Some(EqualTo(nul: AttributeReference, StringLiteral("update"))),
                  notMatchedBySourceUpdateAssigns, _)),
              withSchemaEvolution, _) =>
            checkMergeConditionResolution(target, source, mergeCondition)
            checkMatchedClausesResolution(target, source, Some(dl), Some(ul), updateAssigns)
            checkNotMatchedClausesResolution(target, source, Some(il), insertAssigns)
            checkNotMatchedBySourceClausesResolution(target, Some(ndl), Some(nul),
              notMatchedBySourceUpdateAssigns)
            assert(withSchemaEvolution === false)
          case other => fail("Expect MergeIntoTable, but got:\n" + other.treeString)
        }

        // DEFAULT columns (implicit):
        // All cases of the $target table lack any explicitly-defined DEFAULT columns. Therefore any
        // DEFAULT column references in the below MERGE INTO command should resolve to literal NULL.
        // This test case covers that behavior.
        val sql6 =
          s"""
             |MERGE INTO $target AS target
             |USING $source AS source
             |ON target.i = source.i
             |WHEN MATCHED AND (target.s='delete') THEN DELETE
             |WHEN MATCHED AND (target.s='update')
             |THEN UPDATE SET target.s = DEFAULT, target.i = target.i
             |WHEN NOT MATCHED AND (source.s='insert')
             |  THEN INSERT (target.i, target.s) values (DEFAULT, DEFAULT)
             |WHEN NOT MATCHED BY SOURCE AND (target.s='delete') THEN DELETE
             |WHEN NOT MATCHED BY SOURCE AND (target.s='update') THEN UPDATE SET target.s = DEFAULT
           """.stripMargin
        parseAndResolve(sql6) match {
          case m: MergeIntoTable =>
            val source = m.sourceTable
            val target = m.targetTable
            val ti = target.output.find(_.name == "i").get.asInstanceOf[AttributeReference]
            val si = source.output.find(_.name == "i").get.asInstanceOf[AttributeReference]
            m.mergeCondition match {
              case EqualTo(l: AttributeReference, r: AttributeReference) =>
                assert(l.sameRef(ti) && r.sameRef(si))
              case Literal(_, BooleanType) => // this is acceptable as a merge condition
              case other => fail("unexpected merge condition " + other)
            }
            assert(m.matchedActions.length == 2)
            val first = m.matchedActions(0)
            first match {
              case DeleteAction(Some(EqualTo(_: AttributeReference, StringLiteral("delete")))) =>
              case other => fail("unexpected first matched action " + other)
            }
            val second = m.matchedActions(1)
            second match {
              case UpdateAction(Some(EqualTo(_: AttributeReference, StringLiteral("update"))),
                Seq(
                  Assignment(_: AttributeReference, Literal(null, StringType)),
                  Assignment(_: AttributeReference, _: AttributeReference)), _) =>
              case other => fail("unexpected second matched action " + other)
            }
            assert(m.notMatchedActions.length == 1)
            val negative = m.notMatchedActions(0)
            negative match {
              case InsertAction(Some(EqualTo(_: AttributeReference, StringLiteral("insert"))),
              Seq(Assignment(i: AttributeReference, Literal(null, IntegerType)),
              Assignment(s: AttributeReference, Literal(null, StringType)))) =>
                assert(i.name == "i")
                assert(s.name == "s")
              case other => fail("unexpected not matched action " + other)
            }
            assert(m.notMatchedBySourceActions.length == 2)
            m.notMatchedBySourceActions(0) match {
              case DeleteAction(Some(EqualTo(_: AttributeReference, StringLiteral("delete")))) =>
              case other => fail("unexpected first not matched by source action " + other)
            }
            m.notMatchedBySourceActions(1) match {
              case UpdateAction(Some(EqualTo(_: AttributeReference, StringLiteral("update"))),
                Seq(Assignment(_: AttributeReference, Literal(null, StringType))), _) =>
              case other =>
                fail("unexpected second not matched by source action " + other)
            }
            assert(m.withSchemaEvolution === false)

          case other =>
            fail("Expect MergeIntoTable, but got:\n" + other.treeString)
        }
    }

    // DEFAULT columns (explicit):
    // The defaultvalues table includes explicitly-defined DEFAULT columns in its schema. Therefore,
    // DEFAULT column references in the below MERGE INTO command should resolve to the corresponding
    // values. This test case covers that behavior.
    val mergeDefaultWithExplicitDefaultColumns =
      """
        |MERGE INTO testcat.defaultvalues AS target
        |USING testcat.tab1 AS source
        |ON target.i = source.i
        |WHEN MATCHED AND (target.s = 31) THEN DELETE
        |WHEN MATCHED AND (target.s = 31)
        |  THEN UPDATE SET target.s = DEFAULT
        |WHEN NOT MATCHED AND (source.s='insert')
        |  THEN INSERT (target.i, target.s) values (DEFAULT, DEFAULT)
        |WHEN NOT MATCHED BY SOURCE AND (target.s = 31) THEN DELETE
        |WHEN NOT MATCHED BY SOURCE AND (target.s = 31)
        |  THEN UPDATE SET target.s = DEFAULT
        |""".stripMargin
    parseAndResolve(mergeDefaultWithExplicitDefaultColumns) match {
      case m: MergeIntoTable =>
        val cond = m.mergeCondition
        cond match {
          case EqualTo(Cast(l: AttributeReference, IntegerType, _, _), r: AttributeReference) =>
            assert(l.name == "i")
            assert(r.name == "i")
          case EqualTo(l: AttributeReference, r: AttributeReference) =>
            // ANSI mode on.
            assert(l.name == "i")
            assert(r.name == "i")
          case Literal(_, BooleanType) => // this is acceptable as a merge condition
          case other => fail("unexpected merge condition " + other)
        }
        assert(m.matchedActions.length == 2)
        val first = m.matchedActions(0)
        first match {
          case DeleteAction(Some(EqualTo(_: AttributeReference, Literal(31, IntegerType)))) =>
          case other => fail("unexpected first matched action " + other)
        }
        val second = m.matchedActions(1)
        second match {
          case UpdateAction(Some(EqualTo(_: AttributeReference, Literal(31, IntegerType))),
          Seq(Assignment(_: AttributeReference, Literal(42, IntegerType))), _) =>
          case other => fail("unexpected second matched action " + other)
        }
        assert(m.notMatchedActions.length == 1)
        val negative = m.notMatchedActions(0)
        negative match {
          case InsertAction(Some(EqualTo(_: AttributeReference, StringLiteral("insert"))),
          Seq(Assignment(_: AttributeReference, Literal(true, BooleanType)),
          Assignment(_: AttributeReference, Literal(42, IntegerType)))) =>
          case other => fail("unexpected not matched action " + other)
        }
        assert(m.notMatchedBySourceActions.length == 2)
        m.notMatchedBySourceActions(0) match {
          case DeleteAction(Some(EqualTo(_: AttributeReference, Literal(31, IntegerType)))) =>
          case other => fail("unexpected first not matched by source action " + other)
        }
        m.notMatchedBySourceActions(1) match {
          case UpdateAction(Some(EqualTo(_: AttributeReference, Literal(31, IntegerType))),
          Seq(Assignment(_: AttributeReference, Literal(42, IntegerType))), _) =>
          case other => fail("unexpected second not matched by source action " + other)
        }
        assert(m.withSchemaEvolution === false)

      case other =>
        fail("Expect MergeIntoTable, but got:\n" + other.treeString)
    }

    // DEFAULT column reference in the merge condition:
    // This MERGE INTO command includes an ON clause with a DEFAULT column reference. This
    // DEFAULT column won't be resolved.
    val mergeWithDefaultReferenceInMergeCondition =
      """
        |MERGE INTO testcat.tab AS target
        |USING testcat.tab1 AS source
        |ON target.i = DEFAULT
        |WHEN MATCHED AND (target.s = 31) THEN DELETE
        |WHEN MATCHED AND (target.s = 31)
        |  THEN UPDATE SET target.s = DEFAULT
        |WHEN NOT MATCHED AND (source.s='insert')
        |  THEN INSERT (target.i, target.s) values (DEFAULT, DEFAULT)
        |WHEN NOT MATCHED BY SOURCE AND (target.s = 31) THEN DELETE
        |WHEN NOT MATCHED BY SOURCE AND (target.s = 31)
        |  THEN UPDATE SET target.s = DEFAULT
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException] {
        parseAndResolve(mergeWithDefaultReferenceInMergeCondition, checkAnalysis = true)
      },
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      parameters = Map("objectName" -> "`DEFAULT`",
        "proposal" -> "`target`.`i`, `source`.`i`, `target`.`s`, `source`.`s`"),
      context = ExpectedContext(
        fragment = "DEFAULT",
        start = 77,
        stop = 83))

    // DEFAULT column reference within a complex expression:
    // This MERGE INTO command includes a WHEN MATCHED clause with a DEFAULT column reference as
    // of a complex expression (DEFAULT + 1). This is invalid and column won't be resolved.
    val mergeWithDefaultReferenceAsPartOfComplexExpression =
      """
        |MERGE INTO testcat.tab AS target
        |USING testcat.tab1 AS source
        |ON target.i = source.i
        |WHEN MATCHED AND (target.s = 31) THEN DELETE
        |WHEN MATCHED AND (target.s = 31)
        |  THEN UPDATE SET target.s = DEFAULT + 1
        |WHEN NOT MATCHED AND (source.s='insert')
        |  THEN INSERT (target.i, target.s) values (DEFAULT, DEFAULT)
        |WHEN NOT MATCHED BY SOURCE AND (target.s = 31) THEN DELETE
        |WHEN NOT MATCHED BY SOURCE AND (target.s = 31)
        |  THEN UPDATE SET target.s = DEFAULT + 1
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException] {
        parseAndResolve(mergeWithDefaultReferenceAsPartOfComplexExpression)
      },
      condition = "DEFAULT_PLACEMENT_INVALID",
      parameters = Map.empty)

    val mergeWithDefaultReferenceForNonNullableCol =
      """
        |MERGE INTO testcat.tab2 AS target
        |USING testcat.tab1 AS source
        |ON target.i = source.i
        |WHEN NOT MATCHED AND (source.s = 'insert')
        |  THEN INSERT (target.i, target.x) VALUES (1, DEFAULT)
        |""".stripMargin
    checkError(
      exception = intercept[AnalysisException] {
        parseAndResolve(mergeWithDefaultReferenceForNonNullableCol)
      },
      condition = "NO_DEFAULT_COLUMN_VALUE_AVAILABLE",
      parameters = Map("colName" -> "`x`")
    )

    // Ambiguous DEFAULT column reference when the table itself contains a column named
    // "DEFAULT".
    val mergeIntoTableWithColumnNamedDefault =
      """
        |MERGE INTO testcat.tablewithcolumnnameddefault AS target
        |USING testcat.tab1 AS source
        |ON default = source.i
        |WHEN MATCHED AND (target.s = 32) THEN DELETE
        |WHEN MATCHED AND (target.s = 32)
        |  THEN UPDATE SET target.s = DEFAULT
        |WHEN NOT MATCHED AND (source.s='insert')
        |  THEN INSERT (target.s) values (DEFAULT)
        |WHEN NOT MATCHED BY SOURCE AND (target.s = 32) THEN DELETE
        |WHEN NOT MATCHED BY SOURCE AND (target.s = 32)
        |  THEN UPDATE SET target.s = DEFAULT
        |""".stripMargin
    parseAndResolve(mergeIntoTableWithColumnNamedDefault, withDefault = true) match {
      case m: MergeIntoTable =>
        val target = m.targetTable
        val d = target.output.find(_.name == "default").get.asInstanceOf[AttributeReference]
        m.mergeCondition match {
          case EqualTo(Cast(l: AttributeReference, _, _, _), _) =>
            assert(l.sameRef(d))
          case Literal(_, BooleanType) => // this is acceptable as a merge condition
          case other =>
            fail("unexpected merge condition " + other)
        }
        assert(m.matchedActions.length == 2)
        assert(m.notMatchedActions.length == 1)
        assert(m.notMatchedBySourceActions.length == 2)
        assert(m.withSchemaEvolution === false)

      case other =>
        fail("Expect MergeIntoTable, but got:\n" + other.treeString)
    }

    // no aliases
    Seq(("v2Table", "v2Table1"), ("testcat.tab", "testcat.tab1")).foreach { pair =>
      def referenceNames(target: String, column: String): String = target match {
        case "v2Table" => s"[`spark_catalog`.`default`.`v2Table1`.`$column`, " +
          s"`spark_catalog`.`default`.`v2Table`.`$column`]"
        case "testcat.tab" => s"[`testcat`.`tab1`.`$column`, `testcat`.`tab`.`$column`]"
      }

      val target = pair._1
      val source = pair._2
      val sql1 =
        s"""
           |MERGE INTO $target
           |USING $source
           |ON 1 = 1
           |WHEN MATCHED AND (${target}.s='delete') THEN DELETE
           |WHEN MATCHED THEN UPDATE SET s = 1
           |WHEN NOT MATCHED AND (s = 'a') THEN INSERT (i) values (i)
           |WHEN NOT MATCHED BY SOURCE AND (${target}.s='delete') THEN DELETE
           |WHEN NOT MATCHED BY SOURCE THEN UPDATE SET s = 1
         """.stripMargin

      parseAndResolve(sql1) match {
        case MergeIntoTable(
            AsDataSourceV2Relation(target),
            AsDataSourceV2Relation(source),
            _,
            Seq(DeleteAction(Some(_)), UpdateAction(None, firstUpdateAssigns, _)),
            Seq(InsertAction(
              Some(EqualTo(il: AttributeReference, StringLiteral("a"))),
            insertAssigns)),
            Seq(DeleteAction(Some(_)), UpdateAction(None, secondUpdateAssigns, _)),
            withSchemaEvolution, _) =>
          val ti = target.output.find(_.name == "i").get
          val ts = target.output.find(_.name == "s").get
          val si = source.output.find(_.name == "i").get
          val ss = source.output.find(_.name == "s").get

          // INSERT condition is resolved with source table only, so column `s` is not ambiguous.
          assert(il.sameRef(ss))
          assert(firstUpdateAssigns.size == 1)
          // UPDATE key is resolved with target table only, so column `s` is not ambiguous.
          assert(firstUpdateAssigns.head.key.asInstanceOf[AttributeReference].sameRef(ts))
          assert(insertAssigns.size == 1)
          // INSERT key is resolved with target table only, so column `i` is not ambiguous.
          assert(insertAssigns.head.key.asInstanceOf[AttributeReference].sameRef(ti))
          // INSERT value is resolved with source table only, so column `i` is not ambiguous.
          assert(insertAssigns.head.value.asInstanceOf[AttributeReference].sameRef(si))
          assert(secondUpdateAssigns.size == 1)
          // UPDATE key is resolved with target table only, so column `s` is not ambiguous.
          assert(secondUpdateAssigns.head.key.asInstanceOf[AttributeReference].sameRef(ts))
          assert(withSchemaEvolution === false)

        case p => fail("Expect MergeIntoTable, but got:\n" + p.treeString)
      }

      val sql2 =
        s"""MERGE INTO $target
           |USING $source
           |ON i = 1
           |WHEN MATCHED THEN DELETE""".stripMargin
      // merge condition is resolved with both target and source tables, and we can't
      // resolve column `i` as it's ambiguous.
      checkError(
        exception = intercept[AnalysisException](parseAndResolve(sql2)),
        condition = "AMBIGUOUS_REFERENCE",
        parameters = Map("name" -> "`i`", "referenceNames" -> referenceNames(target, "i")),
        context = ExpectedContext(
          fragment = "i",
          start = 22 + target.length + source.length,
          stop = 22 + target.length + source.length))

      val sql3 =
        s"""MERGE INTO $target
           |USING $source
           |ON 1 = 1
           |WHEN MATCHED AND (s='delete') THEN DELETE""".stripMargin
      // delete condition is resolved with both target and source tables, and we can't
      // resolve column `s` as it's ambiguous.
      checkError(
        exception = intercept[AnalysisException](parseAndResolve(sql3)),
        condition = "AMBIGUOUS_REFERENCE",
        parameters = Map("name" -> "`s`", "referenceNames" -> referenceNames(target, "s")),
        context = ExpectedContext(
          fragment = "s",
          start = 46 + target.length + source.length,
          stop = 46 + target.length + source.length))

      val sql4 =
        s"""MERGE INTO $target
           |USING $source
           |ON 1 = 1
           |WHEN MATCHED AND (s = 'a') THEN UPDATE SET i = 1""".stripMargin
      // update condition is resolved with both target and source tables, and we can't
      // resolve column `s` as it's ambiguous.
      checkError(
        exception = intercept[AnalysisException](parseAndResolve(sql4)),
        condition = "AMBIGUOUS_REFERENCE",
        parameters = Map("name" -> "`s`", "referenceNames" -> referenceNames(target, "s")),
        context = ExpectedContext(
          fragment = "s",
          start = 46 + target.length + source.length,
          stop = 46 + target.length + source.length))

      val sql5 =
        s"""MERGE INTO $target
           |USING $source
           |ON 1 = 1
           |WHEN MATCHED THEN UPDATE SET s = s""".stripMargin
      // update value is resolved with both target and source tables, and we can't
      // resolve column `s` as it's ambiguous.
      checkError(
        exception = intercept[AnalysisException](parseAndResolve(sql5)),
        condition = "AMBIGUOUS_REFERENCE",
        parameters = Map("name" -> "`s`", "referenceNames" -> referenceNames(target, "s")),
        context = ExpectedContext(
          fragment = "s",
          start = 61 + target.length + source.length,
          stop = 61 + target.length + source.length))

      val sql6 =
        s"""
           |MERGE INTO $target
           |USING $source
           |ON target.i = source.i
           |WHEN NOT MATCHED BY SOURCE AND (s = 'b') THEN DELETE
           |WHEN NOT MATCHED BY SOURCE AND (s = 'a') THEN UPDATE SET i = 1
         """.stripMargin
      // not matched by source clauses are resolved using the target table only, resolving columns
      // is not ambiguous.
      val parsed = parseAndResolve(sql6)
      parsed match {
        case MergeIntoTable(
            AsDataSourceV2Relation(target),
            _,
            _,
            Seq(),
            Seq(),
            notMatchedBySourceActions,
            withSchemaEvolution, _) =>
          assert(notMatchedBySourceActions.length == 2)
          notMatchedBySourceActions(0) match {
            case DeleteAction(Some(EqualTo(dl: AttributeReference, StringLiteral("b")))) =>
              // DELETE condition is resolved with target table only, so column `s` is not
              // ambiguous.
              val ts = target.output.find(_.name == "s").get
              assert(dl.sameRef(ts))
            case other => fail("unexpected first not matched by source action " + other)
          }
          notMatchedBySourceActions(1) match {
            case UpdateAction(Some(EqualTo(ul: AttributeReference, StringLiteral("a"))),
                Seq(Assignment(us: AttributeReference, IntegerLiteral(1))), _) =>
              // UPDATE condition and assignment are resolved with target table only, so column `s`
              // and `i` are not ambiguous.
              val ts = target.output.find(_.name == "s").get
              val ti = target.output.find(_.name == "i").get
              assert(ul.sameRef(ts))
              assert(us.sameRef(ti))
            case other => fail("unexpected second not matched by source action " + other)
          }
          assert(withSchemaEvolution === false)
      }

      val sql7 =
        s"""
           |MERGE INTO $target
           |USING $source
           |ON 1 = 1
           |WHEN NOT MATCHED BY SOURCE THEN UPDATE SET $target.s = $source.s
         """.stripMargin
      // update value in not matched by source clause can only reference the target table.
      checkError(
        exception = intercept[AnalysisException](parseAndResolve(sql7)),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map("objectName" -> s"${toSQLId(source)}.`s`", "proposal" -> "`i`, `s`"),
        context = ExpectedContext(
          fragment = s"$source.s",
          start = 77 + target.length * 2 + source.length,
          stop = 78 + target.length * 2 + source.length * 2))
    }

    val sql1 =
      s"""
         |MERGE INTO non_exist_target
         |USING non_exist_source
         |ON target.i = source.i
         |WHEN MATCHED AND (non_exist_target.s='delete') THEN DELETE
         |WHEN MATCHED THEN UPDATE SET *
         |WHEN NOT MATCHED THEN INSERT *
       """.stripMargin
    val parsed = parseAndResolve(sql1)
    parsed match {
      case u: MergeIntoTable =>
        assert(u.targetTable.isInstanceOf[UnresolvedRelation])
        assert(u.sourceTable.isInstanceOf[UnresolvedRelation])
        assert(u.withSchemaEvolution === false)
      case _ => fail("Expect MergeIntoTable, but got:\n" + parsed.treeString)
    }

    // UPDATE * with incompatible schema between source and target tables.
    val sql2 =
      """MERGE INTO testcat.tab
         |USING testcat.tab2
         |ON 1 = 1
         |WHEN MATCHED THEN UPDATE SET *""".stripMargin
    checkError(
      exception = intercept[AnalysisException](parseAndResolve(sql2)),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      parameters = Map("objectName" -> "`s`", "proposal" -> "`i`, `x`"),
      context = ExpectedContext(fragment = sql2, start = 0, stop = 80))

    // INSERT * with incompatible schema between source and target tables.
    val sql3 =
      """MERGE INTO testcat.tab
        |USING testcat.tab2
        |ON 1 = 1
        |WHEN NOT MATCHED THEN INSERT *""".stripMargin
    checkError(
      exception = intercept[AnalysisException](parseAndResolve(sql3)),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      parameters = Map("objectName" -> "`s`", "proposal" -> "`i`, `x`"),
      context = ExpectedContext(fragment = sql3, start = 0, stop = 80))

    val sql4 =
      """
        |MERGE INTO testcat.charvarchar
        |USING testcat.tab2
        |ON 1 = 1
        |WHEN MATCHED THEN UPDATE SET c1='a', c2=1
        |WHEN NOT MATCHED THEN INSERT (c1, c2) VALUES ('b', 2)
        |WHEN NOT MATCHED BY SOURCE THEN UPDATE SET c1='a', c2=1
        |""".stripMargin
    val parsed4 = parseAndResolve(sql4)
    parsed4 match {
      case m: MergeIntoTable =>
        assert(m.matchedActions.length == 1)
        m.matchedActions.head match {
          case UpdateAction(_, Seq(
          Assignment(_, s1: StaticInvoke), Assignment(_, s2: StaticInvoke)), _) =>
            assert(s1.arguments.length == 2)
            assert(s1.functionName == "charTypeWriteSideCheck")
            assert(s2.arguments.length == 2)
            assert(s2.arguments.head.isInstanceOf[Cast])
            val cast = s2.arguments.head.asInstanceOf[Cast]
            assert(cast.getTagValue(Cast.BY_TABLE_INSERTION).isDefined)
            assert(s2.functionName == "varcharTypeWriteSideCheck")
          case other => fail("Expect UpdateAction, but got: " + other)
        }
        assert(m.notMatchedActions.length == 1)
        m.notMatchedActions.head match {
          case InsertAction(_, Seq(
          Assignment(_, s1: StaticInvoke), Assignment(_, s2: StaticInvoke))) =>
            assert(s1.arguments.length == 2)
            assert(s1.functionName == "charTypeWriteSideCheck")
            assert(s2.arguments.length == 2)
            assert(s2.arguments.head.isInstanceOf[Cast])
            val cast = s2.arguments.head.asInstanceOf[Cast]
            assert(cast.getTagValue(Cast.BY_TABLE_INSERTION).isDefined)
            assert(s2.functionName == "varcharTypeWriteSideCheck")
          case other => fail("Expect UpdateAction, but got: " + other)
        }
        assert(m.notMatchedBySourceActions.length == 1)
        m.notMatchedBySourceActions.head match {
          case UpdateAction(_, Seq(
          Assignment(_, s1: StaticInvoke), Assignment(_, s2: StaticInvoke)), _) =>
            assert(s1.arguments.length == 2)
            assert(s1.functionName == "charTypeWriteSideCheck")
            assert(s2.arguments.length == 2)
            assert(s2.arguments.head.isInstanceOf[Cast])
            val cast = s2.arguments.head.asInstanceOf[Cast]
            assert(cast.getTagValue(Cast.BY_TABLE_INSERTION).isDefined)
            assert(s2.functionName == "varcharTypeWriteSideCheck")
          case other => fail("Expect UpdateAction, but got: " + other)
        }
        assert(m.withSchemaEvolution === false)
      case other => fail("Expect MergeIntoTable, but got:\n" + other.treeString)
    }
  }

  test("MERGE INTO TABLE - skip filling missing cols on v2 tables that accept any schema") {
    val sql =
      s"""
         |MERGE INTO testcat.v2TableWithAcceptAnySchemaCapability AS target
         |USING v2Table AS source
         |ON target.i = source.i
         |WHEN MATCHED THEN DELETE
         |WHEN NOT MATCHED THEN INSERT (target.i) values (DEFAULT)
       """.stripMargin

    parseAndResolve(sql) match {
      case MergeIntoTable(
          SubqueryAlias(AliasIdentifier("target", Seq()), AsDataSourceV2Relation(_)),
          SubqueryAlias(AliasIdentifier("source", Seq()), AsDataSourceV2Relation(_)),
          _,
          Seq(DeleteAction(None)),
          Seq(InsertAction(None, insertAssigns)),
          Nil,
          withSchemaEvolution, _) =>
        // There is only one assignment, the missing col is not filled with default value
        assert(insertAssigns.size == 1)
        // Special case: Spark does not resolve any columns in MERGE if table accepts any schema.
        assert(insertAssigns.head.key.asInstanceOf[UnresolvedAttribute].name == "target.i")
        assert(insertAssigns.head.value.asInstanceOf[UnresolvedAttribute].name == "DEFAULT")
        assert(withSchemaEvolution === false)

      case l => fail("Expected unresolved MergeIntoTable, but got:\n" + l.treeString)
    }
  }

  private def compareNormalized(plan1: LogicalPlan, plan2: LogicalPlan): Unit = {
    /**
     * Normalizes plans:
     * - CreateTable the createTime in tableDesc will replaced by -1L.
     */
    def normalizePlan(plan: LogicalPlan): LogicalPlan = {
      plan match {
        case CreateTableV1(tableDesc, mode, query) =>
          val newTableDesc = tableDesc.copy(createTime = -1L)
          CreateTableV1(newTableDesc, mode, query)
        case _ => plan // Don't transform
      }
    }
    comparePlans(normalizePlan(plan1), normalizePlan(plan2))
  }

  test("create table - schema") {
    def createTable(
        table: String,
        database: Option[String] = None,
        tableType: CatalogTableType = CatalogTableType.MANAGED,
        storage: CatalogStorageFormat = CatalogStorageFormat.empty.copy(
          inputFormat = HiveSerDe.sourceToSerDe("textfile").get.inputFormat,
          outputFormat = HiveSerDe.sourceToSerDe("textfile").get.outputFormat,
          serde = Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")),
        schema: StructType = new StructType,
        provider: Option[String] = Some("hive"),
        partitionColumnNames: Seq[String] = Seq.empty,
        comment: Option[String] = None,
        mode: SaveMode = SaveMode.ErrorIfExists,
        query: Option[LogicalPlan] = None): CreateTableV1 = {
      CreateTableV1(
        CatalogTable(
          identifier = TableIdentifier(table, database,
            if (database.isDefined) Some(SESSION_CATALOG_NAME) else None),
          tableType = tableType,
          storage = storage,
          schema = schema,
          provider = provider,
          partitionColumnNames = partitionColumnNames,
          comment = comment
        ), mode, query
      )
    }

    def compare(sql: String, plan: LogicalPlan): Unit = {
      compareNormalized(parseAndResolve(sql), plan)
    }

    compare("CREATE TABLE my_tab(a INT COMMENT 'test', b STRING) STORED AS textfile",
      createTable(
        table = "my_tab",
        database = Some("default"),
        schema = (new StructType)
            .add("a", IntegerType, nullable = true, "test")
            .add("b", StringType)
      )
    )
    compare("CREATE TABLE my_tab(a INT COMMENT 'test', b STRING) STORED AS textfile " +
        "PARTITIONED BY (c INT, d STRING COMMENT 'test2')",
      createTable(
        table = "my_tab",
        database = Some("default"),
        schema = (new StructType)
            .add("a", IntegerType, nullable = true, "test")
            .add("b", StringType)
            .add("c", IntegerType)
            .add("d", StringType, nullable = true, "test2"),
        partitionColumnNames = Seq("c", "d")
      )
    )
    compare("CREATE TABLE my_tab(id BIGINT, nested STRUCT<col1: STRING,col2: INT>) " +
        "STORED AS textfile",
      createTable(
        table = "my_tab",
        database = Some("default"),
        schema = (new StructType)
            .add("id", LongType)
            .add("nested", (new StructType)
                .add("col1", StringType)
                .add("col2", IntegerType)
            )
      )
    )
    // Partitioned by a StructType should be accepted by `SparkSqlParser` but will fail an analyze
    // rule in `AnalyzeCreateTable`.
    compare("CREATE TABLE my_tab(a INT COMMENT 'test', b STRING) STORED AS textfile " +
        "PARTITIONED BY (nested STRUCT<col1: STRING,col2: INT>)",
      createTable(
        table = "my_tab",
        database = Some("default"),
        schema = (new StructType)
            .add("a", IntegerType, nullable = true, "test")
            .add("b", StringType)
            .add("nested", (new StructType)
                .add("col1", StringType)
                .add("col2", IntegerType)
            ),
        partitionColumnNames = Seq("nested")
      )
    )

    val sql = "CREATE TABLE my_tab(a: INT COMMENT 'test', b: STRING)"
    checkError(
      exception = parseException(parsePlan)(sql),
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "':'", "hint" -> ""))
  }

  test("create hive table - table file format") {
    val allSources = Seq("parquet", "parquetfile", "orc", "orcfile", "avro", "avrofile",
      "sequencefile", "rcfile", "textfile")

    allSources.foreach { s =>
      val query = s"CREATE TABLE my_tab STORED AS $s"
      parseAndResolve(query) match {
        case ct: CreateTableV1 =>
          val hiveSerde = HiveSerDe.sourceToSerDe(s)
          assert(hiveSerde.isDefined)
          assert(ct.tableDesc.storage.serde ==
            hiveSerde.get.serde.orElse(Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")))
          assert(ct.tableDesc.storage.inputFormat == hiveSerde.get.inputFormat)
          assert(ct.tableDesc.storage.outputFormat == hiveSerde.get.outputFormat)
      }
    }
  }

  test("create hive table - row format and table file format") {
    val createTableStart = "CREATE TABLE my_tab ROW FORMAT"
    val fileFormat = s"STORED AS INPUTFORMAT 'inputfmt' OUTPUTFORMAT 'outputfmt'"
    val query1 = s"$createTableStart SERDE 'anything' $fileFormat"
    val query2 = s"$createTableStart DELIMITED FIELDS TERMINATED BY ' ' $fileFormat"

    // No conflicting serdes here, OK
    parseAndResolve(query1) match {
      case parsed1: CreateTableV1 =>
        assert(parsed1.tableDesc.storage.serde == Some("anything"))
        assert(parsed1.tableDesc.storage.inputFormat == Some("inputfmt"))
        assert(parsed1.tableDesc.storage.outputFormat == Some("outputfmt"))
    }

    parseAndResolve(query2) match {
      case parsed2: CreateTableV1 =>
        assert(parsed2.tableDesc.storage.serde ==
            Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"))
        assert(parsed2.tableDesc.storage.inputFormat == Some("inputfmt"))
        assert(parsed2.tableDesc.storage.outputFormat == Some("outputfmt"))
    }
  }

  test("create hive table - row format serde and generic file format") {
    val allSources = Seq("parquet", "orc", "avro", "sequencefile", "rcfile", "textfile")
    val supportedSources = Set("sequencefile", "rcfile", "textfile")

    allSources.foreach { s =>
      val query = s"CREATE TABLE my_tab ROW FORMAT SERDE 'anything' STORED AS $s"
      if (supportedSources.contains(s)) {
        parseAndResolve(query) match {
          case ct: CreateTableV1 =>
            val hiveSerde = HiveSerDe.sourceToSerDe(s)
            assert(hiveSerde.isDefined)
            assert(ct.tableDesc.storage.serde == Some("anything"))
            assert(ct.tableDesc.storage.inputFormat == hiveSerde.get.inputFormat)
            assert(ct.tableDesc.storage.outputFormat == hiveSerde.get.outputFormat)
        }
      } else {
        assertUnsupported(
          query,
          Map("message" -> (s"ROW FORMAT SERDE is incompatible with format '$s', " +
            "which also specifies a serde")),
          ExpectedContext(fragment = query, start = 0, stop = 57 + s.length))
      }
    }
  }

  test("create hive table - row format delimited and generic file format") {
    val allSources = Seq("parquet", "orc", "avro", "sequencefile", "rcfile", "textfile")
    val supportedSources = Set("textfile")

    allSources.foreach { s =>
      val query = s"CREATE TABLE my_tab ROW FORMAT DELIMITED FIELDS TERMINATED BY ' ' STORED AS $s"
      if (supportedSources.contains(s)) {
        parseAndResolve(query) match {
          case ct: CreateTableV1 =>
            val hiveSerde = HiveSerDe.sourceToSerDe(s)
            assert(hiveSerde.isDefined)
            assert(ct.tableDesc.storage.serde == hiveSerde.get.serde
                .orElse(Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")))
            assert(ct.tableDesc.storage.inputFormat == hiveSerde.get.inputFormat)
            assert(ct.tableDesc.storage.outputFormat == hiveSerde.get.outputFormat)
        }
      } else {
        assertUnsupported(
          query,
          Map("message" -> ("ROW FORMAT DELIMITED is only compatible with 'textfile', " +
            s"not '$s'")),
          ExpectedContext(fragment = query, start = 0, stop = 75 + s.length))
      }
    }
  }

  test("create hive external table") {
    val withoutLoc = "CREATE EXTERNAL TABLE my_tab STORED AS parquet"
    parseAndResolve(withoutLoc) match {
      case ct: CreateTableV1 =>
        assert(ct.tableDesc.tableType == CatalogTableType.EXTERNAL)
        assert(ct.tableDesc.storage.locationUri.isEmpty)
    }

    val withLoc = "CREATE EXTERNAL TABLE my_tab STORED AS parquet LOCATION '/something/anything'"
    parseAndResolve(withLoc) match {
      case ct: CreateTableV1 =>
        assert(ct.tableDesc.tableType == CatalogTableType.EXTERNAL)
        assert(ct.tableDesc.storage.locationUri == Some(new URI("/something/anything")))
    }
  }

  test("create hive table - property values must be set") {
    val sql1 = "CREATE TABLE my_tab STORED AS parquet " +
      "TBLPROPERTIES('key_without_value', 'key_with_value'='x')"
    assertUnsupported(
      sql1,
      Map("message" -> "Values must be specified for key(s): [key_without_value]"),
      ExpectedContext(fragment = sql1, start = 0, stop = 93))

    val sql2 = "CREATE TABLE my_tab ROW FORMAT SERDE 'serde' " +
      "WITH SERDEPROPERTIES('key_without_value', 'key_with_value'='x')"
    assertUnsupported(
      sql2,
      Map("message" -> "Values must be specified for key(s): [key_without_value]"),
      ExpectedContext(
        fragment = "ROW FORMAT SERDE 'serde' WITH SERDEPROPERTIES('key_without_value', " +
          "'key_with_value'='x')",
        start = 20,
        stop = 107))
  }

  test("create hive table - location implies external") {
    val query = "CREATE TABLE my_tab STORED AS parquet LOCATION '/something/anything'"
    parseAndResolve(query) match {
      case ct: CreateTableV1 =>
        assert(ct.tableDesc.tableType == CatalogTableType.EXTERNAL)
        assert(ct.tableDesc.storage.locationUri == Some(new URI("/something/anything")))
    }
  }

  test("Duplicate clauses - create hive table") {
    def createTableHeader(duplicateClause: String): String = {
      s"CREATE TABLE my_tab(a INT, b STRING) STORED AS parquet $duplicateClause $duplicateClause"
    }

    val sql1 = createTableHeader("TBLPROPERTIES('test' = 'test2')")
    checkError(
      exception = parseException(parsePlan)(sql1),
      condition = "DUPLICATE_CLAUSES",
      parameters = Map("clauseName" -> "TBLPROPERTIES"),
      context = ExpectedContext(fragment = sql1, start = 0, stop = 117))

    val sql2 = createTableHeader("LOCATION '/tmp/file'")
    checkError(
      exception = parseException(parsePlan)(sql2),
      condition = "DUPLICATE_CLAUSES",
      parameters = Map("clauseName" -> "LOCATION"),
      context = ExpectedContext(fragment = sql2, start = 0, stop = 95))

    val sql3 = createTableHeader("COMMENT 'a table'")
    checkError(
      exception = parseException(parsePlan)(sql3),
      condition = "DUPLICATE_CLAUSES",
      parameters = Map("clauseName" -> "COMMENT"),
      context = ExpectedContext(fragment = sql3, start = 0, stop = 89))

    val sql4 = createTableHeader("CLUSTERED BY(b) INTO 256 BUCKETS")
    checkError(
      exception = parseException(parsePlan)(sql4),
      condition = "DUPLICATE_CLAUSES",
      parameters = Map("clauseName" -> "CLUSTERED BY"),
      context = ExpectedContext(fragment = sql4, start = 0, stop = 119))

    val sql5 = createTableHeader("PARTITIONED BY (k int)")
    checkError(
      exception = parseException(parsePlan)(sql5),
      condition = "DUPLICATE_CLAUSES",
      parameters = Map("clauseName" -> "PARTITIONED BY"),
      context = ExpectedContext(fragment = sql5, start = 0, stop = 99))

    val sql6 = createTableHeader("STORED AS parquet")
    checkError(
      exception = parseException(parsePlan)(sql6),
      condition = "DUPLICATE_CLAUSES",
      parameters = Map("clauseName" -> "STORED AS/BY"),
      context = ExpectedContext(fragment = sql6, start = 0, stop = 89))

    val sql7 = createTableHeader("ROW FORMAT SERDE 'parquet.hive.serde.ParquetHiveSerDe'")
    checkError(
      exception = parseException(parsePlan)(sql7),
      condition = "DUPLICATE_CLAUSES",
      parameters = Map("clauseName" -> "ROW FORMAT"),
      context = ExpectedContext(fragment = sql7, start = 0, stop = 163))
  }

  test("Test CTAS #1") {
    val s1 =
      """
        |CREATE EXTERNAL TABLE IF NOT EXISTS mydb.page_view
        |COMMENT 'This is the staging page view table'
        |STORED AS RCFILE
        |LOCATION '/user/external/page_view'
        |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
        |AS SELECT * FROM src
      """.stripMargin

    val s2 =
      """
        |CREATE EXTERNAL TABLE IF NOT EXISTS mydb.page_view
        |STORED AS RCFILE
        |COMMENT 'This is the staging page view table'
        |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
        |LOCATION '/user/external/page_view'
        |AS SELECT * FROM src
      """.stripMargin

    val s3 =
      """
        |CREATE EXTERNAL TABLE IF NOT EXISTS mydb.page_view
        |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
        |LOCATION '/user/external/page_view'
        |STORED AS RCFILE
        |COMMENT 'This is the staging page view table'
        |AS SELECT * FROM src
      """.stripMargin

    checkParsing(s1)
    checkParsing(s2)
    checkParsing(s3)

    def checkParsing(sql: String): Unit = {
      val (desc, exists) = extractTableDesc(sql)
      assert(exists)
      assert(desc.identifier.database == Some("mydb"))
      assert(desc.identifier.table == "page_view")
      assert(desc.tableType == CatalogTableType.EXTERNAL)
      assert(desc.storage.locationUri == Some(new URI("/user/external/page_view")))
      assert(desc.schema.isEmpty) // will be populated later when the table is actually created
      assert(desc.comment == Some("This is the staging page view table"))
      // TODO will be SQLText
      assert(desc.viewText.isEmpty)
      assert(desc.viewCatalogAndNamespace.isEmpty)
      assert(desc.viewQueryColumnNames.isEmpty)
      assert(desc.partitionColumnNames.isEmpty)
      assert(desc.storage.inputFormat == Some("org.apache.hadoop.hive.ql.io.RCFileInputFormat"))
      assert(desc.storage.outputFormat == Some("org.apache.hadoop.hive.ql.io.RCFileOutputFormat"))
      assert(desc.storage.serde ==
          Some("org.apache.hadoop.hive.serde2.columnar.LazyBinaryColumnarSerDe"))
      assert(desc.properties == Map("p1" -> "v1", "p2" -> "v2"))
    }
  }

  test("Test CTAS #2") {
    val s1 =
      """
        |CREATE EXTERNAL TABLE IF NOT EXISTS mydb.page_view
        |COMMENT 'This is the staging page view table'
        |ROW FORMAT SERDE 'parquet.hive.serde.ParquetHiveSerDe'
        | STORED AS
        | INPUTFORMAT 'parquet.hive.DeprecatedParquetInputFormat'
        | OUTPUTFORMAT 'parquet.hive.DeprecatedParquetOutputFormat'
        |LOCATION '/user/external/page_view'
        |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
        |AS SELECT * FROM src
      """.stripMargin

    val s2 =
      """
        |CREATE EXTERNAL TABLE IF NOT EXISTS mydb.page_view
        |LOCATION '/user/external/page_view'
        |TBLPROPERTIES ('p1'='v1', 'p2'='v2')
        |ROW FORMAT SERDE 'parquet.hive.serde.ParquetHiveSerDe'
        | STORED AS
        | INPUTFORMAT 'parquet.hive.DeprecatedParquetInputFormat'
        | OUTPUTFORMAT 'parquet.hive.DeprecatedParquetOutputFormat'
        |COMMENT 'This is the staging page view table'
        |AS SELECT * FROM src
      """.stripMargin

    checkParsing(s1)
    checkParsing(s2)

    def checkParsing(sql: String): Unit = {
      val (desc, exists) = extractTableDesc(sql)
      assert(exists)
      assert(desc.identifier.database == Some("mydb"))
      assert(desc.identifier.table == "page_view")
      assert(desc.tableType == CatalogTableType.EXTERNAL)
      assert(desc.storage.locationUri == Some(new URI("/user/external/page_view")))
      assert(desc.schema.isEmpty) // will be populated later when the table is actually created
      // TODO will be SQLText
      assert(desc.comment == Some("This is the staging page view table"))
      assert(desc.viewText.isEmpty)
      assert(desc.viewCatalogAndNamespace.isEmpty)
      assert(desc.viewQueryColumnNames.isEmpty)
      assert(desc.partitionColumnNames.isEmpty)
      assert(desc.storage.properties == Map())
      assert(desc.storage.inputFormat == Some("parquet.hive.DeprecatedParquetInputFormat"))
      assert(desc.storage.outputFormat == Some("parquet.hive.DeprecatedParquetOutputFormat"))
      assert(desc.storage.serde == Some("parquet.hive.serde.ParquetHiveSerDe"))
      assert(desc.properties == Map("p1" -> "v1", "p2" -> "v2"))
    }
  }

  test("Test CTAS #3") {
    val s3 = """CREATE TABLE page_view STORED AS textfile AS SELECT * FROM src"""
    val (desc, exists) = extractTableDesc(s3)
    assert(exists == false)
    assert(desc.identifier.database == Some("default"))
    assert(desc.identifier.table == "page_view")
    assert(desc.tableType == CatalogTableType.MANAGED)
    assert(desc.storage.locationUri == None)
    assert(desc.schema.isEmpty)
    assert(desc.viewText == None) // TODO will be SQLText
    assert(desc.viewQueryColumnNames.isEmpty)
    assert(desc.storage.properties == Map())
    assert(desc.storage.inputFormat == Some("org.apache.hadoop.mapred.TextInputFormat"))
    assert(desc.storage.outputFormat ==
        Some("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"))
    assert(desc.storage.serde == Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"))
    assert(desc.properties == Map())
  }

  test("Test CTAS #4") {
    val s4 =
      """CREATE TABLE page_view
        |STORED BY 'storage.handler.class.name' AS SELECT * FROM src""".stripMargin
    checkError(
      exception = intercept[ParseException] {
        extractTableDesc(s4)
      },
      condition = "INVALID_STATEMENT_OR_CLAUSE",
      parameters = Map("operation" -> "STORED BY"),
      context = ExpectedContext(
        fragment = "STORED BY 'storage.handler.class.name'",
        start = 23,
        stop = 60))
  }

  test("Test CTAS #5") {
    val s5 = """CREATE TABLE ctas2
               | ROW FORMAT SERDE "org.apache.hadoop.hive.serde2.columnar.ColumnarSerDe"
               | WITH SERDEPROPERTIES("serde_p1"="p1","serde_p2"="p2")
               | STORED AS RCFile
               | TBLPROPERTIES("tbl_p1"="p11", "tbl_p2"="p22")
               | AS
               |   SELECT key, value
               |   FROM src
               |   ORDER BY key, value""".stripMargin
    val (desc, exists) = extractTableDesc(s5)
    assert(exists == false)
    assert(desc.identifier.database == Some("default"))
    assert(desc.identifier.table == "ctas2")
    assert(desc.tableType == CatalogTableType.MANAGED)
    assert(desc.storage.locationUri == None)
    assert(desc.schema.isEmpty)
    assert(desc.viewText == None) // TODO will be SQLText
    assert(desc.viewCatalogAndNamespace.isEmpty)
    assert(desc.viewQueryColumnNames.isEmpty)
    assert(desc.storage.properties == Map(("serde_p1" -> "p1"), ("serde_p2" -> "p2")))
    assert(desc.storage.inputFormat == Some("org.apache.hadoop.hive.ql.io.RCFileInputFormat"))
    assert(desc.storage.outputFormat == Some("org.apache.hadoop.hive.ql.io.RCFileOutputFormat"))
    assert(desc.storage.serde == Some("org.apache.hadoop.hive.serde2.columnar.ColumnarSerDe"))
    assert(desc.properties == Map(("tbl_p1" -> "p11"), ("tbl_p2" -> "p22")))
  }

  test("CTAS statement with a PARTITIONED BY clause is not allowed") {
    val sql = s"CREATE TABLE ctas1 PARTITIONED BY (k int)" +
      " AS SELECT key, value FROM (SELECT 1 as key, 2 as value) tmp"
    assertUnsupported(
      sql,
      Map("message" ->
        "Partition column types may not be specified in Create Table As Select (CTAS)"),
      ExpectedContext(fragment = sql, start = 0, stop = 100))
  }

  test("CTAS statement with schema") {
    val sql1 = s"CREATE TABLE ctas1 (age INT, name STRING) AS SELECT * FROM src"
    assertUnsupported(
      sql1,
      Map("message" -> "Schema may not be specified in a Create Table As Select (CTAS) statement"),
      ExpectedContext(fragment = sql1, start = 0, stop = 61))

    val sql2 = s"CREATE TABLE ctas1 (age INT, name STRING) AS SELECT 1, 'hello'"
    assertUnsupported(
      sql2,
      Map("message" -> "Schema may not be specified in a Create Table As Select (CTAS) statement"),
      ExpectedContext(fragment = sql2, start = 0, stop = 61))
  }

  test("CTAS statement with constraints") {
    Seq(
      "CONSTRAINT pk PRIMARY KEY (id)",
      "CONSTRAINT uk UNIQUE (id)",
      "CONSTRAINT ck CHECK (id > 0)"
    ).foreach { constraintDef =>
      val sql = s"CREATE TABLE ctas1 ($constraintDef) AS SELECT 1 AS id"
      assertUnsupported(
        sql,
        Map("message" ->
          "Constraints may not be specified in a Create Table As Select (CTAS) statement"),
        ExpectedContext(fragment = sql, start = 0, stop = sql.length - 1))
    }
  }

  gridTest("RTAS preserves the owning rule's deferred default provider")(
      Seq(false, true)) { explicitProvider =>
    val owner = new SQLConf
    owner.setConfString("spark.sql.sources.default", v2Format)
    var reads = 0
    val rule = new ResolveSessionCatalog(catalogManagerWithDefault) {
      override def conf: SQLConf = {
        reads += 1
        owner
      }
    }
    val specification = TableSpec(
      Map.empty, if (explicitProvider) Some(v2Format) else None,
      Map.empty, None, None, None, None, external = false)
    val command = ReplaceTableAsSelect(
      ResolvedIdentifier(v2SessionCatalog, Identifier.of(Array("default"), "t")),
      Nil, LocalRelation(AttributeReference("i", IntegerType)()), specification, Map.empty,
      orCreate = false)
    reads = 0
    withSQLConf("spark.sql.sources.default" -> "hive") {
      assert(rule(command) eq command)
      assert(reads == (if (explicitProvider) 0 else 1))
    }
  }

  test("RTAS statement with constraints") {
    Seq(
      "CONSTRAINT pk PRIMARY KEY (id)",
      "CONSTRAINT uk UNIQUE (id)",
      "CONSTRAINT ck CHECK (id > 0)"
    ).foreach { constraintDef =>
      val sql = s"REPLACE TABLE rtas1 ($constraintDef) AS SELECT 1 AS id"
      assertUnsupported(
        sql,
        Map("message" ->
          "Constraints may not be specified in a Replace Table As Select (RTAS) statement"),
        ExpectedContext(fragment = sql, start = 0, stop = sql.length - 1))
    }
  }

  test("create table - basic") {
    val query = "CREATE TABLE my_table (id int, name string)"
    val (desc, allowExisting) = extractTableDesc(query)
    assert(!allowExisting)
    assert(desc.identifier.database == Some("default"))
    assert(desc.identifier.table == "my_table")
    assert(desc.tableType == CatalogTableType.MANAGED)
    assert(desc.schema == new StructType().add("id", "int").add("name", "string"))
    assert(desc.partitionColumnNames.isEmpty)
    assert(desc.bucketSpec.isEmpty)
    assert(desc.viewText.isEmpty)
    assert(desc.viewQueryColumnNames.isEmpty)
    assert(desc.storage.locationUri.isEmpty)
    assert(desc.storage.inputFormat.isEmpty)
    assert(desc.storage.outputFormat.isEmpty)
    assert(desc.storage.serde.isEmpty)
    assert(desc.storage.properties.isEmpty)
    assert(desc.properties.isEmpty)
    assert(desc.comment.isEmpty)
  }

  test("create table - with database name") {
    val query = "CREATE TABLE dbx.my_table (id int, name string)"
    val (desc, _) = extractTableDesc(query)
    assert(desc.identifier.database == Some("dbx"))
    assert(desc.identifier.table == "my_table")
  }

  test("create table - temporary") {
    val query = "CREATE TEMPORARY TABLE tab1 (id int, name string)"
    checkError(
      exception = intercept[ParseException] {
        parsePlan(query)
      },
      condition = "INVALID_SQL_SYNTAX.CREATE_TEMP_TABLE_WITHOUT_PROVIDER",
      sqlState = "42000",
      parameters = Map(),
      context = ExpectedContext(fragment = query, start = 0, stop = 48))
  }

  test("create table - external") {
    val query = "CREATE EXTERNAL TABLE tab1 (id int, name string) LOCATION '/path/to/nowhere'"
    val (desc, _) = extractTableDesc(query)
    assert(desc.tableType == CatalogTableType.EXTERNAL)
    assert(desc.storage.locationUri == Some(new URI("/path/to/nowhere")))
  }

  test("create table - if not exists") {
    val query = "CREATE TABLE IF NOT EXISTS tab1 (id int, name string)"
    val (_, allowExisting) = extractTableDesc(query)
    assert(allowExisting)
  }

  test("create table - comment") {
    val query = "CREATE TABLE my_table (id int, name string) COMMENT 'its hot as hell below'"
    val (desc, _) = extractTableDesc(query)
    assert(desc.comment == Some("its hot as hell below"))
  }

  test("create table - partitioned columns") {
    val query = "CREATE TABLE my_table (id int, name string) PARTITIONED BY (month int)"
    val (desc, _) = extractTableDesc(query)
    assert(desc.schema == new StructType()
        .add("id", "int")
        .add("name", "string")
        .add("month", "int"))
    assert(desc.partitionColumnNames == Seq("month"))
  }

  test("create table - clustered by") {
    val numBuckets = 10
    val bucketedColumn = "id"
    val sortColumn = "id"
    val baseQuery =
      s"""
         CREATE TABLE my_table (
           $bucketedColumn int,
           name string)
         CLUSTERED BY($bucketedColumn)
       """

    val query1 = s"$baseQuery INTO $numBuckets BUCKETS"
    val (desc1, _) = extractTableDesc(query1)
    assert(desc1.bucketSpec.isDefined)
    val bucketSpec1 = desc1.bucketSpec.get
    assert(bucketSpec1.numBuckets == numBuckets)
    assert(bucketSpec1.bucketColumnNames.head.equals(bucketedColumn))
    assert(bucketSpec1.sortColumnNames.isEmpty)

    val query2 = s"$baseQuery SORTED BY($sortColumn) INTO $numBuckets BUCKETS"
    val (desc2, _) = extractTableDesc(query2)
    assert(desc2.bucketSpec.isDefined)
    val bucketSpec2 = desc2.bucketSpec.get
    assert(bucketSpec2.numBuckets == numBuckets)
    assert(bucketSpec2.bucketColumnNames.head.equals(bucketedColumn))
    assert(bucketSpec2.sortColumnNames.head.equals(sortColumn))
  }

  test("create table(hive) - skewed by") {
    val baseQuery = "CREATE TABLE my_table (id int, name string) SKEWED BY"

    val query1 = s"$baseQuery(id) ON (1, 10, 100)"
    checkError(
      exception = intercept[ParseException] {
        parsePlan(query1)
      },
      condition = "INVALID_STATEMENT_OR_CLAUSE",
      parameters = Map("operation" -> "CREATE TABLE ... SKEWED BY"),
      context = ExpectedContext(fragment = query1, start = 0, stop = 72))

    val query2 = s"$baseQuery(id, name) ON ((1, 'x'), (2, 'y'), (3, 'z'))"
    checkError(
      exception = intercept[ParseException] {
        parsePlan(query2)
      },
      condition = "INVALID_STATEMENT_OR_CLAUSE",
      parameters = Map("operation" -> "CREATE TABLE ... SKEWED BY"),
      context = ExpectedContext(fragment = query2, start = 0, stop = 96))

    val query3 = s"$baseQuery(id, name) ON ((1, 'x'), (2, 'y'), (3, 'z')) STORED AS DIRECTORIES"
    checkError(
      exception = intercept[ParseException] {
        parsePlan(query3)
      },
      condition = "INVALID_STATEMENT_OR_CLAUSE",
      parameters = Map("operation" -> "CREATE TABLE ... SKEWED BY"),
      context = ExpectedContext(fragment = query3, start = 0, stop = 118))
  }

  test("create table(hive) - row format") {
    val baseQuery = "CREATE TABLE my_table (id int, name string) ROW FORMAT"
    val query1 = s"$baseQuery SERDE 'org.apache.poof.serde.Baff'"
    val query2 = s"$baseQuery SERDE 'org.apache.poof.serde.Baff' WITH SERDEPROPERTIES ('k1'='v1')"
    val query3 =
      s"""
         |$baseQuery DELIMITED FIELDS TERMINATED BY 'x' ESCAPED BY 'y'
         |COLLECTION ITEMS TERMINATED BY 'a'
         |MAP KEYS TERMINATED BY 'b'
         |LINES TERMINATED BY '\n'
         |NULL DEFINED AS 'c'
      """.stripMargin
    val (desc1, _) = extractTableDesc(query1)
    val (desc2, _) = extractTableDesc(query2)
    val (desc3, _) = extractTableDesc(query3)
    assert(desc1.storage.serde == Some("org.apache.poof.serde.Baff"))
    assert(desc1.storage.properties.isEmpty)
    assert(desc2.storage.serde == Some("org.apache.poof.serde.Baff"))
    assert(desc2.storage.properties == Map("k1" -> "v1"))
    assert(desc3.storage.properties == Map(
      "field.delim" -> "x",
      "escape.delim" -> "y",
      "serialization.format" -> "x",
      "line.delim" -> "\n",
      "colelction.delim" -> "a", // yes, it's a typo from Hive :)
      "mapkey.delim" -> "b"))
  }

  test("create table(hive) - file format") {
    val baseQuery = "CREATE TABLE my_table (id int, name string) STORED AS"
    val query1 = s"$baseQuery INPUTFORMAT 'winput' OUTPUTFORMAT 'wowput'"
    val query2 = s"$baseQuery ORC"
    val (desc1, _) = extractTableDesc(query1)
    val (desc2, _) = extractTableDesc(query2)
    assert(desc1.storage.inputFormat == Some("winput"))
    assert(desc1.storage.outputFormat == Some("wowput"))
    assert(desc1.storage.serde == Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"))
    assert(desc2.storage.inputFormat == Some("org.apache.hadoop.hive.ql.io.orc.OrcInputFormat"))
    assert(desc2.storage.outputFormat == Some("org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat"))
    assert(desc2.storage.serde == Some("org.apache.hadoop.hive.ql.io.orc.OrcSerde"))
  }

  test("create table(hive) - storage handler") {
    val baseQuery = "CREATE TABLE my_table (id int, name string) STORED BY"

    val query1 = s"$baseQuery 'org.papachi.StorageHandler'"
    checkError(
      exception = intercept[ParseException] {
        parsePlan(query1)
      },
      condition = "INVALID_STATEMENT_OR_CLAUSE",
      parameters = Map("operation" -> "STORED BY"),
      context = ExpectedContext(
        fragment = "STORED BY 'org.papachi.StorageHandler'",
        start = 44,
        stop = 81))

    val query2 = s"$baseQuery 'org.mamachi.StorageHandler' WITH SERDEPROPERTIES ('k1'='v1')"
    checkError(
      exception = intercept[ParseException] {
        parsePlan(query2)
      },
      condition = "INVALID_STATEMENT_OR_CLAUSE",
      parameters = Map("operation" -> "STORED BY"),
      context = ExpectedContext(
        fragment = "STORED BY 'org.mamachi.StorageHandler' WITH SERDEPROPERTIES ('k1'='v1')",
        start = 44,
        stop = 114))
  }

  test("create table(hive) - everything!") {
    val query =
      """
        |CREATE EXTERNAL TABLE IF NOT EXISTS dbx.my_table (id int, name string)
        |COMMENT 'no comment'
        |PARTITIONED BY (month int)
        |ROW FORMAT SERDE 'org.apache.poof.serde.Baff' WITH SERDEPROPERTIES ('k1'='v1')
        |STORED AS INPUTFORMAT 'winput' OUTPUTFORMAT 'wowput'
        |LOCATION '/path/to/mercury'
        |TBLPROPERTIES ('k1'='v1', 'k2'='v2')
      """.stripMargin
    val (desc, allowExisting) = extractTableDesc(query)
    assert(allowExisting)
    assert(desc.identifier.database == Some("dbx"))
    assert(desc.identifier.table == "my_table")
    assert(desc.tableType == CatalogTableType.EXTERNAL)
    assert(desc.schema == new StructType()
        .add("id", "int")
        .add("name", "string")
        .add("month", "int"))
    assert(desc.partitionColumnNames == Seq("month"))
    assert(desc.bucketSpec.isEmpty)
    assert(desc.viewText.isEmpty)
    assert(desc.viewCatalogAndNamespace.isEmpty)
    assert(desc.viewQueryColumnNames.isEmpty)
    assert(desc.storage.locationUri == Some(new URI("/path/to/mercury")))
    assert(desc.storage.inputFormat == Some("winput"))
    assert(desc.storage.outputFormat == Some("wowput"))
    assert(desc.storage.serde == Some("org.apache.poof.serde.Baff"))
    assert(desc.storage.properties == Map("k1" -> "v1"))
    assert(desc.properties == Map("k1" -> "v1", "k2" -> "v2"))
    assert(desc.comment == Some("no comment"))
  }

  test("SPARK-34701: children/innerChildren should be mutually exclusive for AnalysisOnlyCommand") {
    val cmdNotAnalyzed = DummyAnalysisOnlyCommand(isAnalyzed = false, childrenToAnalyze = Seq(null))
    assert(cmdNotAnalyzed.innerChildren.isEmpty)
    assert(cmdNotAnalyzed.children.length == 1)
    val cmdAnalyzed = cmdNotAnalyzed.markAsAnalyzed(AnalysisContext.get)
    assert(cmdAnalyzed.innerChildren.length == 1)
    assert(cmdAnalyzed.children.isEmpty)
  }

  test("relation resolution - cache key behavior with time travel") {
    AnalysisContext.withNewAnalysisContext {
      val ctx = AnalysisContext.get
      assert(ctx.relationCache.isEmpty)
      assert(ctx.tableCache.isEmpty)

      // create two unresolved relations without time travel
      val unresolved1 = UnresolvedRelation(Seq("testcat", "tab"))
      val unresolved2 = UnresolvedRelation(Seq("testcat", "tab"))

      // resolve both relations
      val resolved1 = resolve(unresolved1)
      val resolved2 = resolve(unresolved2)

      // relations without time travel should have None for timeTravelSpec
      assert(resolved1.timeTravelSpec.isEmpty)
      assert(resolved2.timeTravelSpec.isEmpty)

      // after first resolution, cache should have 1 entry (without time travel)
      assert(ctx.relationCache.size == 1)
      assert(ctx.relationCache.keys.head.timeTravelSpec.isEmpty)
      assert(ctx.tableCache.size == 1)

      // create unresolved relation with time travel spec
      val timeTravelSpec = AsOfVersion("v1")
      val unresolved3 = UnresolvedRelation(Seq("testcat", "tab"))

      // resolve with time travel
      val resolved3 = resolve(unresolved3, Some(timeTravelSpec))

      // relation with time travel should preserve the timeTravelSpec
      assert(resolved3.timeTravelSpec.isDefined)
      assert(resolved3.timeTravelSpec.get == timeTravelSpec)

      // after time travel resolution, cache should have 2 entries (with and without time travel)
      assert(ctx.relationCache.size == 2)
      assert(ctx.tableCache.size == 2)

      val otherTimeTravelSpec = AsOfVersion("v2")
      val resolved4 = resolve(
        UnresolvedRelation(Seq("testcat", "tab")),
        Some(otherTimeTravelSpec))
      assert(resolved4.timeTravelSpec.contains(otherTimeTravelSpec))

      // Distinct parsed time-travel specs are distinct state pins even with identical raw options.
      assert(ctx.relationCache.size == 3)
      assert(ctx.tableCache.size == 3)
    }
  }

  test("relation resolution - plan ID cloning on cache hit with time travel") {
    AnalysisContext.withNewAnalysisContext {
      val ctx = AnalysisContext.get
      assert(ctx.relationCache.isEmpty)

      val timeTravelSpec = AsOfVersion("v1")

      // create first unresolved relation with a plan ID
      val unresolved1 = UnresolvedRelation(Seq("testcat", "tab"))
      val planId1 = 12345L
      unresolved1.setTagValue(LogicalPlan.PLAN_ID_TAG, planId1)

      // resolve first relation (this should populate the cache)
      val resolved1 = resolve(unresolved1, Some(timeTravelSpec), planId = Some(planId1))

      // cache should have 1 entry now
      assert(ctx.relationCache.size == 1)

      // create second unresolved relation with a different plan ID
      val unresolved2 = UnresolvedRelation(Seq("testcat", "tab"))
      val planId2 = 67890L
      unresolved2.setTagValue(LogicalPlan.PLAN_ID_TAG, planId2)

      // resolve second relation (this should hit the cache)
      val resolved2 = resolve(unresolved2, Some(timeTravelSpec), planId = Some(planId2))

      // cache should still have 1 entry (cache hit)
      assert(ctx.relationCache.size == 1)

      // verify the plans are different instances (cloned)
      assert(resolved1 ne resolved2)

      // verify the underlying table, catalog, identifier, and time travel spec are equal
      assert(resolved1.table == resolved2.table)
      assert(resolved1.catalog == resolved2.catalog)
      assert(resolved1.identifier == resolved2.identifier)
      assert(resolved1.timeTravelSpec == resolved2.timeTravelSpec)
    }
  }

  test("option-based time travel bypasses the shared relation cache") {
    AnalysisContext.withNewAnalysisContext {
      val ident = Identifier.of(Array.empty[String], "tab")
      val cachedRelation = DataSourceV2Relation.create(table, Some(testCat), Some(ident))
      var sharedRelationCacheLookups = 0
      val sharedRelationCache: RelationCache = (_, _, _, _) => {
        sharedRelationCacheLookups += 1
        Some(cachedRelation)
      }
      val rule = new RelationResolution(catalogManagerWithDefault, sharedRelationCache)
      val unresolved = UnresolvedRelation(
        Seq("testcat", "tab"),
        new CaseInsensitiveStringMap(java.util.Map.of("VeRsIoNaSoF", "v1")))

      val resolved = rule.resolveRelation(unresolved) match {
        case Some(AsDataSourceV2Relation(relation)) => relation
        case other => fail(s"failed to resolve as v2 relation: $other")
      }

      assert(resolved.timeTravelSpec.contains(AsOfVersion("v1")))
      assert(sharedRelationCacheLookups == 0)
    }
  }

  test("shared relation cache reuses table state and preserves the read's full options") {
    val ident = Identifier.of(Array.empty[String], "tab")
    val cachedTable = testCat.loadTable(ident)

    // A shared relation cache entry (as if left by an earlier CACHE TABLE) built with a specific
    // set of options. The `id` tag lets the test tell a cache reuse apart from a fresh load, since
    // both would otherwise carry the same mock `Table`.
    def cachedRelationWith(opts: java.util.Map[String, String]): DataSourceV2Relation = {
      val r = DataSourceV2Relation.create(
        cachedTable, Some(testCat), Some(ident), new CaseInsensitiveStringMap(opts))
      r.setTagValue(LogicalPlan.PLAN_ID_TAG, 4242L)
      r
    }

    def resolveWith(
        cacheOpts: java.util.Map[String, String],
        readOpts: java.util.Map[String, String]): DataSourceV2Relation = {
      AnalysisContext.withNewAnalysisContext {
        val sharedRelationCache: RelationCache =
          (_, _, _, _) => Some(cachedRelationWith(cacheOpts))
        val rule = new RelationResolution(catalogManagerWithDefault, sharedRelationCache)
        val unresolved =
          UnresolvedRelation(Seq("testcat", "tab"), new CaseInsensitiveStringMap(readOpts))
        rule.resolveRelation(unresolved) match {
          case Some(AsDataSourceV2Relation(relation)) => relation
          case other => fail(s"failed to resolve as v2 relation: $other")
        }
      }
    }

    // Same options as the cached entry: the cache is reused (the tagged cached relation flows
    // through, so the tag survives).
    val reused = resolveWith(
      java.util.Map.of("split-size", "5"), java.util.Map.of("split-size", "5"))
    assert(reused.options.get("split-size") === "5")
    assert(reused.getTagValue(LogicalPlan.PLAN_ID_TAG).contains(4242L),
      "matching options should reuse the cached relation")

    // This catalog does not declare any state options, so a different full option bag still
    // reuses the cached table while the returned relation carries this read's complete options.
    val reusedWithDifferentOptions = resolveWith(
      java.util.Map.of("cachedOnly", "stale"), java.util.Map.of("split-size", "5"))
    assert(reusedWithDifferentOptions.options.get("split-size") === "5")
    assert(!reusedWithDifferentOptions.options.containsKey("cachedOnly"))
    assert(reusedWithDifferentOptions.getTagValue(LogicalPlan.PLAN_ID_TAG).contains(4242L),
      "scan-specific options should not prevent shared table reuse")
  }

  test("table-state cache consults shared relation cache only while establishing the pin") {
    def newTable(id: String): Table = {
      val t = mock(classOf[Table])
      when(t.id()).thenReturn(id)
      when(t.name()).thenReturn("tab")
      when(t.columns()).thenReturn(Array(Column.create("i", IntegerType)))
      when(t.capabilities()).thenReturn(java.util.Set.of())
      t
    }

    def options(splitSize: String): CaseInsensitiveStringMap = {
      new CaseInsensitiveStringMap(
        java.util.Map.of("state", "s1", "split-size", splitSize))
    }

    def run(
        firstSplitSize: String,
        secondSplitSize: String,
        sharedRelationCacheEntry: (
            TableCatalog,
            Identifier,
            Table,
            Table) => Option[LogicalPlan]): (
        DataSourceV2Relation,
        DataSourceV2Relation,
        Table,
        Table,
        Int,
        Int) = {
      val currentTable = newTable("table-id")
      val cachedTable = newTable("table-id")
      val catalog = mock(classOf[TableCatalog])
      when(catalog.name()).thenReturn("statecat")
      var tableStateOptionKeyCalls = 0
      when(catalog.tableStateOptionKeys()).thenAnswer((_: InvocationOnMock) => {
        tableStateOptionKeyCalls += 1
        java.util.Set.of("state")
      })
      var loads = 0
      when(catalog.loadTable(
        any[Identifier],
        any[TableContext],
        any[CaseInsensitiveStringMap])).thenAnswer((_: InvocationOnMock) => {
        loads += 1
        currentTable
      })

      val manager = mock(classOf[CatalogManager])
      when(manager.catalog(any())).thenReturn(catalog)
      when(manager.v1SessionCatalog).thenReturn(v1SessionCatalog)
      val ident = Identifier.of(Array.empty[String], "tab")
      val sharedRelationCacheCandidate =
        sharedRelationCacheEntry(catalog, ident, currentTable, cachedTable)
      var sharedRelationCacheLookups = 0
      val sharedRelationCache: RelationCache =
        (_, _, _, _) => {
          sharedRelationCacheLookups += 1
          sharedRelationCacheCandidate
        }
      val resolver = new RelationResolution(manager, sharedRelationCache)

      def resolveWith(splitSize: String): DataSourceV2Relation = {
        tableStateOptionKeyCalls = 0
        val unresolved = UnresolvedRelation(Seq("statecat", "tab"), options(splitSize))
        val resolved = resolver.resolveRelation(unresolved) match {
          case Some(AsDataSourceV2Relation(relation)) => relation
          case other => fail(s"failed to resolve as v2 relation: $other")
        }
        assert(
          tableStateOptionKeyCalls == 1,
          s"expected one table-state option projection, got: $tableStateOptionKeyCalls")
        resolved
      }

      AnalysisContext.withNewAnalysisContext {
        val first = resolveWith(firstSplitSize)
        val second = resolveWith(secondSplitSize)
        assert(AnalysisContext.get.tableCache.size == 1)
        assert(AnalysisContext.get.relationCache.size == 2)
        (first, second, currentTable, cachedTable, loads, sharedRelationCacheLookups)
      }
    }

    def cachedRelation(
        catalog: TableCatalog,
        ident: Identifier,
        table: Table,
        splitSize: String,
        tag: Long): DataSourceV2Relation = {
      val relation = DataSourceV2Relation.create(
        table,
        Some(catalog),
        Some(ident),
        options(splitSize))
      relation.setTagValue(LogicalPlan.PLAN_ID_TAG, tag)
      relation
    }

    // Situation A: the state-option cached match establishes the initial pin. The later same-state
    // lookup reuses that pin without consulting the shared relation cache.
    val situationA = run("5", "9", { (catalog, ident, _, cachedTable) =>
      Some(cachedRelation(catalog, ident, cachedTable, "5", 2L))
    })
    assert(situationA._1.table eq situationA._4)
    assert(situationA._2.table eq situationA._4)
    assert(situationA._1.getTagValue(LogicalPlan.PLAN_ID_TAG).contains(2L))
    assert(situationA._2.getTagValue(LogicalPlan.PLAN_ID_TAG).isEmpty)
    assert(situationA._5 == 1)
    assert(situationA._6 == 1)

    // Situation B: scan-specific options differ on the first reference, but the state options
    // still match. The shared cache therefore establishes the same pin regardless of reference
    // order, and each returned relation keeps its own complete options.
    val situationB = run("9", "5", { (catalog, ident, _, cachedTable) =>
      Some(cachedRelation(catalog, ident, cachedTable, "5", 6L))
    })
    assert(situationB._1.table eq situationB._4)
    assert(situationB._2.table eq situationB._4)
    assert(situationB._1.options.get("split-size") == "9")
    assert(situationB._2.options.get("split-size") == "5")
    assert(situationB._1.getTagValue(LogicalPlan.PLAN_ID_TAG).contains(6L))
    assert(situationB._5 == 1)
    assert(situationB._6 == 1)
  }

  private def resolve(
      unresolvedRelation: UnresolvedRelation,
      timeTravelSpec: Option[TimeTravelSpec] = None,
      planId: Option[Long] = None): DataSourceV2Relation = {
    val rule = new RelationResolution(
      catalogManagerWithDefault,
      spark.sharedState.relationCache)
    rule.resolveRelation(unresolvedRelation, timeTravelSpec) match {
      case Some(p @ AsDataSourceV2Relation(relation)) =>
        assert(unresolvedRelation.getTagValue(LogicalPlan.PLAN_ID_TAG) == planId)
        assert(p.getTagValue(LogicalPlan.PLAN_ID_TAG) == planId)
        relation
      case _ =>
        fail(s"failed to resolve $unresolvedRelation as v2 table")
    }
  }

  test("SPARK-34586: CREATE/CTAS/REPLACE/RTAS resolve with the declared write distribution " +
    "and ordering") {
    val idAsc = sort(FieldReference("id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
    val bucketDesc = sort(
      bucket(8, Array(FieldReference("s"))), SortDirection.DESCENDING, NullOrdering.NULLS_FIRST)
    Seq(
      ("CREATE TABLE mydb.table_name (id bigint, description string) USING parquet " +
        "ORDERED BY id",
        true, classOf[CreateTable], WriteDistributionMode.RANGE, Seq(idAsc), None),
      ("CREATE TABLE mydb.table_name (id bigint, description string) USING parquet " +
        "PARTITIONED BY (bucket(8, description)) DISTRIBUTED BY PARTITION ORDERED BY id",
        true, classOf[CreateTable], WriteDistributionMode.HASH, Seq(idAsc),
        Some(Seq(bucket(8, Array(FieldReference("description")))))),
      ("CREATE TABLE mydb.table_name (id bigint, description string) USING parquet " +
        "PARTITIONED BY (bucket(8, description)) LOCALLY ORDERED BY (id)",
        true, classOf[CreateTable], WriteDistributionMode.NONE, Seq(idAsc), None),
      ("CREATE TABLE testcat.mydb.table_name USING parquet UNORDERED AS SELECT * FROM src",
        false, classOf[CreateTableAsSelect], WriteDistributionMode.NONE, Seq.empty, None),
      (s"REPLACE TABLE testcat.tab (i INT, s STRING) USING $v2Format " +
        "ORDERED BY (bucket(8, s) DESC NULLS FIRST)",
        false, classOf[ReplaceTable], WriteDistributionMode.RANGE, Seq(bucketDesc), None),
      (s"REPLACE TABLE testcat.tab USING $v2Format " +
        "ORDERED BY (bucket(8, s) DESC NULLS FIRST) AS SELECT * FROM src",
        false, classOf[ReplaceTableAsSelect], WriteDistributionMode.RANGE, Seq(bucketDesc), None)
    ).foreach { case (sql, withDefault, planClass, mode, ordering, partitioning) =>
      val (plan, actualMode) = parseAndResolve(sql, withDefault) match {
        case c: CreateTable => (c, c.writeDistributionMode)
        case c: CreateTableAsSelect => (c, c.writeDistributionMode)
        case r: ReplaceTable => (r, r.writeDistributionMode)
        case r: ReplaceTableAsSelect => (r, r.writeDistributionMode)
        case other => fail(s"unexpected plan for $sql: $other")
      }
      assert(planClass.isInstance(plan), sql)
      assert(actualMode == mode, sql)
      assert(plan.writeOrdering == ordering, sql)
      partitioning.foreach(p => assert(plan.partitioning == p, sql))
    }
  }

  // TODO: add tests for more commands.
}

object AsDataSourceV2Relation {
  def unapply(plan: LogicalPlan): Option[DataSourceV2Relation] = plan match {
    case SubqueryAlias(_, r: DataSourceV2Relation) => Some(r)
    case _ => None
  }
}

case class DummyAnalysisOnlyCommand(
    isAnalyzed: Boolean,
    childrenToAnalyze: Seq[LogicalPlan]) extends AnalysisOnlyCommand {
  override def markAsAnalyzed(ac: AnalysisContext): LogicalPlan = copy(isAnalyzed = true)
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[LogicalPlan]): LogicalPlan = {
    copy(childrenToAnalyze = newChildren)
  }
}
