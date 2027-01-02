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

package org.apache.spark.sql.catalyst.catalog

import scala.concurrent.duration._

import org.scalatest.concurrent.Eventually

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{AliasIdentifier, FunctionIdentifier, QualifiedTableName, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{LeafCommand, LogicalPlan, Project, Range, SubqueryAlias, View}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns
import org.apache.spark.sql.catalyst.util.TypeUtils.toSQLId
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.connector.catalog.SupportsNamespaces.PROP_OWNER
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter.Mode
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.types._
import org.apache.spark.util.Utils

class InMemorySessionCatalogSuite extends SessionCatalogSuite {
  protected val utils = new CatalogTestUtils {
    override val tableInputFormat: String = "com.fruit.eyephone.CameraInputFormat"
    override val tableOutputFormat: String = "com.fruit.eyephone.CameraOutputFormat"
    override val defaultProvider: String = "parquet"
    override def newEmptyCatalog(): ExternalCatalog = new InMemoryCatalog
  }

  test("cached functions avoid catalog lookups and routine listings use class markers") {
    // Count calls to the real in-memory catalog to verify the session catalog's access pattern.
    class CountingCatalog extends InMemoryCatalog {
      var gets = 0
      var batches = 0
      override def getFunction(db: String, name: String): CatalogFunction = {
        gets += 1
        super.getFunction(db, name)
      }
      override def listFunctionsWithClass(db: String, pattern: String): Seq[(String, String)] = {
        batches += 1
        super.listFunctionsWithClass(db, pattern)
      }
    }
    val external = new CountingCatalog
    val catalog = new SessionCatalog(external)
    catalog.createDatabase(utils.newDb("default"), ignoreIfExists = true)
    val ident = FunctionIdentifier("cached", Some("default"))
    val function = utils.newFunc("cached", Some("default"))
    catalog.createFunction(function, ignoreIfExists = false)
    catalog.registerFunction(function, overrideIfExists = false, Some(_ => Literal(1)))
    val procedure = StoredProcedureDefinition(FunctionIdentifier("proc", Some("default")), None,
      "BEGIN END", None, None, Map.empty, None, 1L)
    catalog.createProcedure(procedure, ignoreIfExists = false)
    external.gets = 0
    external.batches = 0
    assert(catalog.functionExists(ident))
    assert(catalog.lookupFunction(ident, Nil) == Literal(1))
    assert(catalog.lookupFunctionInfo(ident).getName == "cached")
    assert(external.gets == 0)
    assert(catalog.listFunctions("default", "*").exists(_._1.funcName == "cached"))
    assert(catalog.listProcedureNames("default", "*").map(_.funcName) == Seq("proc"))
    assert(external.gets == 0)
    assert(catalog.listProcedures("default", "*").map(_.ident.funcName) == Seq("proc"))
    // Listing full definitions requires reading each procedure.
    assert(external.gets == 1)
    assert(external.batches == 3)
    catalog.reset()
  }
}

/**
 * Tests for [[SessionCatalog]]
 *
 * Note: many of the methods here are very similar to the ones in [[ExternalCatalogSuite]].
 * This is because [[SessionCatalog]] and [[ExternalCatalog]] share many similar method
 * signatures but do not extend a common parent. This is largely by design but
 * unfortunately leads to very similar test code in two places.
 */
abstract class SessionCatalogSuite extends AnalysisTest with Eventually {
  protected val utils: CatalogTestUtils

  protected val isHiveExternalCatalog = false

  import utils._

  private def withBasicCatalog(f: SessionCatalog => Unit): Unit = {
    val catalog = new SessionCatalog(newBasicCatalog())
    try {
      f(catalog)
    } finally {
      catalog.reset()
    }
  }

  private def withEmptyCatalog(f: SessionCatalog => Unit): Unit = {
    val catalog = new SessionCatalog(newEmptyCatalog())
    catalog.createDatabase(newDb("default"), ignoreIfExists = true)
    try {
      f(catalog)
    } finally {
      catalog.reset()
    }
  }

  private def withConfAndEmptyCatalog(conf: SQLConf)(f: SessionCatalog => Unit): Unit = {
    val catalog = new SessionCatalog(newEmptyCatalog(), new SimpleFunctionRegistry(), conf)
    catalog.createDatabase(newDb("default"), ignoreIfExists = true)
    try {
      f(catalog)
    } finally {
      catalog.reset()
    }
  }

  private def getTempViewRawPlan(plan: Option[LogicalPlan]): Option[LogicalPlan] = plan match {
    case Some(v: View) if v.isTempViewStoringAnalyzedPlan => Some(v.child)
    case other => other
  }

  // --------------------------------------------------------------------------
  // Databases
  // --------------------------------------------------------------------------

  test("basic create and list databases") {
    withEmptyCatalog { catalog =>
      assert(catalog.databaseExists("default"))
      assert(!catalog.databaseExists("testing"))
      assert(!catalog.databaseExists("testing2"))
      catalog.createDatabase(newDb("testing"), ignoreIfExists = false)
      assert(catalog.databaseExists("testing"))
      assert(catalog.listDatabases().toSet == Set("default", "testing"))
      catalog.createDatabase(newDb("testing2"), ignoreIfExists = false)
      assert(catalog.listDatabases().toSet == Set("default", "testing", "testing2"))
      assert(catalog.databaseExists("testing2"))
      assert(!catalog.databaseExists("does_not_exist"))
    }
  }

  def testInvalidName(func: (String) => Unit): Unit = {
    // scalastyle:off
    // non ascii characters are not allowed in the source code, so we disable the scalastyle.
    val name = "砖"
    // scalastyle:on
    checkError(
      exception = intercept[AnalysisException] {
        func(name)
      },
      condition = "INVALID_SCHEMA_OR_RELATION_NAME",
      parameters = Map("name" -> toSQLId(name))
    )
  }

  test("create table with default columns") {
    def test: Unit = withBasicCatalog { catalog =>
      assert(catalog.externalCatalog.listTables("db1").isEmpty)
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl2"))
      catalog.createTable(newTable(
        "tbl3", Some("db1"), defaultColumns = true), ignoreIfExists = false)
      catalog.createTable(newTable(
        "tbl3", Some("db2"), defaultColumns = true), ignoreIfExists = false)
      assert(catalog.externalCatalog.listTables("db1").toSet == Set("tbl3"))
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl2", "tbl3"))
      // Inspect the default column values.
      val db1tbl3 = catalog.externalCatalog.getTable("db1", "tbl3")
      val currentDefault = ResolveDefaultColumns.CURRENT_DEFAULT_COLUMN_METADATA_KEY

      def findField(name: String, schema: StructType): StructField =
        schema.fields.filter(_.name == name).head
      val columnA: StructField = findField("a", db1tbl3.schema)
      val columnB: StructField = findField("b", db1tbl3.schema)
      val columnC: StructField = findField("c", db1tbl3.schema)
      val columnD: StructField = findField("d", db1tbl3.schema)
      val columnE: StructField = findField("e", db1tbl3.schema)

      val defaultValueColumnA: String = columnA.metadata.getString(currentDefault)
      val defaultValueColumnB: String = columnB.metadata.getString(currentDefault)
      val defaultValueColumnC: String = columnC.metadata.getString(currentDefault)
      val defaultValueColumnD: String = columnD.metadata.getString(currentDefault)
      val defaultValueColumnE: String = columnE.metadata.getString(currentDefault)

      assert(defaultValueColumnA == "42")
      assert(defaultValueColumnB == "\"abc\"")
      assert(defaultValueColumnC == "_@#$%")
      assert(defaultValueColumnD == "(select min(x) from badtable)")
      assert(defaultValueColumnE == "41 + 1")

      // Analyze the default column values.
      val statementType = "CREATE TABLE"
      assert(ResolveDefaultColumns.analyze(columnA, statementType).sql == "42")
      assert(ResolveDefaultColumns
        .analyze(columnA, statementType, ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY)
        .sql == "41")
      assert(ResolveDefaultColumns.analyze(columnB, statementType).sql == "'abc'")
      checkError(
        exception = intercept[AnalysisException] {
          ResolveDefaultColumns.analyze(columnC, statementType)
        },
        condition = "INVALID_DEFAULT_VALUE.UNRESOLVED_EXPRESSION",
        parameters = Map(
          "statement" -> "CREATE TABLE",
          "colName" -> "`c`",
          "defaultValue" -> "_@#$%"))
      checkError(
        exception = intercept[AnalysisException] {
          ResolveDefaultColumns.analyze(columnD, statementType)
        },
        condition = "INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION",
        parameters = Map(
          "statement" -> "CREATE TABLE",
          "colName" -> "`d`",
          "defaultValue" -> "(select min(x) from badtable)"))
      checkError(
        exception = intercept[AnalysisException] {
          ResolveDefaultColumns.analyze(columnE, statementType)
        },
        condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
        parameters = Map(
          "statement" -> "CREATE TABLE",
          "colName" -> "`e`",
          "expectedType" -> "\"BOOLEAN\"",
          "defaultValue" -> "41 + 1",
          "actualType" -> "\"INT\""))
    }
    withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key -> "csv,hive,json,orc,parquet") {
      test
    }
  }

  test("create databases using invalid names") {
    withEmptyCatalog { catalog =>
      testInvalidName(
        name => catalog.createDatabase(newDb(name), ignoreIfExists = true))
    }
  }

  test("get database when a database exists") {
    withBasicCatalog { catalog =>
      val db1 = catalog.getDatabaseMetadata("db1")
      assert(db1.name == "db1")
      assert(db1.description.contains("db1"))
    }
  }

  test("get database should throw exception when the database does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.getDatabaseMetadata("db_that_does_not_exist")
      }
    }
  }

  test("list databases without pattern") {
    withBasicCatalog { catalog =>
      assert(catalog.listDatabases().toSet == Set("default", "db1", "db2", "db3"))
    }
  }

  test("list databases with pattern") {
    withBasicCatalog { catalog =>
      assert(catalog.listDatabases("db").toSet == Set.empty)
      assert(catalog.listDatabases("db*").toSet == Set("db1", "db2", "db3"))
      assert(catalog.listDatabases("*1").toSet == Set("db1"))
      assert(catalog.listDatabases("db2").toSet == Set("db2"))
    }
  }

  test("drop database") {
    withBasicCatalog { catalog =>
      catalog.dropDatabase("db1", ignoreIfNotExists = false, cascade = false)
      assert(catalog.listDatabases().toSet == Set("default", "db2", "db3"))
    }
  }

  test("drop database when the database is not empty") {
    // Throw exception if there are functions left
    withBasicCatalog { catalog =>
      catalog.externalCatalog.dropTable("db2", "tbl1", ignoreIfNotExists = false, purge = false)
      catalog.externalCatalog.dropTable("db2", "tbl2", ignoreIfNotExists = false, purge = false)
      intercept[AnalysisException] {
        catalog.dropDatabase("db2", ignoreIfNotExists = false, cascade = false)
      }
    }
    withBasicCatalog { catalog =>
      // Throw exception if there are tables left
      catalog.externalCatalog.dropFunction("db2", "func1")
      intercept[AnalysisException] {
        catalog.dropDatabase("db2", ignoreIfNotExists = false, cascade = false)
      }
    }

    withBasicCatalog { catalog =>
      // When cascade is true, it should drop them
      catalog.externalCatalog.dropDatabase("db2", ignoreIfNotExists = false, cascade = true)
      assert(catalog.listDatabases().toSet == Set("default", "db1", "db3"))
    }
  }

  test("drop database when the database does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.dropDatabase("db_that_does_not_exist", ignoreIfNotExists = false, cascade = false)
      }
      catalog.dropDatabase("db_that_does_not_exist", ignoreIfNotExists = true, cascade = false)
    }
  }

  test("drop current database and drop default database") {
    withBasicCatalog { catalog =>
      catalog.setCurrentDatabase("db1")
      assert(catalog.getCurrentDatabase == "db1")
      catalog.dropDatabase("db1", ignoreIfNotExists = false, cascade = true)
      intercept[NoSuchNamespaceException] {
        catalog.createTable(newTable("tbl1", "db1"), ignoreIfExists = false)
      }
      catalog.setCurrentDatabase("default")
      assert(catalog.getCurrentDatabase == "default")
      intercept[AnalysisException] {
        catalog.dropDatabase("default", ignoreIfNotExists = false, cascade = true)
      }
    }
  }

  test("drop database clears function registry cache (cache coherence)") {
    val extCatalog = newEmptyCatalog()
    extCatalog.createDatabase(newDb("default"), ignoreIfExists = true)
    extCatalog.createDatabase(newDb("cache_coherence_db"), ignoreIfExists = false)
    extCatalog.createFunction(
      "cache_coherence_db", newFunc("cached_func", Some("cache_coherence_db")))
    val registry = new SimpleFunctionRegistry()
    val catalog = new SessionCatalog(extCatalog, registry)
    try {
      val ident = FunctionIdentifier(
        "cached_func", Some("cache_coherence_db"), Some(CatalogManager.SESSION_CATALOG_NAME))
      val info = new ExpressionInfo(
        "test.Example",
        "cache_coherence_db",
        "cached_func",
        "usage",
        "arguments",
        "\n    Examples:\n",
        "\n    \n  ",
        "misc_funcs",
        "1.0.0",
        "",
        "sql_udf")
      val builder = (e: Seq[Expression]) => e.head
      registry.registerFunction(ident, info, builder)
      assert(registry.functionExists(ident))
      catalog.dropDatabase("cache_coherence_db", ignoreIfNotExists = false, cascade = true)
      assert(!registry.functionExists(ident))
    } finally {
      catalog.reset()
    }
  }

  test("drop database clears table function registry cache (cache coherence)") {
    val extCatalog = newEmptyCatalog()
    extCatalog.createDatabase(newDb("default"), ignoreIfExists = true)
    extCatalog.createDatabase(newDb("cache_coherence_db2"), ignoreIfExists = false)
    val scalarRegistry = new SimpleFunctionRegistry()
    val tableRegistry = new SimpleTableFunctionRegistry()
    val catalog = new SessionCatalog(extCatalog, scalarRegistry, tableRegistry)
    try {
      val ident = FunctionIdentifier(
        "cached_table_func", Some("cache_coherence_db2"),
        Some(CatalogManager.SESSION_CATALOG_NAME))
      val info = new ExpressionInfo(
        "test.Example",
        "cache_coherence_db2",
        "cached_table_func",
        "usage",
        "arguments",
        "\n    Examples:\n",
        "\n    \n  ",
        "table_funcs",
        "1.0.0",
        "",
        "sql_udf")
      val builder = (_: Seq[Expression]) => Range(1, 1, 1, 1)
      tableRegistry.registerFunction(ident, info, builder)
      assert(tableRegistry.functionExists(ident))
      catalog.dropDatabase("cache_coherence_db2", ignoreIfNotExists = false, cascade = true)
      assert(!tableRegistry.functionExists(ident))
    } finally {
      catalog.reset()
    }
  }

  test("drop database preserves functions in other databases (cache coherence)") {
    val extCatalog = newEmptyCatalog()
    extCatalog.createDatabase(newDb("default"), ignoreIfExists = true)
    extCatalog.createDatabase(newDb("drop_me"), ignoreIfExists = false)
    extCatalog.createDatabase(newDb("keep_me"), ignoreIfExists = false)
    extCatalog.createFunction("drop_me", newFunc("func_drop", Some("drop_me")))
    extCatalog.createFunction("keep_me", newFunc("func_keep", Some("keep_me")))
    val registry = new SimpleFunctionRegistry()
    val catalog = new SessionCatalog(extCatalog, registry)
    try {
      val dropIdent = FunctionIdentifier(
        "func_drop", Some("drop_me"), Some(CatalogManager.SESSION_CATALOG_NAME))
      val keepIdent = FunctionIdentifier(
        "func_keep", Some("keep_me"), Some(CatalogManager.SESSION_CATALOG_NAME))
      val builder = (e: Seq[Expression]) => e.head
      val makeInfo = (db: String, name: String) => new ExpressionInfo(
        "test.Example", db, name, "usage", "arguments",
        "\n    Examples:\n", "\n    \n  ", "misc_funcs", "1.0.0", "", "sql_udf")
      registry.registerFunction(dropIdent, makeInfo("drop_me", "func_drop"), builder)
      registry.registerFunction(keepIdent, makeInfo("keep_me", "func_keep"), builder)
      assert(registry.functionExists(dropIdent))
      assert(registry.functionExists(keepIdent))
      catalog.dropDatabase("drop_me", ignoreIfNotExists = false, cascade = true)
      assert(!registry.functionExists(dropIdent))
      assert(registry.functionExists(keepIdent))
    } finally {
      catalog.reset()
    }
  }

  test("alter database") {
    withBasicCatalog { catalog =>
      val db1 = catalog.getDatabaseMetadata("db1")
      // Note: alter properties here because Hive does not support altering other fields
      catalog.alterDatabase(db1.copy(properties = Map("k" -> "v3", "good" -> "true")))
      val newDb1 = catalog.getDatabaseMetadata("db1")
      assert((db1.properties -- Seq(PROP_OWNER)).isEmpty)
      assert((newDb1.properties -- Seq(PROP_OWNER)).size == 2)
      assert(newDb1.properties.get("k") == Some("v3"))
      assert(newDb1.properties.get("good") == Some("true"))
    }
  }

  test("alter database should throw exception when the database does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.alterDatabase(newDb("unknown_db"))
      }
    }
  }

  test("get/set current database") {
    withBasicCatalog { catalog =>
      assert(catalog.getCurrentDatabase == "default")
      catalog.setCurrentDatabase("db2")
      assert(catalog.getCurrentDatabase == "db2")
      intercept[NoSuchNamespaceException] {
        catalog.setCurrentDatabase("deebo")
      }
      catalog.createDatabase(newDb("deebo"), ignoreIfExists = false)
      catalog.setCurrentDatabase("deebo")
      assert(catalog.getCurrentDatabase == "deebo")
    }
  }

  // --------------------------------------------------------------------------
  // Tables
  // --------------------------------------------------------------------------

  test("create table") {
    withBasicCatalog { catalog =>
      assert(catalog.externalCatalog.listTables("db1").isEmpty)
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl2"))
      catalog.createTable(newTable("tbl3", "db1"), ignoreIfExists = false)
      catalog.createTable(newTable("tbl3", "db2"), ignoreIfExists = false)
      assert(catalog.externalCatalog.listTables("db1").toSet == Set("tbl3"))
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl2", "tbl3"))
      // Create table without explicitly specifying database
      catalog.setCurrentDatabase("db1")
      catalog.createTable(newTable("tbl4"), ignoreIfExists = false)
      assert(catalog.externalCatalog.listTables("db1").toSet == Set("tbl3", "tbl4"))
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl2", "tbl3"))
    }
  }

  test("create tables using invalid names") {
    withEmptyCatalog { catalog =>
      testInvalidName(name => catalog.createTable(newTable(name, "db1"), ignoreIfExists = false))
    }
  }

  test("create external table without location") {
    withBasicCatalog { catalog =>
      val externalTableWithoutLocation = CatalogTable(
        identifier = TableIdentifier("tbl_ext", Some("db1")),
        tableType = CatalogTableType.EXTERNAL,
        storage = CatalogStorageFormat.empty,
        schema = new StructType().add("col1", "int"))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.createTable(externalTableWithoutLocation, ignoreIfExists = false)
        },
        condition = "CREATE_EXTERNAL_TABLE_WITHOUT_LOCATION",
        parameters = Map.empty)
    }
  }

  test("create table when database does not exist") {
    withBasicCatalog { catalog =>
      // Creating table in non-existent database should always fail
      intercept[NoSuchNamespaceException] {
        catalog.createTable(newTable("tbl1", "does_not_exist"), ignoreIfExists = false)
      }
      intercept[NoSuchNamespaceException] {
        catalog.createTable(newTable("tbl1", "does_not_exist"), ignoreIfExists = true)
      }
      // Table already exists
      intercept[TableAlreadyExistsException] {
        catalog.createTable(newTable("tbl1", "db2"), ignoreIfExists = false)
      }
      catalog.createTable(newTable("tbl1", "db2"), ignoreIfExists = true)
    }
  }

  test("create temp view") {
    withBasicCatalog { catalog =>
      val tempTable1 = Range(1, 10, 1, 10)
      val tempTable2 = Range(1, 20, 2, 10)
      createTempView(catalog, "tbl1", tempTable1, overrideIfExists = false)
      createTempView(catalog, "tbl2", tempTable2, overrideIfExists = false)
      assert(getTempViewRawPlan(catalog.getTempView("tbl1")) == Option(tempTable1))
      assert(getTempViewRawPlan(catalog.getTempView("tbl2")) == Option(tempTable2))
      assert(getTempViewRawPlan(catalog.getTempView("tbl3")).isEmpty)
      // Temporary view already exists
      intercept[TempTableAlreadyExistsException] {
        createTempView(catalog, "tbl1", tempTable1, overrideIfExists = false)
      }
      // Temporary view already exists but we override it
      createTempView(catalog, "tbl1", tempTable2, overrideIfExists = true)
      assert(getTempViewRawPlan(catalog.getTempView("tbl1")) == Option(tempTable2))
    }
  }

  test("drop table") {
    withBasicCatalog { catalog =>
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl2"))
      catalog.dropTable(TableIdentifier("tbl1", Some("db2")), ignoreIfNotExists = false,
        purge = false)
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl2"))
      // Drop table without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      catalog.dropTable(TableIdentifier("tbl2"), ignoreIfNotExists = false, purge = false)
      assert(catalog.externalCatalog.listTables("db2").isEmpty)
    }
  }

  test("drop table when database/table does not exist") {
    withBasicCatalog { catalog =>
      // Should throw exception when the database does not exist and ignoreIfNotExists is false
      intercept[NoSuchTableException] {
        catalog.dropTable(TableIdentifier("tbl1", Some("unknown_db")), ignoreIfNotExists = false,
          purge = false)
      }
      // Should succeed (no-op) when the database does not exist and ignoreIfNotExists is true
      catalog.dropTable(TableIdentifier("tbl1", Some("unknown_db")), ignoreIfNotExists = true,
        purge = false)
      intercept[NoSuchTableException] {
        catalog.dropTable(TableIdentifier("unknown_table", Some("db2")), ignoreIfNotExists = false,
          purge = false)
      }
      catalog.dropTable(TableIdentifier("unknown_table", Some("db2")), ignoreIfNotExists = true,
        purge = false)
    }
  }

  test("drop temp table") {
    withBasicCatalog { catalog =>
      val tempTable = Range(1, 10, 2, 10)
      createTempView(catalog, "tbl1", tempTable, overrideIfExists = false)
      catalog.setCurrentDatabase("db2")
      assert(getTempViewRawPlan(catalog.getTempView("tbl1")) == Some(tempTable))
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl2"))
      // If database is not specified, temp table should be dropped first
      catalog.dropTable(TableIdentifier("tbl1"), ignoreIfNotExists = false, purge = false)
      assert(catalog.getTempView("tbl1") == None)
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl2"))
      // If temp table does not exist, the table in the current database should be dropped
      catalog.dropTable(TableIdentifier("tbl1"), ignoreIfNotExists = false, purge = false)
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl2"))
      // If database is specified, temp tables are never dropped
      createTempView(catalog, "tbl1", tempTable, overrideIfExists = false)
      catalog.createTable(newTable("tbl1", "db2"), ignoreIfExists = false)
      catalog.dropTable(TableIdentifier("tbl1", Some("db2")), ignoreIfNotExists = false,
        purge = false)
      assert(getTempViewRawPlan(catalog.getTempView("tbl1")) == Some(tempTable))
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl2"))
    }
  }

  test("rename table") {
    withBasicCatalog { catalog =>
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl2"))
      catalog.renameTable(TableIdentifier("tbl1", Some("db2")), TableIdentifier("tblone"))
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tblone", "tbl2"))
      catalog.renameTable(TableIdentifier("tbl2", Some("db2")), TableIdentifier("tbltwo"))
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tblone", "tbltwo"))
      // Rename table without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      catalog.renameTable(TableIdentifier("tbltwo"), TableIdentifier("table_two"))
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tblone", "table_two"))
      // Renaming "db2.tblone" to "db1.tblones" should fail because databases don't match
      intercept[AnalysisException] {
        catalog.renameTable(
          TableIdentifier("tblone", Some("db2")), TableIdentifier("tblones", Some("db1")))
      }
      // The new table already exists
      intercept[TableAlreadyExistsException] {
        catalog.renameTable(
          TableIdentifier("tblone", Some("db2")),
          TableIdentifier("table_two"))
      }
    }
  }

  test("rename tables to an invalid name") {
    withBasicCatalog { catalog =>
      testInvalidName(
        name => catalog.renameTable(TableIdentifier("tbl1", Some("db2")), TableIdentifier(name)))
    }
  }

  test("rename table when database/table does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.renameTable(TableIdentifier("tbl1", Some("unknown_db")), TableIdentifier("tbl2"))
      }
      intercept[NoSuchTableException] {
        catalog.renameTable(TableIdentifier("unknown_table", Some("db2")), TableIdentifier("tbl2"))
      }
    }
  }

  test("rename temp table") {
    withBasicCatalog { catalog =>
      val tempTable = Range(1, 10, 2, 10)
      createTempView(catalog, "tbl1", tempTable, overrideIfExists = false)
      catalog.setCurrentDatabase("db2")
      assert(getTempViewRawPlan(catalog.getTempView("tbl1")) == Option(tempTable))
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl2"))
      // If database is not specified, temp table should be renamed first
      catalog.renameTable(TableIdentifier("tbl1"), TableIdentifier("tbl3"))
      assert(catalog.getTempView("tbl1").isEmpty)
      assert(getTempViewRawPlan(catalog.getTempView("tbl3")) == Option(tempTable))
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl2"))
      // If database is specified, temp tables are never renamed
      catalog.renameTable(TableIdentifier("tbl2", Some("db2")), TableIdentifier("tbl4"))
      assert(getTempViewRawPlan(catalog.getTempView("tbl3")) == Option(tempTable))
      assert(catalog.getTempView("tbl4").isEmpty)
      assert(catalog.externalCatalog.listTables("db2").toSet == Set("tbl1", "tbl4"))
    }
  }

  test("alter table") {
    withBasicCatalog { catalog =>
      val tbl1 = catalog.getTableRawMetadata(TableIdentifier("tbl1", Some("db2")))
      catalog.alterTable(tbl1.copy(properties = Map("toh" -> "frem")))
      val newTbl1 = catalog.getTableRawMetadata(TableIdentifier("tbl1", Some("db2")))
      assert(!tbl1.properties.contains("toh"))
      assert(newTbl1.properties.size == tbl1.properties.size + 1)
      assert(newTbl1.properties.get("toh") == Some("frem"))
      // Alter table without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      catalog.alterTable(tbl1.copy(identifier = TableIdentifier("tbl1")))
      val newestTbl1 = catalog.getTableRawMetadata(TableIdentifier("tbl1", Some("db2")))
      // For hive serde table, hive metastore will set transient_lastDdlTime in table's properties,
      // and its value will be modified, here we ignore it when comparing the two tables.
      assert(newestTbl1.copy(properties = Map.empty) == tbl1.copy(properties = Map.empty))
    }
  }

  test("alter table when database/table does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.alterTable(newTable("tbl1", "unknown_db"))
      }
      intercept[NoSuchTableException] {
        catalog.alterTable(newTable("unknown_table", "db2"))
      }
    }
  }

  test("alter table stats") {
    withBasicCatalog { catalog =>
      val tableId = TableIdentifier("tbl1", Some("db2"))
      val oldTableStats = catalog.getTableMetadata(tableId).stats
      assert(oldTableStats.isEmpty)
      val newStats = CatalogStatistics(sizeInBytes = 1)
      catalog.alterTableStats(tableId, Some(newStats))
      val newTableStats = catalog.getTableMetadata(tableId).stats
      assert(newTableStats.get == newStats)
    }
  }

  test("alter data schema add columns") {
    withBasicCatalog { sessionCatalog =>
      sessionCatalog.createTable(newTable("t1", "default"), ignoreIfExists = false)
      val oldTab = sessionCatalog.externalCatalog.getTable("default", "t1")
      sessionCatalog.alterTableDataSchema(
        TableIdentifier("t1", Some("default")),
        StructType(oldTab.dataSchema.add("c3", IntegerType)))

      val newTab = sessionCatalog.externalCatalog.getTable("default", "t1")
      // construct the expected table schema
      val expectedTableSchema = StructType(oldTab.dataSchema.fields ++
        Seq(StructField("c3", IntegerType)) ++ oldTab.partitionSchema)
      assert(newTab.schema == expectedTableSchema)
    }
  }

  test("alter schema add columns") {
    withBasicCatalog { sessionCatalog =>
      sessionCatalog.createTable(newTable("t1", "default"), ignoreIfExists = false)
      val oldTab = sessionCatalog.externalCatalog.getTable("default", "t1")
      val newSchema = StructType(oldTab.dataSchema.fields ++
        Seq(StructField("c3", IntegerType)) ++ oldTab.partitionSchema)

      sessionCatalog.alterTableSchema(
        TableIdentifier("t1", Some("default")),
        newSchema)

      val newTab = sessionCatalog.externalCatalog.getTable("default", "t1")
      assert(newTab.schema == newSchema)
    }
  }

  test("alter table drop columns") {
    withBasicCatalog { sessionCatalog =>
      sessionCatalog.createTable(newTable("t1", "default"), ignoreIfExists = false)
      val oldTab = sessionCatalog.externalCatalog.getTable("default", "t1")
      checkError(
        exception = intercept[AnalysisException] {
          sessionCatalog.alterTableDataSchema(
            TableIdentifier("t1", Some("default")), StructType(oldTab.dataSchema.drop(1)))
        },
        condition = "UNSUPPORTED_FEATURE.DROP_COLUMNS_FROM_DATA_SCHEMA",
        sqlState = "0A000",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t1`",
          "columnNames" -> "`col1`"))

      val t2 = newTable("t2", "default")
      sessionCatalog.createTable(
        t2.copy(schema = StructType(StructField("x.y", IntegerType) +: t2.schema.fields)),
        ignoreIfExists = false)
      val oldTab2 = sessionCatalog.externalCatalog.getTable("default", "t2")
      checkError(
        exception = intercept[AnalysisException] {
          sessionCatalog.alterTableDataSchema(
            TableIdentifier("t2", Some("default")), StructType(oldTab2.dataSchema.drop(1)))
        },
        condition = "UNSUPPORTED_FEATURE.DROP_COLUMNS_FROM_DATA_SCHEMA",
        sqlState = "0A000",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t2`",
          "columnNames" -> "`x.y`"))
    }
  }

  test("get table") {
    withBasicCatalog { catalog =>
      val raw = catalog.externalCatalog.getTable("db2", "tbl1")
      val withCatalog = raw.copy(
        identifier = raw.identifier.copy(catalog = Some(SESSION_CATALOG_NAME)))
      assert(catalog.getTableMetadata(TableIdentifier("tbl1", Some("db2"))) == withCatalog)
      // Get table without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      assert(catalog.getTableMetadata(TableIdentifier("tbl1")) == withCatalog)
    }
  }

  test("get table when database/table does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.getTableMetadata(TableIdentifier("tbl1", Some("unknown_db")))
      }
      intercept[NoSuchTableException] {
        catalog.getTableMetadata(TableIdentifier("unknown_table", Some("db2")))
      }
    }
  }

  test("get tables by name") {
    withBasicCatalog { catalog =>
      val rawTables = catalog.externalCatalog.getTablesByName("db2", Seq("tbl1", "tbl2"))
      val tablesWithCatalog = rawTables.map { t =>
        t.copy(identifier = t.identifier.copy(catalog = Some(SESSION_CATALOG_NAME)))
      }
      assert(catalog.getTablesByName(
        Seq(
          TableIdentifier("tbl1", Some("db2")),
          TableIdentifier("tbl2", Some("db2"))
        )
      ) == tablesWithCatalog)
      // Get table without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      assert(catalog.getTablesByName(
        Seq(
          TableIdentifier("tbl1"),
          TableIdentifier("tbl2")
        )
      ) == tablesWithCatalog)
    }
  }

  test("get tables by name when some tables do not exist") {
    withBasicCatalog { catalog =>
      val rawTables = catalog.externalCatalog.getTablesByName("db2", Seq("tbl1"))
      val tablesWithCatalog = rawTables.map { t =>
        t.copy(identifier = t.identifier.copy(catalog = Some(SESSION_CATALOG_NAME)))
      }
      assert(catalog.getTablesByName(
        Seq(
          TableIdentifier("tbl1", Some("db2")),
          TableIdentifier("tblnotexit", Some("db2"))
        )
      ) == tablesWithCatalog)
      // Get table without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      assert(catalog.getTablesByName(
        Seq(
          TableIdentifier("tbl1"),
          TableIdentifier("tblnotexit")
        )
      ) == tablesWithCatalog)
    }
  }

  test("get tables by name when contains invalid name") {
    // scalastyle:off
    val name = "砖"
    // scalastyle:on
    withBasicCatalog { catalog =>
      val rawTables = catalog.externalCatalog.getTablesByName("db2", Seq("tbl1"))
      val tablesWithCatalog = rawTables.map { t =>
        t.copy(identifier = t.identifier.copy(catalog = Some(SESSION_CATALOG_NAME)))
      }
      assert(catalog.getTablesByName(
        Seq(
          TableIdentifier("tbl1", Some("db2")),
          TableIdentifier(name, Some("db2"))
        )
      ) == tablesWithCatalog)
      // Get table without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      assert(catalog.getTablesByName(
        Seq(
          TableIdentifier("tbl1"),
          TableIdentifier(name)
        )
      ) == tablesWithCatalog)
    }
  }

  test("get tables by name when empty") {
    withBasicCatalog { catalog =>
      assert(catalog.getTablesByName(Seq.empty)
        == catalog.externalCatalog.getTablesByName("db2", Seq.empty))
      // Get table without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      assert(catalog.getTablesByName(Seq.empty)
        == catalog.externalCatalog.getTablesByName("db2", Seq.empty))
    }
  }

  test("get tables by name when tables belong to different databases") {
    withBasicCatalog { catalog =>
      checkError(
        exception = intercept[AnalysisException](catalog.getTablesByName(
          Seq(
            TableIdentifier("tbl1", Some("db1")),
            TableIdentifier("tbl2", Some("db2"))
          )
        )),
        condition = "TABLES_OR_VIEWS_NOT_IN_SAME_DATABASE",
        parameters = Map(
          "qualifiedTableNames" ->
            "List(spark_catalog.db1.tbl1, spark_catalog.db2.tbl2)"))
      // Get table without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      checkError(
        exception = intercept[AnalysisException](catalog.getTablesByName(
          Seq(
            TableIdentifier("tbl1", Some("db1")),
            TableIdentifier("tbl2")
          )
        )),
        condition = "TABLES_OR_VIEWS_NOT_IN_SAME_DATABASE",
        parameters = Map(
          "qualifiedTableNames" ->
            "List(spark_catalog.db1.tbl1, spark_catalog.db2.tbl2)"))
    }
  }

  test("lookup table relation") {
    withBasicCatalog { catalog =>
      val tempTable1 = Range(1, 10, 1, 10)
      val metastoreTable1 = catalog.externalCatalog.getTable("db2", "tbl1")
      createTempView(catalog, "tbl1", tempTable1, overrideIfExists = false)
      catalog.setCurrentDatabase("db2")
      // If we explicitly specify the database, we'll look up the relation in that database
      assert(catalog.lookupRelation(TableIdentifier("tbl1", Some("db2"))).children.head
        .asInstanceOf[UnresolvedCatalogRelation].tableMeta == metastoreTable1)
      // Otherwise, we'll first look up a temporary table with the same name
      val tbl1 = catalog.lookupRelation(TableIdentifier("tbl1")).asInstanceOf[SubqueryAlias]
      assert(tbl1.identifier == AliasIdentifier("tbl1"))
      assert(getTempViewRawPlan(Some(tbl1.child)).get == tempTable1)
      // Then, if that does not exist, look up the relation in the current database
      catalog.dropTable(TableIdentifier("tbl1"), ignoreIfNotExists = false, purge = false)
      assert(catalog.lookupRelation(TableIdentifier("tbl1")).children.head
        .asInstanceOf[UnresolvedCatalogRelation].tableMeta == metastoreTable1)
    }
  }

  private def getViewPlan(metadata: CatalogTable): LogicalPlan = {
    import org.apache.spark.sql.catalyst.dsl.expressions._
    val projectList = metadata.schema.map { field =>
      UpCast(
        GetViewColumnByNameAndOrdinal(metadata.identifier.toString, field.name, 0, 1, None),
        field.dataType).as(field.name)
    }
    Project(projectList, CatalystSqlParser.parsePlan(metadata.viewText.get))
  }

  private def stripViewDDLFromGetViewColumbByNameAndOrdinal(plan: LogicalPlan): LogicalPlan = {
    plan.transformAllExpressions {
      case getViewColumnByNameAndOrdinal: GetViewColumnByNameAndOrdinal =>
        getViewColumnByNameAndOrdinal.copy(viewDDL = None)
    }
  }

  test("look up view relation") {
    withBasicCatalog { catalog =>
      val props = CatalogTable.catalogAndNamespaceToProps("cat1", Seq("ns1"))
      catalog.createTable(
        newView("db3", "view1", props),
        ignoreIfExists = false)
      val metadata = catalog.externalCatalog.getTable("db3", "view1")
      assert(metadata.viewText.isDefined)
      assert(metadata.viewCatalogAndNamespace == Seq("cat1", "ns1"))

      // Look up a view.
      catalog.setCurrentDatabase("default")
      val view = View(desc = metadata, isTempView = false, child = getViewPlan(metadata))
      comparePlans(
        stripViewDDLFromGetViewColumbByNameAndOrdinal(
          catalog.lookupRelation(TableIdentifier("view1", Some("db3")))
        ),
        SubqueryAlias(Seq(CatalogManager.SESSION_CATALOG_NAME, "db3", "view1"), view))
      // Look up a view using current database of the session catalog.
      catalog.setCurrentDatabase("db3")
      comparePlans(
        stripViewDDLFromGetViewColumbByNameAndOrdinal(
          catalog.lookupRelation(TableIdentifier("view1"))
        ),
        SubqueryAlias(Seq(CatalogManager.SESSION_CATALOG_NAME, "db3", "view1"), view))
    }
  }

  test("look up view created before Spark 3.0") {
    withBasicCatalog { catalog =>
      val oldView = newView("db3", "view2", Map(CatalogTable.VIEW_DEFAULT_DATABASE -> "db2"))
      catalog.createTable(oldView, ignoreIfExists = false)

      val metadata = catalog.externalCatalog.getTable("db3", "view2")
      assert(metadata.viewText.isDefined)
      assert(metadata.viewCatalogAndNamespace == Seq(CatalogManager.SESSION_CATALOG_NAME, "db2"))

      val view = View(desc = metadata, isTempView = false, child = getViewPlan(metadata))
      comparePlans(
        stripViewDDLFromGetViewColumbByNameAndOrdinal(
          catalog.lookupRelation(TableIdentifier("view2", Some("db3")))
        ),
        SubqueryAlias(Seq(CatalogManager.SESSION_CATALOG_NAME, "db3", "view2"), view))
    }
  }

  test("table exists") {
    withBasicCatalog { catalog =>
      assert(catalog.tableExists(TableIdentifier("tbl1", Some("db2"))))
      assert(catalog.tableExists(TableIdentifier("tbl2", Some("db2"))))
      assert(!catalog.tableExists(TableIdentifier("tbl3", Some("db2"))))
      assert(!catalog.tableExists(TableIdentifier("tbl1", Some("db1"))))
      assert(!catalog.tableExists(TableIdentifier("tbl2", Some("db1"))))
      // If database is explicitly specified, do not check temporary tables
      val tempTable = Range(1, 10, 1, 10)
      assert(!catalog.tableExists(TableIdentifier("tbl3", Some("db2"))))
      // If database is not explicitly specified, check the current database
      catalog.setCurrentDatabase("db2")
      assert(catalog.tableExists(TableIdentifier("tbl1")))
      assert(catalog.tableExists(TableIdentifier("tbl2")))

      createTempView(catalog, "tbl3", tempTable, overrideIfExists = false)
      // tableExists should not check temp view.
      assert(!catalog.tableExists(TableIdentifier("tbl3")))

      // If database doesn't exist, return false instead of failing.
      assert(!catalog.tableExists(TableIdentifier("tbl1", Some("non-exist"))))
    }
  }

  test("getTempViewOrPermanentTableMetadata on temporary views") {
    withBasicCatalog { catalog =>
      val tempTable = Range(1, 10, 2, 10)
      checkError(
        exception = intercept[NoSuchTableException] {
          catalog.getTempViewOrPermanentTableMetadata(TableIdentifier("view1"))
        },
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" ->
          s"`${CatalogManager.SESSION_CATALOG_NAME}`.`default`.`view1`")
      )
      checkError(
        exception = intercept[NoSuchTableException] {
          catalog.getTempViewOrPermanentTableMetadata(TableIdentifier("view1", Some("default")))
        },
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" ->
          s"`${CatalogManager.SESSION_CATALOG_NAME}`.`default`.`view1`")
      )

      createTempView(catalog, "view1", tempTable, overrideIfExists = false)
      assert(catalog.getTempViewOrPermanentTableMetadata(
        TableIdentifier("view1")).identifier.table == "view1")
      assert(catalog.getTempViewOrPermanentTableMetadata(
        TableIdentifier("view1")).schema(0).name == "id")

      checkError(
        exception = intercept[NoSuchTableException] {
          catalog.getTempViewOrPermanentTableMetadata(TableIdentifier("view1", Some("default")))
        },
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" ->
          s"`${CatalogManager.SESSION_CATALOG_NAME}`.`default`.`view1`")
      )
    }
  }

  test("list tables without pattern") {
    withBasicCatalog { catalog =>
      val tempTable = Range(1, 10, 2, 10)
      createTempView(catalog, "tbl1", tempTable, overrideIfExists = false)
      createTempView(catalog, "tbl4", tempTable, overrideIfExists = false)
      assert(catalog.listTables("db1").toSet ==
        Set(TableIdentifier("tbl1"), TableIdentifier("tbl4")))
      assert(catalog.listTables("db2").toSet ==
        Set(TableIdentifier("tbl1"),
          TableIdentifier("tbl4"),
          TableIdentifier("tbl1", Some("db2")),
          TableIdentifier("tbl2", Some("db2"))))
      intercept[NoSuchNamespaceException] {
        catalog.listTables("unknown_db")
      }
    }
  }

  test("list tables with pattern") {
    withBasicCatalog { catalog =>
      val tempTable = Range(1, 10, 2, 10)
      createTempView(catalog, "tbl1", tempTable, overrideIfExists = false)
      createTempView(catalog, "tbl4", tempTable, overrideIfExists = false)
      assert(catalog.listTables("db1", "*").toSet == catalog.listTables("db1").toSet)
      assert(catalog.listTables("db2", "*").toSet == catalog.listTables("db2").toSet)
      assert(catalog.listTables("db2", "tbl*").toSet ==
        Set(TableIdentifier("tbl1"),
          TableIdentifier("tbl4"),
          TableIdentifier("tbl1", Some("db2")),
          TableIdentifier("tbl2", Some("db2"))))
      assert(catalog.listTables("db2", "*1").toSet ==
        Set(TableIdentifier("tbl1"), TableIdentifier("tbl1", Some("db2"))))
      intercept[NoSuchNamespaceException] {
        catalog.listTables("unknown_db", "*")
      }
    }
  }

  test("list tables with pattern and includeLocalTempViews") {
    withEmptyCatalog { catalog =>
      catalog.createDatabase(newDb("mydb"), ignoreIfExists = false)
      catalog.createTable(newTable("tbl1", "mydb"), ignoreIfExists = false)
      catalog.createTable(newTable("tbl2", "mydb"), ignoreIfExists = false)
      val tempTable = Range(1, 10, 2, 10)
      createTempView(catalog, "temp_view1", tempTable, overrideIfExists = false)
      createTempView(catalog, "temp_view4", tempTable, overrideIfExists = false)

      assert(catalog.listTables("mydb").toSet == catalog.listTables("mydb", "*").toSet)
      assert(catalog.listTables("mydb").toSet == catalog.listTables("mydb", "*", true).toSet)
      assert(catalog.listTables("mydb").toSet ==
        catalog.listTables("mydb", "*", false).toSet ++ catalog.listLocalTempViews("*"))
      assert(catalog.listTables("mydb", "*", true).toSet ==
        Set(TableIdentifier("tbl1", Some("mydb")),
          TableIdentifier("tbl2", Some("mydb")),
          TableIdentifier("temp_view1"),
          TableIdentifier("temp_view4")))
      assert(catalog.listTables("mydb", "*", false).toSet ==
        Set(TableIdentifier("tbl1", Some("mydb")), TableIdentifier("tbl2", Some("mydb"))))
      assert(catalog.listTables("mydb", "tbl*", true).toSet ==
        Set(TableIdentifier("tbl1", Some("mydb")), TableIdentifier("tbl2", Some("mydb"))))
      assert(catalog.listTables("mydb", "tbl*", false).toSet ==
        Set(TableIdentifier("tbl1", Some("mydb")), TableIdentifier("tbl2", Some("mydb"))))
      assert(catalog.listTables("mydb", "temp_view*", true).toSet ==
        Set(TableIdentifier("temp_view1"), TableIdentifier("temp_view4")))
      assert(catalog.listTables("mydb", "temp_view*", false).toSet == Set.empty)
    }
  }

  test("list temporary view with pattern") {
    withBasicCatalog { catalog =>
      val tempTable = Range(1, 10, 2, 10)
      createTempView(catalog, "temp_view1", tempTable, overrideIfExists = false)
      createTempView(catalog, "temp_view4", tempTable, overrideIfExists = false)
      assert(catalog.listLocalTempViews("*").toSet ==
        Set(TableIdentifier("temp_view1"), TableIdentifier("temp_view4")))
      assert(catalog.listLocalTempViews("temp_view*").toSet ==
        Set(TableIdentifier("temp_view1"), TableIdentifier("temp_view4")))
      assert(catalog.listLocalTempViews("*1").toSet == Set(TableIdentifier("temp_view1")))
      assert(catalog.listLocalTempViews("does_not_exist").toSet == Set.empty)
    }
  }

  test("list global temporary view and local temporary view with pattern") {
    withBasicCatalog { catalog =>
      val tempTable = Range(1, 10, 2, 10)
      createTempView(catalog, "temp_view1", tempTable, overrideIfExists = false)
      createTempView(catalog, "temp_view4", tempTable, overrideIfExists = false)
      createGlobalTempView(catalog, "global_temp_view1", tempTable, overrideIfExists = false)
      createGlobalTempView(catalog, "global_temp_view2", tempTable, overrideIfExists = false)
      assert(catalog.listTables(catalog.globalTempDatabase, "*").toSet ==
        Set(TableIdentifier("temp_view1"),
          TableIdentifier("temp_view4"),
          TableIdentifier("global_temp_view1", Some(catalog.globalTempDatabase)),
          TableIdentifier("global_temp_view2", Some(catalog.globalTempDatabase))))
      assert(catalog.listTables(catalog.globalTempDatabase, "*temp_view1").toSet ==
        Set(TableIdentifier("temp_view1"),
          TableIdentifier("global_temp_view1", Some(catalog.globalTempDatabase))))
      assert(catalog.listTables(catalog.globalTempDatabase, "global*").toSet ==
        Set(TableIdentifier("global_temp_view1", Some(catalog.globalTempDatabase)),
          TableIdentifier("global_temp_view2", Some(catalog.globalTempDatabase))))
    }
  }

  // --------------------------------------------------------------------------
  // Partitions
  // --------------------------------------------------------------------------

  test("basic create and list partitions") {
    withEmptyCatalog { catalog =>
      catalog.createDatabase(newDb("mydb"), ignoreIfExists = false)
      catalog.createTable(newTable("tbl", "mydb"), ignoreIfExists = false)
      catalog.createPartitions(
        TableIdentifier("tbl", Some("mydb")), Seq(part1, part2), ignoreIfExists = false)
      assert(catalogPartitionsEqual(
        catalog.externalCatalog.listPartitions("mydb", "tbl"), part1, part2))
      // Create partitions without explicitly specifying database
      catalog.setCurrentDatabase("mydb")
      catalog.createPartitions(
        TableIdentifier("tbl"), Seq(partWithMixedOrder), ignoreIfExists = false)
      assert(catalogPartitionsEqual(
        catalog.externalCatalog.listPartitions("mydb", "tbl"), part1, part2, partWithMixedOrder))
    }
  }

  test("create partitions when database/table does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.createPartitions(
          TableIdentifier("tbl1", Some("unknown_db")), Seq(), ignoreIfExists = false)
      }
      intercept[NoSuchTableException] {
        catalog.createPartitions(
          TableIdentifier("does_not_exist", Some("db2")), Seq(), ignoreIfExists = false)
      }
    }
  }

  test("create partitions that already exist") {
    withBasicCatalog { catalog =>
      intercept[AnalysisException] {
        catalog.createPartitions(
          TableIdentifier("tbl2", Some("db2")), Seq(part1), ignoreIfExists = false)
      }
      catalog.createPartitions(
        TableIdentifier("tbl2", Some("db2")), Seq(part1), ignoreIfExists = true)
    }
  }

  test("create partitions with invalid part spec") {
    withBasicCatalog { catalog =>
      checkError(
        exception = intercept[AnalysisException] {
          catalog.createPartitions(
            TableIdentifier("tbl2", Some("db2")),
            Seq(part1, partWithLessColumns), ignoreIfExists = false)
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl2`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.createPartitions(
            TableIdentifier("tbl2", Some("db2")),
            Seq(part1, partWithMoreColumns), ignoreIfExists = true)
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a, b, c) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl2`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.createPartitions(
            TableIdentifier("tbl2", Some("db2")),
            Seq(partWithUnknownColumns, part1), ignoreIfExists = true)
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a, unknown) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl2`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.createPartitions(
            TableIdentifier("tbl2", Some("db2")),
            Seq(partWithEmptyValue, part1), ignoreIfExists = true)
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> "The spec ([a=3, b=]) contains an empty partition column value"))
    }
  }

  test("drop partitions") {
    withBasicCatalog { catalog =>
      assert(catalogPartitionsEqual(
        catalog.externalCatalog.listPartitions("db2", "tbl2"), part1, part2))
      catalog.dropPartitions(
        TableIdentifier("tbl2", Some("db2")),
        Seq(part1.spec),
        ignoreIfNotExists = false,
        purge = false,
        retainData = false)
      assert(catalogPartitionsEqual(
        catalog.externalCatalog.listPartitions("db2", "tbl2"), part2))
      // Drop partitions without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      catalog.dropPartitions(
        TableIdentifier("tbl2"),
        Seq(part2.spec),
        ignoreIfNotExists = false,
        purge = false,
        retainData = false)
      assert(catalog.externalCatalog.listPartitions("db2", "tbl2").isEmpty)
      // Drop multiple partitions at once
      catalog.createPartitions(
        TableIdentifier("tbl2", Some("db2")), Seq(part1, part2), ignoreIfExists = false)
      assert(catalogPartitionsEqual(
        catalog.externalCatalog.listPartitions("db2", "tbl2"), part1, part2))
      catalog.dropPartitions(
        TableIdentifier("tbl2", Some("db2")),
        Seq(part1.spec, part2.spec),
        ignoreIfNotExists = false,
        purge = false,
        retainData = false)
      assert(catalog.externalCatalog.listPartitions("db2", "tbl2").isEmpty)
    }
  }

  test("drop partitions when database/table does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.dropPartitions(
          TableIdentifier("tbl1", Some("unknown_db")),
          Seq(),
          ignoreIfNotExists = false,
          purge = false,
          retainData = false)
      }
      intercept[NoSuchTableException] {
        catalog.dropPartitions(
          TableIdentifier("does_not_exist", Some("db2")),
          Seq(),
          ignoreIfNotExists = false,
          purge = false,
          retainData = false)
      }
    }
  }

  test("drop partitions that do not exist") {
    withBasicCatalog { catalog =>
      intercept[AnalysisException] {
        catalog.dropPartitions(
          TableIdentifier("tbl2", Some("db2")),
          Seq(part3.spec),
          ignoreIfNotExists = false,
          purge = false,
          retainData = false)
      }
      catalog.dropPartitions(
        TableIdentifier("tbl2", Some("db2")),
        Seq(part3.spec),
        ignoreIfNotExists = true,
        purge = false,
        retainData = false)
    }
  }

  test("drop partitions with invalid partition spec") {
    withBasicCatalog { catalog =>
      checkError(
        exception = intercept[AnalysisException] {
          catalog.dropPartitions(
            TableIdentifier("tbl2", Some("db2")),
            Seq(partWithMoreColumns.spec),
            ignoreIfNotExists = false,
            purge = false,
            retainData = false)
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> ("The spec (a, b, c) must be contained within the partition " +
            s"spec (a, b) defined in table '`$SESSION_CATALOG_NAME`.`db2`.`tbl2`'")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.dropPartitions(
            TableIdentifier("tbl2", Some("db2")),
            Seq(partWithUnknownColumns.spec),
            ignoreIfNotExists = false,
            purge = false,
            retainData = false)
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> ("The spec (a, unknown) must be contained within the partition " +
            s"spec (a, b) defined in table '`$SESSION_CATALOG_NAME`.`db2`.`tbl2`'")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.dropPartitions(
            TableIdentifier("tbl2", Some("db2")),
            Seq(partWithEmptyValue.spec, part1.spec),
            ignoreIfNotExists = false,
            purge = false,
            retainData = false)
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> "The spec ([a=3, b=]) contains an empty partition column value"))
    }
  }

  test("get partition") {
    withBasicCatalog { catalog =>
      assert(catalog.getPartition(
        TableIdentifier("tbl2", Some("db2")), part1.spec).spec == part1.spec)
      assert(catalog.getPartition(
        TableIdentifier("tbl2", Some("db2")), part2.spec).spec == part2.spec)
      // Get partition without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      assert(catalog.getPartition(TableIdentifier("tbl2"), part1.spec).spec == part1.spec)
      assert(catalog.getPartition(TableIdentifier("tbl2"), part2.spec).spec == part2.spec)
      // Get non-existent partition
      intercept[AnalysisException] {
        catalog.getPartition(TableIdentifier("tbl2"), part3.spec)
      }
    }
  }

  test("get partition when database/table does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.getPartition(TableIdentifier("tbl1", Some("unknown_db")), part1.spec)
      }
      intercept[NoSuchTableException] {
        catalog.getPartition(TableIdentifier("does_not_exist", Some("db2")), part1.spec)
      }
    }
  }

  test("get partition with invalid partition spec") {
    withBasicCatalog { catalog =>
      checkError(
        exception = intercept[AnalysisException] {
          catalog.getPartition(TableIdentifier("tbl1", Some("db2")), partWithLessColumns.spec)
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl1`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.getPartition(TableIdentifier("tbl1", Some("db2")), partWithMoreColumns.spec)
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a, b, c) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl1`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.getPartition(TableIdentifier("tbl1", Some("db2")), partWithUnknownColumns.spec)
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a, unknown) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl1`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.getPartition(TableIdentifier("tbl1", Some("db2")), partWithEmptyValue.spec)
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> "The spec ([a=3, b=]) contains an empty partition column value"))
    }
  }

  test("rename partitions") {
    withBasicCatalog { catalog =>
      val newPart1 = part1.copy(spec = Map("a" -> "100", "b" -> "101"))
      val newPart2 = part2.copy(spec = Map("a" -> "200", "b" -> "201"))
      val newSpecs = Seq(newPart1.spec, newPart2.spec)
      catalog.renamePartitions(
        TableIdentifier("tbl2", Some("db2")), Seq(part1.spec, part2.spec), newSpecs)
      assert(catalog.getPartition(
        TableIdentifier("tbl2", Some("db2")), newPart1.spec).spec === newPart1.spec)
      assert(catalog.getPartition(
        TableIdentifier("tbl2", Some("db2")), newPart2.spec).spec === newPart2.spec)
      intercept[AnalysisException] {
        catalog.getPartition(TableIdentifier("tbl2", Some("db2")), part1.spec)
      }
      intercept[AnalysisException] {
        catalog.getPartition(TableIdentifier("tbl2", Some("db2")), part2.spec)
      }
      // Rename partitions without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      catalog.renamePartitions(TableIdentifier("tbl2"), newSpecs, Seq(part1.spec, part2.spec))
      assert(catalog.getPartition(TableIdentifier("tbl2"), part1.spec).spec === part1.spec)
      assert(catalog.getPartition(TableIdentifier("tbl2"), part2.spec).spec === part2.spec)
      intercept[AnalysisException] {
        catalog.getPartition(TableIdentifier("tbl2"), newPart1.spec)
      }
      intercept[AnalysisException] {
        catalog.getPartition(TableIdentifier("tbl2"), newPart2.spec)
      }
    }
  }

  test("rename partitions when database/table does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.renamePartitions(
          TableIdentifier("tbl1", Some("unknown_db")), Seq(part1.spec), Seq(part2.spec))
      }
      intercept[NoSuchTableException] {
        catalog.renamePartitions(
          TableIdentifier("does_not_exist", Some("db2")), Seq(part1.spec), Seq(part2.spec))
      }
    }
  }

  test("rename partition with invalid partition spec") {
    withBasicCatalog { catalog =>
      checkError(
        exception = intercept[AnalysisException] {
          catalog.renamePartitions(
            TableIdentifier("tbl1", Some("db2")),
            Seq(part1.spec), Seq(partWithLessColumns.spec))
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl1`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.renamePartitions(
            TableIdentifier("tbl1", Some("db2")),
            Seq(part1.spec), Seq(partWithMoreColumns.spec))
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a, b, c) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl1`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.renamePartitions(
            TableIdentifier("tbl1", Some("db2")),
            Seq(part1.spec), Seq(partWithUnknownColumns.spec))
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a, unknown) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl1`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.renamePartitions(
            TableIdentifier("tbl1", Some("db2")),
            Seq(part1.spec), Seq(partWithEmptyValue.spec))
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> "The spec ([a=3, b=]) contains an empty partition column value"))
    }
  }

  test("alter partitions") {
    withBasicCatalog { catalog =>
      val newLocation = newUriForDatabase()
      // Alter but keep spec the same
      val oldPart1 = catalog.getPartition(TableIdentifier("tbl2", Some("db2")), part1.spec)
      val oldPart2 = catalog.getPartition(TableIdentifier("tbl2", Some("db2")), part2.spec)
      catalog.alterPartitions(TableIdentifier("tbl2", Some("db2")), Seq(
        oldPart1.copy(storage = storageFormat.copy(locationUri = Some(newLocation))),
        oldPart2.copy(storage = storageFormat.copy(locationUri = Some(newLocation)))))
      val newPart1 = catalog.getPartition(TableIdentifier("tbl2", Some("db2")), part1.spec)
      val newPart2 = catalog.getPartition(TableIdentifier("tbl2", Some("db2")), part2.spec)
      assert(newPart1.storage.locationUri == Some(newLocation))
      assert(newPart2.storage.locationUri == Some(newLocation))
      assert(oldPart1.storage.locationUri != Some(newLocation))
      assert(oldPart2.storage.locationUri != Some(newLocation))
      // Alter partitions without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      catalog.alterPartitions(TableIdentifier("tbl2"), Seq(oldPart1, oldPart2))
      val newerPart1 = catalog.getPartition(TableIdentifier("tbl2"), part1.spec)
      val newerPart2 = catalog.getPartition(TableIdentifier("tbl2"), part2.spec)
      assert(oldPart1.storage.locationUri == newerPart1.storage.locationUri)
      assert(oldPart2.storage.locationUri == newerPart2.storage.locationUri)
      // Alter but change spec, should fail because new partition specs do not exist yet
      val badPart1 = part1.copy(spec = Map("a" -> "v1", "b" -> "v2"))
      val badPart2 = part2.copy(spec = Map("a" -> "v3", "b" -> "v4"))
      intercept[AnalysisException] {
        catalog.alterPartitions(TableIdentifier("tbl2", Some("db2")), Seq(badPart1, badPart2))
      }
    }
  }

  test("alter partitions when database/table does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.alterPartitions(TableIdentifier("tbl1", Some("unknown_db")), Seq(part1))
      }
      intercept[NoSuchTableException] {
        catalog.alterPartitions(TableIdentifier("does_not_exist", Some("db2")), Seq(part1))
      }
    }
  }

  test("alter partition with invalid partition spec") {
    withBasicCatalog { catalog =>
      checkError(
        exception = intercept[AnalysisException] {
          catalog.alterPartitions(TableIdentifier("tbl1", Some("db2")), Seq(partWithLessColumns))
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl1`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.alterPartitions(TableIdentifier("tbl1", Some("db2")), Seq(partWithMoreColumns))
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a, b, c) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl1`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.alterPartitions(TableIdentifier("tbl1", Some("db2")), Seq(partWithUnknownColumns))
        },
        condition = "INVALID_PARTITION_SPEC",
        sqlState = "42601",
        parameters = Map("details" ->
          ("The spec (a, unknown) must match the partition spec (a, b) " +
            s"defined in table `$SESSION_CATALOG_NAME`.`db2`.`tbl1`")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.alterPartitions(TableIdentifier("tbl1", Some("db2")), Seq(partWithEmptyValue))
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> "The spec ([a=3, b=]) contains an empty partition column value"))
    }
  }

  test("list partition names") {
    withBasicCatalog { catalog =>
      val expectedPartitionNames = Seq("a=1/b=2", "a=3/b=4")
      assert(catalog.listPartitionNames(TableIdentifier("tbl2", Some("db2"))) ==
        expectedPartitionNames)
      // List partition names without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      assert(catalog.listPartitionNames(TableIdentifier("tbl2")) == expectedPartitionNames)
    }
  }

  test("list partition names with partial partition spec") {
    withBasicCatalog { catalog =>
      assert(
        catalog.listPartitionNames(TableIdentifier("tbl2", Some("db2")), Some(Map("a" -> "1"))) ==
          Seq("a=1/b=2"))
    }
  }

  test("list partition names with invalid partial partition spec") {
    withBasicCatalog { catalog =>
      checkError(
        exception = intercept[AnalysisException] {
          catalog.listPartitionNames(TableIdentifier("tbl2", Some("db2")),
            Some(partWithMoreColumns.spec))
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> ("The spec (a, b, c) must be contained within the partition spec (a, b) " +
            s"defined in table '`$SESSION_CATALOG_NAME`.`db2`.`tbl2`'")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.listPartitionNames(TableIdentifier("tbl2", Some("db2")),
            Some(partWithUnknownColumns.spec))
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> ("The spec (a, unknown) must be contained within the partition " +
            s"spec (a, b) defined in table '`$SESSION_CATALOG_NAME`.`db2`.`tbl2`'")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.listPartitionNames(TableIdentifier("tbl2", Some("db2")),
            Some(partWithEmptyValue.spec))
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> "The spec ([a=3, b=]) contains an empty partition column value"))
    }
  }

  test("list partitions") {
    withBasicCatalog { catalog =>
      assert(catalogPartitionsEqual(
        catalog.listPartitions(TableIdentifier("tbl2", Some("db2"))), part1, part2))
      // List partitions without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      assert(catalogPartitionsEqual(catalog.listPartitions(TableIdentifier("tbl2")), part1, part2))
    }
  }

  test("list partitions with partial partition spec") {
    withBasicCatalog { catalog =>
      assert(catalogPartitionsEqual(
        catalog.listPartitions(TableIdentifier("tbl2", Some("db2")), Some(Map("a" -> "1"))), part1))
    }
  }

  test("list partitions with invalid partial partition spec") {
    withBasicCatalog { catalog =>
      checkError(
        exception = intercept[AnalysisException] {
          catalog.listPartitions(TableIdentifier("tbl2", Some("db2")),
            Some(partWithMoreColumns.spec))
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> ("The spec (a, b, c) must be contained within the partition spec (a, b) " +
            s"defined in table '`$SESSION_CATALOG_NAME`.`db2`.`tbl2`'")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.listPartitions(TableIdentifier("tbl2", Some("db2")),
            Some(partWithUnknownColumns.spec))
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> ("The spec (a, unknown) must be contained within the partition " +
            s"spec (a, b) defined in table '`$SESSION_CATALOG_NAME`.`db2`.`tbl2`'")))
      checkError(
        exception = intercept[AnalysisException] {
          catalog.listPartitions(TableIdentifier("tbl2", Some("db2")),
            Some(partWithEmptyValue.spec))
        },
        condition = "INVALID_PARTITION_SPEC",
        parameters = Map(
          "details" -> "The spec ([a=3, b=]) contains an empty partition column value"))
    }
  }

  test("list partitions when database/table does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.listPartitions(TableIdentifier("tbl1", Some("unknown_db")))
      }
      intercept[NoSuchTableException] {
        catalog.listPartitions(TableIdentifier("does_not_exist", Some("db2")))
      }
    }
  }

  private def catalogPartitionsEqual(
      actualParts: Seq[CatalogTablePartition],
      expectedParts: CatalogTablePartition*): Boolean = {
    // ExternalCatalog may set a default location for partitions, here we ignore the partition
    // location when comparing them.
    // And for hive serde table, hive metastore will set some values(e.g.transient_lastDdlTime)
    // in table's parameters and storage's properties, here we also ignore them.
    val actualPartsNormalize = actualParts.map(p =>
      p.copy(parameters = Map.empty, createTime = -1, lastAccessTime = -1,
        storage = p.storage.copy(
        properties = Map.empty, locationUri = None, serde = None))).toSet

    val expectedPartsNormalize = expectedParts.map(p =>
        p.copy(parameters = Map.empty, createTime = -1, lastAccessTime = -1,
          storage = p.storage.copy(
          properties = Map.empty, locationUri = None, serde = None))).toSet

    actualPartsNormalize == expectedPartsNormalize
  }

  // --------------------------------------------------------------------------
  // Functions
  // --------------------------------------------------------------------------

  test("procedure argument modes and metadata") {
    val metadata = new MetadataBuilder().putString(StoredProcedureArg.MODE, "inout")
      .putString(StoredProcedureArg.DEFAULT, "42")
      .putString(StoredProcedureArg.COMMENT, "parameter comment").build()
    val field = StructField("p", IntegerType, nullable = false, metadata = metadata)
    val StoredProcedureArg(name, dataType, nullable, mode, default, comment) = field
    assert(name == "p" && dataType == IntegerType && !nullable)
    assert(mode.contains(Mode.INOUT))
    assert(default.contains("42") && comment.contains("parameter comment"))
    assert(ArgMode.extract(field) == InOutMode)
    assert(ArgMode.extract(StructField("q", IntegerType)) == InMode)
    assert(ArgMode.parse("out") == OutMode)
    intercept[org.apache.spark.SparkException] { ArgMode.parse("invalid") }
  }

  test("reserved procedure class cannot be used for functions") {
    withEmptyCatalog { catalog =>
      val function = newFunc("reserved", Some("default"))
      val reserved = function.copy(className = StoredProcedure.CLASS_NAME)
      val createError = intercept[AnalysisException] {
        catalog.createFunction(reserved, ignoreIfExists = false)
      }
      assert(createError.getCondition == "RESERVED_ROUTINE_CLASS")
      catalog.createFunction(function, ignoreIfExists = false)
      val alterError = intercept[AnalysisException] { catalog.alterFunction(reserved) }
      assert(alterError.getCondition == "RESERVED_ROUTINE_CLASS")
    }
  }

  test("getProcedureOption returns None for a missing procedure and for a function") {
    withEmptyCatalog { catalog =>
      val ident = FunctionIdentifier("option_proc", Some("default"))
      assert(catalog.getProcedureOption(ident).isEmpty)
      catalog.createProcedure(
        StoredProcedureDefinition(ident, None, "BEGIN SELECT 1; END", None, None, Map.empty),
        ignoreIfExists = false)
      assert(catalog.getProcedureOption(ident).map(_.codeLiteral).contains("BEGIN SELECT 1; END"))
      catalog.createFunction(newFunc("option_func", Some("default")), ignoreIfExists = false)
      assert(catalog.getProcedureOption(FunctionIdentifier("option_func", Some("default"))).isEmpty)
    }
  }

  test("replacing a procedure keeps the original when the new one cannot be stored") {
    class FailingCatalog extends InMemoryCatalog {
      var failNextCreate = false
      var dropCount = 0
      override def dropFunction(db: String, funcName: String): Unit = {
        dropCount += 1
        super.dropFunction(db, funcName)
      }
      override def createFunction(db: String, func: CatalogFunction): Unit = {
        if (failNextCreate) {
          failNextCreate = false
          throw new IllegalStateException("injected failure")
        }
        super.createFunction(db, func)
      }
    }
    val external = new FailingCatalog
    external.createDatabase(newDb("default"), ignoreIfExists = true)
    val catalog = new SessionCatalog(external)
    val ident = FunctionIdentifier("replaced", Some("default"))
    def procedure(body: String): StoredProcedureDefinition = StoredProcedureDefinition(
      ident, None, body, None, None, Map.empty)
    catalog.createProcedure(procedure("BEGIN SELECT 7; END"), ignoreIfExists = false)
    // A definition that cannot be serialized fails before anything is dropped.
    checkError(
      exception = intercept[AnalysisException] {
        catalog.replaceProcedure(procedure("BEGIN /* " + "x" * 3997000 + " */ SELECT 8; END"))
      },
      condition = "USER_DEFINED_FUNCTIONS.ROUTINE_PROPERTY_TOO_LARGE",
      parameters = Map("name" -> "`replaced`"))
    assert(catalog.getProcedure(ident).codeLiteral == "BEGIN SELECT 7; END")
    // Nothing was dropped: the definition was rejected before the drop, not restored after it.
    assert(external.dropCount == 0)
    // A failure while the new definition is created, after the old one was dropped, restores it.
    external.failNextCreate = true
    val error = intercept[IllegalStateException] {
      catalog.replaceProcedure(procedure("BEGIN SELECT 9; END"))
    }
    assert(error.getMessage == "injected failure" && error.getSuppressed.isEmpty)
    assert(catalog.getProcedure(ident).codeLiteral == "BEGIN SELECT 7; END")
    // A successful replacement stores the new definition.
    catalog.replaceProcedure(procedure("BEGIN SELECT 10; END"))
    assert(catalog.getProcedure(ident).codeLiteral == "BEGIN SELECT 10; END")
  }

  test("creating a procedure evicts cached functions of the same name") {
    val extCatalog = newEmptyCatalog()
    extCatalog.createDatabase(newDb("default"), ignoreIfExists = true)
    extCatalog.createDatabase(newDb("evict_db"), ignoreIfExists = false)
    val scalarRegistry = new SimpleFunctionRegistry()
    val tableRegistry = new SimpleTableFunctionRegistry()
    val catalog = new SessionCatalog(extCatalog, scalarRegistry, tableRegistry)
    try {
      val ident = FunctionIdentifier(
        "evicted", Some("evict_db"), Some(CatalogManager.SESSION_CATALOG_NAME))
      val info = new ExpressionInfo(
        "test.Example", "evict_db", "evicted", "usage", "arguments", "\n    Examples:\n",
        "\n    \n  ", "misc_funcs", "1.0.0", "", "sql_udf")
      // Another session dropped the functions that this session still has cached.
      scalarRegistry.registerFunction(ident, info, (e: Seq[Expression]) => Literal(1))
      tableRegistry.registerFunction(ident, info, (_: Seq[Expression]) => Range(1, 1, 1, 1))
      assert(scalarRegistry.functionExists(ident) && tableRegistry.functionExists(ident))
      catalog.createProcedure(
        StoredProcedureDefinition(
          FunctionIdentifier("evicted", Some("evict_db")), None, "BEGIN SELECT 1; END", None,
          None, Map.empty),
        ignoreIfExists = false)
      assert(!scalarRegistry.functionExists(ident))
      assert(!tableRegistry.functionExists(ident))
      assert(catalog.procedureExists(FunctionIdentifier("evicted", Some("evict_db"))))
    } finally {
      catalog.dropDatabase("evict_db", ignoreIfNotExists = true, cascade = true)
    }
  }

  test("persist procedures separately from functions") {
    withEmptyCatalog { catalog =>
      val ident = FunctionIdentifier("proc", Some("default"))
      val metadata = new MetadataBuilder().putString(StoredProcedureArg.MODE, "INOUT")
        .putString(StoredProcedureArg.DEFAULT, "2")
        .putString(StoredProcedureArg.COMMENT, "comment").build()
      val procedure = StoredProcedureDefinition(
        ident,
        Some(StructType(Seq(StructField("p", IntegerType, nullable = false, metadata = metadata)))),
        "BEGIN " + ("SELECT 1; " * 500) + "END",
        Some("procedure comment"), Some(true), Map("setting" -> "value"), Some("owner"),
        123456L)
      catalog.createProcedure(procedure, ignoreIfExists = false)
      val raw = catalog.externalCatalog.getFunction("default", "proc")
      assert(raw.className == StoredProcedure.CLASS_NAME)
      assert(raw.resources.size > 1)
      assert(raw.resources.forall(_.uri.length <= 4000))
      checkError(
        exception = intercept[AnalysisException] {
          StoredProcedure.fromCatalogFunction(raw.copy(resources = raw.resources.drop(1)))
        },
        condition = "CORRUPTED_CATALOG_PROCEDURE",
        parameters = Map("identifier" -> raw.identifier.toString))
      val oversized = procedure.copy(codeLiteral = "x" * 3997000)
      checkError(
        exception = intercept[AnalysisException] { oversized.toCatalogFunction },
        condition = "USER_DEFINED_FUNCTIONS.ROUTINE_PROPERTY_TOO_LARGE",
        parameters = Map("name" -> "`proc`"))
      val otherSession = new SessionCatalog(catalog.externalCatalog)
      val loaded = otherSession.getProcedure(ident = ident)
      assert(!loaded.inputParam.get.head.nullable)
      assert(loaded == procedure.copy(ident = loaded.ident))
      assert(catalog.procedureExists(ident = ident))
      assert(!catalog.functionExists(ident))
      assert(!catalog.isPersistentFunction(ident))
      assert(!catalog.listFunctions("default", "proc").exists(_._1.funcName == "proc"))
      assert(catalog.listProcedures("default", "pr*").map(_.ident.funcName) == Seq("proc"))
      intercept[NoSuchPermanentFunctionException] { catalog.getFunctionMetadata(ident) }
      intercept[AnalysisException] { catalog.lookupFunction(ident, Nil) }
      intercept[NoSuchPermanentFunctionException] {
        catalog.dropFunction(ident, ignoreIfNotExists = false)
      }
      val functionConflict = intercept[AnalysisException] {
        catalog.createFunction(newFunc("proc", Some("default")), ignoreIfExists = true)
      }
      assert(functionConflict.getCondition == "ROUTINE_KIND_CONFLICT")
      assert(!functionConflict.getMessage.contains("IF NOT EXISTS"))
      catalog.createProcedure(procedure, ignoreIfExists = true)
      val duplicate = intercept[FunctionAlreadyExistsException] {
        catalog.createProcedure(procedure, ignoreIfExists = false)
      }
      assert(duplicate.getCondition == "ROUTINE_ALREADY_EXISTS")
      assert(duplicate.getMessage.contains("IF NOT EXISTS"))
      catalog.dropProcedure(ident = ident, ignoreIfNotExists = false)
      catalog.createFunction(newFunc("proc", Some("default")), ignoreIfExists = false)
      val procedureConflict = intercept[AnalysisException] {
        catalog.createProcedure(procedure, ignoreIfExists = true)
      }
      assert(procedureConflict.getCondition == "ROUTINE_KIND_CONFLICT")
      val missing = intercept[AnalysisException] { catalog.getProcedure(ident) }
      assert(missing.getCondition == "ROUTINE_NOT_FOUND")
      assert(missing.getMessageParameters.get("routineName") == "`spark_catalog`.`default`.`proc`")
      catalog.dropProcedure(ident, ignoreIfNotExists = true)
      assert(catalog.functionExists(ident))
      catalog.dropFunction(ident, ignoreIfNotExists = false)
      catalog.createProcedure(procedure.copy(codeLiteral = "BEGIN END"), ignoreIfExists = false)
      assert(catalog.getProcedure(ident).codeLiteral == "BEGIN END")
      // withEmptyCatalog calls reset, which must also remove procedures.
    }
  }

  test("persisted procedures ignore keys that this version does not know") {
    val procedure = StoredProcedureDefinition(FunctionIdentifier("proc", Some("default")),
      Some(StructType(Seq(StructField("p", IntegerType)))), "BEGIN END", None, None, Map.empty,
      None, 1L)
    val raw = procedure.toCatalogFunction
    val blob = raw.resources.map(_.uri.drop(UserDefinedFunction.INDEX_LENGTH)).mkString
    val props = UserDefinedFunction.mapper.readValue(blob, classOf[Map[String, String]])
    val withOptionalKey = raw.copy(resources = UserDefinedFunction.propertiesToFunctionResources(
      props + ("optionalKey" -> "value"), raw.identifier))
    assert(StoredProcedure.fromCatalogFunction(withOptionalKey) == procedure)
  }

  test("a procedure record is a procedure whatever the stored procedures setting says") {
    Seq("true", "false").foreach { enabled =>
      withSQLConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> enabled) {
        withEmptyCatalog { catalog =>
          val ident = FunctionIdentifier("shared_proc", Some("default"))
          val procedure = StoredProcedureDefinition(ident, None, "BEGIN SELECT 1; END", None, None,
            Map.empty, None, 1L)
          // The record is created as a session with stored procedures on would, which is a
          // session that shares the metastore with this one.
          catalog.externalCatalog.createFunction("default", procedure.toCatalogFunction)
          assert(catalog.procedureExists(ident))
          assert(catalog.getProcedure(ident).codeLiteral == "BEGIN SELECT 1; END")
          // Function commands neither see nor change it.
          assert(!catalog.functionExists(ident))
          assert(!catalog.isPersistentFunction(ident))
          assert(!catalog.listFunctions("default", "*").exists(_._1.funcName == "shared_proc"))
          intercept[NoSuchPermanentFunctionException] { catalog.getFunctionMetadata(ident) }
          intercept[NoSuchPermanentFunctionException] {
            catalog.dropFunction(ident, ignoreIfNotExists = false)
          }
          Seq(
            () => catalog.alterFunction(newFunc("shared_proc", Some("default"))),
            () => catalog.createFunction(newFunc("shared_proc", Some("default")),
              ignoreIfExists = true)).foreach { statement =>
            checkError(
              exception = intercept[AnalysisException] { statement() },
              condition = "ROUTINE_KIND_CONFLICT",
              parameters = Map(
                "routineName" -> "`spark_catalog`.`default`.`shared_proc`",
                "newRoutineType" -> "function",
                "existingRoutineType" -> "procedure"))
          }
          assert(catalog.getProcedure(ident).codeLiteral == "BEGIN SELECT 1; END")
          // The class name is reserved for procedures in every session.
          val reserved = CatalogFunction(
            FunctionIdentifier("reserved_fn", Some("default")), StoredProcedure.CLASS_NAME, Nil)
          Seq(
            () => catalog.createFunction(reserved, ignoreIfExists = false),
            () => catalog.alterFunction(reserved)).foreach { statement =>
            checkError(
              exception = intercept[AnalysisException] { statement() },
              condition = "RESERVED_ROUTINE_CLASS",
              parameters = Map("className" -> StoredProcedure.CLASS_NAME))
          }
        }
      }
    }
  }

  // Characters of two and three UTF-8 bytes, and one outside the BMP (a surrogate pair).
  private def twoBytes: String = new String(Character.toChars(0xe9))
  private def threeBytes: String = new String(Character.toChars(0x4e2d))
  private def surrogatePair: String = new String(Character.toChars(0x1f600))

  test("a procedure definition is stored as ASCII parts") {
    withEmptyCatalog { catalog =>
      val ident = FunctionIdentifier("unicode_proc", Some("default"))
      // A part holds 3,997 characters after the index. Escaped, the characters below take 6, 6
      // and 12 of them, so the offsets put a part boundary inside the escape of each kind of
      // character, including the second half of a surrogate pair.
      (0 until 12).foreach { padding =>
        val chars = (twoBytes + threeBytes + surrogatePair) * 1500
        val body = "BEGIN SELECT '" + "x" * padding + chars + "'; END"
        val procedure = StoredProcedureDefinition(ident, None, body,
          Some(s"$twoBytes $surrogatePair"), None, Map("k" -> threeBytes), None, 1L)
        val raw = procedure.toCatalogFunction
        assert(raw.resources.size > 1)
        raw.resources.foreach { r =>
          assert(r.uri.length <= 4000 && r.uri.forall(_ < 128))
        }
        assert(StoredProcedure.fromCatalogFunction(raw) == procedure)
        catalog.createProcedure(procedure, ignoreIfExists = false)
        val loaded = catalog.getProcedure(ident)
        assert(loaded == procedure.copy(ident = loaded.ident))
        catalog.dropProcedure(ident, ignoreIfNotExists = false)
      }
    }
  }

  test("the index of a stored part is ASCII whatever the default locale is") {
    val procedure = StoredProcedureDefinition(FunctionIdentifier("locale_proc", Some("default")),
      None, "BEGIN " + "SELECT 1; " * 1000 + "END", None, None, Map.empty, None, 1L)
    val saved = java.util.Locale.getDefault
    try {
      // This locale formats digits as Arabic-Indic digits.
      java.util.Locale.setDefault(new java.util.Locale.Builder().setLanguage("ar")
        .setRegion("SA").setUnicodeLocaleKeyword("nu", "arab").build())
      assert("%d".format(7).exists(_ > 127))
      val raw = procedure.toCatalogFunction
      assert(raw.resources.size > 1)
      raw.resources.foreach { r =>
        assert(r.uri.length <= 4000 && r.uri.forall(_ < 128))
      }
      assert(StoredProcedure.fromCatalogFunction(raw) == procedure)
    } finally {
      java.util.Locale.setDefault(saved)
    }
  }

  test("a procedure record that was stored with non-ASCII characters is still read") {
    val procedure = StoredProcedureDefinition(FunctionIdentifier("legacy_proc", Some("default")),
      None, s"BEGIN SELECT '$twoBytes$surrogatePair'; END", None, None, Map.empty, None, 1L)
    val raw = procedure.toCatalogFunction
    val blob = raw.resources.map(_.uri.drop(UserDefinedFunction.INDEX_LENGTH)).mkString
    val props = UserDefinedFunction.mapper.readValue(blob, classOf[Map[String, String]])
    // The form that earlier writers produced: the characters are not escaped.
    val unescaped = raw.copy(resources =
      UserDefinedFunction.propertiesToFunctionResources(props, raw.identifier))
    assert(unescaped.resources.exists(_.uri.exists(_ >= 128)))
    assert(StoredProcedure.fromCatalogFunction(unescaped) == procedure)
  }

  test("replacing a procedure puts back the record that it dropped") {
    class RacingCatalog extends InMemoryCatalog {
      var failNextCreate = false
      var beforeSecondRead: () => Unit = () => ()
      private var reads = 0
      override def getFunction(db: String, funcName: String): CatalogFunction = {
        reads += 1
        // The first read is the one of getProcedure; the second one is the one that is dropped.
        if (reads == 2) beforeSecondRead()
        super.getFunction(db, funcName)
      }
      override def createFunction(db: String, func: CatalogFunction): Unit = {
        if (failNextCreate && func.resources.exists(_.uri.contains("SELECT 3"))) {
          failNextCreate = false
          throw new IllegalStateException("injected failure")
        }
        super.createFunction(db, func)
      }
    }
    val external = new RacingCatalog
    external.createDatabase(newDb("default"), ignoreIfExists = true)
    val catalog = new SessionCatalog(external)
    val ident = FunctionIdentifier("raced", Some("default"))
    def procedure(body: String): StoredProcedureDefinition = StoredProcedureDefinition(
      ident, None, body, None, None, Map.empty)
    catalog.createProcedure(procedure("BEGIN SELECT 1; END"), ignoreIfExists = false)
    // Another session replaces the procedure after this replace read it and before it drops it.
    external.beforeSecondRead = () => {
      external.dropFunction("default", "raced")
      external.createFunction("default",
        procedure("BEGIN SELECT 2; END").copyWithNewName(ident).toCatalogFunction)
    }
    external.failNextCreate = true
    intercept[IllegalStateException] {
      catalog.replaceProcedure(procedure("BEGIN SELECT 3; END"))
    }
    // The record that was dropped is put back, not the one that this replace read first.
    assert(catalog.getProcedure(ident).codeLiteral == "BEGIN SELECT 2; END")
  }

  test("replacing a procedure with createIfMissing decides from one read of the name") {
    class CountingCatalog extends InMemoryCatalog {
      var reads = 0
      override def getFunction(db: String, funcName: String): CatalogFunction = {
        reads += 1
        super.getFunction(db, funcName)
      }
    }
    val external = new CountingCatalog
    external.createDatabase(newDb("default"), ignoreIfExists = true)
    val catalog = new SessionCatalog(external)
    val ident = FunctionIdentifier("created_by_replace", Some("default"))
    def procedure(body: String): StoredProcedureDefinition = StoredProcedureDefinition(
      ident, None, body, None, None, Map.empty)
    // A name that holds no routine gets the procedure from the one read that checked it.
    catalog.replaceProcedure(procedure("BEGIN SELECT 1; END"), createIfMissing = true)
    assert(external.reads == 1)
    assert(catalog.getProcedure(ident).codeLiteral == "BEGIN SELECT 1; END")
    // A procedure is replaced.
    catalog.replaceProcedure(procedure("BEGIN SELECT 2; END"), createIfMissing = true)
    assert(catalog.getProcedure(ident).codeLiteral == "BEGIN SELECT 2; END")
    // A function that holds the name is a conflict.
    external.createFunction("default",
      CatalogFunction(FunctionIdentifier("held_by_function", Some("default")), "example.Fn", Nil))
    checkError(
      exception = intercept[AnalysisException] {
        catalog.replaceProcedure(
          procedure("BEGIN SELECT 3; END").copyWithNewName(
            FunctionIdentifier("held_by_function", Some("default"))),
          createIfMissing = true)
      },
      condition = "ROUTINE_KIND_CONFLICT",
      parameters = Map(
        "routineName" -> "`spark_catalog`.`default`.`held_by_function`",
        "newRoutineType" -> "procedure",
        "existingRoutineType" -> "function"))
    // Without createIfMissing, a missing procedure and a function are not found.
    Seq("missing_proc", "held_by_function").foreach { name =>
      checkError(
        exception = intercept[AnalysisException] {
          catalog.replaceProcedure(procedure("BEGIN SELECT 4; END").copyWithNewName(
            FunctionIdentifier(name, Some("default"))))
        },
        condition = "ROUTINE_NOT_FOUND",
        parameters = Map("routineName" -> s"`spark_catalog`.`default`.`$name`"))
    }
  }

  test("listProcedures returns the procedures that getProcedure returns") {
    withEmptyCatalog { catalog =>
      val ident = FunctionIdentifier("listed", Some("default"))
      catalog.createProcedure(
        StoredProcedureDefinition(ident, None, "BEGIN SELECT 1; END", None, None, Map.empty),
        ignoreIfExists = false)
      assert(catalog.listProcedures("default") == Seq(catalog.getProcedure(ident)))
    }
  }

  test("alterFunction evicts cached functions that the metastore no longer has") {
    withEmptyCatalog { catalog =>
      val ident = FunctionIdentifier("gone", Some("default"))
      val function = newFunc("gone", Some("default"))
      // A cached scalar function whose record another session dropped.
      catalog.createFunction(function, ignoreIfExists = false)
      catalog.registerFunction(function, overrideIfExists = false, Some(_ => Literal(1)))
      catalog.externalCatalog.dropFunction("default", "gone")
      intercept[NoSuchPermanentFunctionException](catalog.alterFunction(function))
      // The cached entry is gone, so a retry does not take the same path again.
      assert(!catalog.isRegisteredFunction(ident))
      catalog.createFunction(function, ignoreIfExists = false)

      // The same for a cached SQL table function.
      catalog.externalCatalog.dropFunction("default", "gone")
      val tableFunction = SQLFunction(ident, None,
        scala.util.Right(new StructType().add("x", IntegerType)),
        None, Some("SELECT 1"), None, None, Some(true), Some(true), isTableFunc = true, Map.empty)
      catalog.registerSQLTableFunction(tableFunction, overrideIfExists = false)
      assert(catalog.isRegisteredFunction(ident))
      intercept[NoSuchPermanentFunctionException](catalog.alterFunction(function))
      assert(!catalog.isRegisteredFunction(ident))
    }
  }

  test("alterFunction does not overwrite a procedure of the same name") {
    withEmptyCatalog { catalog =>
      val ident = FunctionIdentifier("kept_proc", Some("default"))
      val procedure = StoredProcedureDefinition(ident, None, "BEGIN SELECT 1; END", None, None,
        Map.empty, None, 1L)
      // The procedure record is created directly in the external catalog, as another session
      // would.
      catalog.externalCatalog.createFunction("default", procedure.toCatalogFunction)
      checkError(
        exception = intercept[AnalysisException] {
          catalog.alterFunction(newFunc("kept_proc", Some("default")))
        },
        condition = "ROUTINE_KIND_CONFLICT",
        parameters = Map(
          "routineName" -> "`spark_catalog`.`default`.`kept_proc`",
          "newRoutineType" -> "function",
          "existingRoutineType" -> "procedure"))
      assert(catalog.getProcedure(ident).codeLiteral == "BEGIN SELECT 1; END")
    }
  }

  test("replacing a procedure creates it under the name that was dropped") {
    class SwitchingCatalog extends InMemoryCatalog {
      var afterDrop: () => Unit = () => ()
      override def dropFunction(db: String, funcName: String): Unit = {
        super.dropFunction(db, funcName)
        afterDrop()
      }
    }
    val external = new SwitchingCatalog
    external.createDatabase(newDb("default"), ignoreIfExists = true)
    external.createDatabase(newDb("db2"), ignoreIfExists = true)
    val catalog = new SessionCatalog(external)
    val unqualified = FunctionIdentifier("pinned")
    catalog.createProcedure(
      StoredProcedureDefinition(unqualified, None, "BEGIN SELECT 1; END", None, None, Map.empty),
      ignoreIfExists = false)
    // Another thread of the session switches the current database after the drop.
    external.afterDrop = () => catalog.setCurrentDatabase("db2")
    catalog.replaceProcedure(
      StoredProcedureDefinition(unqualified, None, "BEGIN SELECT 2; END", None, None, Map.empty))
    assert(external.functionExists("default", "pinned"))
    assert(!external.functionExists("db2", "pinned"))
    assert(catalog.getProcedure(FunctionIdentifier("pinned", Some("default"))).codeLiteral ==
      "BEGIN SELECT 2; END")
  }

  test("listProcedures skips a procedure that vanishes after it was listed") {
    class VanishingCatalog extends InMemoryCatalog {
      var dropOnRead: Option[String] = None
      override def getFunction(db: String, funcName: String): CatalogFunction = {
        if (dropOnRead.contains(funcName)) {
          dropOnRead = None
          super.dropFunction(db, funcName)
        }
        super.getFunction(db, funcName)
      }
    }
    val external = new VanishingCatalog
    external.createDatabase(newDb("default"), ignoreIfExists = true)
    val catalog = new SessionCatalog(external)
    Seq("p1", "p2").foreach { name =>
      catalog.createProcedure(
        StoredProcedureDefinition(
          FunctionIdentifier(name, Some("default")), None, "BEGIN SELECT 1; END", None, None,
          Map.empty),
        ignoreIfExists = false)
    }
    external.dropOnRead = Some("p1")
    assert(catalog.listProcedures("default").map(_.ident.funcName) == Seq("p2"))
  }

  test("a listing that keeps no stored functions does not read them") {
    class CountingCatalog extends InMemoryCatalog {
      var listCalls = 0
      override def listFunctionsWithClass(db: String, pattern: String): Seq[(String, String)] = {
        listCalls += 1
        super.listFunctionsWithClass(db, pattern)
      }
    }
    val external = new CountingCatalog
    external.createDatabase(newDb("default"), ignoreIfExists = true)
    val catalog = new SessionCatalog(external)
    catalog.createFunction(newFunc("stored_fn", Some("default")), ignoreIfExists = false)
    assert(catalog.listFunctions("default", "*", includePersistent = true)
      .exists(_._1.funcName == "stored_fn"))
    assert(external.listCalls == 1)
    assert(!catalog.listFunctions("default", "*", includePersistent = false)
      .exists(_._1.funcName == "stored_fn"))
    assert(external.listCalls == 1)
    // The database is still checked.
    intercept[NoSuchDatabaseException](catalog.listFunctions("missing", "*", false))
  }

  test("DROP FUNCTION clears stale cached functions without dropping procedures") {
    withEmptyCatalog { catalog =>
      val ident = FunctionIdentifier("stale", Some("default"))
      val function = newFunc("stale", Some("default"))
      val procedure = StoredProcedureDefinition(ident, None, "BEGIN END", None, None, Map.empty,
        None, 1L)

      catalog.createFunction(function, ignoreIfExists = false)
      catalog.registerFunction(function, overrideIfExists = false, Some(_ => Literal(1)))
      // Bypass the session catalog to model a different session dropping the metastore record.
      catalog.externalCatalog.dropFunction("default", "stale")
      assert(catalog.isRegisteredFunction(ident))
      catalog.dropFunction(ident, ignoreIfNotExists = true)
      assert(!catalog.isRegisteredFunction(ident))

      catalog.createFunction(function, ignoreIfExists = false)
      catalog.registerFunction(function, overrideIfExists = false, Some(_ => Literal(1)))
      catalog.externalCatalog.dropFunction("default", "stale")
      intercept[NoSuchPermanentFunctionException] {
        catalog.dropFunction(ident, ignoreIfNotExists = false)
      }
      assert(!catalog.isRegisteredFunction(ident))

      catalog.createFunction(function, ignoreIfExists = false)
      catalog.registerFunction(function, overrideIfExists = false, Some(_ => Literal(1)))
      catalog.externalCatalog.dropFunction("default", "stale")
      // Created as another session would: the session catalog evicts nothing, so only
      // dropFunction can evict the cached function.
      catalog.externalCatalog.createFunction("default", procedure.toCatalogFunction)
      catalog.dropFunction(ident, ignoreIfNotExists = true)
      assert(!catalog.isRegisteredFunction(ident))
      assert(catalog.procedureExists(ident))
      catalog.dropProcedure(ident, ignoreIfNotExists = false)

      val tableFunction = SQLFunction(ident, None,
        scala.util.Right(new StructType().add("x", IntegerType)),
        None, Some("SELECT 1"), None, None, Some(true), Some(true), isTableFunc = true, Map.empty)
      catalog.createUserDefinedFunction(tableFunction, ignoreIfExists = false)
      catalog.registerSQLTableFunction(tableFunction, overrideIfExists = false)
      catalog.externalCatalog.dropFunction("default", "stale")
      // Created as another session would: the session catalog evicts nothing, so only
      // dropFunction can evict the cached function.
      catalog.externalCatalog.createFunction("default", procedure.toCatalogFunction)
      catalog.dropFunction(ident, ignoreIfNotExists = true)
      assert(!catalog.isRegisteredFunction(ident))
      assert(catalog.procedureExists(ident))
    }
  }

  test("basic create and list functions") {
    withEmptyCatalog { catalog =>
      catalog.createDatabase(newDb("mydb"), ignoreIfExists = false)
      catalog.createFunction(newFunc("myfunc", Some("mydb")), ignoreIfExists = false)
      assert(catalog.externalCatalog.listFunctions("mydb", "*").toSet == Set("myfunc"))
      // Create function without explicitly specifying database
      catalog.setCurrentDatabase("mydb")
      catalog.createFunction(newFunc("myfunc2"), ignoreIfExists = false)
      assert(catalog.externalCatalog.listFunctions("mydb", "*").toSet == Set("myfunc", "myfunc2"))
    }
  }

  test("create function when database does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.createFunction(
          newFunc("func5", Some("does_not_exist")), ignoreIfExists = false)
      }
    }
  }

  test("create function that already exists") {
    withBasicCatalog { catalog =>
      intercept[FunctionAlreadyExistsException] {
        catalog.createFunction(newFunc("func1", Some("db2")), ignoreIfExists = false)
      }
      catalog.createFunction(newFunc("func1", Some("db2")), ignoreIfExists = true)
    }
  }

  test("create temp function") {
    withBasicCatalog { catalog =>
      val tempFunc1 = (e: Seq[Expression]) => e.head
      val tempFunc2 = (e: Seq[Expression]) => e.last
      catalog.registerFunction(
        newFunc("temp1", None), overrideIfExists = false, functionBuilder = Some(tempFunc1))
      catalog.registerFunction(
        newFunc("temp2", None), overrideIfExists = false, functionBuilder = Some(tempFunc2))
      val arguments = Seq(Literal(1), Literal(2), Literal(3))
      assert(catalog.lookupFunction(FunctionIdentifier("temp1"), arguments) === Literal(1))
      assert(catalog.lookupFunction(FunctionIdentifier("temp2"), arguments) === Literal(3))
      // Temporary function does not exist.
      intercept[NoSuchFunctionException] {
        catalog.lookupFunction(FunctionIdentifier("temp3"), arguments)
      }
      val tempFunc3 = (e: Seq[Expression]) => Literal(e.size)
      // Temporary function already exists
      val e = intercept[AnalysisException] {
        catalog.registerFunction(
          newFunc("temp1", None), overrideIfExists = false, functionBuilder = Some(tempFunc3))
      }
      checkError(e,
        condition = "ROUTINE_ALREADY_EXISTS",
        parameters = Map("routineName" -> "`temp1`",
          "newRoutineType" -> "routine",
          "existingRoutineType" -> "routine"))
      // Temporary function is overridden
      catalog.registerFunction(
        newFunc("temp1", None), overrideIfExists = true, functionBuilder = Some(tempFunc3))
      assert(
        catalog.lookupFunction(
          FunctionIdentifier("temp1"), arguments) === Literal(arguments.length))

      checkError(
        exception = intercept[AnalysisException] {
          catalog.registerFunction(
            CatalogFunction(FunctionIdentifier("temp2", None),
              "function_class_cannot_load", Seq.empty[FunctionResource]),
            overrideIfExists = false,
            None)
        },
        condition = "CANNOT_LOAD_FUNCTION_CLASS",
        parameters = Map(
          "className" -> "function_class_cannot_load",
          "functionName" -> "`temp2`"
        )
      )
    }
  }

  test("isTemporaryFunction") {
    withBasicCatalog { catalog =>
      // Returns false when the function does not exist
      assert(!catalog.isTemporaryFunction(FunctionIdentifier("temp1")))

      val tempFunc1 = (e: Seq[Expression]) => e.head
      catalog.registerFunction(
        newFunc("temp1", None), overrideIfExists = false, functionBuilder = Some(tempFunc1))

      // Returns true when the function is temporary
      assert(catalog.isTemporaryFunction(FunctionIdentifier("temp1")))

      // Returns false when the function is permanent
      assert(catalog.externalCatalog.listFunctions("db2", "*").toSet == Set("func1"))
      assert(!catalog.isTemporaryFunction(FunctionIdentifier("func1", Some("db2"))))
      assert(!catalog.isTemporaryFunction(FunctionIdentifier("db2.func1")))
      catalog.setCurrentDatabase("db2")
      assert(!catalog.isTemporaryFunction(FunctionIdentifier("func1")))

      // Returns false when the function is built-in or hive
      assert(FunctionRegistry.builtin.functionExists(
        FunctionRegistry.builtinFunctionIdentifier("sum")))
      assert(!catalog.isTemporaryFunction(FunctionIdentifier("sum")))
      assert(!catalog.isTemporaryFunction(FunctionIdentifier("histogram_numeric")))
    }
  }

  test("isTemporaryScalarFunctionVisible honors stored-view captured temp functions") {
    withBasicCatalog { catalog =>
      val tempFunc = (e: Seq[Expression]) => e.head
      catalog.registerFunction(
        newFunc("temp_json", None), overrideIfExists = false, functionBuilder = Some(tempFunc))

      // A view descriptor whose frozen catalog/namespace is non-empty (so we are resolving a view)
      // and that captured the given temp function names.
      def viewDesc(captured: Seq[String]): CatalogTable = {
        val tempFnProp = if (captured.isEmpty) {
          Map.empty[String, String]
        } else {
          Map(CatalogTable.VIEW_REFERRED_TEMP_FUNCTION_NAMES ->
            captured.map(n => s""""$n"""").mkString("[", ",", "]"))
        }
        CatalogTable(
          TableIdentifier("v", Some("default")),
          CatalogTableType.VIEW,
          CatalogStorageFormat.empty,
          StructType(Seq(StructField("a", IntegerType))),
          viewText = Some("SELECT 1"),
          properties =
            CatalogTable.catalogAndNamespaceToProps(SESSION_CATALOG_NAME, Seq("default")) ++
              tempFnProp)
      }

      // Outside any view context, a registered temp scalar function is visible.
      assert(catalog.isTemporaryScalarFunctionVisible(FunctionIdentifier("temp_json")))
      assert(!catalog.isTemporaryTableFunctionVisible(FunctionIdentifier("temp_json")))

      // Inside a view that did NOT capture it (e.g. an unrelated temp created after the view), it
      // is hidden, matching handleViewContext used by actual resolution -- so the builtin-ownership
      // probe won't be fooled into skipping builtin-only syntax handling.
      AnalysisContext.withAnalysisContext(viewDesc(captured = Nil)) {
        assert(!catalog.isTemporaryScalarFunctionVisible(FunctionIdentifier("temp_json")))
      }
      // Inside a view that captured it, it stays visible.
      AnalysisContext.withAnalysisContext(viewDesc(captured = Seq("temp_json"))) {
        assert(catalog.isTemporaryScalarFunctionVisible(FunctionIdentifier("temp_json")))
      }
    }
  }

  test("temp table function is visible to the table probe, not the scalar probe") {
    // Scalar and table temp functions are probed separately. The scalar probe mirrors the
    // scalar-only resolveScalarFunctionByIdentifier, so a same-named temp *table* function is not
    // visible to it; its effect (making scalar resolution terminal) is reported by the table probe.
    val extCatalog = newEmptyCatalog()
    extCatalog.createDatabase(newDb("default"), ignoreIfExists = true)
    val scalarRegistry = new SimpleFunctionRegistry()
    val tableRegistry = new SimpleTableFunctionRegistry()
    val catalog = new SessionCatalog(extCatalog, scalarRegistry, tableRegistry)
    try {
      val ident = FunctionIdentifier(
        "count", Some(CatalogManager.SESSION_NAMESPACE), Some(CatalogManager.SYSTEM_CATALOG_NAME))
      val info = new ExpressionInfo(
        "test.Example", CatalogManager.SESSION_NAMESPACE, "count", "usage", "arguments",
        "\n    Examples:\n", "\n    \n  ", "table_funcs", "1.0.0", "", "sql_udf")
      tableRegistry.registerFunction(ident, info, (_: Seq[Expression]) => Range(1, 1, 1, 1))

      assert(catalog.isTemporaryFunction(FunctionIdentifier("count")),
        "a temp table function should count as a temporary function")
      assert(!catalog.isTemporaryScalarFunctionVisible(FunctionIdentifier("count")),
        "a temp table function must not be visible to the scalar ownership probe")
      assert(catalog.isTemporaryTableFunctionVisible(FunctionIdentifier("count")),
        "a temp table function must be visible to the table ownership probe")
    } finally {
      catalog.reset()
    }
  }

  test("isRegisteredFunction") {
    withBasicCatalog { catalog =>
      // Returns false when the function does not register
      assert(!catalog.isRegisteredFunction(FunctionIdentifier("temp1")))

      // Returns true when the function does register
      val tempFunc1 = (e: Seq[Expression]) => e.head
      catalog.registerFunction(newFunc("iff", None), overrideIfExists = false,
        functionBuilder = Some(tempFunc1) )
      assert(catalog.isRegisteredFunction(FunctionIdentifier("iff")))

      // Returns false when using the createFunction
      catalog.createFunction(newFunc("sum", Some("db2")), ignoreIfExists = false)
      assert(!catalog.isRegisteredFunction(FunctionIdentifier("sum")))
      assert(!catalog.isRegisteredFunction(FunctionIdentifier("sum", Some("db2"))))
    }
  }

  test("isPersistentFunction") {
    withBasicCatalog { catalog =>
      // Returns false when the function does not register
      assert(!catalog.isPersistentFunction(FunctionIdentifier("temp2")))

      // Returns false when the function does register
      val tempFunc2 = (e: Seq[Expression]) => e.head
      catalog.registerFunction(newFunc("iff", None), overrideIfExists = false,
        functionBuilder = Some(tempFunc2))
      assert(!catalog.isPersistentFunction(FunctionIdentifier("iff")))

      // Return true when using the createFunction
      catalog.createFunction(newFunc("sum", Some("db2")), ignoreIfExists = false)
      assert(catalog.isPersistentFunction(FunctionIdentifier("sum", Some("db2"))))
      assert(!catalog.isPersistentFunction(FunctionIdentifier("db2.sum")))
    }
  }

  test("drop function") {
    withBasicCatalog { catalog =>
      assert(catalog.externalCatalog.listFunctions("db2", "*").toSet == Set("func1"))
      catalog.dropFunction(
        FunctionIdentifier("func1", Some("db2")), ignoreIfNotExists = false)
      assert(catalog.externalCatalog.listFunctions("db2", "*").isEmpty)
      // Drop function without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      catalog.createFunction(newFunc("func2", Some("db2")), ignoreIfExists = false)
      assert(catalog.externalCatalog.listFunctions("db2", "*").toSet == Set("func2"))
      catalog.dropFunction(FunctionIdentifier("func2"), ignoreIfNotExists = false)
      assert(catalog.externalCatalog.listFunctions("db2", "*").isEmpty)
    }
  }

  test("drop function when database/function does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.dropFunction(
          FunctionIdentifier("something", Some("unknown_db")), ignoreIfNotExists = false)
      }
      intercept[NoSuchPermanentFunctionException] {
        catalog.dropFunction(FunctionIdentifier("does_not_exist"), ignoreIfNotExists = false)
      }
      catalog.dropFunction(FunctionIdentifier("does_not_exist"), ignoreIfNotExists = true)
    }
  }

  test("drop temp function") {
    withBasicCatalog { catalog =>
      val tempFunc = (e: Seq[Expression]) => e.head
      catalog.registerFunction(
        newFunc("func1", None), overrideIfExists = false, functionBuilder = Some(tempFunc))
      val arguments = Seq(Literal(1), Literal(2), Literal(3))
      assert(catalog.lookupFunction(FunctionIdentifier("func1"), arguments) === Literal(1))
      catalog.dropTempFunction("func1", ignoreIfNotExists = false)
      checkError(
        exception = intercept[NoSuchFunctionException] {
          catalog.lookupFunction(FunctionIdentifier("func1"), arguments)
        },
        condition = "ROUTINE_NOT_FOUND",
        parameters = Map("routineName" -> "`default`.`func1`")
      )
      checkError(
        exception = intercept[NoSuchTempFunctionException] {
          catalog.dropTempFunction("func1", ignoreIfNotExists = false)
        },
        condition = "ROUTINE_NOT_FOUND",
        parameters = Map("routineName" -> "`func1`")
      )
      catalog.dropTempFunction("func1", ignoreIfNotExists = true)

      checkError(
        exception = intercept[NoSuchTempFunctionException] {
          catalog.dropTempFunction("func2", ignoreIfNotExists = false)
        },
        condition = "ROUTINE_NOT_FOUND",
        parameters = Map("routineName" -> "`func2`")
      )
    }
  }

  test("get function") {
    withBasicCatalog { catalog =>
      val expected =
        CatalogFunction(FunctionIdentifier("func1", Some("db2"), Some(SESSION_CATALOG_NAME)),
          funcClass, Seq.empty[FunctionResource])
      assert(catalog.getFunctionMetadata(FunctionIdentifier("func1", Some("db2"))) == expected)
      // Get function without explicitly specifying database
      catalog.setCurrentDatabase("db2")
      assert(catalog.getFunctionMetadata(FunctionIdentifier("func1")) == expected)
    }
  }

  test("get function when database/function does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.getFunctionMetadata(FunctionIdentifier("func1", Some("unknown_db")))
      }
      intercept[NoSuchFunctionException] {
        catalog.getFunctionMetadata(FunctionIdentifier("does_not_exist", Some("db2")))
      }
    }
  }

  test("lookup temp function") {
    withBasicCatalog { catalog =>
      val tempFunc1 = (e: Seq[Expression]) => e.head
      catalog.registerFunction(
        newFunc("func1", None), overrideIfExists = false, functionBuilder = Some(tempFunc1))
      assert(catalog.lookupFunction(
        FunctionIdentifier("func1"), Seq(Literal(1), Literal(2), Literal(3))) == Literal(1))
      catalog.dropTempFunction("func1", ignoreIfNotExists = false)
      intercept[NoSuchFunctionException] {
        catalog.lookupFunction(FunctionIdentifier("func1"), Seq(Literal(1), Literal(2), Literal(3)))
      }
    }
  }

  test("list functions") {
    withBasicCatalog { catalog =>
      val funcMeta1 = newFunc("func1", None)
      val funcMeta2 = newFunc("yes_me", None)
      val tempFunc1 = (e: Seq[Expression]) => e.head
      val tempFunc2 = (e: Seq[Expression]) => e.last
      catalog.createFunction(newFunc("func2", Some("db2")), ignoreIfExists = false)
      catalog.createFunction(newFunc("not_me", Some("db2")), ignoreIfExists = false)
      catalog.registerFunction(
        funcMeta1, overrideIfExists = false, functionBuilder = Some(tempFunc1))
      catalog.registerFunction(
        funcMeta2, overrideIfExists = false, functionBuilder = Some(tempFunc2))
      assert(catalog.listFunctions("db1", "*").map(_._1).toSet ==
        Set(FunctionIdentifier("func1"),
          FunctionIdentifier("yes_me")))
      assert(catalog.listFunctions("db2", "*").map(_._1).toSet ==
        Set(FunctionIdentifier("func1"),
          FunctionIdentifier("yes_me"),
          FunctionIdentifier("func1", Some("db2"), Some(SESSION_CATALOG_NAME)),
          FunctionIdentifier("func2", Some("db2"), Some(SESSION_CATALOG_NAME)),
          FunctionIdentifier("not_me", Some("db2"), Some(SESSION_CATALOG_NAME))))
      assert(catalog.listFunctions("db2", "func*").map(_._1).toSet ==
        Set(FunctionIdentifier("func1"),
          FunctionIdentifier("func1", Some("db2"), Some(SESSION_CATALOG_NAME)),
          FunctionIdentifier("func2", Some("db2"), Some(SESSION_CATALOG_NAME))))
    }
  }

  test("list functions when database does not exist") {
    withBasicCatalog { catalog =>
      intercept[NoSuchNamespaceException] {
        catalog.listFunctions("unknown_db", "func*")
      }
    }
  }

  test("SPARK-38974: list functions in database") {
    withEmptyCatalog { catalog =>
      val tmpFunc = newFunc("func1", None)
      val func1 = newFunc("func1", Some("default"))
      val func2 = newFunc("func2", Some("db1"))
      val builder = (e: Seq[Expression]) => e.head
      catalog.createDatabase(newDb("db1"), ignoreIfExists = false)
      catalog.registerFunction(tmpFunc, overrideIfExists = false, functionBuilder = Some(builder))
      catalog.createFunction(func1, ignoreIfExists = false)
      catalog.createFunction(func2, ignoreIfExists = false)
      // Load func2 into the function registry.
      catalog.registerFunction(func2, overrideIfExists = false, functionBuilder = Some(builder))
      // Should not include func2.
      assert(catalog.listFunctions("default", "*").map(_._1).toSet ==
        Set(FunctionIdentifier("func1"),
          FunctionIdentifier("func1", Some("default"), Some(SESSION_CATALOG_NAME)))
      )
    }
  }

  test("copy SessionCatalog state - temp views") {
    withEmptyCatalog { original =>
      val tempTable1 = Range(1, 10, 1, 10)
      createTempView(original, "copytest1", tempTable1, overrideIfExists = false)

      // check if tables copied over
      val clone = new SessionCatalog(original.externalCatalog)
      original.copyStateTo(clone)

      assert(original ne clone)
      assert(getTempViewRawPlan(clone.getTempView("copytest1")) == Some(tempTable1))

      // check if clone and original independent
      clone.dropTable(TableIdentifier("copytest1"), ignoreIfNotExists = false, purge = false)
      assert(getTempViewRawPlan(original.getTempView("copytest1")) == Some(tempTable1))

      val tempTable2 = Range(1, 20, 2, 10)
      createTempView(original, "copytest2", tempTable2, overrideIfExists = false)
      assert(clone.getTempView("copytest2").isEmpty)
    }
  }

  test("copy SessionCatalog state - current db") {
    withEmptyCatalog { original =>
      val db1 = "db1"
      val db2 = "db2"
      val db3 = "db3"

      original.externalCatalog.createDatabase(newDb(db1), ignoreIfExists = true)
      original.externalCatalog.createDatabase(newDb(db2), ignoreIfExists = true)
      original.externalCatalog.createDatabase(newDb(db3), ignoreIfExists = true)

      original.setCurrentDatabase(db1)

      // check if current db copied over
      val clone = new SessionCatalog(original.externalCatalog)
      original.copyStateTo(clone)

      assert(original ne clone)
      assert(clone.getCurrentDatabase == db1)

      // check if clone and original independent
      clone.setCurrentDatabase(db2)
      assert(original.getCurrentDatabase == db1)
      original.setCurrentDatabase(db3)
      assert(clone.getCurrentDatabase == db2)
    }
  }

  test("expire table relation cache if TTL is configured") {
    case class TestCommand() extends LeafCommand

    val conf = new SQLConf()
    conf.setConf(StaticSQLConf.METADATA_CACHE_TTL_SECONDS, 1L)

    withConfAndEmptyCatalog(conf) { catalog =>
      val table = QualifiedTableName(
        CatalogManager.SESSION_CATALOG_NAME, catalog.getCurrentDatabase, "test")

      // First, make sure the test table is not cached.
      assert(catalog.getCachedTable(table) === null)

      catalog.cacheTable(table, TestCommand())
      assert(catalog.getCachedTable(table) !== null)

      // Wait until the cache expiration.
      eventually(timeout(3.seconds)) {
        // And the cache is gone.
        assert(catalog.getCachedTable(table) === null)
      }
    }
  }

  test("SPARK-62940: replaceCachedTable replaces the cached plan only while it is the expected " +
    "plan and the table relation cache has no TTL") {
    val stale = Range(1, 10, 1, 10)
    val derived = Range(2, 10, 1, 10)
    val other = Range(3, 10, 1, 10)

    val noTTL = new SQLConf()
    noTTL.setConf(StaticSQLConf.METADATA_CACHE_TTL_SECONDS, -1L)
    withConfAndEmptyCatalog(noTTL) { catalog =>
      val table = QualifiedTableName(
        CatalogManager.SESSION_CATALOG_NAME, catalog.getCurrentDatabase, "test")
      catalog.cacheTable(table, stale)

      // The entry is the expected plan, so it is replaced.
      catalog.replaceCachedTable(table, stale, derived)
      assert(catalog.getCachedTable(table) eq derived)

      // The entry is another plan, so it is kept.
      catalog.replaceCachedTable(table, stale, other)
      assert(catalog.getCachedTable(table) eq derived)

      // The entry is compared with the expected plan by reference: a plan equal to the entry
      // does not match it.
      val equalToDerived = derived.copy()
      assert(equalToDerived == derived && !(equalToDerived eq derived))
      catalog.replaceCachedTable(table, equalToDerived, other)
      assert(catalog.getCachedTable(table) eq derived)

      // The entry was invalidated, so no entry is inserted.
      catalog.invalidateCachedTable(table)
      catalog.replaceCachedTable(table, derived, other)
      assert(catalog.getCachedTable(table) === null)
    }

    // With a TTL, a write would restart the expiry of the entry, so the entry is kept. The TTL
    // is long enough for the entry not to expire during the test.
    val withTTL = new SQLConf()
    withTTL.setConf(StaticSQLConf.METADATA_CACHE_TTL_SECONDS, 3600L)
    withConfAndEmptyCatalog(withTTL) { catalog =>
      val table = QualifiedTableName(
        CatalogManager.SESSION_CATALOG_NAME, catalog.getCurrentDatabase, "test")
      catalog.cacheTable(table, stale)
      catalog.replaceCachedTable(table, stale, derived)
      assert(catalog.getCachedTable(table) eq stale)
    }
  }

  test("SPARK-34197: refreshTable should not invalidate the relation cache for temporary views") {
    withBasicCatalog { catalog =>
      createTempView(catalog, "tbl1", Range(1, 10, 1, 10), false)
      val qualifiedName1 = QualifiedTableName(SESSION_CATALOG_NAME, "default", "tbl1")
      catalog.cacheTable(qualifiedName1, Range(1, 10, 1, 10))
      catalog.refreshTable(TableIdentifier("tbl1"))
      assert(catalog.getCachedTable(qualifiedName1) != null)

      createGlobalTempView(catalog, "tbl2", Range(2, 10, 1, 10), false)
      val qualifiedName2 =
        QualifiedTableName(SESSION_CATALOG_NAME, catalog.globalTempDatabase, "tbl2")
      catalog.cacheTable(qualifiedName2, Range(2, 10, 1, 10))
      catalog.refreshTable(TableIdentifier("tbl2", Some(catalog.globalTempDatabase)))
      assert(catalog.getCachedTable(qualifiedName2) != null)
    }
  }

  test("CatalogTable partitionSchema provides detailed error for corrupted metadata") {
    // Test case 1: Partition columns don't match schema (wrong names)
    val corruptedTable1 = CatalogTable(
      identifier = TableIdentifier("corrupted_table1", Some("test_db")),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = StructType(Seq(
        StructField("id", IntegerType),
        StructField("name", StringType),
        StructField("year", IntegerType),
        StructField("month", IntegerType)
      )),
      partitionColumnNames = Seq("year", "day")  // "day" doesn't exist in schema
    )

    val exception1 = intercept[AssertionError] {
      corruptedTable1.partitionSchema
    }

    val expectedMessage1 = "assertion failed: Corrupted table metadata detected " +
      "for table `test_db`.`corrupted_table1`. " +
      "The partition column names in the table schema " +
      "do not match the declared partition columns. " +
      "Table schema columns: [id, name, year, month] " +
      "Declared partition columns: [year, day]. " +
      "This indicates corrupted table metadata that needs to be repaired."
    assert(exception1.getMessage === expectedMessage1)

    // Test case 2: Partition columns are not at the end of schema
    val corruptedTable2 = CatalogTable(
      identifier = TableIdentifier("corrupted_table2", Some("test_db")),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = StructType(Seq(
        StructField("year", IntegerType),
        StructField("id", IntegerType),
        StructField("name", StringType),
        StructField("month", IntegerType)
      )),
      partitionColumnNames = Seq("year", "month")
    )

    val exception2 = intercept[AssertionError] {
      corruptedTable2.partitionSchema
    }

    val expectedMessage2 = "assertion failed: Corrupted table metadata detected " +
      "for table `test_db`.`corrupted_table2`. " +
      "The partition column names in the table schema " +
      "do not match the declared partition columns. " +
      "Table schema columns: [year, id, name, month] " +
      "Declared partition columns: [year, month]. " +
      "This indicates corrupted table metadata that needs to be repaired."
    assert(exception2.getMessage === expectedMessage2)

    // Test case 3: Valid table should work without error
    val validTable = CatalogTable(
      identifier = TableIdentifier("valid_table", Some("test_db")),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = StructType(Seq(
        StructField("id", IntegerType),
        StructField("name", StringType),
        StructField("year", IntegerType),
        StructField("month", IntegerType)
      )),
      partitionColumnNames = Seq("year", "month")  // Matches schema
    )

    // This should not throw an exception
    val partitionSchema = validTable.partitionSchema
    assert(partitionSchema.fieldNames.toSeq == Seq("year", "month"))
    assert(partitionSchema.fields.length == 2)
  }

  test("corrupted view metadata: mismatch between viewQueryColumnNames and schema") {
    withSQLConf("spark.sql.viewSchemaBinding.enabled" -> "true") {
      withBasicCatalog { catalog =>
        val db = "test_db"
        catalog.createDatabase(newDb(db), ignoreIfExists = false)

        // First create a base table for the view to reference
        val baseTable = CatalogTable(
          identifier = TableIdentifier("base_table", Some(db)),
          tableType = CatalogTableType.MANAGED,
          storage = CatalogStorageFormat.empty,
          schema = new StructType()
            .add("id", IntegerType)
            .add("name", StringType)
            .add("value", DoubleType)
        )
        catalog.createTable(baseTable, ignoreIfExists = false)

        // Create a view with corrupted metadata where viewQueryColumnNames length
        // doesn't match schema length
        // We need to set the properties to define viewQueryColumnNames
        val properties = Map(
          "view.query.out.numCols" -> "2",
          "view.query.out.col.0" -> "id",
          "view.query.out.col.1" -> "name",
          "view.schema.mode" -> "binding"  // Ensure it's not SchemaEvolution
        )
        val corruptedView = CatalogTable(
          identifier = TableIdentifier("corrupted_view", Some(db)),
          tableType = CatalogTableType.VIEW,
          storage = CatalogStorageFormat.empty,
          schema = new StructType()
            .add("id", IntegerType)
            .add("name", StringType)
            .add("value", DoubleType),
          viewText = Some("SELECT * FROM test_db.base_table"),
          provider = Some("spark"),  // Ensure it's not Hive-created
          properties = properties  // Only 2 query column names but schema has 3 columns
        )

        catalog.createTable(corruptedView, ignoreIfExists = false)

        // Verify the view was created with corrupted metadata
        val retrievedView = catalog.getTableMetadata(TableIdentifier("corrupted_view", Some(db)))
        assert(retrievedView.viewQueryColumnNames.length == 2)
        assert(retrievedView.schema.length == 3)

        // Attempting to look up the view should throw an assertion error with detailed message
        val exception = intercept[AssertionError] {
          catalog.lookupRelation(TableIdentifier("corrupted_view", Some(db)))
        }

        // The expected message pattern allows for optional catalog prefix
        val expectedPattern =
          "assertion failed: Corrupted view metadata detected for view " +
          "(\\`\\w+\\`\\.)?\\`test_db\\`\\.\\`corrupted_view\\`\\. " +
          "The number of view query column names 2 " +
          "does not match the number of columns in the view schema 3\\. " +
          "View query column names: \\[id, name\\], " +
          "View schema columns: \\[id, name, value\\]\\. " +
          "This indicates corrupted view metadata that needs to be repaired\\."
        assert(exception.getMessage.matches(expectedPattern))
      }
    }
  }

  test("UnresolvedCatalogRelation requires database in identifier") {
    withEmptyCatalog { catalog =>
      val db = "test_db"
      catalog.createDatabase(newDb(db), ignoreIfExists = true)

      // Create a table with database
      val validTable = CatalogTable(
        identifier = TableIdentifier("test_table", Some(db)),
        tableType = CatalogTableType.MANAGED,
        storage = CatalogStorageFormat.empty,
        schema = new StructType().add("id", IntegerType)
      )
      catalog.createTable(validTable, ignoreIfExists = false)

      // Try to create UnresolvedCatalogRelation without database - should fail
      val tableMetaWithoutDb = validTable.copy(
        identifier = TableIdentifier("test_table", None)
      )

      val exception = intercept[AssertionError] {
        UnresolvedCatalogRelation(tableMetaWithoutDb)
      }

      val expectedMessage =
        "assertion failed: Table identifier `test_table` is missing database name. " +
        "UnresolvedCatalogRelation requires a fully qualified table identifier with database."
      assert(exception.getMessage === expectedMessage)
    }
  }

  test("HiveTableRelation requires database in identifier") {
    withEmptyCatalog { catalog =>
      val db = "test_db"
      catalog.createDatabase(newDb(db), ignoreIfExists = true)

      // Create a table with database
      val validTable = CatalogTable(
        identifier = TableIdentifier("test_table", Some(db)),
        tableType = CatalogTableType.MANAGED,
        storage = CatalogStorageFormat.empty,
        schema = new StructType()
          .add("id", IntegerType)
          .add("name", StringType)
      )

      // Try to create HiveTableRelation without database - should fail
      val tableMetaWithoutDb = validTable.copy(
        identifier = TableIdentifier("test_table", None)
      )

      val exception = intercept[AssertionError] {
        HiveTableRelation(
          tableMetaWithoutDb,
          Seq(AttributeReference("id", IntegerType)()),
          Seq.empty
        )
      }

      val expectedMessage =
        "assertion failed: Table identifier `test_table` is missing database name. " +
        "HiveTableRelation requires a fully qualified table identifier with database."
      assert(exception.getMessage === expectedMessage)
    }
  }

  test("SQLFunction requires either exprText or queryText") {
    // Test case 1: Neither exprText nor queryText provided
    val exception1 = intercept[AssertionError] {
      SQLFunction(
        name = FunctionIdentifier("test_func"),
        inputParam = None,
        returnType = scala.util.Left(IntegerType),
        exprText = None,
        queryText = None,
        comment = None,
        collation = None,
        deterministic = Some(true),
        containsSQL = Some(false),
        isTableFunc = false,
        properties = Map.empty
      )
    }

    val expectedMessage = "assertion failed: SQL function 'test_func' is missing function body. " +
      "Either exprText or queryText must be defined. " +
      "Found: exprText=None, queryText=None."
    assert(exception1.getMessage === expectedMessage)
  }

  test("SQLFunction return type must match function type") {
    // Test case: isTableFunc=true but returnType is Left (scalar type)
    val exception = intercept[AssertionError] {
      SQLFunction(
        name = FunctionIdentifier("test_func"),
        inputParam = None,
        returnType = scala.util.Left(IntegerType),  // Scalar return type
        exprText = Some("SELECT 1"),
        queryText = None,
        comment = None,
        collation = None,
        deterministic = Some(true),
        containsSQL = Some(true),
        isTableFunc = true,  // But marked as table function
        properties = Map.empty
      )
    }

    val expectedMessage =
      "assertion failed: SQL function 'test_func' has mismatched function type " +
      "and return type. " +
      "isTableFunc=true, returnType.isRight=false, returnType.isLeft=true. " +
      "Table functions require Right[StructType] and scalar functions require Left[DataType]."
    assert(exception.getMessage === expectedMessage)
  }

  test("InMemoryCatalog.createTable requires database in identifier") {
    val catalog = new InMemoryCatalog()
    val db = "test_db"
    val dbDefinition = CatalogDatabase(
      name = db,
      description = "test database",
      locationUri = Utils.createTempDir().toURI,
      properties = Map.empty
    )
    catalog.createDatabase(dbDefinition, ignoreIfExists = false)

    // Try to create table without database - should fail
    val tableWithoutDb = CatalogTable(
      identifier = TableIdentifier("test_table", None),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = new StructType().add("id", IntegerType)
    )

    val exception = intercept[AssertionError] {
      catalog.createTable(tableWithoutDb, ignoreIfExists = false)
    }

    val expectedMessage =
      "assertion failed: Table identifier `test_table` is missing database name. " +
      "Cannot create table without a database specified."
    assert(exception.getMessage === expectedMessage)
  }

  test("InMemoryCatalog.alterTable requires database in identifier") {
    val catalog = new InMemoryCatalog()
    val db = "test_db"
    val dbDefinition = CatalogDatabase(
      name = db,
      description = "test database",
      locationUri = Utils.createTempDir().toURI,
      properties = Map.empty
    )
    catalog.createDatabase(dbDefinition, ignoreIfExists = false)

    // First create a valid table
    val validTable = CatalogTable(
      identifier = TableIdentifier("test_table", Some(db)),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = new StructType().add("id", IntegerType)
    )
    catalog.createTable(validTable, ignoreIfExists = false)

    // Try to alter table with identifier without database - should fail
    val tableWithoutDb = validTable.copy(
      identifier = TableIdentifier("test_table", None)
    )

    val exception = intercept[AssertionError] {
      catalog.alterTable(tableWithoutDb)
    }

    val expectedMessage =
      "assertion failed: Table identifier `test_table` is missing database name. " +
      "Cannot alter table without a database specified."
    assert(exception.getMessage === expectedMessage)
  }
}
