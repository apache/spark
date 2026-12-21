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
package org.apache.spark.sql.execution.datasources.v2.jdbc

import java.sql.{Connection, DriverManager}
import java.util.{Locale, Properties}

import scala.jdk.CollectionConverters._

import org.apache.logging.log4j.Level

import org.apache.spark.{SparkConf, SparkIllegalArgumentException, SparkRuntimeException,
  SparkThrowable}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.analysis.{NoSuchNamespaceException, NoSuchTableException, TableAlreadyExistsException}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.{Identifier, TableChange, TableSummary}
import org.apache.spark.sql.connector.write.LogicalWriteInfoImpl
import org.apache.spark.sql.errors.DataTypeErrors.{toSQLConf, toSQLStmt}
import org.apache.spark.sql.execution.columnar.{InMemoryRelation, InMemoryTableScanExec}
import org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.util.Utils

@DataSourceV2Test
class JDBCTableCatalogSuite extends SharedSparkSession {

  val tempDir = Utils.createTempDir()
  val url = s"jdbc:h2:${tempDir.getCanonicalPath};user=testUser;password=testPass"
  private val tableCatalog: JDBCTableCatalog = {
    val catalog = new JDBCTableCatalog()
    val catalogOptions = Map(
      "url" -> url,
      "driver" -> "org.h2.Driver"
    )

    catalog.initialize("jdbc_table_catalog", new CaseInsensitiveStringMap(catalogOptions.asJava))
    catalog
  }

  object JdbcClientTypes {
    val CHAR = "CHARACTER"
    val CLOB = "CHARACTER LARGE OBJECT"
    val DOUBLE = "DOUBLE PRECISION"
    val INTEGER = "INTEGER"
    val STRING = "CHARACTER VARYING"
  }

  def defaultMetadata(
      dataType: DataType,
      jdbcClientType: String): Metadata = new MetadataBuilder()
    .putLong("scale", 0)
    .putBoolean("isTimestampNTZ", false)
    .putBoolean("preferTimestampNanos", false)
    .putBoolean("isSigned", dataType.isInstanceOf[NumericType])
    .putString("jdbcClientType", jdbcClientType)
    .build()

  override def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.h2", classOf[JDBCTableCatalog].getName)
    .set("spark.sql.catalog.h2.url", url)
    .set("spark.sql.catalog.h2.driver", "org.h2.Driver")

  private def withConnection[T](f: Connection => T): T = {
    val conn = DriverManager.getConnection(url, new Properties())
    try {
      f(conn)
    } finally {
      conn.close()
    }
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    Utils.classForName("org.h2.Driver")
    withConnection { conn =>
      conn.prepareStatement("""CREATE SCHEMA "test"""").executeUpdate()
      conn.prepareStatement(
        """CREATE TABLE "test"."people" (name TEXT(32) NOT NULL, id INTEGER NOT NULL)""")
        .executeUpdate()
    }
  }

  override def afterAll(): Unit = {
    Utils.deleteRecursively(tempDir)
    super.afterAll()
  }

  test("show tables") {
    checkAnswer(sql("SHOW TABLES IN h2.test"), Seq(Row("test", "people", false)))
    // Check not existing namespace
    checkAnswer(sql("SHOW TABLES IN h2.bad_test"), Seq())
  }

  test("SPARK-60420: JDBC builders preserve timestamp defaults and honor conversion overrides") {
    val wallClockKey = JDBCOptions.JDBC_TIMESTAMP_NTZ_WALL_CLOCK
    val zonelessKey = JDBCOptions.JDBC_ZONELESS_TIMESTAMP_AS_NTZ
    val legacyKey = SQLConf.LEGACY_ORACLE_TIMESTAMP_NTZ_MAPPING_ENABLED.key
    val schema = new StructType().add("t", TimestampNTZType)

    def timestampOptions(
        wallClock: Option[Boolean],
        zoneless: Option[Boolean],
        upperCase: Boolean): Map[String, String] = {
      (wallClock.toSeq.map(wallClockKey -> _.toString) ++
        zoneless.toSeq.map(zonelessKey -> _.toString)).map { case (key, value) =>
        (if (upperCase) key.toUpperCase(Locale.ROOT) else key) -> value
      }.toMap
    }

    for {
      legacy <- Seq(false, true)
      catalogWallClock <- Seq(None, Some(false), Some(true))
      catalogZoneless <- Seq(None, Some(false), Some(true))
      catalogUpperCase <- Seq(false, true)
    } {
      val table = withSQLConf(legacyKey -> legacy.toString) {
        val parameters = Map(
          "url" -> "jdbc:oracle:thin:@//host:1521/db",
          "dbtable" -> "t",
          "driver" -> "org.h2.Driver") ++
          timestampOptions(catalogWallClock, catalogZoneless, catalogUpperCase)
        JDBCTable(Identifier.of(Array.empty, "t"), schema, new JDBCOptions(parameters))
      }
      withSQLConf(legacyKey -> (!legacy).toString) {
        for {
          queryWallClock <- Seq(None, Some(false), Some(true))
          queryZoneless <- Seq(None, Some(false), Some(true))
          queryUpperCase <- Seq(false, true)
        } {
          val parameters = timestampOptions(queryWallClock, queryZoneless, queryUpperCase)
          val queryOptions = new CaseInsensitiveStringMap(parameters.asJava)
          val readOptions = table.newScanBuilder(queryOptions).jdbcOptions
          val writeInfo = LogicalWriteInfoImpl("query-id", schema, queryOptions)
          val writeOptions = table.newWriteBuilder(writeInfo).asInstanceOf[JDBCWriteBuilder].options
          val clue = s"legacy=$legacy catalogWallClock=$catalogWallClock " +
            s"catalogZoneless=$catalogZoneless catalogUpperCase=$catalogUpperCase " +
            s"queryWallClock=$queryWallClock queryZoneless=$queryZoneless " +
            s"queryUpperCase=$queryUpperCase"
          withClue(clue) {
            Seq(readOptions, writeOptions).foreach { options =>
              assert(options.timestampNTZAsWallClock ===
                queryWallClock.orElse(catalogWallClock).getOrElse(!legacy))
              assert(options.zonelessTimestampAsNTZ === catalogZoneless.getOrElse(!legacy))
            }
          }
        }
      }
    }
  }

  test("SPARK-60420: JDBC builders preserve case-sensitive driver properties") {
    val schema = new StructType().add("id", IntegerType)
    val properties = Map("customKey" -> "catalog-value", "untouchedKey" -> "keep-value")
    val parameters = Map("url" -> url, "dbtable" -> "t") ++ properties
    val table = JDBCTable(Identifier.of(Array.empty, "t"), schema, new JDBCOptions(parameters))
    Seq("customKey", "CUSTOMKEY").foreach { key =>
      val overrides = Map(key -> "query-value")
      val queryOptions = new CaseInsensitiveStringMap(overrides.asJava)
      val readOptions = table.newScanBuilder(queryOptions).jdbcOptions
      val writeInfo = LogicalWriteInfoImpl("query-id", schema, queryOptions)
      val writeOptions = table.newWriteBuilder(writeInfo).asInstanceOf[JDBCWriteBuilder].options
      Seq(readOptions, writeOptions).foreach { options =>
        assert(options.asConnectionProperties.asScala.toMap === properties ++ overrides)
      }
    }
  }

  test("drop a table and test whether the table exists") {
    withConnection { conn =>
      conn.prepareStatement("""CREATE TABLE "test"."to_drop" (id INTEGER)""").executeUpdate()
    }
    checkAnswer(sql("SHOW TABLES IN h2.test"),
      Seq(Row("test", "to_drop", false), Row("test", "people", false)))
    sql("DROP TABLE h2.test.to_drop")
    checkAnswer(sql("SHOW TABLES IN h2.test"), Seq(Row("test", "people", false)))
    Seq(
      "h2.test.not_existing_table" -> "`h2`.`test`.`not_existing_table`",
      "h2.bad_test.not_existing_table" -> "`h2`.`bad_test`.`not_existing_table`"
    ).foreach { case (table, expected) =>
      val e = intercept[AnalysisException] {
        sql(s"DROP TABLE $table")
      }
      checkErrorTableNotFound(e, expected)
    }
  }

  test("drop table with dependent view fails with classified exception") {
    // Test that classifyException in dropTable properly wraps SQLException
    // when dropping a table fails due to dependent objects
    try {
      withConnection { conn =>
        // Create a table
        conn.prepareStatement(
          """CREATE TABLE "test"."base_table" (id INTEGER, name VARCHAR(50))""").executeUpdate()
        // Create a view that depends on it
        conn.prepareStatement(
            """CREATE VIEW "test"."dependent_view" AS SELECT * FROM "test"."base_table"""")
          .executeUpdate()
      }

      // Try to drop the base table while view exists - H2 should prevent this
      // Verify the exception is properly classified with FAILED_JDBC.DROP_TABLE
      checkErrorMatchPVals(
        exception = intercept[SparkRuntimeException] {
          sql("DROP TABLE h2.test.base_table")
        },
        condition = "FAILED_JDBC.DROP_TABLE",
        parameters = Map(
          "url" -> "jdbc:.*",
          "tableName" -> "`test`.`base_table`"))
    } finally {
      withConnection { conn =>
        conn.prepareStatement("""DROP VIEW IF EXISTS "test"."dependent_view"""").executeUpdate()
        conn.prepareStatement("""DROP TABLE IF EXISTS "test"."base_table"""").executeUpdate()
      }
    }
  }

  test("rename a table") {
    withTable("h2.test.dst_table") {
      withConnection { conn =>
        conn.prepareStatement("""CREATE TABLE "test"."src_table" (id INTEGER)""").executeUpdate()
      }
      checkAnswer(
        sql("SHOW TABLES IN h2.test"),
        Seq(Row("test", "src_table", false), Row("test", "people", false)))
      sql("ALTER TABLE h2.test.src_table RENAME TO test.dst_table")
      checkAnswer(
        sql("SHOW TABLES IN h2.test"),
        Seq(Row("test", "dst_table", false), Row("test", "people", false)))
    }
    // Rename not existing table or namespace
    val exp1 = intercept[AnalysisException] {
      sql("ALTER TABLE h2.test.not_existing_table RENAME TO test.dst_table")
    }
    checkErrorTableNotFound(exp1, "`h2`.`test`.`not_existing_table`",
      ExpectedContext("h2.test.not_existing_table", 12, 11 + "h2.test.not_existing_table".length))
    val exp2 = intercept[AnalysisException] {
      sql("ALTER TABLE h2.bad_test.not_existing_table RENAME TO test.dst_table")
    }
    checkErrorTableNotFound(exp2, "`h2`.`bad_test`.`not_existing_table`",
      ExpectedContext("h2.bad_test.not_existing_table", 12,
        11 + "h2.bad_test.not_existing_table".length))
    // Rename to an existing table
    withTable("h2.test.dst_table") {
      withConnection { conn =>
        conn.prepareStatement("""CREATE TABLE "test"."dst_table" (id INTEGER)""").executeUpdate()
      }
      withTable("h2.test.src_table") {
        withConnection { conn =>
          conn.prepareStatement("""CREATE TABLE "test"."src_table" (id INTEGER)""").executeUpdate()
        }
        val exp = intercept[TableAlreadyExistsException] {
          sql("ALTER TABLE h2.test.src_table RENAME TO test.dst_table")
        }
        checkErrorTableAlreadyExists(exp, "`dst_table`")
      }
    }
  }

  test("list table summary") {
    val tableSummaries = tableCatalog.listTableSummaries(Array("test"))
    val expectedTable = TableSummary.of(
      Identifier.of(Array("test"), "people"),
      TableSummary.FOREIGN_TABLE_TYPE
    )
    assertResult(Array(expectedTable))(tableSummaries)
  }

  test("load a table") {
    val t = spark.table("h2.test.people")
    val expectedSchema = new StructType()
      .add(
        "NAME",
        VarcharType(32),
        true,
        defaultMetadata(VarcharType(32), JdbcClientTypes.STRING))
      .add("ID", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
    assert(t.schema === CharVarcharUtils.replaceCharVarcharWithStringInSchema(expectedSchema))
    Seq(
      "h2.test.not_existing_table" -> "`h2`.`test`.`not_existing_table`",
      "h2.bad_test.not_existing_table" -> "`h2`.`bad_test`.`not_existing_table`"
    ).foreach { case (table, expected) =>
      val e = intercept[AnalysisException] {
        spark.table(table).schema
      }
      checkErrorTableNotFound(e, expected)
    }
  }

  test("SPARK-58945: H2 renameTable reports source table when it is missing") {
    val e = intercept[NoSuchTableException] {
      tableCatalog.renameTable(
        Identifier.of(Array("test"), "not_existing_table"),
        Identifier.of(Array("test"), "dst_table"))
    }
    checkErrorTableNotFoundWithSearchPath(
      e,
      "`test`.`not_existing_table`",
      searchPath = "not available")
  }

  // `test`.`people` exists, so H2 reports `test`.`PEOPLE` as not found with candidates (42103).
  // Only the parser's not-found path returns 42103. `renameTable` resolves the table in
  // `AlterTable.update()`, which always returns 42102, so `alterTable` is needed here.
  test("SPARK-58945: H2 alterTable reports source table when it is missing") {
    val e = intercept[NoSuchTableException] {
      tableCatalog.alterTable(
        Identifier.of(Array("test"), "PEOPLE"),
        TableChange.deleteColumn(Array("id"), false))
    }
    checkErrorTableNotFoundWithSearchPath(
      e,
      "`test`.`PEOPLE`",
      searchPath = "not available")
  }

  test("create a table") {
    withTable("h2.test.new_table") {
      sql("CREATE TABLE h2.test.new_table(i INT, j STRING)")
      checkAnswer(
        sql("SHOW TABLES IN h2.test"),
        Seq(Row("test", "people", false), Row("test", "new_table", false)))
    }
    withTable("h2.test.new_table") {
      sql("CREATE TABLE h2.test.new_table(i INT, j STRING)")
      val e = intercept[TableAlreadyExistsException] {
        sql("CREATE TABLE h2.test.new_table(i INT, j STRING)")
      }
      checkErrorTableAlreadyExists(e, "`test`.`new_table`")
    }
    val exp = intercept[NoSuchNamespaceException] {
      sql("CREATE TABLE h2.bad_test.new_table(i INT, j STRING)")
    }
    checkError(exp,
      condition = "SCHEMA_NOT_FOUND",
      parameters = Map("schemaName" -> "`bad_test`"))
  }

  test("ALTER TABLE ... add column") {
    val tableName = "h2.test.alt_table"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (ID INTEGER)")
      sql(s"ALTER TABLE $tableName ADD COLUMNS (C1 INTEGER, C2 STRING)")
      var t = spark.table(tableName)
      var expectedSchema = new StructType()
        .add("ID", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
        .add("C1", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
        .add("C2", StringType, true, defaultMetadata(StringType, JdbcClientTypes.CLOB))
      assert(t.schema === expectedSchema)
      sql(s"ALTER TABLE $tableName ADD COLUMNS (c3 DOUBLE)")
      t = spark.table(tableName)
      expectedSchema = expectedSchema.add(
        "c3",
        DoubleType,
        true,
        defaultMetadata(DoubleType, JdbcClientTypes.DOUBLE))
      assert(t.schema === expectedSchema)
      // Add already existing column
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $tableName ADD COLUMNS (c3 DOUBLE)")
        },
        condition = "FIELD_ALREADY_EXISTS",
        parameters = Map(
          "op" -> "add",
          "fieldNames" -> "`c3`",
          "struct" -> "\"STRUCT<ID: INT, C1: INT, C2: STRING, c3: DOUBLE>\""),
        context = ExpectedContext(
          fragment = s"ALTER TABLE $tableName ADD COLUMNS (c3 DOUBLE)",
          start = 0,
          stop = 52)
      )
    }
    // Add a column to not existing table and namespace
    Seq(
      "h2.test.not_existing_table" -> "`h2`.`test`.`not_existing_table`",
      "h2.bad_test.not_existing_table" -> "`h2`.`bad_test`.`not_existing_table`"
    ).foreach { case (table, expected) =>
      val e = intercept[AnalysisException] {
        sql(s"ALTER TABLE $table ADD COLUMNS (C4 STRING)")
      }
      checkErrorTableNotFound(e, expected,
        ExpectedContext(table, 12, 11 + table.length))
    }
  }

  test("ALTER TABLE ... rename column") {
    val tableName = "h2.test.alt_table"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (id INTEGER, C0 INTEGER)")
      sql(s"ALTER TABLE $tableName RENAME COLUMN id TO C")
      val t = spark.table(tableName)
      val expectedSchema = new StructType()
        .add("C", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
        .add("C0", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
      assert(t.schema === expectedSchema)
      // Rename to already existing column
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $tableName RENAME COLUMN C TO C0")
        },
        condition = "FIELD_ALREADY_EXISTS",
        parameters = Map(
          "op" -> "rename",
          "fieldNames" -> "`C0`",
          "struct" -> "\"STRUCT<C: INT, C0: INT>\""),
        context = ExpectedContext(
          fragment = s"ALTER TABLE $tableName RENAME COLUMN C TO C0",
          start = 0,
          stop = 50)
      )
    }
    // Rename a column in not existing table and namespace
    Seq(
      "h2.test.not_existing_table" -> "`h2`.`test`.`not_existing_table`",
      "h2.bad_test.not_existing_table" -> "`h2`.`bad_test`.`not_existing_table`"
    ).foreach { case (table, expected) =>
      val e = intercept[AnalysisException] {
        sql(s"ALTER TABLE $table RENAME COLUMN ID TO C")
      }
      checkErrorTableNotFound(e, expected,
        ExpectedContext(table, 12, 11 + table.length))
    }
  }

  test("ALTER TABLE ... drop column") {
    val tableName = "h2.test.alt_table"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (C1 INTEGER, C2 INTEGER, c3 INTEGER)")
      sql(s"ALTER TABLE $tableName DROP COLUMN C1")
      sql(s"ALTER TABLE $tableName DROP COLUMN c3")
      val t = spark.table(tableName)
      val expectedSchema = new StructType()
        .add("C2", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
      assert(t.schema === expectedSchema)
      // Drop not existing column
      val sqlText = s"ALTER TABLE $tableName DROP COLUMN bad_column"
      checkError(
        exception = intercept[AnalysisException] {
          sql(sqlText)
        },
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        sqlState = "42703",
        parameters = Map(
          "objectName" -> "`bad_column`",
          "proposal" -> "`C2`"),
        context = ExpectedContext(sqlText, 0, 51))
    }
    // Drop a column to not existing table and namespace
    Seq(
      "h2.test.not_existing_table" -> "`h2`.`test`.`not_existing_table`",
      "h2.bad_test.not_existing_table" -> "`h2`.`bad_test`.`not_existing_table`"
    ).foreach { case (table, expected) =>
      val e = intercept[AnalysisException] {
        sql(s"ALTER TABLE $table DROP COLUMN C1")
      }
      checkErrorTableNotFound(e, expected,
        ExpectedContext(table, 12, 11 + table.length))
    }
  }

  test("ALTER TABLE ... update column type") {
    val tableName = "h2.test.alt_table"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (ID INTEGER, deptno INTEGER)")
      sql(s"ALTER TABLE $tableName ALTER COLUMN id TYPE DOUBLE")
      sql(s"ALTER TABLE $tableName ALTER COLUMN deptno TYPE DOUBLE")
      val t = spark.table(tableName)
      val expectedSchema = new StructType()
        .add("ID", DoubleType, true, defaultMetadata(DoubleType, JdbcClientTypes.DOUBLE))
        .add(
          "deptno",
          DoubleType,
          true,
          defaultMetadata(DoubleType, JdbcClientTypes.DOUBLE))
      assert(t.schema === expectedSchema)
      // Update not existing column
      val sqlText = s"ALTER TABLE $tableName ALTER COLUMN bad_column TYPE DOUBLE"
      checkError(
        exception = intercept[AnalysisException] {
          sql(sqlText)
        },
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        sqlState = "42703",
        parameters = Map(
          "objectName" -> "`bad_column`",
          "proposal" -> "`ID`, `deptno`"),
        context = ExpectedContext(sqlText, 0, 64))
      // Update column to wrong type
      checkError(
        exception = intercept[ParseException] {
          sql(s"ALTER TABLE $tableName ALTER COLUMN id TYPE bad_type")
        },
        condition = "UNSUPPORTED_DATATYPE",
        parameters = Map("typeName" -> "\"BAD_TYPE\""),
        context = ExpectedContext("bad_type", 51, 58))
    }
    // Update column type in not existing table and namespace
    Seq(
      "h2.test.not_existing_table" -> "`h2`.`test`.`not_existing_table`",
      "h2.bad_test.not_existing_table" -> "`h2`.`bad_test`.`not_existing_table`"
    ).foreach { case (table, expected) =>
      val e = intercept[AnalysisException] {
        sql(s"ALTER TABLE $table ALTER COLUMN id TYPE DOUBLE")
      }
      checkErrorTableNotFound(e, expected,
        ExpectedContext(table, 12, 11 + table.length))
    }
  }

  test("ALTER TABLE ... update column nullability") {
    val tableName = "h2.test.alt_table"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (ID INTEGER NOT NULL, deptno INTEGER NOT NULL)")
      sql(s"ALTER TABLE $tableName ALTER COLUMN ID DROP NOT NULL")
      sql(s"ALTER TABLE $tableName ALTER COLUMN deptno DROP NOT NULL")
      val t = spark.table(tableName)
      val expectedSchema = new StructType()
        .add("ID", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
        .add(
          "deptno",
          IntegerType,
          true,
          defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
      assert(t.schema === expectedSchema)
      // Update nullability of not existing column
      val sqlText = s"ALTER TABLE $tableName ALTER COLUMN bad_column DROP NOT NULL"
      checkError(
        exception = intercept[AnalysisException] {
          sql(sqlText)
        },
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        sqlState = "42703",
        parameters = Map(
          "objectName" -> "`bad_column`",
          "proposal" -> "`ID`, `deptno`"),
        context = ExpectedContext(sqlText, 0, 66))
    }
    // Update column nullability in not existing table and namespace
    Seq(
      "h2.test.not_existing_table" -> "`h2`.`test`.`not_existing_table`",
      "h2.bad_test.not_existing_table" -> "`h2`.`bad_test`.`not_existing_table`"
    ).foreach { case (table, expected) =>
      val e = intercept[AnalysisException] {
        sql(s"ALTER TABLE $table ALTER COLUMN ID DROP NOT NULL")
      }
      checkErrorTableNotFound(e, expected,
        ExpectedContext(table, 12, 11 + table.length))
    }
  }

  test("CREATE NAMESPACE with LOCATION for JDBC catalog should throw an error") {
    withTempDir { tempDir =>
      val url = s"jdbc:h2:${tempDir.getCanonicalPath};user=testUser;password=testPass"
      Utils.classForName("org.h2.Driver")
      withSQLConf(
        "spark.sql.catalog.h2" -> classOf[JDBCTableCatalog].getName,
        "spark.sql.catalog.h2.url" -> url,
        "spark.sql.catalog.h2.driver" -> "org.h2.Driver") {
        checkError(
          exception = intercept[AnalysisException] {
            sql("CREATE NAMESPACE h2.test_namespace LOCATION './samplepath'")
          },
          condition = "NOT_SUPPORTED_IN_JDBC_CATALOG.COMMAND",
          sqlState = "0A000",
          parameters = Map("cmd" -> toSQLStmt("CREATE NAMESPACE ... LOCATION ...")))
      }
    }
  }

  test("ALTER NAMESPACE with property other than COMMENT " +
    "for JDBC catalog should throw an exception") {
    withTempDir { tempDir =>
      val url = s"jdbc:h2:${tempDir.getCanonicalPath};user=testUser;password=testPass"
      Utils.classForName("org.h2.Driver")
      withSQLConf(
        "spark.sql.catalog.h2" -> classOf[JDBCTableCatalog].getName,
        "spark.sql.catalog.h2.url" -> url,
        "spark.sql.catalog.h2.driver" -> "org.h2.Driver") {
        val namespace = "h2.test_namespace"
        withNamespace(namespace) {
          sql(s"CREATE NAMESPACE $namespace")
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"ALTER NAMESPACE h2.test_namespace SET LOCATION '/tmp/loc_test_2'")
            },
            condition = "NOT_SUPPORTED_IN_JDBC_CATALOG.COMMAND_WITH_PROPERTY",
            sqlState = "0A000",
            parameters = Map(
              "cmd" -> toSQLStmt("SET NAMESPACE"),
              "property" -> toSQLConf("location")))

          checkError(
            exception = intercept[AnalysisException] {
              sql(s"ALTER NAMESPACE h2.test_namespace SET PROPERTIES('a'='b')")
            },
            condition = "NOT_SUPPORTED_IN_JDBC_CATALOG.COMMAND_WITH_PROPERTY",
            sqlState = "0A000",
            parameters = Map(
              "cmd" -> toSQLStmt("SET NAMESPACE"),
              "property" -> toSQLConf("a")))
        }
      }
    }
  }

  test("ALTER TABLE ... update column comment not supported") {
    val tableName = "h2.test.alt_table"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (ID INTEGER)")
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $tableName ALTER COLUMN ID COMMENT 'test'")
        },
        condition = "UNSUPPORTED_TABLE_CHANGE_IN_JDBC_CATALOG",
        parameters = Map(
          "change" -> "ALTER COLUMN .* COMMENT",
          "tableName" -> "`test`.`alt_table`"
        ),
        matchPVals = true)
      // Update comment for not existing column
      val sqlText = s"ALTER TABLE $tableName ALTER COLUMN bad_column COMMENT 'test'"
      checkError(
        exception = intercept[AnalysisException] {
          sql(sqlText)
        },
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        sqlState = "42703",
        parameters = Map(
          "objectName" -> "`bad_column`",
          "proposal" -> "`ID`"),
        context = ExpectedContext(sqlText, 0, 67))
    }
    // Update column comments in not existing table and namespace
    Seq(
      "h2.test.not_existing_table" -> "`h2`.`test`.`not_existing_table`",
      "h2.bad_test.not_existing_table" -> "`h2`.`bad_test`.`not_existing_table`"
    ).foreach { case (table, expected) =>
      val e = intercept[AnalysisException] {
        sql(s"ALTER TABLE $table ALTER COLUMN ID COMMENT 'test'")
      }
      checkErrorTableNotFound(e, expected,
        ExpectedContext(table, 12, 11 + table.length))
    }
  }

  test("ALTER TABLE case sensitivity") {
    val tableName = "h2.test.alt_table"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (c1 INTEGER NOT NULL, c2 INTEGER)")
      var t = spark.table(tableName)
      var expectedSchema = new StructType()
        .add("c1", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
        .add("c2", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
      assert(t.schema === expectedSchema)

      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        val sqlText = s"ALTER TABLE $tableName RENAME COLUMN C2 TO c3"
        checkError(
          exception = intercept[AnalysisException] {
            sql(sqlText)
          },
          condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          sqlState = "42703",
          parameters = Map(
            "objectName" -> "`C2`",
            "proposal" -> "`c1`, `c2`"),
          context = ExpectedContext(sqlText, 0, 51))
      }

      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        sql(s"ALTER TABLE $tableName RENAME COLUMN C2 TO c3")
        expectedSchema = new StructType()
          .add(
            "c1",
            IntegerType,
            true,
            defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
          .add(
            "c3",
            IntegerType,
            true,
            defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
        t = spark.table(tableName)
        assert(t.schema === expectedSchema)
      }

      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        val sqlText = s"ALTER TABLE $tableName DROP COLUMN C3"
        checkError(
          exception = intercept[AnalysisException] {
            sql(sqlText)
          },
          condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          sqlState = "42703",
          parameters = Map(
            "objectName" -> "`C3`",
            "proposal" -> "`c1`, `c3`"),
          context = ExpectedContext(sqlText, 0, sqlText.length - 1))
      }

      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        sql(s"ALTER TABLE $tableName DROP COLUMN C3")
        expectedSchema = new StructType()
          .add(
            "c1",
            IntegerType,
            true,
            defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
        t = spark.table(tableName)
        assert(t.schema === expectedSchema)
      }

      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        val sqlText = s"ALTER TABLE $tableName ALTER COLUMN C1 TYPE DOUBLE"
        checkError(
          exception = intercept[AnalysisException] {
            sql(sqlText)
          },
          condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          sqlState = "42703",
          parameters = Map(
            "objectName" -> "`C1`",
            "proposal" -> "`c1`"),
          context = ExpectedContext(sqlText, 0, sqlText.length - 1))
      }

      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        sql(s"ALTER TABLE $tableName ALTER COLUMN C1 TYPE DOUBLE")
        expectedSchema = new StructType()
          .add("c1", DoubleType, true, defaultMetadata(DoubleType, JdbcClientTypes.DOUBLE))
        t = spark.table(tableName)
        assert(t.schema === expectedSchema)
      }

      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        val sqlText = s"ALTER TABLE $tableName ALTER COLUMN C1 DROP NOT NULL"
        checkError(
          exception = intercept[AnalysisException] {
            sql(sqlText)
          },
          condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          sqlState = "42703",
          parameters = Map(
            "objectName" -> "`C1`",
            "proposal" -> "`c1`"),
          context = ExpectedContext(sqlText, 0, sqlText.length - 1))
      }

      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        sql(s"ALTER TABLE $tableName ALTER COLUMN C1 DROP NOT NULL")
        expectedSchema = new StructType()
          .add("c1", DoubleType, true, defaultMetadata(DoubleType, JdbcClientTypes.DOUBLE))
        t = spark.table(tableName)
        assert(t.schema === expectedSchema)
      }
    }
  }

  test("CREATE TABLE with table comment") {
    withTable("h2.test.new_table") {
      val logAppender = new LogAppender("table comment")
      withLogAppender(logAppender) {
        sql("CREATE TABLE h2.test.new_table(i INT, j STRING) COMMENT 'this is a comment'")
      }
      val createCommentWarning = logAppender.loggingEvents
        .filter(_.getLevel == Level.WARN)
        .map(_.getMessage.getFormattedMessage)
        .exists(_.contains("Cannot create JDBC table comment"))
      assert(createCommentWarning === false)
    }
  }

  test("CREATE TABLE with table property") {
    withTable("h2.test.new_table") {
      checkErrorMatchPVals(
        exception = intercept[AnalysisException] {
          sql("CREATE TABLE h2.test.new_table(i INT, j STRING)" +
            " TBLPROPERTIES('ENGINE'='tableEngineName')")
        },
        condition = "FAILED_JDBC.CREATE_TABLE",
        parameters = Map(
          "url" -> "jdbc:.*",
          "tableName" -> "`test`.`new_table`"))
    }
  }

  test("SPARK-42904: CREATE TABLE with char/varchar") {
    withTable("h2.test.new_table") {
      sql("CREATE TABLE h2.test.new_table(c CHAR(10), v VARCHAR(100))")
      checkAnswer(sql("SHOW TABLES IN h2.test LIKE 'new*'"), Row("test", "new_table", false))
    }
  }

  test("SPARK-42904: CREATE TABLE with char/varchar with invalid char length") {
    checkErrorMatchPVals(
      exception = intercept[AnalysisException]{
        sql("CREATE TABLE h2.test.new_table(c CHAR(1000000001))")
      },
      condition = "FAILED_JDBC.CREATE_TABLE",
      parameters = Map(
        "url" -> "jdbc:.*",
        "tableName" -> "`test`.`new_table`"))
  }

  test("SPARK-42955: Skip classifyException and wrap AnalysisException for SparkThrowable") {
    checkError(
      exception = intercept[SparkIllegalArgumentException](
        sql("CREATE TABLE h2.test.new_table(c array<int>)")
      ),
      condition = "_LEGACY_ERROR_TEMP_2082",
      parameters = Map("catalogString" -> "array<int>")
    )
  }

  test("SPARK-42916: Keep Char/Varchar meta information on the read-side") {
    val tableName = "h2.test.alt_table"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (ID CHAR(10), deptno VARCHAR(20))")
      sql(s"ALTER TABLE $tableName ALTER COLUMN deptno TYPE VARCHAR(30)")
      val t = spark.table(tableName)
      val expected = new StructType()
        .add("ID", CharType(10), true, defaultMetadata(CharType(10), JdbcClientTypes.CHAR))
        .add(
          "deptno",
          VarcharType(30),
          true,
          defaultMetadata(VarcharType(30), JdbcClientTypes.STRING))
      val replaced = CharVarcharUtils.replaceCharVarcharWithStringInSchema(expected)
      assert(t.schema === replaced)
    }
  }

  test("SPARK-46822: Respect charVarcharAsString when casting jdbc type to catalyst type in jdbc") {
    try {
      withConnection(
        _.prepareStatement("""CREATE TABLE "test"."char_tbl" (ID CHAR(5), deptno VARCHAR(10))""")
        .executeUpdate())
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        val expected = new StructType()
          // We are not changing the remote type name so it remains CHAR
          .add("ID", StringType, true, defaultMetadata(StringType, JdbcClientTypes.CHAR))
          .add(
            "DEPTNO",
            StringType,
            true,
            defaultMetadata(StringType, JdbcClientTypes.STRING))
        assert(sql(s"SELECT * FROM h2.test.char_tbl").schema === expected)
      }
      val expected = new StructType()
        .add("ID", CharType(5), true, defaultMetadata(CharType(5), JdbcClientTypes.CHAR))
        .add(
          "DEPTNO",
          VarcharType(10),
          true,
          defaultMetadata(VarcharType(10), JdbcClientTypes.STRING))
      val replaced = CharVarcharUtils.replaceCharVarcharWithStringInSchema(expected)
      assert(sql(s"SELECT * FROM h2.test.char_tbl").schema === replaced)
    } finally {
      withConnection(
        _.prepareStatement("""DROP TABLE IF EXISTS "test"."char_tbl"""").executeUpdate())
    }
  }

  test("a fresh read of a JDBC table cached as STRING restores its declared types") {
    val table = "h2.test.cached_char"
    withTable(table) {
      withSQLConf(
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true",
          SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
        sql(s"CREATE TABLE $table (id INT, c CHAR(3), v VARCHAR(5))")
        sql(s"INSERT INTO $table VALUES (1, 'a', 'b')")
        val cached = spark.table(table).cache()
        try {
          assert(cached.schema("c").dataType === StringType)
          checkAnswer(cached, Row(1, "a  ", "b"))
          for (inScan <- Seq(false, true)) {
            withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
                SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString) {
              val fresh = sql(s"SELECT c, v FROM $table")
              val relation = fresh.queryExecution.analyzed.collectFirst {
                case r: DataSourceV2Relation => r
              }.get
              // Prove this read used the cached JDBC table, not a new H2 schema lookup.
              assert(relation.table.columns().find(_.name() == "c").get.dataType() === StringType)
              // The read is built again for its first-class typing, with or without scan reads.
              val declared = Seq(CharType(3), VarcharType(5))
              assert(relation.output.filterNot(_.name == "id").map(_.dataType) === declared)
              val output = fresh.queryExecution.optimizedPlan.collectFirst {
                case r: DataSourceV2ScanRelation => r.output
              }.get
              assert(output.map(_.dataType) === declared)
              assert(fresh.schema.map(_.dataType) === declared)
              checkAnswer(fresh, Row("a  ", "b"))
            }
          }
        } finally {
          cached.unpersist()
        }
      }
    }
  }

  test("SPARK-62940: a persisted view body of first-class CHAR/VARCHAR typing reads a JDBC table " +
    "as a read of the view alone does, also after a direct read of the table") {
    val table = "h2.test.view_char"
    val charAsString = Seq(
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
      SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false")
    val standardSemantics = Seq(
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
      SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false")
    // The rows of a query, or the condition of the error it fails with.
    def outcome(query: String): Either[String, Set[Row]] = {
      try Right(sql(query).collect().toSet) catch {
        case e: Exception with SparkThrowable => Left(e.getCondition)
      }
    }
    withTable(table) {
      withView("spark_catalog.default.v") {
        withSQLConf(charAsString: _*) {
          sql(s"CREATE TABLE $table (id INT, c CHAR(5))")
          sql(s"INSERT INTO $table VALUES (1, 'ab')")
        }
        // The JDBC table types its columns by the configs of the session that loads it, so a
        // table loaded for the direct read below types c otherwise than the view body.
        def loadedType(): DataType = sql(s"SELECT c FROM $table").queryExecution.analyzed
          .collectFirst { case r: DataSourceV2Relation => r.table }.get
          .columns().find(_.name() == "c").get.dataType()
        withSQLConf(standardSemantics: _*) {
          assert(loadedType() === CharType(5))
          sql(s"CREATE VIEW spark_catalog.default.v AS SELECT id, c = 'ab' AS eq FROM $table")
        }
        // The direct read comes first and pins the table, which the view body then reads.
        val joined = s"SELECT v.eq FROM $table t JOIN spark_catalog.default.v v ON t.id = v.id"
        for (inScan <- Seq(false, true)) {
          withSQLConf((charAsString :+
              (SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString)): _*) {
            assert(loadedType() === StringType, s"inScan=$inScan")
            // The query has the outcome of a read of the view alone, rows or an error.
            assert(outcome(joined) === outcome("SELECT eq FROM spark_catalog.default.v"),
              s"inScan=$inScan")
          }
        }
      }
    }
  }

  test("SPARK-62940: a direct read of a JDBC table after a persisted view and a temp view of " +
    "other CHAR/VARCHAR typing has the column types of a fresh read") {
    val table = "h2.test.temp_view_char"
    val charAsString = Seq(
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
      SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
      SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false")
    val preserveCharType = Seq(
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
      SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
      SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false")
    withTable(table) {
      withView("spark_catalog.default.pv") {
        withTempView("tv") {
          withSQLConf(charAsString: _*) {
            sql(s"CREATE TABLE $table (id INT, c CHAR(5))")
            sql(s"INSERT INTO $table VALUES (1, 'ab')")
            sql(s"CREATE VIEW spark_catalog.default.pv AS SELECT id, c FROM $table")
            // A temp view of a DataFrame keeps its analyzed plan, which references the table.
            spark.table(table).createOrReplaceTempView("tv")
          }
          withSQLConf(preserveCharType: _*) {
            assert(sql(s"SELECT c FROM $table").schema.map(_.dataType) === Seq(CharType(5)))
            // The view body pins the table loaded under STRING typing, the temp view's reference
            // stores a relation of it under the typing of this read, and the direct read then
            // finds that relation.
            val df = sql("SELECT x.c FROM spark_catalog.default.pv p JOIN tv ON p.id = tv.id " +
              s"JOIN $table x ON tv.id = x.id")
            val types = df.queryExecution.analyzed.collect {
              case r: DataSourceV2Relation => r.output.find(_.name == "c").get.dataType
            }
            // The view and the temp view read c with the typing they were made with.
            assert(types.size == 3 && types.take(2) === Seq(StringType, StringType), types)
            assert(df.schema.map(_.dataType) === Seq(CharType(5)))
            checkAnswer(df, Row("ab   "))
          }
        }
      }
    }
  }

  test("SPARK-62940: a persisted view body of first-class CHAR/VARCHAR typing reads a JDBC table " +
    "pinned under spark.sql.legacy.charVarcharAsString as a read of the view alone does") {
    import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
    val table = "h2.test.legacy_view_char"
    def typing(standardSemantics: Boolean, legacy: Boolean): Seq[(String, String)] = Seq(
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standardSemantics.toString,
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
      SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> legacy.toString,
      SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false")
    // The rows of a query, or the condition of the error it fails with.
    def outcome(query: String): Either[String, Set[Row]] = {
      try Right(sql(query).collect().toSet) catch {
        case e: Exception with SparkThrowable => Left(e.getCondition)
      }
    }
    withTable(table) {
      withView("spark_catalog.default.v") {
        withSQLConf(typing(standardSemantics = false, legacy = false): _*) {
          sql(s"CREATE TABLE $table (id INT, c CHAR(5))")
          sql(s"INSERT INTO $table VALUES (1, 'ab')")
        }
        withSQLConf(typing(standardSemantics = true, legacy = false): _*) {
          sql(s"CREATE VIEW spark_catalog.default.v AS SELECT id, typeof(c) AS tc FROM $table")
        }
        // The direct read comes first and pins the table, which the view body then reads.
        val joined = s"SELECT v.tc FROM $table x JOIN spark_catalog.default.v v ON x.id = v.id"
        for (validation <- Seq(true, false)) {
          withSQLConf((typing(standardSemantics = false, legacy = true) :+
              (SQLConf.PLAN_CHANGE_VALIDATION.key -> validation.toString)): _*) {
            // Under the legacy flag, the table reports c as plain STRING, without the CHAR/VARCHAR
            // metadata of a load under STRING typing.
            val c = sql(s"SELECT c FROM $table").queryExecution.analyzed.collectFirst {
              case r: DataSourceV2Relation => r.table.columns.asSchema("c")
            }.get
            assert(c.dataType === StringType, s"planChangeValidation=$validation")
            assert(CharVarcharUtils.getRawTypeString(c.metadata).isEmpty,
              s"planChangeValidation=$validation")
            // The query has the outcome of a read of the view alone, rows or an error.
            assert(outcome(joined) === outcome("SELECT tc FROM spark_catalog.default.v"),
              s"planChangeValidation=$validation")
          }
        }
        // A CACHE TABLE entry made under the legacy flag serves the direct read and pins its
        // table, whose column c is plain STRING, also in a session with the flag off.
        withSQLConf(typing(standardSemantics = false, legacy = true): _*) {
          sql(s"CACHE TABLE $table")
        }
        try {
          for (legacy <- Seq(true, false); validation <- Seq(true, false)) {
            val clue = s"cached under the legacy flag, legacy=$legacy, " +
              s"planChangeValidation=$validation"
            withSQLConf((typing(standardSemantics = false, legacy = legacy) :+
                (SQLConf.PLAN_CHANGE_VALIDATION.key -> validation.toString)): _*) {
              assert(sql(s"SELECT c FROM $table").queryExecution.withCachedData.exists(
                _.isInstanceOf[InMemoryRelation]), clue)
              assert(outcome(joined) === outcome("SELECT tc FROM spark_catalog.default.v"), clue)
            }
          }
          // With reads in the scan, each reference of a query to the cached table, the one the
          // CACHE TABLE hit serves included, types c as a read under the current configs does:
          // as STRING with its CHAR(5) declaration, which the scan pads.
          withSQLConf(typing(standardSemantics = false, legacy = false): _*) {
            withSQLConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true") {
              val selfJoin = sql(s"SELECT a.c, b.c FROM $table a JOIN $table b ON a.id = b.id")
              val relations = selfJoin.queryExecution.analyzed.collect {
                case r: DataSourceV2Relation => r
              }
              assert(relations.size == 2, relations)
              relations.foreach { r =>
                // The reference reads the table of the CACHE TABLE entry, whose c is plain STRING.
                val stored = r.table.columns.asSchema("c")
                assert(stored.dataType === StringType)
                assert(CharVarcharUtils.getRawTypeString(stored.metadata).isEmpty)
                val c = r.output.find(_.name == "c").get
                assert(c.dataType === StringType, relations)
                assert(CharVarcharUtils.getRawTypeString(c.metadata).contains("char(5)"), relations)
              }
              checkAnswer(selfJoin, Row("ab   ", "ab   "))
            }
          }
        } finally {
          sql(s"UNCACHE TABLE IF EXISTS $table")
        }
      }
    }
  }

  test("SPARK-45449: Cache Invalidation Issue with JDBC Table") {
    withTable("h2.test.cache_t") {
      withConnection { conn =>
        conn.prepareStatement(
          """CREATE TABLE "test"."cache_t" (id decimal(25) PRIMARY KEY NOT NULL,
            |name TEXT(32) NOT NULL)""".stripMargin).executeUpdate()
      }
      sql("INSERT OVERWRITE h2.test.cache_t SELECT 1 AS id, 'a' AS name")
      sql("CACHE TABLE t1 SELECT id, name FROM h2.test.cache_t")
      val plan = sql("select * from t1").queryExecution.sparkPlan
      assert(plan.isInstanceOf[InMemoryTableScanExec])
    }
  }
}
