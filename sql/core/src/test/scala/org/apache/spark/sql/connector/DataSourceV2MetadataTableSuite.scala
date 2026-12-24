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

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.QualifiedTableName
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.connector.catalog.{DelegatingTable, Identifier, Table, TableCatalog, TableChange, TableInfo, TableSummary}
import org.apache.spark.sql.connector.expressions.LogicalExpressions
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelationWithTable}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{CharType, IntegerType, StringType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.DataSourceV2Test

/**
 * Tests for the data-source-table side of [[DelegatingTable]]: a v2 catalog returns
 * metadata-only tables and Spark reads / writes them via the V1 data-source path.
 * View-related paths live in [[DataSourceV2MetadataViewSuite]].
 */
@DataSourceV2Test
class DataSourceV2MetadataTableSuite extends SharedSparkSession {
  import testImplicits._

  override def sparkConf: SparkConf = super.sparkConf
    .set(
      "spark.sql.catalog.table_catalog",
      classOf[TestingDataSourceTableCatalog].getName)

  test("metadata commands include display properties from DelegatingTable") {
    val tableName = "table_catalog.display_properties.test_display_properties"
    checkAnswer(sql(s"SHOW TBLPROPERTIES $tableName"),
      Seq(Row("catalog-label", "catalog-value"), Row("persisted", "stored")))
    checkAnswer(
      sql(s"DESCRIBE TABLE EXTENDED $tableName").where("col_name = 'Table Properties'"),
      Row("Table Properties", "[catalog-label=catalog-value,persisted=stored]", ""))
    checkAnswer(
      sql("SHOW TABLE EXTENDED IN table_catalog.display_properties " +
        "LIKE 'test_display_properties'"),
      Row("display_properties", "test_display_properties", false,
        """Catalog: table_catalog
          |Namespace: display_properties
          |Table: test_display_properties
          |Type: MANAGED
          |Provider: parquet
          |Table Properties: [catalog-label=catalog-value, persisted=stored]
          |Schema: root
          | |-- id: long (nullable = true)
          |
          |""".stripMargin))
    assert(spark.catalog.getTableProperties(tableName) ===
      util.Map.of("catalog-label", "catalog-value", "persisted", "stored"))
    val ddl = spark.catalog.getCreateTableString(tableName)
    assert(ddl.contains("'persisted' = 'stored'"))
    assert(!ddl.contains("catalog-label"))
  }

  test("file source table") {
    withTempPath { path =>
      val loc = path.getCanonicalPath
      val tableName = s"table_catalog.`$loc`.test_json"

      spark.range(10).select($"id".cast("string").as("col")).write.json(loc)
      checkAnswer(spark.table(tableName), 0.until(10).map(i => Row(i.toString)))

      sql(s"INSERT INTO $tableName SELECT 'abc'")
      checkAnswer(spark.table(tableName), 0.until(10).map(i => Row(i.toString)) :+ Row("abc"))

      sql(s"INSERT OVERWRITE $tableName SELECT 'xyz'")
      checkAnswer(spark.table(tableName), Row("xyz"))
    }
  }

  test("partitioned file source table") {
    withTempPath { path =>
      val loc = path.getCanonicalPath
      val tableName = s"table_catalog.`$loc`.test_partitioned_json"

      Seq(1 -> 1, 2 -> 1).toDF("c1", "c2").write.partitionBy("c2").json(loc)
      checkAnswer(spark.table(tableName), Seq(Row(1, 1), Row(2, 1)))

      sql(s"INSERT INTO $tableName SELECT 1, 2")
      checkAnswer(spark.table(tableName), Seq(Row(1, 1), Row(2, 1), Row(1, 2)))

      sql(s"INSERT INTO $tableName PARTITION(c2=3) SELECT 1")
      checkAnswer(spark.table(tableName), Seq(Row(1, 1), Row(2, 1), Row(1, 2), Row(1, 3)))

      sql(s"INSERT OVERWRITE $tableName PARTITION(c2=2) SELECT 10")
      checkAnswer(spark.table(tableName), Seq(Row(1, 1), Row(2, 1), Row(10, 2), Row(1, 3)))

      sql(s"INSERT OVERWRITE $tableName SELECT 20, 20")
      checkAnswer(spark.table(tableName), Row(20, 20))
    }
  }

  // TODO: move the v2 data source table handling from V2SessionCatalog to the analyzer
  ignore("v2 data source table") {
    val tableName = "table_catalog.default.test_v2"
    checkAnswer(spark.table(tableName), 0.until(10).map(i => Row(i, -i)))
  }

  test("fully-qualified column reference uses the real catalog name") {
    withTempPath { path =>
      val loc = path.getCanonicalPath
      val tableName = s"table_catalog.`$loc`.test_json"

      spark.range(3).select($"id".cast("string").as("col")).write.json(loc)

      // 1-part and 2-part references resolve via last-part suffix matching.
      checkAnswer(
        sql(s"SELECT test_json.col FROM $tableName"),
        Seq(Row("0"), Row("1"), Row("2")))
      checkAnswer(
        sql(s"SELECT `$loc`.test_json.col FROM $tableName"),
        Seq(Row("0"), Row("1"), Row("2")))

      // 3-part reference uses the real catalog name. `V1Table.toCatalogTable` sets
      // `CatalogTable.multipartIdentifier` to `[table_catalog, <loc>, test_json]`; the
      // SessionCatalog change in this PR makes `getRelation` prefer that over the hardcoded
      // `spark_catalog` qualifier, so the SubqueryAlias carries the real catalog and this
      // 3-part column ref resolves.
      checkAnswer(
        sql(s"SELECT $tableName.col FROM $tableName"),
        Seq(Row("0"), Row("1"), Row("2")))
    }
  }

  private val charAsString = Seq(
    SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
    SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
    SQLConf.READ_SIDE_CHAR_PADDING.key -> "true")
  private val preserveCharType = Seq(
    SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
    SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
    SQLConf.READ_SIDE_CHAR_PADDING.key -> "true")
  private val standardSemantics = Seq(
    SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
    SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
    SQLConf.READ_SIDE_CHAR_PADDING.key -> "true")

  // The key under which the session catalog caches the relation of the V1 file read in `df`.
  private def cachedRelationKey(df: DataFrame): QualifiedTableName = {
    val identifiers = df.queryExecution.analyzed.collect {
      case LogicalRelationWithTable(_: HadoopFsRelation, Some(table)) => table.identifier
    }
    assert(identifiers.size == 1, s"one V1 file relation in ${df.queryExecution.analyzed}")
    val id = identifiers.head
    QualifiedTableName(id.catalog.get, id.database.get, id.table)
  }

  test("SPARK-62940: a DelegatingTable with a CHAR column keeps its cached relation at the " +
    "default CHAR/VARCHAR typing") {
    withTempPath { path =>
      val loc = path.getCanonicalPath
      val tableName = s"table_catalog.`$loc`.test_char_json"
      Seq(1 -> "ab", 2 -> "abcde").toDF("id", "c").write.json(loc)
      withSQLConf(charAsString: _*) {
        val df = sql(s"SELECT * FROM $tableName")
        val key = cachedRelationKey(df)
        checkAnswer(df, Seq(Row(1, "ab   "), Row(2, "abcde")))
        val cached = spark.sessionState.catalog.getCachedTable(key)
        assert(cached != null)
        assert(cached.output.map(_.dataType) === Seq(IntegerType, StringType))
        checkAnswer(sql(s"SELECT * FROM $tableName"), Seq(Row(1, "ab   "), Row(2, "abcde")))
        assert(spark.sessionState.catalog.getCachedTable(key) eq cached)
      }
      withSQLConf(preserveCharType: _*) {
        val df = sql(s"SELECT c FROM $tableName")
        assert(df.schema.map(_.dataType) === Seq(CharType(5)))
        checkAnswer(df, Seq(Row("ab   "), Row("abcde")))
      }
    }
  }

  test("SPARK-62940: a DelegatingTable relation cached under first-class CHAR/VARCHAR typing is " +
    "read with STRING types at the default typing") {
    for ((name, firstClass) <- Seq(
        "preserve" -> preserveCharType, "standard semantics" -> standardSemantics)) {
      // A new location per typing, which keys a new cached relation.
      withTempPath { path =>
        val loc = path.getCanonicalPath
        val tableName = s"table_catalog.`$loc`.test_char_json"
        Seq(1 -> "ab", 2 -> "ab").toDF("id", "c").write.json(loc)
        withSQLConf(firstClass: _*) {
          val df = sql(s"SELECT c FROM $tableName")
          val key = cachedRelationKey(df)
          assert(df.schema.map(_.dataType) === Seq(CharType(5)), name)
          df.collect()
          assert(spark.sessionState.catalog.getCachedTable(key).output.map(_.dataType) ===
            Seq(IntegerType, CharType(5)), name)
        }
        withSQLConf(charAsString: _*) {
          val df = sql(s"SELECT c FROM $tableName")
          assert(df.schema.map(_.dataType) === Seq(StringType), name)
          checkAnswer(df, Seq(Row("ab   "), Row("ab   ")))
          checkAnswer(sql(s"SELECT id FROM $tableName WHERE c = 'ab'"), Seq(Row(1), Row(2)))
        }
      }
    }
  }

  test("SPARK-62940: table commands reach only the CACHE TABLE entries of the DelegatingTable " +
    "they name, not those of another one with the same last namespace segment and name") {
    withTempPath { path =>
      val base = path.getCanonicalPath
      def name(ns: String): String = s"table_catalog.`$base`.$ns.b.test_ns_json"
      Seq("a", "x").foreach(ns => Seq(ns).toDF("s").write.json(s"$base/$ns/b"))
      val (first, second) = (name("a"), name("x"))
      val cacheManager = spark.sharedState.cacheManager
      // The session catalog caches the relations of both tables under one name, so each table is
      // read in its own session.
      val other = spark.newSession()
      try {
        sql(s"CACHE TABLE $first")
        other.sql(s"CACHE TABLE $second")
        checkAnswer(spark.table(first), Row("a"))
        checkAnswer(other.table(second), Row("x"))
        // The v1 identifiers of the two tables are the same.
        val identifiers = Seq(spark.table(first), other.table(second)).map {
          _.queryExecution.analyzed.collectFirst {
            case LogicalRelationWithTable(_, Some(table)) => table.identifier
          }.get
        }
        assert(identifiers.distinct.size == 1, identifiers)

        sql(s"UNCACHE TABLE $first")
        assert(!spark.catalog.isCached(first))
        assert(other.catalog.isCached(second))

        sql(s"CACHE TABLE $first")
        val firstEntry = cacheManager.lookupCachedData(spark.table(first)).get
        val secondEntry = cacheManager.lookupCachedData(other.table(second)).get
        spark.catalog.refreshTable(first)
        // The refresh rebuilds the entry of the table it names only.
        assert(cacheManager.lookupCachedData(spark.table(first)).exists(_ ne firstEntry))
        assert(cacheManager.lookupCachedData(other.table(second)).exists(_ eq secondEntry))
        checkAnswer(other.table(second), Row("x"))
      } finally {
        cacheManager.clearCache()
      }
    }
  }
}

/**
 * A read-only [[TableCatalog]] that returns [[DelegatingTable]] for a small set of canned
 * table fixtures. Used to drive the data-source-table read path (file source + v2 provider)
 * through Spark's V1 data-source machinery. The table
 * `display_properties.test_display_properties` backs the V2 metadata-command test and is the
 * only table returned by `listTables`.
 */
class TestingDataSourceTableCatalog extends TableCatalog {
  override def loadTable(ident: Identifier): Table = ident.name() match {
    case "test_display_properties" =>
      val info = new TableInfo.Builder()
        .withSchema(new StructType().add("id", "long"))
        .withProperties(util.Map.of("persisted", "stored"))
        .withProvider("parquet")
        .withDisplayProperties(util.Map.of(
          "catalog-label", "catalog-value", "persisted", "display-value"))
        .build()
      new DelegatingTable(info, ident.toString)
    case "test_json" =>
      val info = new TableInfo.Builder()
        .withSchema(new StructType().add("col", "string"))
        .withProvider("json")
        .withLocation(ident.namespace().head)
        .withTableType(TableSummary.EXTERNAL_TABLE_TYPE)
        .build()
      new DelegatingTable(info, ident.toString)
    case "test_char_json" =>
      val info = new TableInfo.Builder()
        .withSchema(new StructType().add("id", IntegerType).add("c", CharType(5)))
        .withProvider("json")
        .withLocation(ident.namespace().head)
        .withTableType(TableSummary.EXTERNAL_TABLE_TYPE)
        .build()
      new DelegatingTable(info, ident.toString)
    case "test_ns_json" =>
      // The location spells the whole namespace, so tables whose namespaces share their last
      // segment read different data.
      val info = new TableInfo.Builder()
        .withSchema(new StructType().add("s", StringType))
        .withProvider("json")
        .withLocation(ident.namespace().mkString("/"))
        .withTableType(TableSummary.EXTERNAL_TABLE_TYPE)
        .build()
      new DelegatingTable(info, ident.toString)
    case "test_partitioned_json" =>
      val partitioning = LogicalExpressions.identity(LogicalExpressions.reference(Seq("c2")))
      val info = new TableInfo.Builder()
        .withSchema(new StructType().add("c1", "int").add("c2", "int"))
        .withProvider("json")
        .withLocation(ident.namespace().head)
        .withTableType(TableSummary.EXTERNAL_TABLE_TYPE)
        .withPartitions(Array(partitioning))
        .build()
      new DelegatingTable(info, ident.toString)
    case "test_v2" =>
      val info = new TableInfo.Builder()
        .withSchema(FakeV2Provider.schema)
        .withProvider(classOf[FakeV2Provider].getName)
        .build()
      new DelegatingTable(info, ident.toString)
    case _ => throw new NoSuchTableException(ident)
  }

  override def createTable(ident: Identifier, info: TableInfo): Table =
    throw new RuntimeException("shouldn't be called")
  override def alterTable(ident: Identifier, changes: TableChange*): Table =
    throw new RuntimeException("shouldn't be called")
  override def dropTable(ident: Identifier): Boolean =
    throw new RuntimeException("shouldn't be called")
  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit =
    throw new RuntimeException("shouldn't be called")
  override def listTables(namespace: Array[String]): Array[Identifier] = namespace match {
    case Array("display_properties") =>
      Array(Identifier.of(namespace, "test_display_properties"))
    case _ => throw new RuntimeException("shouldn't be called")
  }

  private var catalogName = ""
  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    catalogName = name
  }
  override def name(): String = catalogName
}
