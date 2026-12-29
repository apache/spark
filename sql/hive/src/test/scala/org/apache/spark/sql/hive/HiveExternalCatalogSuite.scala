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

import org.apache.hadoop.conf.Configuration
import org.apache.logging.log4j.Level

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog._
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.execution.QueryExecutionException
import org.apache.spark.sql.execution.command.DDLUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DoubleType, IntegerType, MapType, StringType, StructField, StructType, TimestampLTZNanosType, TimestampNTZNanosType, VectorDataType}

/**
 * Test suite for the [[HiveExternalCatalog]].
 */
class HiveExternalCatalogSuite extends ExternalCatalogSuite with SQLHelper {

  private val externalCatalog: HiveExternalCatalog = {
    val catalog = new HiveExternalCatalog(new SparkConf, new Configuration)
    catalog.client.reset()
    catalog
  }

  protected override val utils: CatalogTestUtils = new CatalogTestUtils {
    override val tableInputFormat: String = "org.apache.hadoop.mapred.SequenceFileInputFormat"
    override val tableOutputFormat: String = "org.apache.hadoop.mapred.SequenceFileOutputFormat"
    override def newEmptyCatalog(): ExternalCatalog = externalCatalog
    override val defaultProvider: String = "hive"
  }

  protected override def resetState(): Unit = {
    externalCatalog.client.reset()
  }

  import utils._

  test("SPARK-18647: do not put provider in table properties for Hive serde table") {
    val catalog = newBasicCatalog()
    val hiveTable = CatalogTable(
      identifier = TableIdentifier("hive_tbl", Some("db1")),
      tableType = CatalogTableType.MANAGED,
      storage = storageFormat,
      schema = new StructType().add("col1", "int").add("col2", "string"),
      provider = Some("hive"))
    catalog.createTable(hiveTable, ignoreIfExists = false)

    val rawTable = externalCatalog.client.getTable("db1", "hive_tbl")
    assert(!rawTable.properties.contains(HiveExternalCatalog.DATASOURCE_PROVIDER))
    assert(DDLUtils.isHiveTable(externalCatalog.getTable("db1", "hive_tbl")))
  }

  Seq("parquet", "hive").foreach { format =>
    test(s"Partition columns should be put at the end of table schema for the format $format") {
      val catalog = newBasicCatalog()
      val newSchema = new StructType()
        .add("col1", "int")
        .add("col2", "string")
        .add("partCol1", "int")
        .add("partCol2", "string")
      val table = CatalogTable(
        identifier = TableIdentifier("tbl", Some("db1")),
        tableType = CatalogTableType.MANAGED,
        storage = CatalogStorageFormat.empty,
        schema = new StructType()
          .add("col1", "int")
          .add("partCol1", "int")
          .add("partCol2", "string")
          .add("col2", "string"),
        provider = Some(format),
        partitionColumnNames = Seq("partCol1", "partCol2"))
      catalog.createTable(table, ignoreIfExists = false)

      val restoredTable = externalCatalog.getTable("db1", "tbl")
      assert(restoredTable.schema == newSchema)
    }
  }

  test("SPARK-22306: alter table schema should not erase the bucketing metadata at hive side") {
    val catalog = newBasicCatalog()
    externalCatalog.client.runSqlHive(
      """
        |CREATE TABLE db1.t(a string, b string)
        |CLUSTERED BY (a, b) SORTED BY (a, b) INTO 10 BUCKETS
        |STORED AS PARQUET
      """.stripMargin)

    val newSchema = new StructType().add("a", "string").add("b", "string").add("c", "string")
    catalog.alterTableSchema("db1", "t", newSchema)

    assert(catalog.getTable("db1", "t").schema == newSchema)
    val bucketString = externalCatalog.client.runSqlHive("DESC FORMATTED db1.t")
      .filter(_.contains("Num Buckets")).head
    assert(bucketString.contains("10"))
  }

  test("SPARK-30050: analyze/rename table should not erase the bucketing metadata at hive side") {
    val catalog = newBasicCatalog()
    externalCatalog.client.runSqlHive(
      """
        |CREATE TABLE db1.t(a string, b string)
        |CLUSTERED BY (a, b) SORTED BY (a, b) INTO 10 BUCKETS
        |STORED AS PARQUET
      """.stripMargin)

    val bucketString1 = externalCatalog.client.runSqlHive("DESC FORMATTED db1.t")
      .filter(_.contains("Num Buckets")).head
    assert(bucketString1.contains("10"))

    catalog.alterTableStats("db1", "t", None)

    val bucketString2 = externalCatalog.client.runSqlHive("DESC FORMATTED db1.t")
      .filter(_.contains("Num Buckets")).head
    assert(bucketString2.contains("10"))

    catalog.renameTable("db1", "t", "t2")

    val bucketString3 = externalCatalog.client.runSqlHive("DESC FORMATTED db1.t2")
      .filter(_.contains("Num Buckets")).head
    assert(bucketString3.contains("10"))
  }

  test("SPARK-23001: NullPointerException when running desc database") {
    val catalog = newBasicCatalog()
    catalog.createDatabase(newDb("dbWithNullDesc").copy(description = null), ignoreIfExists = false)
    assert(catalog.getDatabase("dbWithNullDesc").description == "")
  }

  test("SPARK-29498 CatalogTable to HiveTable should not change the table's ownership") {
    val catalog = newBasicCatalog()
    val owner = "SPARK-29498"
    val hiveTable = CatalogTable(
      identifier = TableIdentifier("spark_29498", Some("db1")),
      tableType = CatalogTableType.MANAGED,
      storage = storageFormat,
      owner = owner,
      schema = new StructType().add("i", "int"),
      provider = Some("hive"))

    catalog.createTable(hiveTable, ignoreIfExists = false)
    assert(catalog.getTable("db1", "spark_29498").owner === owner)
  }

  test("SPARK-30868 throw an exception if HiveClient#runSqlHive fails") {
    val client = externalCatalog.client
    // test add jars which doesn't exists
    val jarPath = "file:///tmp/not_exists.jar"
    assertThrows[QueryExecutionException](client.runSqlHive(s"ADD JAR $jarPath"))

    // test change to the database which doesn't exists
    assertThrows[QueryExecutionException](client.runSqlHive(
      s"use db_not_exists"))

    // test create hive table failed with unsupported into type
    assertThrows[QueryExecutionException](client.runSqlHive(
      s"CREATE TABLE t(n into)"))

    // test desc table failed with wrong `FORMATED` keyword
    assertThrows[QueryExecutionException](client.runSqlHive(
      s"DESC FORMATED t"))

    // test wrong insert query
    assertThrows[QueryExecutionException](client.runSqlHive(
      "INSERT overwrite directory \"fs://localhost/tmp\" select 1 as a"))
  }

  test("SPARK-31061: alterTable should be able to change table provider/hive") {
    val catalog = newBasicCatalog()
    Seq("parquet", "hive").foreach( provider => {
      val tableDDL = CatalogTable(
        identifier = TableIdentifier("parq_tbl", Some("db1")),
        tableType = CatalogTableType.MANAGED,
        storage = storageFormat,
        schema = new StructType().add("col1", "int"),
        provider = Some(provider))
      catalog.dropTable("db1", "parq_tbl", true, true)
      catalog.createTable(tableDDL, ignoreIfExists = false)

      val rawTable = externalCatalog.getTable("db1", "parq_tbl")
      assert(rawTable.provider === Some(provider))

      val fooTable = rawTable.copy(provider = Some("foo"))
      catalog.alterTable(fooTable)
      val alteredTable = externalCatalog.getTable("db1", "parq_tbl")
      assert(alteredTable.provider === Some("foo"))
    })
  }

  test("write collated strings as regular strings in hive - but read them back as collated") {
    val catalog = newBasicCatalog()
    val tableName = "collation_tbl"
    val columnName = "col1"

    val collationsSchema = StructType(Seq(
      StructField(columnName, StringType("UNICODE"))
    ))
    val noCollationsSchema = StructType(Seq(
      StructField(columnName, StringType)
    ))

    val tableDDL = CatalogTable(
      identifier = TableIdentifier(tableName, Some("db1")),
      tableType = CatalogTableType.MANAGED,
      storage = storageFormat,
      schema = collationsSchema,
      provider = Some("hive"))

    catalog.createTable(tableDDL, ignoreIfExists = false)

    val rawTable = externalCatalog.getRawTable("db1", tableName)
    assert(DataTypeUtils.sameType(rawTable.schema, noCollationsSchema))

    val readBackTable = externalCatalog.getTable("db1", tableName)
    assert(DataTypeUtils.sameType(readBackTable.schema, collationsSchema))

    // perform alter table
    val newSchema = StructType(Seq(
      StructField("col1", StringType("UTF8_LCASE"))
    ))
    catalog.alterTableSchema("db1", tableName, newSchema)

    val alteredRawTable = externalCatalog.getRawTable("db1", tableName)
    assert(DataTypeUtils.sameType(alteredRawTable.schema, noCollationsSchema))

    val alteredTable = externalCatalog.getTable("db1", tableName)
    assert(DataTypeUtils.sameType(alteredTable.schema, newSchema))
  }

  test("SPARK-57835: restore a persisted nanos-typed table when the preview flag is off") {
    val catalog = newBasicCatalog()
    val tableName = "nanos_tbl"

    // Nanos types are not Hive-compatible (SPARK-57831), so a datasource table persists an empty
    // schema in the metastore and the real schema as JSON in the table properties. The table is
    // created with the preview flag on (the test default via Utils.isTesting).
    val nanosSchema = StructType(Seq(
      StructField("id", IntegerType),
      StructField("ntz", TimestampNTZNanosType(9)),
      StructField("ltz", TimestampLTZNanosType(7))))

    val tableDDL = CatalogTable(
      identifier = TableIdentifier(tableName, Some("db1")),
      tableType = CatalogTableType.MANAGED,
      storage = storageFormat,
      schema = nanosSchema,
      provider = Some("parquet"))

    catalog.createTable(tableDDL, ignoreIfExists = false)

    // Because nanos types are not Hive-compatible, the metastore-visible (raw) schema is the
    // placeholder EMPTY_DATA_SCHEMA; the true schema lives in the Spark-specific table properties.
    val rawTable = externalCatalog.getRawTable("db1", tableName)
    assert(rawTable.schema == HiveExternalCatalog.EMPTY_DATA_SCHEMA)

    // Read-through policy (SPARK-57835): with the preview flag off, catalog restoration must still
    // reconstruct the persisted nanos schema so the table remains describable and droppable.
    // Before this change getTable threw FEATURE_NOT_ENABLED here.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
      val restored = externalCatalog.getTable("db1", tableName)
      assert(DataTypeUtils.sameType(restored.schema, nanosSchema))
      // The restored nanos columns render with their precision (used by DESCRIBE / SHOW CREATE).
      assert(restored.schema("ntz").dataType === TimestampNTZNanosType(9))
      assert(restored.schema("ltz").dataType === TimestampLTZNanosType(7))
    }

    // And it still round-trips with the flag on.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      assert(DataTypeUtils.sameType(
        externalCatalog.getTable("db1", tableName).schema, nanosSchema))
    }
  }

  test("SPARK-62978: nested VECTOR uses Spark-specific metadata but a numeric ARRAY does not") {
    val catalog = newBasicCatalog()
    val samples = new StructType().add("samples", ArrayType(DoubleType))
    val vector = VectorDataType(DoubleType, 8)
    val nested = MapType(StringType, ArrayType(vector, containsNull = false),
      valueContainsNull = false)
    val schema = samples.add("points", nested, nullable = false)
    val table = CatalogTable(
      identifier = TableIdentifier("vectors", Some("db1")),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      schema = schema,
      provider = Some("parquet"))

    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      catalog.createTable(table, ignoreIfExists = false)
      catalog.createTable(table.copy(
        identifier = TableIdentifier("arrays", Some("db1")),
        schema = samples), ignoreIfExists = false)
      assert(externalCatalog.getRawTable("db1", "arrays").schema == samples)
      assert(externalCatalog.getRawTable("db1", "vectors").schema ==
        HiveExternalCatalog.EMPTY_DATA_SCHEMA)
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      assert(catalog.getTable("db1", "vectors").schema == schema)
      assert(catalog.getTable("db1", "arrays").schema == samples)
    }
    assert(!HiveExternalCatalog.isHiveCompatibleDataType(nested))
  }

  test("SPARK-50137: Avoid fallback to Hive-incompatible ways on thrift exception") {
    val hadoopConf = new Configuration()
    // Use an unavailable uri to mock client connection timeout.
    hadoopConf.set("hive.metastore.uris", "thrift://192.0.2.1:9083")
    hadoopConf.set("hive.metastore.client.connection.timeout", "1s")
    // Dummy HiveExternalCatalog to mock that the hive client is still available
    // when checking database and table.
    val catalog = new HiveExternalCatalog(new SparkConf, hadoopConf) {
      override def requireDbExists(db: String): Unit = {}
      override def tableExists(db: String, table: String): Boolean = false
    }
    val logAppender = new LogAppender()
    withLogAppender(logAppender, level = Some(Level.WARN)) {
      val table = CatalogTable(
        identifier = TableIdentifier("tbl", Some("default")),
        tableType = CatalogTableType.EXTERNAL,
        storage = storageFormat.copy(locationUri = Some(newUriForDatabase())),
        schema = new StructType()
            .add("col1", "string"),
        provider = Some("parquet"))
      intercept[Throwable] {
        catalog.createTable(table, ignoreIfExists = false)
      }
    }
    assert(!logAppender.loggingEvents.map(_.getMessage.getFormattedMessage).contains(
      "Could not persist `default`.`tbl` in a Hive compatible way. " +
      "Persisting it into Hive metastore in Spark SQL specific format."))
  }
}
