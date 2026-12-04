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

import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.QueryTest.withQueryExecutionsCaptured
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.connector.catalog.{
  Aborted,
  Committed,
  Identifier,
  InMemoryRowLevelOperationTable,
  NameEqualityInMemoryRowLevelOperationTableCatalog,
  Table,
  TableContext,
  TableWritePrivilege,
  TimeTravel,
  Txn,
  TxnTableCatalog}
import org.apache.spark.sql.execution.{QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2Relation, V2TableRefreshUtil}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.PartitionOverwriteMode
import org.apache.spark.sql.sources
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.util.SchemaValidationMode.{ALLOW_NEW_FIELDS, PROHIBIT_CHANGES}
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class AppendDataTransactionSuite extends RowLevelOperationSuiteBase {

  private val targetLoadOption = "targetLoadOption"
  private val targetLoadValue = "loadValue"
  private val targetWriteOption = "targetWriteOption"
  private val targetWriteValue = "writeValue"
  private val targetOptionsClause =
    s"WITH (`$targetLoadOption` = '$targetLoadValue', " +
      s"`$targetWriteOption` = '$targetWriteValue')"

  private def assertTargetLoadAndWriteOptions(
      txn: Txn,
      expectedPrivileges: java.util.Set[TableWritePrivilege],
      minTargetLoads: Int = 1): Unit = {
    val targetLoads = txn.catalog.loadTableCalls.filter {
      case (context, _) => context.writePrivileges() == expectedPrivileges
    }
    assert(targetLoads.size >= minTargetLoads,
      s"expected at least $minTargetLoads target loads with write options")
    targetLoads.foreach { case (context, options) =>
      assert(context.writePrivileges() === expectedPrivileges)
      assert(options.get(targetLoadOption) === targetLoadValue)
      assert(options.asCaseSensitiveMap().containsKey(targetLoadOption))
      assert(options.get(targetWriteOption) === null)
      assert(options.size() === 1)
    }

    assert(table.lastWriteInfo != null, "the V2 table did not receive LogicalWriteInfo")
    assert(table.lastWriteInfo.options().get(targetLoadOption) === targetLoadValue)
    assert(table.lastWriteInfo.options().asCaseSensitiveMap().containsKey(targetLoadOption))
    assert(table.lastWriteInfo.options().get(targetWriteOption) === targetWriteValue)
  }

  test("SPARK-58389: transaction catalog honors time travel context") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }""")
    val pinnedVersion = catalog.loadTable(ident).version()
    catalog.pinTable(ident, "pinned")
    append("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 2, "salary": 200, "dep": "software" }""")
    assert(catalog.loadTable(ident).version() !== pinnedVersion)

    val txnCatalog = new TxnTableCatalog(catalog)
    val context = new TableContext(
      new TimeTravel.AsOfVersion("pinned"), java.util.Set.of[TableWritePrivilege]())
    val loaded = txnCatalog.loadTable(ident, context, CaseInsensitiveStringMap.empty())

    assert(loaded.version() === pinnedVersion)
  }

  test("writeTo append with transactional checks") {
    // create table with initial data
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    // create a source on top of itself that will be fully resolved and analyzed
    val sourceDF = spark.read.option("customReadOption", "customValue").table(tableNameAsString)
      .where("pk == 1")
      .select(col("pk") + 10 as "pk", col("salary"), col("dep"))
    sourceDF.queryExecution.assertAnalyzed()

    // append data using the DataFrame API
    val (txn, txnTables) = executeTransaction {
      sourceDF.writeTo(tableNameAsString)
        .option(targetLoadOption, targetLoadValue)
        .option(targetWriteOption, targetWriteValue)
        .append()
    }

    // check txn was properly committed and closed
    assert(txn.currentState === Committed)
    assert(txn.isClosed)
    assert(txnTables.size === 1)
    assert(table.version() === "2")
    val sourceLoads = txn.catalog.loadTableCalls.filter {
      case (context, _) => context.writePrivileges().isEmpty
    }
    assert(sourceLoads.nonEmpty, "transaction re-resolution did not reload the source")
    sourceLoads.foreach { case (context, options) =>
      assert(context.timeTravel().isEmpty)
      assert(context.writePrivileges().isEmpty)
      assert(options.isEmpty)
    }
    assertTargetLoadAndWriteOptions(txn, java.util.Set.of(TableWritePrivilege.INSERT))
    txn.catalog.loadTableCalls.filter {
      case (context, _) => !context.writePrivileges().isEmpty
    }.foreach { case (_, options) =>
      assert(options.get("customReadOption") === null)
    }
    assert(table.lastWriteInfo.options().get("customReadOption") === null)

    // check the source scan was tracked via the transaction catalog
    val targetTxnTable = txnTables(tableNameAsString)
    assert(targetTxnTable.scanEvents.size === 1)
    assert(targetTxnTable.scanEvents.flatten.exists {
      case sources.EqualTo("pk", 1) => true
      case _ => false
    })

    // check data was appended correctly
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr"),
        Row(2, 200, "software"),
        Row(11, 100, "hr"))) // appended
  }

  test("SQL INSERT INTO with transactional checks") {
    // create table with initial data
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    // SQL INSERT INTO using VALUES
    val (txn, txnTables) = executeTransaction {
      sql(s"INSERT INTO $tableNameAsString $targetOptionsClause " +
        "VALUES (3, 300, 'hr'), (4, 400, 'finance')")
    }

    // check txn was properly committed and closed
    assert(txn.currentState === Committed)
    assert(txn.isClosed)
    assert(table.version() === "2")

    // VALUES literal - No catalog tables were scanned
    assert(txnTables.isEmpty)
    assertTargetLoadAndWriteOptions(txn, java.util.Set.of(TableWritePrivilege.INSERT))

    // check data was inserted correctly
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr"),
        Row(2, 200, "software"),
        Row(3, 300, "hr"),
        Row(4, 400, "finance")))
  }

  test("SQL INSERT INTO with function-valued IDENTIFIER and transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }""")

    val baseTargetLoadCount = catalog.loadTableCalls.count {
      case (context, _) => !context.writePrivileges().isEmpty
    }
    val (txn, txnTables) = executeTransaction {
      sql(s"INSERT INTO IDENTIFIER(lower('$tableNameAsString')) $targetOptionsClause " +
        "VALUES (2, 200, 'software')")
    }

    assert(txn.currentState === Committed)
    assert(txn.isClosed)
    assert(txnTables.isEmpty)
    assert(catalog.loadTableCalls.count {
      case (context, _) => !context.writePrivileges().isEmpty
    } === baseTargetLoadCount)
    assertTargetLoadAndWriteOptions(txn, java.util.Set.of(TableWritePrivilege.INSERT))
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(Row(1, 100, "hr"), Row(2, 200, "software")))
  }

  for (isDynamic <- Seq(false, true))
  test(s"SQL INSERT OVERWRITE with transactional checks - isDynamic: $isDynamic") {
    // create table with initial data; table is partitioned by dep
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    val insertOverwrite = if (isDynamic) {
      // OverwritePartitionsDynamic
      s"""INSERT OVERWRITE $tableNameAsString $targetOptionsClause
         |SELECT pk + 10, salary, dep FROM $tableNameAsString WHERE dep = 'hr'
         |""".stripMargin
    } else {
      // OverwriteByExpression
      s"""INSERT OVERWRITE $tableNameAsString $targetOptionsClause
         |PARTITION (dep = 'hr')
         |SELECT pk + 10, salary FROM $tableNameAsString WHERE dep = 'hr'
         |""".stripMargin
    }

    val confValue = if (isDynamic) PartitionOverwriteMode.DYNAMIC else PartitionOverwriteMode.STATIC
    val (txn, txnTables) = withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> confValue.toString) {
      executeTransaction { sql(insertOverwrite) }
    }

    assert(txn.currentState === Committed)
    assert(txn.isClosed)
    assert(table.version() === "2")

    // the SELECT reads from the target table once with a dep='hr' filter
    assert(txnTables.size == 1)
    val targetTxnTable = txnTables(tableNameAsString)
    assert(targetTxnTable.scanEvents.size == 1)
    assert(targetTxnTable.scanEvents.flatten.exists {
      case sources.EqualTo("dep", "hr") => true
      case _ => false
    })
    assertTargetLoadAndWriteOptions(
      txn, java.util.Set.of(TableWritePrivilege.INSERT, TableWritePrivilege.DELETE))

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(2, 200, "software"),  // unchanged
        Row(11, 100, "hr"),       // overwritten
        Row(13, 300, "hr")))      // overwritten
  }

  test("writeTo overwrite with transactional checks") {
    // create table with initial data; table is partitioned by dep
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    // overwrite using a condition that covers the hr partition -> OverwriteByExpression
    val sourceDF = spark.createDataFrame(Seq((11, 999, "hr"), (12, 888, "hr"))).
      toDF("pk", "salary", "dep")

    val (txn, txnTables) = executeTransaction {
      sourceDF.writeTo(tableNameAsString)
        .option(targetLoadOption, targetLoadValue)
        .option(targetWriteOption, targetWriteValue)
        .overwrite(col("dep") === "hr")
    }

    assert(txn.currentState === Committed)
    assert(txn.isClosed)
    assert(table.version() === "2")

    // literal DataFrame source - no catalog tables were scanned
    assert(txnTables.isEmpty)
    assertTargetLoadAndWriteOptions(
      txn, java.util.Set.of(TableWritePrivilege.INSERT, TableWritePrivilege.DELETE))

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(2, 200, "software"),  // unchanged
        Row(11, 999, "hr"),       // overwrote hr partition
        Row(12, 888, "hr")))      // overwrote hr partition
  }

  test("writeTo overwritePartitions with transactional checks") {
    // create table with initial data; table is partitioned by dep
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    // overwrite partitions dynamically -> OverwritePartitionsDynamic
    val sourceDF = spark.createDataFrame(Seq((11, 999, "hr"), (12, 888, "hr"))).
      toDF("pk", "salary", "dep")

    val (txn, txnTables) = executeTransaction {
      sourceDF.writeTo(tableNameAsString)
        .option(targetLoadOption, targetLoadValue)
        .option(targetWriteOption, targetWriteValue)
        .overwritePartitions()
    }

    assert(txn.currentState === Committed)
    assert(txn.isClosed)
    assert(table.version() === "2")

    // literal DataFrame source - no catalog tables were scanned
    assert(txnTables.isEmpty)
    assertTargetLoadAndWriteOptions(
      txn, java.util.Set.of(TableWritePrivilege.INSERT, TableWritePrivilege.DELETE))

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(2, 200, "software"),  // unchanged
        Row(11, 999, "hr"),       // overwrote hr partition
        Row(12, 888, "hr")))      // overwrote hr partition
  }

  test("SQL INSERT INTO SELECT with transactional checks") {
    // create table with initial data
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    // SQL INSERT INTO using SELECT from the same table (self-insert)
    val (txn, txnTables) = executeTransaction {
      sql(s"""INSERT INTO $tableNameAsString
             |SELECT pk + 10, salary, dep FROM $tableNameAsString WHERE dep = 'hr'
             |""".stripMargin)
    }

    // check txn was properly committed and closed
    assert(txn.currentState === Committed)
    assert(txn.isClosed)
    assert(table.version() === "2")

    // the SELECT reads from the target table once with a dep='hr' filter
    assert(txnTables.size === 1)
    val targetTxnTable = txnTables(tableNameAsString)
    assert(targetTxnTable.scanEvents.size === 1)
    assert(targetTxnTable.scanEvents.flatten.exists {
      case sources.EqualTo("dep", "hr") => true
      case _ => false
    })

    // check data was inserted correctly
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr"),
        Row(2, 200, "software"),
        Row(3, 300, "hr"),
        Row(11, 100, "hr"), // inserted from pk=1
        Row(13, 300, "hr"))) // inserted from pk=3
  }

  test("SQL INSERT INTO SELECT with subquery on source table and transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 500, 'hr'), (3, 600, 'software')")

    // INSERT using a subquery that reads from the target to filter source rows
    // both tables are scanned through the transaction catalog
    val (txn, txnTables) = executeTransaction {
      sql(
        s"""INSERT INTO $tableNameAsString
           |SELECT pk + 10, salary, dep FROM $sourceNameAsString
           |WHERE pk IN (SELECT pk FROM $tableNameAsString WHERE dep = 'hr')
           |""".stripMargin)
    }

    assert(txn.currentState === Committed)
    assert(txn.isClosed)
    assert(txnTables.size === 2)
    assert(table.version() === "2")

    // target was scanned via the transaction catalog (IN subquery) once with dep='hr' filter
    val targetTxnTable = txnTables(tableNameAsString)
    assert(targetTxnTable.scanEvents.size === 1)
    assert(targetTxnTable.scanEvents.flatten.exists {
      case sources.EqualTo("dep", "hr") => true
      case _ => false
    })

    // source was scanned via the transaction catalog exactly once (no filter)
    val sourceTxnTable = txnTables(sourceNameAsString)
    assert(sourceTxnTable.scanEvents.size === 1)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr"),
        Row(2, 200, "software"),
        Row(11, 500, "hr"))) // inserted: source pk=1 matched target hr row
  }

  test("SQL INSERT INTO SELECT with CTE and transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 500, 'hr'), (3, 600, 'software')")

    // CTE reads from target; INSERT selects from source filtered by the CTE result
    // both tables are scanned through the transaction catalog
    val (txn, txnTables) = executeTransaction {
      sql(
        s"""WITH hr_pks AS (SELECT pk FROM $tableNameAsString WHERE dep = 'hr')
           |INSERT INTO $tableNameAsString
           |SELECT pk + 10, salary, dep FROM $sourceNameAsString
           |WHERE pk IN (SELECT pk FROM hr_pks)
           |""".stripMargin)
    }

    assert(txn.currentState === Committed)
    assert(txn.isClosed)
    assert(txnTables.size === 2)
    assert(table.version() === "2")

    // target was scanned via the transaction catalog (CTE) once with dep='hr' filter
    val targetTxnTable = txnTables(tableNameAsString)
    assert(targetTxnTable.scanEvents.size === 1)
    assert(targetTxnTable.scanEvents.flatten.exists {
      case sources.EqualTo("dep", "hr") => true
      case _ => false
    })

    // source was scanned via the transaction catalog exactly once (no filter)
    val sourceTxnTable = txnTables(sourceNameAsString)
    assert(sourceTxnTable.scanEvents.size === 1)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr"),
        Row(2, 200, "software"),
        Row(11, 500, "hr"))) // inserted: source pk=1 matched target hr row via CTE
  }

  test("SQL INSERT with analysis failure and transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    val e = intercept[AnalysisException] {
      sql(s"INSERT INTO $tableNameAsString SELECT nonexistent_col FROM $tableNameAsString")
    }

    assert(e.getMessage.contains("nonexistent_col"))
    assert(catalog.lastTransaction.currentState === Aborted)
    assert(catalog.lastTransaction.isClosed)
  }

  for (isDynamic <- Seq(false, true))
  test(s"SQL INSERT OVERWRITE with analysis failure and transactional checks" +
      s"isDynamic: $isDynamic") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    val insertOverwrite = if (isDynamic) {
      s"""INSERT OVERWRITE $tableNameAsString
         |SELECT nonexistent_col, salary, dep FROM $tableNameAsString WHERE dep = 'hr'
         |""".stripMargin
    } else {
      s"""INSERT OVERWRITE $tableNameAsString
         |PARTITION (dep = 'hr')
         |SELECT nonexistent_col FROM $tableNameAsString WHERE dep = 'hr'
         |""".stripMargin
    }

    val confValue = if (isDynamic) PartitionOverwriteMode.DYNAMIC else PartitionOverwriteMode.STATIC
    val e = withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> confValue.toString) {
      intercept[AnalysisException] { sql(insertOverwrite) }
    }

    assert(e.getMessage.contains("nonexistent_col"))
    assert(catalog.lastTransaction.currentState === Aborted)
    assert(catalog.lastTransaction.isClosed)
  }

  test("EXPLAIN INSERT SQL with transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    sql(s"EXPLAIN INSERT INTO $tableNameAsString VALUES (3, 300, 'hr')")

    // EXPLAIN should not start a transaction
    assert(catalog.transaction === null)

    // INSERT was not executed; data is unchanged
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr"),
        Row(2, 200, "software")))
  }

  test("SQL INSERT WITH SCHEMA EVOLUTION adds new column with transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    sql(
      s"""CREATE TABLE $sourceNameAsString
         |(pk INT NOT NULL, salary INT, dep STRING, active BOOLEAN)""".stripMargin)
    sql(s"INSERT INTO $sourceNameAsString VALUES (3, 300, 'hr', true), (4, 400, 'software', false)")

    val (txn, txnTables) = executeTransaction {
      sql(s"INSERT WITH SCHEMA EVOLUTION INTO $tableNameAsString $targetOptionsClause " +
        s"SELECT * FROM $sourceNameAsString")
    }

    assert(txn.currentState === Committed)
    assert(txn.isClosed)

    // the new column must be visible in the committed delegate's schema
    assert(table.schema.fieldNames.toSeq === Seq("pk", "salary", "dep", "active"))
    assertTargetLoadAndWriteOptions(
      txn, java.util.Set.of(TableWritePrivilege.INSERT), minTargetLoads = 2)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr", null),      // pre-existing rows: active is null
        Row(2, 200, "software", null),
        Row(3, 300, "hr", true),      // inserted with active
        Row(4, 400, "software", false)))
  }

  for (isDynamic <- Seq(false, true))
  test(s"SQL INSERT OVERWRITE WITH SCHEMA EVOLUTION adds new column with transactional checks " +
      s"isDynamic: $isDynamic") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    sql(
      s"""CREATE TABLE $sourceNameAsString
         |(pk INT NOT NULL, salary INT, dep STRING, active BOOLEAN)""".stripMargin)
    sql(s"INSERT INTO $sourceNameAsString VALUES (11, 999, 'hr', true), (12, 888, 'hr', false)")

    val insertOverwrite = if (isDynamic) {
      s"""INSERT WITH SCHEMA EVOLUTION OVERWRITE TABLE $tableNameAsString
         |SELECT * FROM $sourceNameAsString
         |""".stripMargin
    } else {
      s"""INSERT WITH SCHEMA EVOLUTION OVERWRITE TABLE $tableNameAsString
         |PARTITION (dep = 'hr')
         |SELECT pk, salary, active FROM $sourceNameAsString
         |""".stripMargin
    }

    val confValue = if (isDynamic) PartitionOverwriteMode.DYNAMIC else PartitionOverwriteMode.STATIC
    val (txn, _) = withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> confValue.toString) {
      executeTransaction { sql(insertOverwrite) }
    }

    assert(txn.currentState === Committed)
    assert(txn.isClosed)

    // the new column must be visible in the committed delegate's schema
    assert(table.schema.fieldNames.contains("active"))

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(2, 200, "software", null), // unchanged (different partition)
        Row(11, 999, "hr", true),      // overwrote hr partition
        Row(12, 888, "hr", false)))
  }

  test("SQL INSERT WITH SCHEMA EVOLUTION analysis failure aborts transaction") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    sql(
      s"""CREATE TABLE $sourceNameAsString
         |(pk INT NOT NULL, salary INT, dep STRING, active BOOLEAN)""".stripMargin)

    val e = intercept[AnalysisException] {
      sql(
        s"""INSERT WITH SCHEMA EVOLUTION INTO $tableNameAsString
           |SELECT nonexistent_col FROM $sourceNameAsString
           |""".stripMargin)
    }

    assert(e.getMessage.contains("nonexistent_col"))
    assert(catalog.lastTransaction.currentState === Aborted)
    assert(catalog.lastTransaction.isClosed)
    // schema must be unchanged after the aborted transaction
    assert(table.schema.fieldNames.toSeq === Seq("pk", "salary", "dep"))
  }

  // Shared relation cache tests. A whole-table cache entry for the source must not replace the
  // source table instance the transaction catalog loaded during analysis. Cached data can still
  // be reused later, when the connector accepts the cached scans through `registerScans`.

  private val sourceIdent: Identifier = Identifier.of(namespace, "source_table")

  private def sourceTable: InMemoryRowLevelOperationTable =
    catalog.liveTable(sourceIdent).asInstanceOf[InMemoryRowLevelOperationTable]

  // Creates target and source tables and caches the whole source table. The test catalog
  // compares equal to its transaction catalog by name, so the cache entry is visible to the
  // shared relation cache lookup inside a transaction.
  private def withCachedSource(f: DataFrame => Unit): Unit = {
    spark.conf.set(
      "spark.sql.catalog.cat",
      classOf[NameEqualityInMemoryRowLevelOperationTableCatalog].getName)
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }""")
    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (10, 1000, 'hr'), (20, 2000, 'software')")
    val cachedSource = spark.table(sourceNameAsString)
    try {
      cachedSource.cache()
      cachedSource.count()
      f(cachedSource)
    } finally {
      spark.catalog.clearCache()
    }
  }

  private def cachedTable(cachedSource: DataFrame): Table = {
    val cachedData = spark.sharedState.cacheManager.lookupCachedData(
      spark, cachedSource.queryExecution.analyzed)
    assert(cachedData.isDefined, "the source should be cached")
    val tables = sourceRelations(cachedData.get.plan).map(_.table)
    assert(tables.size === 1)
    tables.head
  }

  private def sourceRelations(plan: LogicalPlan): Seq[DataSourceV2Relation] = {
    plan.collectWithSubqueries {
      case r: DataSourceV2Relation if r.identifier.contains(sourceIdent) => r
    }
  }

  private def sourceScanTables(plan: SparkPlan): Seq[Table] = {
    collectWithSubqueries(plan) {
      case b: BatchScanExec if b.table.name == sourceNameAsString => b.table
    }
  }

  private def cachedScans(plan: SparkPlan): Seq[InMemoryTableScanExec] = {
    collectWithSubqueries(plan) { case s: InMemoryTableScanExec => s }
  }

  private def insertFromSource(): (Txn, QueryExecution) = {
    val qes = withQueryExecutionsCaptured(spark) {
      sql(s"INSERT INTO $tableNameAsString SELECT * FROM $sourceNameAsString")
    }
    assert(qes.size === 1, s"expected one query execution, got ${qes.size}")
    val txn = catalog.lastTransaction
    assert(txn.currentState === Committed)
    assert(txn.isClosed)
    (txn, qes.head)
  }

  private def assertAnalyzedSourceIsTransactionTable(txn: Txn, qe: QueryExecution): Unit = {
    val txnSource = txn.catalog.txnTables(sourceIdent)
    val relations = sourceRelations(qe.analyzed)
    assert(relations.nonEmpty, s"no source relation in:\n${qe.analyzed}")
    relations.foreach { r =>
      assert(r.table eq txnSource,
        s"analysis replaced the transaction's source table with ${r.table}")
      assert(r.catalog.exists(_ eq txn.catalog))
    }
  }

  private def checkInsertedRows(): Unit = {
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr"),
        Row(10, 1000, "hr"),
        Row(20, 2000, "software")))
  }

  test("shared relation cache: nontransactional read reuses the cached relation") {
    withCachedSource { cachedSource =>
      val expectedTable = cachedTable(cachedSource)
      val df = sql(s"SELECT * FROM $sourceNameAsString")
      val relations = sourceRelations(df.queryExecution.analyzed)
      assert(relations.size === 1)
      assert(relations.head.table eq expectedTable,
        "a nontransactional read should reuse the cached relation's table")
      assert(cachedScans(df.queryExecution.executedPlan).nonEmpty)
      checkAnswer(df, Seq(Row(10, 1000, "hr"), Row(20, 2000, "software")))
    }
  }

  test("shared relation cache: transaction reuses relations from another catalog") {
    withSQLConf(
      "spark.sql.catalog.other" ->
        classOf[NameEqualityInMemoryRowLevelOperationTableCatalog].getName) {
      withCachedSource { _ =>
        val otherSource = "other.ns1.source_table"
        withTable(otherSource) {
          sql(s"CREATE TABLE $otherSource (pk INT NOT NULL, salary INT, dep STRING)")
          sql(s"INSERT INTO $otherSource VALUES (30, 3000, 'finance')")
          val cachedOther = spark.table(otherSource)
          cachedOther.cache()
          cachedOther.count()
          val expectedTable = cachedOther.queryExecution.analyzed.collect {
            case r: DataSourceV2Relation => r.table
          }.head

          // Make a catalog reload distinguishable from reuse during both analysis and refresh.
          val otherCatalog = spark.sessionState.catalogManager.catalog("other")
            .asInstanceOf[NameEqualityInMemoryRowLevelOperationTableCatalog]
          val liveOther = otherCatalog.liveTable(sourceIdent)
            .asInstanceOf[InMemoryRowLevelOperationTable]
          liveOther.increaseVersion()

          val qes = withQueryExecutionsCaptured(spark) {
            sql(s"INSERT INTO $tableNameAsString " +
              s"SELECT * FROM $sourceNameAsString UNION ALL SELECT * FROM $otherSource")
          }
          assert(qes.size === 1)
          val qe = qes.head
          val txn = catalog.lastTransaction
          assert(txn.currentState === Committed)
          val txnSource = txn.catalog.txnTables(sourceIdent)
          val txnRelations = sourceRelations(qe.analyzed).filter(
            _.catalog.exists(_.name() == "cat"))
          assert(txnRelations.nonEmpty)
          txnRelations.foreach(r => assert(r.table eq txnSource))

          Seq(qe.analyzed, qe.tableVersionsRefreshed).foreach { plan =>
            val otherRelations = plan.collectWithSubqueries {
              case r: DataSourceV2Relation if r.catalog.exists(_.name() == "other") => r
            }
            assert(otherRelations.size === 1)
            assert(otherRelations.head.table eq expectedTable,
              "another catalog's relation should retain shared cache reuse")
          }
          // An uncached table outside the transaction must still refresh to its current version.
          cachedOther.unpersist()
          liveOther.increaseVersion()
          val refreshed = V2TableRefreshUtil.refresh(
            spark, qe.analyzed, versionedOnly = true,
            transaction = Some(txn))
          val refreshedOther = refreshed.collectWithSubqueries {
            case r: DataSourceV2Relation if r.catalog.exists(_.name() == "other") => r.table
          }
          assert(refreshedOther.size === 1)
          assert(refreshedOther.head.version() === liveOther.version())
          assert(refreshedOther.head.version() !== expectedTable.version())
          sourceRelations(refreshed).filter(_.catalog.exists(_.name() == "cat"))
            .foreach(r => assert(r.table eq txnSource))

          checkAnswer(
            sql(s"SELECT * FROM $tableNameAsString"),
            Seq(Row(1, 100, "hr"), Row(10, 1000, "hr"), Row(20, 2000, "software"),
              Row(30, 3000, "finance")))
        }
      }
    }
  }

  test("table refresh leaves transaction catalog relations unchanged") {
    withCachedSource { _ =>
      val plan = spark.sessionState.sqlParser.parsePlan(
        s"INSERT INTO $tableNameAsString SELECT * FROM $sourceNameAsString")
      val write = spark.sessionState.executePlan(plan).analyzed
      val qe = spark.sessionState.executePlan(write)
      val relations = sourceRelations(qe.analyzed)
      val txn = catalog.transaction
      assert(txn != null, "analysis should have started a transaction")
      try {
        assert(!txn.isClosed)
        assertAnalyzedSourceIsTransactionTable(txn, qe)
        val loadsBeforeRefresh = txn.catalog.loadTableCalls.toList

        Seq(ALLOW_NEW_FIELDS, PROHIBIT_CHANGES).foreach { mode =>
          relations.foreach { relation =>
            val refreshed = V2TableRefreshUtil.refresh(
              spark, relation, versionedOnly = false, schemaValidationMode = mode,
              transaction = Some(txn))
            assert(refreshed eq relation, "refresh must preserve the pinned relation unchanged")
            assert(txn.catalog.loadTableCalls.toList === loadsBeforeRefresh,
              "refresh must not reload a table from the transaction catalog")
          }
        }
      } finally {
        txn.abort()
        txn.close()
      }
    }
  }

  test("shared relation cache: transaction keeps its newer source snapshot") {
    withCachedSource { cachedSource =>
      val cachedVersion = cachedTable(cachedSource).version()
      // Bump the version directly to simulate an out-of-band commit. A Spark-side write would
      // refresh the cache entry and defeat the test.
      sourceTable.increaseVersion()
      assert(sourceTable.version() !== cachedVersion)

      val (txn, qe) = insertFromSource()

      val txnSource = txn.catalog.txnTables(sourceIdent)
      assert(txnSource.version() === sourceTable.version())
      assertAnalyzedSourceIsTransactionTable(txn, qe)
      // The stale cached data does not match the transaction's snapshot, so it is not offered
      // to the connector and the source is scanned through the transaction's table.
      assert(cachedScans(qe.executedPlan).isEmpty)
      assert(txn.registeredScans.isEmpty)
      val scanTables = sourceScanTables(qe.executedPlan)
      assert(scanTables.nonEmpty)
      scanTables.foreach(t => assert(t eq txnSource, s"the source was scanned through $t"))
      checkInsertedRows()
    }
  }

  test("shared relation cache: transaction keeps its source table at the cached version") {
    withCachedSource { cachedSource =>
      val cachedVersion = cachedTable(cachedSource).version()
      assert(sourceTable.version() === cachedVersion)

      val (txn, qe) = insertFromSource()

      val txnSource = txn.catalog.txnTables(sourceIdent)
      assert(txnSource.version() === cachedVersion)
      assertAnalyzedSourceIsTransactionTable(txn, qe)
      // The connector accepts the cached scans, so the cached data is still reused and the
      // read is recorded against the transaction's source table.
      assert(cachedScans(qe.executedPlan).nonEmpty)
      assert(sourceScanTables(qe.executedPlan).isEmpty)
      assert(txn.registeredScans.nonEmpty)
      assert(txnSource.scanEvents.nonEmpty)
      checkInsertedRows()
    }
  }

  test("shared relation cache: rejected cached scans fall back to the transaction table") {
    withCachedSource { cachedSource =>
      val cachedVersion = cachedTable(cachedSource).version()
      catalog.nextTxnRejectRegisteredScansAttempt = true

      val (txn, qe) = insertFromSource()

      val txnSource = txn.catalog.txnTables(sourceIdent)
      assert(txnSource.version() === cachedVersion)
      assertAnalyzedSourceIsTransactionTable(txn, qe)
      assert(cachedScans(qe.executedPlan).isEmpty)
      assert(txn.registeredScans.isEmpty)
      val scanTables = sourceScanTables(qe.executedPlan)
      assert(scanTables.nonEmpty)
      scanTables.foreach(t => assert(t eq txnSource, s"the source was scanned through $t"))
      checkInsertedRows()
    }
  }
}
