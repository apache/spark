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

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.QueryTest.withQueryExecutionsCaptured
import org.apache.spark.sql.connector.catalog.{
  Aborted,
  Committed,
  InMemoryBaseTable,
  TableContext,
  TableWritePrivilege,
  TimeTravel,
  Txn,
  TxnTableCatalog}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.PartitionOverwriteMode
import org.apache.spark.sql.sources
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class AppendDataTransactionSuite extends RowLevelOperationSuiteBase {

  for (survivingScan <- Seq(true, false); rejectScans <- Seq(true, false)) {
    test(s"cached append source retains AQE-eliminated scans: " +
        s"survivingScan=$survivingScan, rejectScans=$rejectScans") {
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.SHUFFLE_PARTITIONS.key -> "2",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
          """{ "pk": 1, "salary": 100, "dep": "hr" }""")

        val antiJoin =
          s"""SELECT /*+ MERGE(s, t) */ s.pk, s.salary, s.dep
             |FROM VALUES (2, 200, 'hr') AS s(pk, salary, dep)
             |LEFT ANTI JOIN (
             |  SELECT * FROM $tableNameAsString WHERE length(dep) = 99
             |) t ON s.pk = t.pk
             |""".stripMargin
        val source = if (survivingScan) {
          sql(s"""$antiJoin
                 |UNION ALL
                 |SELECT pk + 10, salary, dep FROM $tableNameAsString WHERE pk = 1
                 |""".stripMargin)
        } else {
          sql(antiJoin)
        }
        val expected = Seq(Row(2, 200, "hr")) ++
          Option.when(survivingScan)(Row(11, 100, "hr"))

        source.cache()
        try {
          checkAnswer(source, expected)
          val cachedData = spark.sharedState.cacheManager.lookupCachedData(source).get
          val adaptive = cachedData.cachedRepresentation.cacheBuilder.cachedPlan
            .asInstanceOf[AdaptiveSparkPlanExec]
          assert(adaptive.isFinalPlan)
          val initialScans = collectWithSubqueries(adaptive.initialPlan) {
            case scan: BatchScanExec => scan
          }
          val finalScans = collectWithSubqueries(adaptive.executedPlan) {
            case scan: BatchScanExec => scan
          }
          assert(initialScans.size == (if (survivingScan) 2 else 1))
          assert(finalScans.size == (if (survivingScan) 1 else 0))
          val eliminatedScans = initialScans.filterNot { initial =>
            finalScans.exists(_.scan eq initial.scan)
          }
          assert(eliminatedScans.size == 1)
          assert(eliminatedScans.head.metrics("numOutputRows").value == 1)
          if (survivingScan) {
            val survivor = finalScans.head.scan
              .asInstanceOf[InMemoryBaseTable#InMemoryBatchScan]
            val eliminated = eliminatedScans.head.scan
              .asInstanceOf[InMemoryBaseTable#InMemoryBatchScan]
            assert(survivor.pushedFilters.contains(sources.EqualTo("pk", 1)))
            assert(!eliminated.pushedFilters.contains(sources.EqualTo("pk", 1)))
          }

          catalog.nextTxnRejectRegisteredScansAttempt = rejectScans
          val executions = withQueryExecutionsCaptured(spark) {
            source.writeTo(tableNameAsString).append()
          }
          val txn = catalog.lastTransaction
          assert(txn.currentState == Committed)
          assert(txn.isClosed)
          val cacheScans = executions.flatMap { execution =>
            collectWithSubqueries(execution.executedPlan) {
              case scan: InMemoryTableScanExec => scan
            }
          }
          assert(cacheScans.nonEmpty == !rejectScans)
          if (rejectScans) {
            assert(txn.registeredScans.isEmpty)
          } else {
            assert(txn.registeredScans.nonEmpty)
            txn.registeredScans.foreach { registered =>
              assert(registered.size == initialScans.size)
              initialScans.foreach { initial =>
                assert(registered.count(_ eq initial.scan) == 1)
              }
            }
          }
          checkAnswer(sql(s"SELECT * FROM $tableNameAsString"),
            Seq(Row(1, 100, "hr")) ++ expected)
        } finally {
          source.unpersist()
        }
      }
    }
  }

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
}
