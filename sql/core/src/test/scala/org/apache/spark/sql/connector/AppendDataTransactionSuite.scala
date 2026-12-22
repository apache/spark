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

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.{AsOfTimestamp, AsOfVersion}
import org.apache.spark.sql.connector.catalog.{
  Aborted,
  Committed,
  Identifier,
  TableContext,
  TableWritePrivilege,
  TimeTravel,
  Txn,
  TxnTableCatalog}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.PartitionOverwriteMode
import org.apache.spark.sql.sources
import org.apache.spark.sql.util.CaseInsensitiveStringMap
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

  private def historicalReadOptions(
      txn: Txn,
      selector: TimeTravel): Seq[CaseInsensitiveStringMap] = {
    val expectedSelector = java.util.Optional.of(selector)
    txn.catalog.loadTableCalls.iterator.collect {
      case (context, options) if context.timeTravel() == expectedSelector &&
          context.writePrivileges().isEmpty => options
    }.toSeq
  }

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

  Seq(false, true).foreach { sharedKey =>
    test(s"transactional merge resolves a qualified historical subquery (sharedKey=$sharedKey)") {
      val schema = "pk INT NOT NULL, salary INT, dep STRING"
      createAndInitTable(schema, """{ "pk": 1, "salary": 0, "dep": "hr" }""")
      val historyName = "hist"
      val historyIdent = Identifier.of(namespace, historyName)
      val historyTable = s"cat.${historyIdent.toString}"
      withTable(historyTable) {
        sql(s"CREATE TABLE $historyTable ($schema) USING foo")
        sql(s"INSERT INTO $historyTable VALUES (1, 100, 'hr')")
        catalog.pinTable(historyIdent, "pinned")
        sql(s"INSERT INTO $historyTable VALUES (2, 200, 'software')")

        val source = sql(s"SELECT pk FROM $historyTable VERSION AS OF 'pinned'").as("src")
        source.queryExecution.assertAnalyzed()
        val options = if (sharedKey) "" else " WITH (`scan-option` = 'control')"
        val assignment = expr(s"(SELECT max($historyName.salary) FROM $historyTable " +
          s"VERSION AS OF 'pinned'$options)")

        source.mergeInto(tableNameAsString, col("src.pk") === col(s"$tableNameAsString.pk"))
          .whenMatched()
          .update(Map("salary" -> assignment))
          .merge()

        val txn = catalog.lastTransaction
        assert(txn.currentState === Committed)
        assert(historicalReadOptions(txn, new TimeTravel.AsOfVersion("pinned")) ===
          Seq(CaseInsensitiveStringMap.empty()))
        checkAnswer(spark.table(tableNameAsString), Seq(Row(1, 100, "hr")))
      }
    }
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

  for (includeCurrentScan <- Seq(false, true)) {
    test(s"transactional append preserves time travel: current scan=$includeCurrentScan") {
      val schema = "pk INT NOT NULL, salary INT, dep STRING"
      createAndInitTable(schema, """{ "pk": 1, "salary": 100, "dep": "hr" }""")
      catalog.pinTable(ident, "pinned")

      val stateOptions =
        if (includeCurrentScan) "" else " WITH (`load-option` = 'historical-state')"
      val historical = sql(
        s"SELECT pk + 10 AS pk, salary, dep FROM $tableNameAsString " +
          s"VERSION AS OF 'pinned'$stateOptions")
      val input = if (includeCurrentScan) {
        historical.union(sql(s"SELECT pk + 20 AS pk, salary, dep FROM $tableNameAsString"))
      } else {
        historical
      }
      input.queryExecution.assertAnalyzed()

      append(schema, """{ "pk": 2, "salary": 200, "dep": "software" }""")
      val (txn, txnTables) = executeTransaction {
        input.writeTo(tableNameAsString).append()
      }

      assert(txn.currentState === Committed)
      if (includeCurrentScan) {
        assert(txnTables(tableNameAsString).scanEvents.size === 1)
      } else {
        assert(txnTables.isEmpty)
        val expectedOptions = java.util.Map.of("load-option", "historical-state")
        val loads = historicalReadOptions(txn, new TimeTravel.AsOfVersion("pinned"))
        assert(loads.exists(_.asCaseSensitiveMap() == expectedOptions),
          s"expected a pinned read with $expectedOptions: ${txn.catalog.loadTableCalls}")
      }
      val expected = Seq(Row(1, 100, "hr"), Row(2, 200, "software"), Row(11, 100, "hr")) ++
        (if (includeCurrentScan) Seq(Row(21, 100, "hr"), Row(22, 200, "software")) else Nil)
      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), expected)
    }
  }

  test("transactional append preserves time travel for two explicit versions") {
    val schema = "pk INT NOT NULL, salary INT, dep STRING"
    createAndInitTable(schema, """{ "pk": 1, "salary": 100, "dep": "hr" }""")
    catalog.pinTable(ident, "earlier")
    append(schema, """{ "pk": 2, "salary": 200, "dep": "software" }""")
    catalog.pinTable(ident, "later")

    val earlier = sql(
      s"SELECT pk + 10 AS pk, salary, dep FROM $tableNameAsString VERSION AS OF 'earlier'")
    val later = sql(
      s"SELECT pk + 20 AS pk, salary, dep FROM $tableNameAsString VERSION AS OF 'later'")
    val input = earlier.union(later)
    val selectors = input.queryExecution.analyzed.collect {
      case relation: DataSourceV2Relation => relation.timeTravelSpec
    }
    assert(selectors === Seq(Some(AsOfVersion("earlier")), Some(AsOfVersion("later"))))

    val (txn, txnTables) = executeTransaction {
      input.writeTo(tableNameAsString).append()
    }

    assert(txn.currentState === Committed)
    assert(txnTables.isEmpty)
    checkAnswer(spark.table(tableNameAsString), Seq(
      Row(1, 100, "hr"), Row(2, 200, "software"),
      Row(11, 100, "hr"), Row(21, 100, "hr"), Row(22, 200, "software")))
  }

  test("transactional append preserves time travel for one version with distinct state options") {
    val schema = "pk INT NOT NULL, salary INT, dep STRING"
    val stateValues = Seq("first-state", "second-state")
    createAndInitTable(schema, """{ "pk": 1, "salary": 100, "dep": "hr" }""")
    catalog.pinTable(ident, "pinned")

    val inputs = stateValues.zip(Seq(10, 20)).map { case (state, offset) =>
      sql(s"SELECT pk + $offset AS pk, salary, dep FROM $tableNameAsString " +
        s"VERSION AS OF 'pinned' WITH (`load-option` = '$state')")
    }
    val input = inputs.reduce(_.union(_))
    val selectors = input.queryExecution.analyzed.collect {
      case relation: DataSourceV2Relation => relation.timeTravelSpec
    }
    assert(selectors === Seq.fill(stateValues.size)(Some(AsOfVersion("pinned"))))

    val (txn, txnTables) = executeTransaction {
      input.writeTo(tableNameAsString).append()
    }

    assert(txn.currentState === Committed)
    assert(txnTables.isEmpty)
    val loads = historicalReadOptions(txn, new TimeTravel.AsOfVersion("pinned"))
    assert(loads.map(_.get("load-option")).toSet === stateValues.toSet)
    checkAnswer(spark.table(tableNameAsString),
      Seq(Row(1, 100, "hr"), Row(11, 100, "hr"), Row(21, 100, "hr")))
  }

  test("transactional append preserves time travel for a microsecond timestamp") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val schema = "pk INT NOT NULL, salary INT, dep STRING"
      val timestampMicros = 1123456L
      createAndInitTable(schema, """{ "pk": 1, "salary": 100, "dep": "hr" }""")
      catalog.pinTable(ident, timestampMicros.toString)

      val input = sql(s"SELECT pk + 10 AS pk, salary, dep FROM $tableNameAsString " +
        "TIMESTAMP AS OF '1970-01-01 00:00:01.123456'")
      val selectors = input.queryExecution.analyzed.collect {
        case relation: DataSourceV2Relation => relation.timeTravelSpec
      }
      assert(selectors === Seq(Some(AsOfTimestamp(timestampMicros))))

      append(schema, """{ "pk": 2, "salary": 200, "dep": "software" }""")
      val (txn, txnTables) = executeTransaction {
        input.writeTo(tableNameAsString).append()
      }

      assert(txn.currentState === Committed)
      assert(txnTables.isEmpty)
      assert(historicalReadOptions(txn, new TimeTravel.AsOfTimestamp(timestampMicros)).nonEmpty,
        s"expected a historical read at $timestampMicros: ${txn.catalog.loadTableCalls}")
      checkAnswer(spark.table(tableNameAsString),
        Seq(Row(1, 100, "hr"), Row(2, 200, "software"), Row(11, 100, "hr")))
    }
  }

  test("transactional append preserves time travel through a DataFrame temp view") {
    val schema = "pk INT NOT NULL, salary INT, dep STRING"
    val viewName = "mixed_snapshot_view"
    val historicalRow = Row(11, 100, "hr")
    val currentRows = Seq(Row(21, 100, "hr"), Row(22, 200, "software"))

    createAndInitTable(schema, """{ "pk": 1, "salary": 100, "dep": "hr" }""")
    catalog.pinTable(ident, "pinned")
    withTempView(viewName) {
      val historical = sql(
        s"SELECT pk + 10 AS pk, salary, dep FROM $tableNameAsString VERSION AS OF 'pinned'")
      val current = sql(s"SELECT pk + 20 AS pk, salary, dep FROM $tableNameAsString")
      historical.union(current).createOrReplaceTempView(viewName)

      append(schema, """{ "pk": 2, "salary": 200, "dep": "software" }""")
      val viewRows = historicalRow +: currentRows
      checkAnswer(spark.table(viewName), viewRows)

      val input = spark.table(viewName)
      input.queryExecution.assertAnalyzed()
      val (txn, txnTables) = executeTransaction {
        input.writeTo(tableNameAsString).append()
      }

      assert(txn.currentState === Committed)
      assert(txnTables(tableNameAsString).scanEvents.size === 1)
      assert(historicalReadOptions(txn, new TimeTravel.AsOfVersion("pinned")).nonEmpty,
        s"expected a historical read beneath the view: ${txn.catalog.loadTableCalls}")
      checkAnswer(spark.table(tableNameAsString),
        Seq(Row(1, 100, "hr"), Row(2, 200, "software")) ++ viewRows)
    }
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
