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

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.QueryTest.withQueryExecutionsCaptured
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.connector.catalog.{Committed, Identifier, InMemoryRowLevelOperationTable, NameEqualityInMemoryRowLevelOperationTableCatalog, Table, Txn}
import org.apache.spark.sql.execution.{QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2Relation, V2TableRefreshUtil}
import org.apache.spark.sql.util.SchemaValidationMode.{ALLOW_NEW_FIELDS, PROHIBIT_CHANGES}
import org.apache.spark.tags.DataSourceV2Test

/**
 * A whole-table cache entry must not replace the source table instance loaded by the transaction
 * catalog during analysis or refresh. Cached data can still be reused when the connector accepts
 * the cached scans through `registerScans`.
 */
@DataSourceV2Test
class TransactionTableCacheSuite extends RowLevelOperationSuiteBase {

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
